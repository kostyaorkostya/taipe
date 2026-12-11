/// The HTTP request of one scrape on the metrics socket, read as its bytes
/// arrive, whose answer ends the connection.
#[derive(Default)]
pub struct Scrape {
    head: Vec<u8>,
}

/// What a scrape's request comes to once its head is whole, or can be read
/// no further.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Asked {
    /// `GET /metrics`.
    Metrics,
    /// A path other than `/metrics`.
    NotFound,
    /// A method other than `GET` on `/metrics`.
    MethodNotAllowed,
    /// A head httparse refuses.
    Malformed,
    /// A head longer than [`Scrape::MAX_HEAD`], or with more than
    /// [`Scrape::MAX_HEADERS`] header fields, that httparse has not refused
    /// within those bounds.
    TooLarge,
}

impl Scrape {
    pub const MAX_HEAD: usize = 4096;
    pub const MAX_HEADERS: usize = 32;
    const PATH: &str = "/metrics";

    /// Reads the next bytes of the request, and returns what it comes to
    /// once its head is whole, too long or malformed. Bytes past the head are
    /// ignored, and so is a push after an answer, which returns it again.
    pub fn push(&mut self, bytes: &[u8]) -> Option<Asked> {
        let room = Self::MAX_HEAD - self.head.len();
        self.head.extend_from_slice(&bytes[..bytes.len().min(room)]);
        let mut headers = [httparse::EMPTY_HEADER; Self::MAX_HEADERS];
        let mut request = httparse::Request::new(&mut headers);
        match request.parse(&self.head) {
            Ok(httparse::Status::Complete(_)) => Some(if request.path != Some(Self::PATH) {
                Asked::NotFound
            } else if request.method != Some("GET") {
                Asked::MethodNotAllowed
            } else {
                Asked::Metrics
            }),
            Ok(httparse::Status::Partial) if self.head.len() < Self::MAX_HEAD => None,
            Ok(httparse::Status::Partial) | Err(httparse::Error::TooManyHeaders) => {
                Some(Asked::TooLarge)
            }
            Err(_) => Some(Asked::Malformed),
        }
    }
}

impl Asked {
    /// Returns the whole response, whose body for [`Asked::Metrics`] is what
    /// `render` appends: the metrics in the Prometheus text format. `render`
    /// runs for no other answer.
    #[must_use]
    pub fn response(self, render: impl FnOnce(&mut Vec<u8>)) -> Vec<u8> {
        let fixed: &[u8] = match self {
            Self::Metrics => {
                let mut text = Vec::new();
                render(&mut text);
                let mut out = format!(
                    "HTTP/1.1 200 OK\r\n\
                     Content-Type: text/plain; version=0.0.4; charset=utf-8\r\n\
                     Content-Length: {}\r\n\
                     Connection: close\r\n\r\n",
                    text.len()
                )
                .into_bytes();
                out.append(&mut text);
                return out;
            }
            Self::NotFound => {
                b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            }
            Self::MethodNotAllowed => {
                b"HTTP/1.1 405 Method Not Allowed\r\nAllow: GET\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            }
            Self::Malformed => {
                b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            }
            Self::TooLarge => {
                b"HTTP/1.1 431 Request Header Fields Too Large\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            }
        };
        fixed.to_vec()
    }
}

#[cfg(test)]
mod tests {
    use super::{Asked, Scrape};

    const GOOD: &[u8] = b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nUser-Agent: vmagent\r\nAccept: text/plain;version=0.0.4\r\n\r\n";

    fn fixed_response(asked: Asked) -> Vec<u8> {
        asked.response(|_| panic!("only the metrics are rendered"))
    }

    fn asked(request: &[u8]) -> Option<Asked> {
        Scrape::default().push(request)
    }

    #[test]
    fn a_good_request_asks_for_the_metrics() {
        assert_eq!(asked(GOOD), Some(Asked::Metrics));
        assert_eq!(
            asked(b"GET /metrics HTTP/1.0\r\n\r\n"),
            Some(Asked::Metrics)
        );
    }

    #[test]
    fn the_metrics_answer_carries_the_text_whole() {
        assert_eq!(
            Asked::Metrics.response(|out| out.extend_from_slice(b"a 1\n")),
            b"HTTP/1.1 200 OK\r\n\
              Content-Type: text/plain; version=0.0.4; charset=utf-8\r\n\
              Content-Length: 4\r\n\
              Connection: close\r\n\r\n\
              a 1\n"
        );
    }

    #[test]
    fn a_request_split_across_reads_is_answered_once_its_head_is_whole() {
        for split in 1..GOOD.len() {
            let mut scrape = Scrape::default();
            assert_eq!(scrape.push(&GOOD[..split]), None, "split at {split}");
            assert_eq!(scrape.push(&GOOD[split..]), Some(Asked::Metrics));
        }
        let mut scrape = Scrape::default();
        let (last, bytes) = GOOD.split_last().unwrap();
        for byte in bytes {
            assert_eq!(scrape.push(&[*byte]), None);
        }
        assert_eq!(scrape.push(&[*last]), Some(Asked::Metrics));
    }

    #[test]
    fn bytes_after_the_head_are_ignored() {
        let mut scrape = Scrape::default();
        let mut request = GOOD.to_vec();
        request.extend_from_slice(b"POST / HTTP/1.1\r\n\r\n");
        assert_eq!(scrape.push(&request), Some(Asked::Metrics));
        assert_eq!(scrape.push(b"garbage"), Some(Asked::Metrics));
    }

    #[test]
    fn another_method_on_the_metrics_path_is_not_allowed() {
        for method in ["POST", "HEAD", "PUT", "get"] {
            let request = format!("{method} /metrics HTTP/1.1\r\n\r\n");
            assert_eq!(
                asked(request.as_bytes()),
                Some(Asked::MethodNotAllowed),
                "{method}"
            );
        }
        assert_eq!(
            fixed_response(Asked::MethodNotAllowed),
            b"HTTP/1.1 405 Method Not Allowed\r\nAllow: GET\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        );
    }

    #[test]
    fn another_path_is_not_found_whatever_the_method() {
        for request in [
            "GET / HTTP/1.1\r\n\r\n",
            "GET /metrics/ HTTP/1.1\r\n\r\n",
            "GET /metrics?x=1 HTTP/1.1\r\n\r\n",
            "GET /Metrics HTTP/1.1\r\n\r\n",
            "POST /other HTTP/1.1\r\n\r\n",
        ] {
            assert_eq!(
                asked(request.as_bytes()),
                Some(Asked::NotFound),
                "{request:?}"
            );
        }
        assert_eq!(
            fixed_response(Asked::NotFound),
            b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        );
    }

    #[test]
    fn a_malformed_head_is_a_bad_request() {
        for request in [
            &b"GET /metrics HTTP/2.0\r\n\r\n"[..],
            b"GET /metrics\r\n\r\n",
            b"GET  /metrics HTTP/1.1\r\n\r\n",
            b"GET /metrics HTTP/1.1\r\nHost localhost\r\n\r\n",
            b"\x00\x01\x02",
        ] {
            assert_eq!(asked(request), Some(Asked::Malformed), "{request:?}");
        }
        assert_eq!(
            fixed_response(Asked::Malformed),
            b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        );
    }

    #[test]
    fn a_head_not_whole_within_the_bound_is_too_large() {
        let line = b"GET /metrics HTTP/1.1\r\nX: ";
        let mut fits = line.to_vec();
        fits.resize(Scrape::MAX_HEAD - 4, b'a');
        fits.extend_from_slice(b"\r\n\r\n");
        assert_eq!(fits.len(), Scrape::MAX_HEAD);
        assert_eq!(asked(&fits), Some(Asked::Metrics));

        let mut scrape = Scrape::default();
        let mut long = line.to_vec();
        long.resize(Scrape::MAX_HEAD - 1, b'a');
        assert_eq!(scrape.push(&long), None);
        assert_eq!(scrape.push(b"a\r\n\r\n"), Some(Asked::TooLarge));
        assert_eq!(scrape.head.len(), Scrape::MAX_HEAD);
        assert_eq!(
            fixed_response(Asked::TooLarge),
            b"HTTP/1.1 431 Request Header Fields Too Large\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        );
    }

    #[test]
    fn more_header_fields_than_the_bound_are_too_large() {
        let fields = |n: usize| {
            let mut request = b"GET /metrics HTTP/1.1\r\n".to_vec();
            for _ in 0..n {
                request.extend_from_slice(b"X: 1\r\n");
            }
            request.extend_from_slice(b"\r\n");
            asked(&request)
        };
        assert_eq!(fields(Scrape::MAX_HEADERS), Some(Asked::Metrics));
        assert_eq!(fields(Scrape::MAX_HEADERS + 1), Some(Asked::TooLarge));
    }
}
