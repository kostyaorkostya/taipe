/// The HTTP request of one scrape on the metrics socket, read as its bytes
/// arrive, whose answer ends the connection.
#[derive(Default)]
pub struct Scrape {
    head: Vec<u8>,
}

/// What a scrape asked for, once its head is read or refused.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Asked {
    /// `GET /metrics`, answered by [`Scrape::metrics`].
    Metrics,
    Refused(Refused),
}

/// A request answered with an error.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Refused {
    NotFound,
    MethodNotAllowed,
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

    /// Reads the next bytes of the request, and returns what it asked for
    /// once its head is whole, too long or malformed. Bytes past the head are
    /// ignored, and so is a push after an answer, which returns it again.
    pub fn push(&mut self, bytes: &[u8]) -> Option<Asked> {
        let room = Self::MAX_HEAD - self.head.len();
        self.head.extend_from_slice(&bytes[..bytes.len().min(room)]);
        let mut headers = [httparse::EMPTY_HEADER; Self::MAX_HEADERS];
        let mut request = httparse::Request::new(&mut headers);
        let refused = match request.parse(&self.head) {
            Ok(httparse::Status::Complete(_)) => {
                return Some(if request.path != Some(Self::PATH) {
                    Asked::Refused(Refused::NotFound)
                } else if request.method != Some("GET") {
                    Asked::Refused(Refused::MethodNotAllowed)
                } else {
                    Asked::Metrics
                });
            }
            Ok(httparse::Status::Partial) if self.head.len() < Self::MAX_HEAD => return None,
            Ok(httparse::Status::Partial) | Err(httparse::Error::TooManyHeaders) => {
                Refused::TooLarge
            }
            Err(_) => Refused::Malformed,
        };
        Some(Asked::Refused(refused))
    }

    /// Returns the answer to `GET /metrics` whose body is `text`, the
    /// metrics rendered in the Prometheus text format.
    #[must_use]
    pub fn metrics(text: &[u8]) -> Vec<u8> {
        let mut out = format!(
            "HTTP/1.1 200 OK\r\n\
             Content-Type: text/plain; version=0.0.4; charset=utf-8\r\n\
             Content-Length: {}\r\n\
             Connection: close\r\n\r\n",
            text.len()
        )
        .into_bytes();
        out.extend_from_slice(text);
        out
    }
}

impl Refused {
    /// Returns the whole answer to send.
    #[must_use]
    pub fn response(self) -> &'static [u8] {
        match self {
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
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Asked, Refused, Scrape};

    const GOOD: &[u8] = b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nUser-Agent: vmagent\r\nAccept: text/plain;version=0.0.4\r\n\r\n";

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
            Scrape::metrics(b"a 1\n"),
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
                Some(Asked::Refused(Refused::MethodNotAllowed)),
                "{method}"
            );
        }
        assert_eq!(
            Refused::MethodNotAllowed.response(),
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
                Some(Asked::Refused(Refused::NotFound)),
                "{request:?}"
            );
        }
        assert_eq!(
            Refused::NotFound.response(),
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
            assert_eq!(
                asked(request),
                Some(Asked::Refused(Refused::Malformed)),
                "{request:?}"
            );
        }
        assert_eq!(
            Refused::Malformed.response(),
            b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        );
    }

    #[test]
    fn a_head_that_fills_the_bound_is_too_large() {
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
        assert_eq!(
            scrape.push(b"a\r\n\r\n"),
            Some(Asked::Refused(Refused::TooLarge))
        );
        assert_eq!(scrape.head.len(), Scrape::MAX_HEAD);
        assert_eq!(
            Refused::TooLarge.response(),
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
        assert_eq!(
            fields(Scrape::MAX_HEADERS + 1),
            Some(Asked::Refused(Refused::TooLarge))
        );
    }
}
