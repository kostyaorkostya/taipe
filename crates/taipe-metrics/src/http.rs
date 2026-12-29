use std::fmt;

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

/// Decoded HTTP status code and response body produced by [`ResponseDecoder`].
#[derive(Debug, PartialEq, Eq)]
pub struct DecodedResponse {
    pub status: u16,
    pub body: Vec<u8>,
}

/// Why [`ResponseDecoder`] rejected a response.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResponseError {
    TooLarge { max_bytes: usize },
    HeadTooLarge,
    TruncatedHead,
    MalformedHead(httparse::Error),
    ConflictingFraming,
    ConflictingContentLength,
    InvalidContentLength,
    UnsupportedTransferEncoding,
    LineTooLong,
    InvalidChunkSize,
    MalformedChunk,
    TooManyTrailers,
    MalformedTrailer,
    TruncatedBody,
    TrailingBytes,
}

impl fmt::Display for ResponseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooLarge { max_bytes } => {
                write!(f, "the answer is longer than {max_bytes} bytes")
            }
            Self::HeadTooLarge => f.write_str("the answer's head is too large"),
            Self::TruncatedHead => f.write_str("the answer's head is cut short"),
            Self::MalformedHead(error) => write!(f, "the answer's head: {error}"),
            Self::ConflictingFraming => {
                f.write_str("the answer gives both Transfer-Encoding and Content-Length")
            }
            Self::ConflictingContentLength => {
                f.write_str("the answer gives conflicting Content-Length headers")
            }
            Self::InvalidContentLength => f.write_str("the answer gives an invalid Content-Length"),
            Self::UnsupportedTransferEncoding => {
                f.write_str("the answer gives an unsupported Transfer-Encoding")
            }
            Self::LineTooLong => f.write_str("a chunk header or trailer line is too long"),
            Self::InvalidChunkSize => f.write_str("the answer has an invalid chunk size"),
            Self::MalformedChunk => f.write_str("the answer has a malformed chunk"),
            Self::TooManyTrailers => f.write_str("the answer has too many trailers"),
            Self::MalformedTrailer => f.write_str("the answer has a malformed trailer"),
            Self::TruncatedBody => f.write_str("the answer's body is cut short"),
            Self::TrailingBytes => f.write_str("the answer has trailing bytes past its end"),
        }
    }
}

impl std::error::Error for ResponseError {}

enum ChunkState {
    SizeLine,
    Data { remaining: usize },
    DataCrlf { saw_cr: bool },
    Trailers { count: usize },
}

enum DecodeState {
    Head,
    CloseDelimited,
    ContentLength { remaining: usize },
    Chunked(ChunkState),
    Complete,
}

/// Bounded sans-io RFC 9112 HTTP response decoder supporting
/// `Transfer-Encoding: chunked`, `Content-Length`, and close-delimited bodies.
pub struct ResponseDecoder {
    max_bytes: usize,
    wire_bytes: usize,
    wire_consumed: usize,
    status: Option<u16>,
    scratch: Vec<u8>,
    body: Vec<u8>,
    state: DecodeState,
}

impl ResponseDecoder {
    pub const MAX_HEAD: usize = 8192;
    pub const MAX_HEADERS: usize = 32;
    pub const MAX_LINE: usize = 4096;
    pub const MAX_TRAILERS: usize = 32;

    #[must_use]
    pub fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            wire_bytes: 0,
            wire_consumed: 0,
            status: None,
            scratch: Vec::new(),
            body: Vec::new(),
            state: DecodeState::Head,
        }
    }

    /// Returns the parsed HTTP status code once the response head is complete.
    #[must_use]
    pub fn status(&self) -> Option<u16> {
        self.status
    }

    /// True once a length-delimited (`Content-Length` or `chunked`) response
    /// has received its complete body and terminating framing. Always false
    /// for close-delimited responses (which end on [`Self::finish`]).
    #[must_use]
    pub fn is_complete(&self) -> bool {
        matches!(self.state, DecodeState::Complete)
    }

    /// Feeds newly read response bytes into the decoder, enforcing `max_bytes`
    /// on total raw answer bytes before buffering or decoding.
    ///
    /// # Errors
    ///
    /// Returns [`ResponseError`] when `max_bytes` is exceeded or the head,
    /// framing, chunk encoding, or trailer section is invalid.
    pub fn push(&mut self, bytes: &[u8]) -> Result<(), ResponseError> {
        let Some(next_wire) = self.wire_bytes.checked_add(bytes.len()) else {
            return Err(ResponseError::TooLarge {
                max_bytes: self.max_bytes,
            });
        };
        if next_wire > self.max_bytes {
            return Err(ResponseError::TooLarge {
                max_bytes: self.max_bytes,
            });
        }
        self.wire_bytes = next_wire;
        if bytes.is_empty() {
            return Ok(());
        }
        if matches!(self.state, DecodeState::Head) {
            self.push_head(bytes)
        } else {
            self.push_body(bytes)
        }
    }

    fn push_head(&mut self, bytes: &[u8]) -> Result<(), ResponseError> {
        let room = Self::MAX_HEAD - self.scratch.len();
        let take = room.min(bytes.len());
        self.scratch.extend_from_slice(&bytes[..take]);
        let rest = &bytes[take..];

        let mut headers = [httparse::EMPTY_HEADER; Self::MAX_HEADERS];
        let mut response = httparse::Response::new(&mut headers);
        let head_len = match response.parse(&self.scratch) {
            Ok(httparse::Status::Complete(len)) => len,
            Ok(httparse::Status::Partial) if self.scratch.len() < Self::MAX_HEAD => {
                return Ok(());
            }
            Ok(httparse::Status::Partial) | Err(httparse::Error::TooManyHeaders) => {
                return Err(ResponseError::HeadTooLarge);
            }
            Err(error) => return Err(ResponseError::MalformedHead(error)),
        };

        let code = response
            .code
            .ok_or(ResponseError::MalformedHead(httparse::Error::Status))?;
        let state = self.parse_framing(response.version, response.headers, head_len)?;
        self.wire_consumed = head_len;
        self.status = Some(code);
        self.state = state;

        let tail = self.scratch.split_off(head_len);
        self.scratch.clear();
        self.push_body(&tail)?;
        self.push_body(rest)
    }

    fn parse_framing(
        &self,
        version: Option<u8>,
        headers: &[httparse::Header<'_>],
        head_len: usize,
    ) -> Result<DecodeState, ResponseError> {
        let mut transfer_encoding = false;
        let mut content_length: Option<u64> = None;

        for header in headers {
            if header.name.eq_ignore_ascii_case("transfer-encoding") {
                if version == Some(0) || transfer_encoding {
                    return Err(ResponseError::UnsupportedTransferEncoding);
                }
                let value = trim_ows(header.value);
                if !value.eq_ignore_ascii_case(b"chunked") {
                    return Err(ResponseError::UnsupportedTransferEncoding);
                }
                transfer_encoding = true;
            } else if header.name.eq_ignore_ascii_case("content-length") {
                for part in header.value.split(|&b| b == b',') {
                    let value = trim_ows(part);
                    if value.is_empty() || !value.iter().all(u8::is_ascii_digit) {
                        return Err(ResponseError::InvalidContentLength);
                    }
                    let parsed = std::str::from_utf8(value)
                        .ok()
                        .and_then(|s| s.parse::<u64>().ok())
                        .ok_or(ResponseError::InvalidContentLength)?;
                    if content_length.is_some_and(|prev| prev != parsed) {
                        return Err(ResponseError::ConflictingContentLength);
                    }
                    content_length = Some(parsed);
                }
            }
        }

        if transfer_encoding && content_length.is_some() {
            return Err(ResponseError::ConflictingFraming);
        }

        if transfer_encoding {
            Ok(DecodeState::Chunked(ChunkState::SizeLine))
        } else if let Some(len) = content_length {
            let Ok(len_usize) = usize::try_from(len) else {
                return Err(ResponseError::TooLarge {
                    max_bytes: self.max_bytes,
                });
            };
            if head_len
                .checked_add(len_usize)
                .is_none_or(|total| total > self.max_bytes)
            {
                return Err(ResponseError::TooLarge {
                    max_bytes: self.max_bytes,
                });
            }
            if len_usize == 0 {
                Ok(DecodeState::Complete)
            } else {
                Ok(DecodeState::ContentLength {
                    remaining: len_usize,
                })
            }
        } else {
            Ok(DecodeState::CloseDelimited)
        }
    }

    fn push_body(&mut self, mut input: &[u8]) -> Result<(), ResponseError> {
        while !input.is_empty() {
            match &mut self.state {
                DecodeState::Head => unreachable!(),
                DecodeState::CloseDelimited => {
                    self.body.extend_from_slice(input);
                    self.wire_consumed += input.len();
                    break;
                }
                DecodeState::ContentLength { remaining } => {
                    let take = input.len().min(*remaining);
                    self.body.extend_from_slice(&input[..take]);
                    self.wire_consumed += take;
                    *remaining -= take;
                    input = &input[take..];
                    if *remaining == 0 {
                        self.state = DecodeState::Complete;
                    }
                }
                DecodeState::Complete => return Err(ResponseError::TrailingBytes),
                DecodeState::Chunked(ChunkState::SizeLine) => {
                    input = self.push_chunk_size_line(input)?;
                }
                DecodeState::Chunked(ChunkState::Data { remaining }) => {
                    let take = input.len().min(*remaining);
                    self.body.extend_from_slice(&input[..take]);
                    self.wire_consumed += take;
                    *remaining -= take;
                    input = &input[take..];
                    if *remaining == 0 {
                        self.state = DecodeState::Chunked(ChunkState::DataCrlf { saw_cr: false });
                    }
                }
                DecodeState::Chunked(ChunkState::DataCrlf { saw_cr }) => {
                    let byte = input[0];
                    input = &input[1..];
                    self.wire_consumed += 1;
                    if *saw_cr {
                        if byte != b'\n' {
                            return Err(ResponseError::MalformedChunk);
                        }
                        self.state = DecodeState::Chunked(ChunkState::SizeLine);
                    } else {
                        if byte != b'\r' {
                            return Err(ResponseError::MalformedChunk);
                        }
                        *saw_cr = true;
                    }
                }
                DecodeState::Chunked(ChunkState::Trailers { .. }) => {
                    input = self.push_trailer_line(input)?;
                }
            }
        }
        Ok(())
    }

    fn push_chunk_size_line<'a>(&mut self, input: &'a [u8]) -> Result<&'a [u8], ResponseError> {
        let room = Self::MAX_LINE - self.scratch.len();
        let limit = input.len().min(room);
        let Some(nl) = input[..limit].iter().position(|&b| b == b'\n') else {
            self.scratch.extend_from_slice(&input[..limit]);
            self.wire_consumed += limit;
            if self.scratch.len() >= Self::MAX_LINE {
                return Err(ResponseError::LineTooLong);
            }
            return Ok(&[]);
        };
        let take = nl + 1;
        self.scratch.extend_from_slice(&input[..take]);
        self.wire_consumed += take;
        let size = parse_chunk_size_line(&self.scratch)?;
        self.scratch.clear();
        if size == 0 {
            if self
                .wire_consumed
                .checked_add(2)
                .is_none_or(|total| total > self.max_bytes)
            {
                return Err(ResponseError::TooLarge {
                    max_bytes: self.max_bytes,
                });
            }
            self.state = DecodeState::Chunked(ChunkState::Trailers { count: 0 });
        } else {
            let Ok(size_usize) = usize::try_from(size) else {
                return Err(ResponseError::TooLarge {
                    max_bytes: self.max_bytes,
                });
            };
            let min_wire = self
                .wire_consumed
                .checked_add(size_usize)
                .and_then(|n| n.checked_add(7));
            if min_wire.is_none_or(|total| total > self.max_bytes) {
                return Err(ResponseError::TooLarge {
                    max_bytes: self.max_bytes,
                });
            }
            self.state = DecodeState::Chunked(ChunkState::Data {
                remaining: size_usize,
            });
        }
        Ok(&input[take..])
    }

    fn push_trailer_line<'a>(&mut self, input: &'a [u8]) -> Result<&'a [u8], ResponseError> {
        let room = Self::MAX_LINE - self.scratch.len();
        let limit = input.len().min(room);
        let Some(nl) = input[..limit].iter().position(|&b| b == b'\n') else {
            self.scratch.extend_from_slice(&input[..limit]);
            self.wire_consumed += limit;
            if self.scratch.len() >= Self::MAX_LINE {
                return Err(ResponseError::LineTooLong);
            }
            return Ok(&[]);
        };
        let take = nl + 1;
        self.scratch.extend_from_slice(&input[..take]);
        self.wire_consumed += take;
        if self.scratch == b"\r\n" {
            self.scratch.clear();
            self.state = DecodeState::Complete;
        } else {
            let DecodeState::Chunked(ChunkState::Trailers { count }) = &mut self.state else {
                unreachable!();
            };
            if *count >= Self::MAX_TRAILERS {
                return Err(ResponseError::TooManyTrailers);
            }
            validate_trailer_line(&self.scratch)?;
            self.scratch.clear();
            *count += 1;
            if self
                .wire_consumed
                .checked_add(2)
                .is_none_or(|total| total > self.max_bytes)
            {
                return Err(ResponseError::TooLarge {
                    max_bytes: self.max_bytes,
                });
            }
        }
        Ok(&input[take..])
    }

    /// Signals EOF and returns the decoded response if complete.
    ///
    /// # Errors
    ///
    /// Returns [`ResponseError::TruncatedHead`] or [`ResponseError::TruncatedBody`]
    /// if the response ended before its head or length-delimited body finished.
    pub fn finish(self) -> Result<DecodedResponse, ResponseError> {
        match self.state {
            DecodeState::Head => Err(ResponseError::TruncatedHead),
            DecodeState::CloseDelimited | DecodeState::Complete => Ok(DecodedResponse {
                status: self.status.unwrap_or_default(),
                body: self.body,
            }),
            DecodeState::ContentLength { .. } | DecodeState::Chunked(_) => {
                Err(ResponseError::TruncatedBody)
            }
        }
    }

    /// Decodes a complete response slice in one call.
    ///
    /// # Errors
    ///
    /// Returns [`ResponseError`] on any size or framing violation.
    pub fn decode_all(bytes: &[u8], max_bytes: usize) -> Result<DecodedResponse, ResponseError> {
        let mut decoder = Self::new(max_bytes);
        decoder.push(bytes)?;
        decoder.finish()
    }
}

fn trim_leading_ows(mut bytes: &[u8]) -> &[u8] {
    while let Some((&first, rest)) = bytes.split_first() {
        if first == b' ' || first == b'\t' {
            bytes = rest;
        } else {
            break;
        }
    }
    bytes
}

fn trim_ows(mut bytes: &[u8]) -> &[u8] {
    bytes = trim_leading_ows(bytes);
    while let Some((&last, rest)) = bytes.split_last() {
        if last == b' ' || last == b'\t' {
            bytes = rest;
        } else {
            break;
        }
    }
    bytes
}

fn parse_chunk_size_line(line: &[u8]) -> Result<u64, ResponseError> {
    let Some(content) = line.strip_suffix(b"\r\n") else {
        return Err(ResponseError::InvalidChunkSize);
    };
    if content.contains(&b'\r') {
        return Err(ResponseError::InvalidChunkSize);
    }
    let mut size: u64 = 0;
    let mut pos = 0;
    while pos < content.len() {
        let digit = match content[pos] {
            b'0'..=b'9' => u64::from(content[pos] - b'0'),
            b'a'..=b'f' => u64::from(content[pos] - b'a' + 10),
            b'A'..=b'F' => u64::from(content[pos] - b'A' + 10),
            _ => break,
        };
        size = size
            .checked_mul(16)
            .and_then(|n| n.checked_add(digit))
            .ok_or(ResponseError::InvalidChunkSize)?;
        pos += 1;
    }
    if pos == 0 {
        return Err(ResponseError::InvalidChunkSize);
    }
    let rest = &content[pos..];
    if !rest.is_empty() {
        let after_bws = trim_leading_ows(rest);
        if !after_bws.starts_with(b";") {
            return Err(ResponseError::InvalidChunkSize);
        }
        if after_bws[1..]
            .iter()
            .any(|&b| (b < 0x20 && b != b'\t') || b == 0x7f)
        {
            return Err(ResponseError::InvalidChunkSize);
        }
    }
    Ok(size)
}

fn is_tchar(b: u8) -> bool {
    b.is_ascii_alphanumeric()
        || matches!(
            b,
            b'!' | b'#'
                | b'$'
                | b'%'
                | b'&'
                | b'\''
                | b'*'
                | b'+'
                | b'-'
                | b'.'
                | b'^'
                | b'_'
                | b'`'
                | b'|'
                | b'~'
        )
}

fn validate_trailer_line(line: &[u8]) -> Result<(), ResponseError> {
    let Some(content) = line.strip_suffix(b"\r\n") else {
        return Err(ResponseError::MalformedTrailer);
    };
    if content.contains(&b'\r') {
        return Err(ResponseError::MalformedTrailer);
    }
    let Some(colon) = content.iter().position(|&b| b == b':') else {
        return Err(ResponseError::MalformedTrailer);
    };
    let name = &content[..colon];
    let value = &content[colon + 1..];
    if name.is_empty() || !name.iter().all(|&b| is_tchar(b)) {
        return Err(ResponseError::MalformedTrailer);
    }
    if value.iter().any(|&b| (b < 0x20 && b != b'\t') || b == 0x7f) {
        return Err(ResponseError::MalformedTrailer);
    }
    Ok(())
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

    use super::{DecodedResponse, ResponseDecoder, ResponseError};

    fn decode_byte_by_byte(raw: &[u8], max_bytes: usize) -> Result<DecodedResponse, ResponseError> {
        let mut decoder = ResponseDecoder::new(max_bytes);
        for byte in raw {
            decoder.push(&[*byte])?;
        }
        decoder.finish()
    }

    #[test]
    fn decoder_handles_chunked_extensions_trailers_and_arbitrary_splits() {
        let raw = b"HTTP/1.1 200 OK\r\n\
                    transfer-encoding: \tChUnKeD \r\n\
                    Connection: close\r\n\r\n\
                    5;ext=1\r\nhello\r\n\
                    6 ;foo=bar\r\n world\r\n\
                    0;last=yes\r\n\
                    X-Trailer: ok\r\n\
                    X-Second: \tval\r\n\
                    \r\n";
        let whole = ResponseDecoder::decode_all(raw, raw.len()).unwrap();
        assert_eq!(whole.status, 200);
        assert_eq!(whole.body, b"hello world");
        assert_eq!(decode_byte_by_byte(raw, raw.len()), Ok(whole));
        assert_eq!(
            ResponseDecoder::decode_all(raw, raw.len() - 1),
            Err(ResponseError::TooLarge {
                max_bytes: raw.len() - 1
            })
        );
    }

    #[test]
    fn decoder_handles_content_length_and_close_delimited() {
        let cl = b"HTTP/1.1 200 OK\r\nContent-Length: 4, 4\r\n\r\na 1\n";
        let parsed = ResponseDecoder::decode_all(cl, 1024).unwrap();
        assert_eq!(parsed.status, 200);
        assert_eq!(parsed.body, b"a 1\n");
        assert_eq!(decode_byte_by_byte(cl, 1024), Ok(parsed));

        let empty_cl = b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n";
        let mut decoder = ResponseDecoder::new(1024);
        decoder.push(empty_cl).unwrap();
        assert!(decoder.is_complete());
        assert_eq!(decoder.status(), Some(404));
        assert_eq!(
            decoder.finish(),
            Ok(DecodedResponse {
                status: 404,
                body: Vec::new()
            })
        );

        let close = b"HTTP/1.0 200 OK\r\nConnection: close\r\n\r\nbody";
        let mut decoder = ResponseDecoder::new(1024);
        decoder.push(close).unwrap();
        assert!(!decoder.is_complete());
        assert_eq!(
            decoder.finish(),
            Ok(DecodedResponse {
                status: 200,
                body: b"body".to_vec()
            })
        );
    }

    #[test]
    fn decoder_rejects_overflow_chunk_size_and_content_length_immediately() {
        let overflow_chunk =
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1\r\na\r\nffffffffffffffff\r\n";
        let mut decoder = ResponseDecoder::new(4 << 20);
        assert_eq!(
            decoder.push(overflow_chunk),
            Err(ResponseError::TooLarge { max_bytes: 4 << 20 })
        );

        let huge_cl = b"HTTP/1.1 200 OK\r\nContent-Length: 18446744073709551615\r\n\r\n";
        let mut decoder = ResponseDecoder::new(4 << 20);
        assert_eq!(
            decoder.push(huge_cl),
            Err(ResponseError::TooLarge { max_bytes: 4 << 20 })
        );

        let past_u64_chunk =
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n10000000000000000\r\n";
        assert_eq!(
            ResponseDecoder::decode_all(past_u64_chunk, 4 << 20),
            Err(ResponseError::InvalidChunkSize)
        );
    }

    #[test]
    fn decoder_rejects_framing_conflicts_and_malformed_chunks() {
        let cases: &[(&[u8], ResponseError)] = &[
            (
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nContent-Length: 0\r\n\r\n0\r\n\r\n",
                ResponseError::ConflictingFraming,
            ),
            (
                b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\nContent-Length: 2\r\n\r\na",
                ResponseError::ConflictingContentLength,
            ),
            (
                b"HTTP/1.1 200 OK\r\nContent-Length: +1\r\n\r\na",
                ResponseError::InvalidContentLength,
            ),
            (
                b"HTTP/1.1 200 OK\r\nContent-Length: \r\n\r\n",
                ResponseError::InvalidContentLength,
            ),
            (
                b"HTTP/1.0 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
                ResponseError::UnsupportedTransferEncoding,
            ),
            (
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: gzip, chunked\r\n\r\n0\r\n\r\n",
                ResponseError::UnsupportedTransferEncoding,
            ),
            (
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
                ResponseError::UnsupportedTransferEncoding,
            ),
            (
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n\r\n",
                ResponseError::InvalidChunkSize,
            ),
            (
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n 1\r\na\r\n0\r\n\r\n",
                ResponseError::InvalidChunkSize,
            ),
            (
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1 \r\na\r\n0\r\n\r\n",
                ResponseError::InvalidChunkSize,
            ),
            (
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n;ext\r\n",
                ResponseError::InvalidChunkSize,
            ),
            (
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1;ext\x00\r\na\r\n0\r\n\r\n",
                ResponseError::InvalidChunkSize,
            ),
            (
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1\r\nab0\r\n\r\n",
                ResponseError::MalformedChunk,
            ),
            (
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1\r\na\rx0\r\n\r\n",
                ResponseError::MalformedChunk,
            ),
            (
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1\r\na\r\n",
                ResponseError::TruncatedBody,
            ),
            (
                b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nabc",
                ResponseError::TruncatedBody,
            ),
            (
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\nextra",
                ResponseError::TrailingBytes,
            ),
            (
                b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\nextra",
                ResponseError::TrailingBytes,
            ),
            (
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n bad: 1\r\n\r\n",
                ResponseError::MalformedTrailer,
            ),
            (
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\nNoColon\r\n\r\n",
                ResponseError::MalformedTrailer,
            ),
        ];
        for &(raw, expected) in cases {
            assert_eq!(
                ResponseDecoder::decode_all(raw, 4096),
                Err(expected),
                "{:?}",
                String::from_utf8_lossy(raw)
            );
            assert_eq!(
                decode_byte_by_byte(raw, 4096),
                Err(expected),
                "byte-by-byte {:?}",
                String::from_utf8_lossy(raw)
            );
        }
    }

    #[test]
    fn decoder_handles_large_single_push_with_short_head() {
        let mut raw = b"HTTP/1.1 200 OK\r\nContent-Length: 10000\r\n\r\n".to_vec();
        raw.extend(std::iter::repeat_n(b'x', 10_000));
        let decoded = ResponseDecoder::decode_all(&raw, 16_384).unwrap();
        assert_eq!(decoded.body.len(), 10_000);
    }

    #[test]
    fn decoder_enforces_trailer_count_and_line_length_caps() {
        let mut too_many = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n".to_vec();
        for i in 0..=ResponseDecoder::MAX_TRAILERS {
            too_many.extend_from_slice(format!("X-{i}: 1\r\n").as_bytes());
        }
        too_many.extend_from_slice(b"\r\n");
        assert_eq!(
            ResponseDecoder::decode_all(&too_many, 64 << 10),
            Err(ResponseError::TooManyTrailers)
        );

        let mut long_line = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1;".to_vec();
        long_line.resize(long_line.len() + ResponseDecoder::MAX_LINE, b'a');
        long_line.extend_from_slice(b"\r\na\r\n0\r\n\r\n");
        assert_eq!(
            ResponseDecoder::decode_all(&long_line, 64 << 10),
            Err(ResponseError::LineTooLong)
        );
    }
}
