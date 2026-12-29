use std::fmt::{self, Write as _};

use crate::render::{MetricsPages, PrometheusEncoder, SliceWriter};

/// The HTTP version a scrape request spoke.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum HttpVersion {
    Http10,
    Http11,
}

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
    Metrics(HttpVersion),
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
                match request.version {
                    Some(0) => Asked::Metrics(HttpVersion::Http10),
                    Some(1) => Asked::Metrics(HttpVersion::Http11),
                    _ => Asked::Malformed,
                }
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
    const NOT_FOUND: &'static [u8] =
        b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    const METHOD_NOT_ALLOWED: &'static [u8] =
        b"HTTP/1.1 405 Method Not Allowed\r\nAllow: GET\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    const MALFORMED: &'static [u8] =
        b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    const TOO_LARGE: &'static [u8] =
        b"HTTP/1.1 431 Request Header Fields Too Large\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";

    /// Returns the static response bytes for fixed error answers, or `None`
    /// for [`Asked::Metrics`], which streams through [`ScrapeServer`].
    #[must_use]
    pub const fn fixed_response(self) -> Option<&'static [u8]> {
        match self {
            Self::Metrics(_) => None,
            Self::NotFound => Some(Self::NOT_FOUND),
            Self::MethodNotAllowed => Some(Self::METHOD_NOT_ALLOWED),
            Self::Malformed => Some(Self::MALFORMED),
            Self::TooLarge => Some(Self::TOO_LARGE),
        }
    }
}

/// Sans-io streaming HTTP server state machine for one metrics scrape
/// connection. Uses a single fixed-capacity output buffer per `200 OK`
/// response and zero heap allocation for error responses.
pub struct ScrapeServer {
    state: ServerState,
}

impl Default for ScrapeServer {
    fn default() -> Self {
        Self::new()
    }
}

enum ServerState {
    Reading(Scrape),
    Fixed { bytes: &'static [u8], pos: usize },
    Streaming(StreamResponse),
    Done,
}

enum StreamPhase {
    Head(usize),
    Body,
    EndChunk(usize),
}

struct StreamResponse {
    version: HttpVersion,
    phase: StreamPhase,
    encoder: PrometheusEncoder,
    buf: Box<[u8; ScrapeServer::OUTPUT_CAPACITY]>,
    read_pos: usize,
    write_pos: usize,
}

impl StreamResponse {
    const HEAD_CHUNKED: &'static [u8] = b"HTTP/1.1 200 OK\r\n\
Content-Type: text/plain; version=0.0.4; charset=utf-8\r\n\
Transfer-Encoding: chunked\r\n\
Connection: close\r\n\r\n";
    const HEAD_CLOSE: &'static [u8] = b"HTTP/1.1 200 OK\r\n\
Content-Type: text/plain; version=0.0.4; charset=utf-8\r\n\
Connection: close\r\n\r\n";
    const END_CHUNK: &'static [u8] = b"0\r\n\r\n";
    // Max chunk payload is 16,376 (0x3ff8) = 4 hex digits + "\r\n" = 6 bytes.
    const CHUNK_PREFIX: usize = 6;
    const CHUNK_SUFFIX: usize = 2;
    const CHUNK_PAYLOAD_MAX: usize =
        ScrapeServer::OUTPUT_CAPACITY - Self::CHUNK_PREFIX - Self::CHUNK_SUFFIX;

    fn new(version: HttpVersion) -> Self {
        Self::with_encoder(version, PrometheusEncoder::default())
    }

    fn with_encoder(version: HttpVersion, encoder: PrometheusEncoder) -> Self {
        Self {
            version,
            phase: StreamPhase::Head(0),
            encoder,
            buf: Box::new([0u8; ScrapeServer::OUTPUT_CAPACITY]),
            read_pos: 0,
            write_pos: 0,
        }
    }

    fn head(&self) -> &'static [u8] {
        match self.version {
            HttpVersion::Http11 => Self::HEAD_CHUNKED,
            HttpVersion::Http10 => Self::HEAD_CLOSE,
        }
    }

    fn refill(&mut self, pages: &MetricsPages<'_>) -> bool {
        let payload_len = match self.version {
            HttpVersion::Http11 => {
                let mut writer = SliceWriter::new(
                    &mut self.buf[Self::CHUNK_PREFIX..Self::CHUNK_PREFIX + Self::CHUNK_PAYLOAD_MAX],
                );
                let _ = self.encoder.fill(pages, &mut writer);
                writer.pos()
            }
            HttpVersion::Http10 => {
                let mut writer = SliceWriter::new(&mut self.buf[..]);
                let _ = self.encoder.fill(pages, &mut writer);
                writer.pos()
            }
        };
        if payload_len == 0 {
            return false;
        }
        match self.version {
            HttpVersion::Http11 => {
                let mut hdr = [0u8; Self::CHUNK_PREFIX];
                let mut hw = SliceWriter::new(&mut hdr);
                let _ = write!(hw, "{payload_len:x}\r\n");
                let hdr_len = hw.pos();
                self.buf[Self::CHUNK_PREFIX - hdr_len..Self::CHUNK_PREFIX]
                    .copy_from_slice(&hdr[..hdr_len]);
                let end = Self::CHUNK_PREFIX + payload_len;
                self.buf[end..end + Self::CHUNK_SUFFIX].copy_from_slice(b"\r\n");
                self.read_pos = Self::CHUNK_PREFIX - hdr_len;
                self.write_pos = end + Self::CHUNK_SUFFIX;
            }
            HttpVersion::Http10 => {
                self.read_pos = 0;
                self.write_pos = payload_len;
            }
        }
        true
    }
}

impl ScrapeServer {
    pub const OUTPUT_CAPACITY: usize = 16 << 10;

    #[must_use]
    pub fn new() -> Self {
        Self {
            state: ServerState::Reading(Scrape::default()),
        }
    }

    /// True while still reading the HTTP request head.
    #[must_use]
    pub fn wants_input(&self) -> bool {
        matches!(self.state, ServerState::Reading(_))
    }

    /// True once every byte of the response has been consumed.
    #[must_use]
    pub fn is_finished(&self) -> bool {
        matches!(self.state, ServerState::Done)
    }

    /// Feeds newly read request bytes. Ignored once the request head has been
    /// decided.
    pub fn push(&mut self, bytes: &[u8]) {
        let ServerState::Reading(scrape) = &mut self.state else {
            return;
        };
        let Some(asked) = scrape.push(bytes) else {
            return;
        };
        self.state = match asked {
            Asked::Metrics(version) => ServerState::Streaming(StreamResponse::new(version)),
            Asked::NotFound => ServerState::Fixed {
                bytes: Asked::NOT_FOUND,
                pos: 0,
            },
            Asked::MethodNotAllowed => ServerState::Fixed {
                bytes: Asked::METHOD_NOT_ALLOWED,
                pos: 0,
            },
            Asked::Malformed => ServerState::Fixed {
                bytes: Asked::MALFORMED,
                pos: 0,
            },
            Asked::TooLarge => ServerState::Fixed {
                bytes: Asked::TOO_LARGE,
                pos: 0,
            },
        };
    }

    /// Returns the next contiguous slice of response bytes to write, refilling
    /// the fixed output buffer from `pages` only when the previous slice has
    /// been completely consumed. Returns an empty slice when waiting for input
    /// or finished.
    #[must_use]
    pub fn poll_output(&mut self, pages: &MetricsPages<'_>) -> &[u8] {
        if let ServerState::Streaming(resp) = &mut self.state
            && matches!(resp.phase, StreamPhase::Body)
            && resp.read_pos == resp.write_pos
            && !resp.refill(pages)
        {
            match resp.version {
                HttpVersion::Http11 => resp.phase = StreamPhase::EndChunk(0),
                HttpVersion::Http10 => {
                    self.state = ServerState::Done;
                    return &[];
                }
            }
        }
        match &self.state {
            ServerState::Reading(_) | ServerState::Done => &[],
            ServerState::Fixed { bytes, pos } => &bytes[*pos..],
            ServerState::Streaming(resp) => match resp.phase {
                StreamPhase::Head(pos) => &resp.head()[pos..],
                StreamPhase::Body => &resp.buf[resp.read_pos..resp.write_pos],
                StreamPhase::EndChunk(pos) => &StreamResponse::END_CHUNK[pos..],
            },
        }
    }

    /// Advances past `n` bytes written to the peer (`n == 0` is a no-op).
    ///
    /// # Panics
    ///
    /// Panics if `n` exceeds the slice currently available from
    /// [`Self::poll_output`].
    pub fn consume_output(&mut self, n: usize) {
        if n == 0 {
            return;
        }
        match &mut self.state {
            ServerState::Reading(_) | ServerState::Done => {
                panic!("consume_output({n}) with no available output");
            }
            ServerState::Fixed { bytes, pos } => {
                assert!(n <= bytes.len() - *pos, "consume_output({n}) past end");
                *pos += n;
                if *pos == bytes.len() {
                    self.state = ServerState::Done;
                }
            }
            ServerState::Streaming(resp) => {
                let head_len = resp.head().len();
                match &mut resp.phase {
                    StreamPhase::Head(pos) => {
                        assert!(n <= head_len - *pos, "consume_output({n}) past head");
                        *pos += n;
                        if *pos == head_len {
                            resp.phase = StreamPhase::Body;
                        }
                    }
                    StreamPhase::Body => {
                        assert!(
                            n <= resp.write_pos - resp.read_pos,
                            "consume_output({n}) past chunk"
                        );
                        resp.read_pos += n;
                        if resp.read_pos == resp.write_pos {
                            resp.read_pos = 0;
                            resp.write_pos = 0;
                            if resp.encoder.is_done() {
                                match resp.version {
                                    HttpVersion::Http11 => resp.phase = StreamPhase::EndChunk(0),
                                    HttpVersion::Http10 => self.state = ServerState::Done,
                                }
                            }
                        }
                    }
                    StreamPhase::EndChunk(pos) => {
                        assert!(
                            n <= StreamResponse::END_CHUNK.len() - *pos,
                            "consume_output({n}) past end chunk"
                        );
                        *pos += n;
                        if *pos == StreamResponse::END_CHUNK.len() {
                            self.state = ServerState::Done;
                        }
                    }
                }
            }
        }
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

enum BodyMode {
    CloseDelimited,
    ContentLength { remaining: usize },
    Chunked(ChunkState),
    Complete,
}

enum DecodeState {
    Head,
    Body { status: u16, mode: BodyMode },
}

/// Bounded sans-io RFC 9112 HTTP response decoder supporting
/// `Transfer-Encoding: chunked`, `Content-Length`, and close-delimited bodies.
pub struct ResponseDecoder {
    max_bytes: usize,
    wire_bytes: usize,
    wire_consumed: usize,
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
            scratch: Vec::new(),
            body: Vec::new(),
            state: DecodeState::Head,
        }
    }

    /// Returns the parsed HTTP status code once the response head is complete.
    #[must_use]
    pub fn status(&self) -> Option<u16> {
        match self.state {
            DecodeState::Head => None,
            DecodeState::Body { status, .. } => Some(status),
        }
    }

    /// True once a length-delimited (`Content-Length` or `chunked`) response
    /// has received its complete body and terminating framing. Always false
    /// for close-delimited responses (which end on [`Self::finish`]).
    #[must_use]
    pub fn is_complete(&self) -> bool {
        matches!(
            self.state,
            DecodeState::Body {
                mode: BodyMode::Complete,
                ..
            }
        )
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
        let mode = self.parse_framing(response.version, response.headers, head_len)?;
        self.wire_consumed = head_len;
        self.state = DecodeState::Body { status: code, mode };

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
    ) -> Result<BodyMode, ResponseError> {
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
            Ok(BodyMode::Chunked(ChunkState::SizeLine))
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
                Ok(BodyMode::Complete)
            } else {
                Ok(BodyMode::ContentLength {
                    remaining: len_usize,
                })
            }
        } else {
            Ok(BodyMode::CloseDelimited)
        }
    }

    fn push_body(&mut self, mut input: &[u8]) -> Result<(), ResponseError> {
        while !input.is_empty() {
            let DecodeState::Body { mode, .. } = &mut self.state else {
                unreachable!();
            };
            match mode {
                BodyMode::CloseDelimited => {
                    self.body.extend_from_slice(input);
                    self.wire_consumed += input.len();
                    break;
                }
                BodyMode::ContentLength { remaining } => {
                    let take = input.len().min(*remaining);
                    self.body.extend_from_slice(&input[..take]);
                    self.wire_consumed += take;
                    *remaining -= take;
                    input = &input[take..];
                    if *remaining == 0 {
                        *mode = BodyMode::Complete;
                    }
                }
                BodyMode::Complete => return Err(ResponseError::TrailingBytes),
                BodyMode::Chunked(ChunkState::SizeLine) => {
                    input = self.push_chunk_size_line(input)?;
                }
                BodyMode::Chunked(ChunkState::Data { remaining }) => {
                    let take = input.len().min(*remaining);
                    self.body.extend_from_slice(&input[..take]);
                    self.wire_consumed += take;
                    *remaining -= take;
                    input = &input[take..];
                    if *remaining == 0 {
                        *mode = BodyMode::Chunked(ChunkState::DataCrlf { saw_cr: false });
                    }
                }
                BodyMode::Chunked(ChunkState::DataCrlf { saw_cr }) => {
                    let byte = input[0];
                    input = &input[1..];
                    self.wire_consumed += 1;
                    if *saw_cr {
                        if byte != b'\n' {
                            return Err(ResponseError::MalformedChunk);
                        }
                        *mode = BodyMode::Chunked(ChunkState::SizeLine);
                    } else {
                        if byte != b'\r' {
                            return Err(ResponseError::MalformedChunk);
                        }
                        *saw_cr = true;
                    }
                }
                BodyMode::Chunked(ChunkState::Trailers { .. }) => {
                    input = self.push_trailer_line(input)?;
                }
            }
        }
        Ok(())
    }

    fn read_line<'a>(&mut self, input: &'a [u8]) -> Result<Option<&'a [u8]>, ResponseError> {
        let room = Self::MAX_LINE - self.scratch.len();
        let limit = input.len().min(room);
        let Some(nl) = input[..limit].iter().position(|&b| b == b'\n') else {
            self.scratch.extend_from_slice(&input[..limit]);
            self.wire_consumed += limit;
            if self.scratch.len() >= Self::MAX_LINE {
                return Err(ResponseError::LineTooLong);
            }
            return Ok(None);
        };
        let take = nl + 1;
        self.scratch.extend_from_slice(&input[..take]);
        self.wire_consumed += take;
        Ok(Some(&input[take..]))
    }

    fn push_chunk_size_line<'a>(&mut self, input: &'a [u8]) -> Result<&'a [u8], ResponseError> {
        let Some(rest) = self.read_line(input)? else {
            return Ok(&[]);
        };
        let size = Self::parse_chunk_size_line(&self.scratch)?;
        self.scratch.clear();
        let next_mode = if size == 0 {
            if self
                .wire_consumed
                .checked_add(2)
                .is_none_or(|total| total > self.max_bytes)
            {
                return Err(ResponseError::TooLarge {
                    max_bytes: self.max_bytes,
                });
            }
            BodyMode::Chunked(ChunkState::Trailers { count: 0 })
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
            BodyMode::Chunked(ChunkState::Data {
                remaining: size_usize,
            })
        };
        let DecodeState::Body { mode, .. } = &mut self.state else {
            unreachable!();
        };
        *mode = next_mode;
        Ok(rest)
    }

    fn push_trailer_line<'a>(&mut self, input: &'a [u8]) -> Result<&'a [u8], ResponseError> {
        let Some(rest) = self.read_line(input)? else {
            return Ok(&[]);
        };
        if self.scratch == b"\r\n" {
            self.scratch.clear();
            let DecodeState::Body { mode, .. } = &mut self.state else {
                unreachable!();
            };
            *mode = BodyMode::Complete;
        } else {
            let DecodeState::Body {
                mode: BodyMode::Chunked(ChunkState::Trailers { count }),
                ..
            } = &mut self.state
            else {
                unreachable!();
            };
            if *count >= Self::MAX_TRAILERS {
                return Err(ResponseError::TooManyTrailers);
            }
            Self::validate_trailer_line(&self.scratch)?;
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
        Ok(rest)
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
            DecodeState::Body {
                status,
                mode: BodyMode::CloseDelimited | BodyMode::Complete,
            } => Ok(DecodedResponse {
                status,
                body: self.body,
            }),
            DecodeState::Body {
                mode: BodyMode::ContentLength { .. } | BodyMode::Chunked(_),
                ..
            } => Err(ResponseError::TruncatedBody),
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

    fn parse_chunk_size_line(line: &[u8]) -> Result<u64, ResponseError> {
        let Some(content) = line.strip_suffix(b"\r\n") else {
            return Err(ResponseError::InvalidChunkSize);
        };
        if content.contains(&b'\r') {
            return Err(ResponseError::InvalidChunkSize);
        }
        let pos = content
            .iter()
            .position(|b| !b.is_ascii_hexdigit())
            .unwrap_or(content.len());
        let (hex, rest) = content.split_at(pos);
        let size = std::str::from_utf8(hex)
            .ok()
            .and_then(|s| u64::from_str_radix(s, 16).ok())
            .ok_or(ResponseError::InvalidChunkSize)?;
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

#[cfg(test)]
mod tests {
    use super::{
        Asked, DecodedResponse, HttpVersion, ResponseDecoder, ResponseError, Scrape, ScrapeServer,
        ServerState, StreamResponse,
    };
    use crate::render::{MetricsPages, PrometheusEncoder};
    use crate::{BuildInfo, MemoryMetrics, MetricsRead};

    const GOOD: &[u8] = b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nUser-Agent: vmagent\r\nAccept: text/plain;version=0.0.4\r\n\r\n";

    fn asked(request: &[u8]) -> Option<Asked> {
        Scrape::default().push(request)
    }

    fn drain_server(server: &mut ScrapeServer, pages: &MetricsPages<'_>, step: usize) -> Vec<u8> {
        let mut out = Vec::new();
        loop {
            let chunk = server.poll_output(pages);
            if chunk.is_empty() {
                break;
            }
            assert!(chunk.len() <= ScrapeServer::OUTPUT_CAPACITY);
            let take = chunk.len().min(step);
            out.extend_from_slice(&chunk[..take]);
            server.consume_output(take);
        }
        out
    }

    #[test]
    fn a_good_request_asks_for_the_metrics_with_its_http_version() {
        assert_eq!(asked(GOOD), Some(Asked::Metrics(HttpVersion::Http11)));
        assert_eq!(
            asked(b"GET /metrics HTTP/1.0\r\n\r\n"),
            Some(Asked::Metrics(HttpVersion::Http10))
        );
        assert_eq!(Asked::Metrics(HttpVersion::Http11).fixed_response(), None);
        assert_eq!(Asked::Metrics(HttpVersion::Http10).fixed_response(), None);
    }

    #[test]
    fn static_head_and_error_lengths_match_spec() {
        assert_eq!(StreamResponse::HEAD_CHUNKED.len(), 122);
        assert_eq!(StreamResponse::HEAD_CLOSE.len(), 94);
        assert_eq!(Asked::NotFound.fixed_response().unwrap().len(), 64);
        assert_eq!(Asked::MethodNotAllowed.fixed_response().unwrap().len(), 85);
        assert_eq!(Asked::Malformed.fixed_response().unwrap().len(), 66);
        assert_eq!(Asked::TooLarge.fixed_response().unwrap().len(), 86);
    }

    #[test]
    fn scrape_server_streams_chunked_http11_and_close_delimited_http10() {
        let starter = MemoryMetrics::new();
        let build = BuildInfo {
            sha256: [0x11; 32],
            version: "v1",
            label: &"\"".repeat(4096),
        };
        let pages_list: [(&str, &dyn MetricsRead); 1] = [("starter", &starter)];
        let pages = MetricsPages {
            build: &build,
            table: &crate::table::TABLE,
            pages: &pages_list,
            topics: None,
        };
        let mut expected_body = Vec::new();
        build.render(&mut expected_body);
        crate::table::TABLE.render(&pages_list, &mut expected_body);
        assert!(expected_body.len() > ScrapeServer::OUTPUT_CAPACITY);

        for (request, step, expect_chunked) in [
            (GOOD, usize::MAX, true),
            (GOOD, 1, true),
            (b"GET /metrics HTTP/1.0\r\n\r\n", usize::MAX, false),
            (b"GET /metrics HTTP/1.0\r\n\r\n", 1, false),
        ] {
            let mut server = ScrapeServer::new();
            assert!(server.wants_input());
            assert!(!server.is_finished());
            assert_eq!(server.poll_output(&pages), []);
            server.push(request);
            assert!(!server.wants_input());
            server.consume_output(0);
            let wire = drain_server(&mut server, &pages, step);
            assert!(server.is_finished());
            if expect_chunked {
                assert!(wire.starts_with(StreamResponse::HEAD_CHUNKED));
                assert!(wire.ends_with(b"0\r\n\r\n"));
                assert!(
                    !wire[..StreamResponse::HEAD_CHUNKED.len()]
                        .windows(14)
                        .any(|w| w == b"Content-Length")
                );
            } else {
                assert!(wire.starts_with(StreamResponse::HEAD_CLOSE));
                assert!(
                    !wire[..StreamResponse::HEAD_CLOSE.len()]
                        .windows(17)
                        .any(|w| w == b"Transfer-Encoding")
                );
                assert!(
                    !wire[..StreamResponse::HEAD_CLOSE.len()]
                        .windows(14)
                        .any(|w| w == b"Content-Length")
                );
            }
            let decoded = ResponseDecoder::decode_all(&wire, 4 << 20).unwrap();
            assert_eq!(decoded.status, 200);
            assert_eq!(decoded.body, expected_body);
        }
    }

    #[test]
    fn scrape_server_serves_fixed_error_responses() {
        let build = BuildInfo {
            sha256: [0; 32],
            version: "v1",
            label: "",
        };
        let pages = MetricsPages {
            build: &build,
            table: &crate::table::TABLE,
            pages: &[],
            topics: None,
        };
        let mut oversized = b"GET /metrics HTTP/1.1\r\nX: ".to_vec();
        oversized.resize(Scrape::MAX_HEAD, b'a');
        oversized.extend_from_slice(b"\r\n\r\n");

        let cases: &[(&[u8], Asked, u16)] = &[
            (b"GET /metrics HTTP/2.0\r\n\r\n", Asked::Malformed, 400),
            (b"GET /other HTTP/1.1\r\n\r\n", Asked::NotFound, 404),
            (
                b"POST /metrics HTTP/1.1\r\n\r\n",
                Asked::MethodNotAllowed,
                405,
            ),
            (&oversized, Asked::TooLarge, 431),
        ];

        for &(request, expected, status) in cases {
            for step in [1usize, usize::MAX] {
                let mut server = ScrapeServer::new();
                server.push(request);
                assert!(!server.wants_input());
                let wire = drain_server(&mut server, &pages, step);
                assert!(server.is_finished());
                assert_eq!(Some(wire.as_slice()), expected.fixed_response());
                let decoded = ResponseDecoder::decode_all(&wire, 1024).unwrap();
                assert_eq!(decoded.status, status);
                assert_eq!(decoded.body, b"");
            }
        }
    }

    #[test]
    fn empty_body_streams_only_terminator_for_http11_and_nothing_for_http10() {
        let build = BuildInfo {
            sha256: [0; 32],
            version: "",
            label: "",
        };
        let pages = MetricsPages {
            build: &build,
            table: &crate::table::TABLE,
            pages: &[],
            topics: None,
        };

        let mut h11 = ScrapeServer {
            state: ServerState::Streaming(StreamResponse::with_encoder(
                HttpVersion::Http11,
                PrometheusEncoder::Done,
            )),
        };
        let wire11 = drain_server(&mut h11, &pages, usize::MAX);
        assert!(h11.is_finished());
        let mut expected11 = StreamResponse::HEAD_CHUNKED.to_vec();
        expected11.extend_from_slice(b"0\r\n\r\n");
        assert_eq!(wire11, expected11);
        assert_eq!(
            ResponseDecoder::decode_all(&wire11, 1024).unwrap(),
            DecodedResponse {
                status: 200,
                body: Vec::new(),
            }
        );

        let mut h10 = ScrapeServer {
            state: ServerState::Streaming(StreamResponse::with_encoder(
                HttpVersion::Http10,
                PrometheusEncoder::Done,
            )),
        };
        let wire10 = drain_server(&mut h10, &pages, usize::MAX);
        assert!(h10.is_finished());
        assert_eq!(wire10, StreamResponse::HEAD_CLOSE);
        assert_eq!(
            ResponseDecoder::decode_all(&wire10, 1024).unwrap(),
            DecodedResponse {
                status: 200,
                body: Vec::new(),
            }
        );
    }

    #[test]
    fn a_request_split_across_reads_is_answered_once_its_head_is_whole() {
        for split in 1..GOOD.len() {
            let mut scrape = Scrape::default();
            assert_eq!(scrape.push(&GOOD[..split]), None, "split at {split}");
            assert_eq!(
                scrape.push(&GOOD[split..]),
                Some(Asked::Metrics(HttpVersion::Http11))
            );
        }
        let mut scrape = Scrape::default();
        let (last, bytes) = GOOD.split_last().unwrap();
        for byte in bytes {
            assert_eq!(scrape.push(&[*byte]), None);
        }
        assert_eq!(
            scrape.push(&[*last]),
            Some(Asked::Metrics(HttpVersion::Http11))
        );
    }

    #[test]
    fn bytes_after_the_head_are_ignored() {
        let mut scrape = Scrape::default();
        let mut request = GOOD.to_vec();
        request.extend_from_slice(b"POST / HTTP/1.1\r\n\r\n");
        assert_eq!(
            scrape.push(&request),
            Some(Asked::Metrics(HttpVersion::Http11))
        );
        assert_eq!(
            scrape.push(b"garbage"),
            Some(Asked::Metrics(HttpVersion::Http11))
        );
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
            Asked::MethodNotAllowed.fixed_response(),
            Some(&b"HTTP/1.1 405 Method Not Allowed\r\nAllow: GET\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"[..])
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
            Asked::NotFound.fixed_response(),
            Some(&b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"[..])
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
            Asked::Malformed.fixed_response(),
            Some(
                &b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"[..]
            )
        );
    }

    #[test]
    fn a_head_not_whole_within_the_bound_is_too_large() {
        let line = b"GET /metrics HTTP/1.1\r\nX: ";
        let mut fits = line.to_vec();
        fits.resize(Scrape::MAX_HEAD - 4, b'a');
        fits.extend_from_slice(b"\r\n\r\n");
        assert_eq!(fits.len(), Scrape::MAX_HEAD);
        assert_eq!(asked(&fits), Some(Asked::Metrics(HttpVersion::Http11)));

        let mut scrape = Scrape::default();
        let mut long = line.to_vec();
        long.resize(Scrape::MAX_HEAD - 1, b'a');
        assert_eq!(scrape.push(&long), None);
        assert_eq!(scrape.push(b"a\r\n\r\n"), Some(Asked::TooLarge));
        assert_eq!(scrape.head.len(), Scrape::MAX_HEAD);
        assert_eq!(
            Asked::TooLarge.fixed_response(),
            Some(&b"HTTP/1.1 431 Request Header Fields Too Large\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"[..])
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
        assert_eq!(
            fields(Scrape::MAX_HEADERS),
            Some(Asked::Metrics(HttpVersion::Http11))
        );
        assert_eq!(fields(Scrape::MAX_HEADERS + 1), Some(Asked::TooLarge));
    }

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
        let assert_rejected = |raw: &[u8], expected: ResponseError| {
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
        };
        let head_cases: &[(&[u8], ResponseError)] = &[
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
                b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nabc",
                ResponseError::TruncatedBody,
            ),
            (
                b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\nextra",
                ResponseError::TrailingBytes,
            ),
        ];
        for &(raw, expected) in head_cases {
            assert_rejected(raw, expected);
        }

        let chunked_head = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n";
        let chunked_cases: &[(&[u8], ResponseError)] = &[
            (b"\r\n", ResponseError::InvalidChunkSize),
            (b"+1\r\na\r\n0\r\n\r\n", ResponseError::InvalidChunkSize),
            (b" 1\r\na\r\n0\r\n\r\n", ResponseError::InvalidChunkSize),
            (b"1 \r\na\r\n0\r\n\r\n", ResponseError::InvalidChunkSize),
            (b";ext\r\n", ResponseError::InvalidChunkSize),
            (
                b"1;ext\x00\r\na\r\n0\r\n\r\n",
                ResponseError::InvalidChunkSize,
            ),
            (b"1\na\r\n0\r\n\r\n", ResponseError::InvalidChunkSize),
            (
                b"1\r;ext\r\na\r\n0\r\n\r\n",
                ResponseError::InvalidChunkSize,
            ),
            (b"1\r\nab0\r\n\r\n", ResponseError::MalformedChunk),
            (b"1\r\na\rx0\r\n\r\n", ResponseError::MalformedChunk),
            (b"1\r\na\r\n", ResponseError::TruncatedBody),
            (b"0\r\n\r\nextra", ResponseError::TrailingBytes),
            (b"0\r\n bad: 1\r\n\r\n", ResponseError::MalformedTrailer),
            (b"0\r\nNoColon\r\n\r\n", ResponseError::MalformedTrailer),
            (b"0\r\nX-Foo: 1\n\r\n", ResponseError::MalformedTrailer),
            (b"0\r\nX-Foo: 1\r2\r\n\r\n", ResponseError::MalformedTrailer),
            (b"0\r\n: 1\r\n\r\n", ResponseError::MalformedTrailer),
            (
                b"0\r\nX-Foo: a\x00b\r\n\r\n",
                ResponseError::MalformedTrailer,
            ),
            (
                b"0\r\nX-Foo: a\x7fb\r\n\r\n",
                ResponseError::MalformedTrailer,
            ),
        ];
        for &(body, expected) in chunked_cases {
            let mut raw = chunked_head.to_vec();
            raw.extend_from_slice(body);
            assert_rejected(&raw, expected);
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
        assert_eq!(
            decode_byte_by_byte(&long_line, 64 << 10),
            Err(ResponseError::LineTooLong)
        );

        let mut long_trailer =
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\nX-Long: ".to_vec();
        long_trailer.resize(long_trailer.len() + ResponseDecoder::MAX_LINE, b'b');
        long_trailer.extend_from_slice(b"\r\n\r\n");
        assert_eq!(
            ResponseDecoder::decode_all(&long_trailer, 64 << 10),
            Err(ResponseError::LineTooLong)
        );
        assert_eq!(
            decode_byte_by_byte(&long_trailer, 64 << 10),
            Err(ResponseError::LineTooLong)
        );
    }

    #[test]
    fn decoder_rejects_oversized_head_and_too_many_headers() {
        let mut long_head = b"HTTP/1.1 200 OK\r\nX: ".to_vec();
        long_head.resize(ResponseDecoder::MAX_HEAD, b'a');
        long_head.extend_from_slice(b"\r\n\r\n");
        assert_eq!(
            ResponseDecoder::decode_all(&long_head, 64 << 10),
            Err(ResponseError::HeadTooLarge)
        );
        assert_eq!(
            decode_byte_by_byte(&long_head, 64 << 10),
            Err(ResponseError::HeadTooLarge)
        );

        let mut many_headers = b"HTTP/1.1 200 OK\r\n".to_vec();
        for i in 0..=ResponseDecoder::MAX_HEADERS {
            many_headers.extend_from_slice(format!("X-{i}: 1\r\n").as_bytes());
        }
        many_headers.extend_from_slice(b"\r\n");
        assert_eq!(
            ResponseDecoder::decode_all(&many_headers, 64 << 10),
            Err(ResponseError::HeadTooLarge)
        );
        assert_eq!(
            decode_byte_by_byte(&many_headers, 64 << 10),
            Err(ResponseError::HeadTooLarge)
        );
    }

    #[test]
    fn decoder_rejects_finite_declared_sizes_past_max_bytes_immediately() {
        let assert_too_large_byte_by_byte = |bytes: &[u8], max_bytes: usize| {
            let mut decoder = ResponseDecoder::new(max_bytes);
            let (&last, prefix) = bytes.split_last().unwrap();
            assert_eq!(last, b'\n');
            for &byte in prefix {
                decoder.push(&[byte]).unwrap();
            }
            assert_eq!(
                decoder.push(&[last]),
                Err(ResponseError::TooLarge { max_bytes })
            );
        };

        let cl_head = b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\n";
        let max_cl = cl_head.len() + 9;
        let mut cl_decoder = ResponseDecoder::new(max_cl);
        assert_eq!(
            cl_decoder.push(cl_head),
            Err(ResponseError::TooLarge { max_bytes: max_cl })
        );
        let mut cl_fits = cl_head.to_vec();
        cl_fits.extend_from_slice(b"0123456789");
        assert_eq!(
            ResponseDecoder::decode_all(&cl_fits, cl_fits.len())
                .unwrap()
                .body,
            b"0123456789"
        );

        let chunk_head = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\na\r\n";
        let max_chunk = chunk_head.len() + 10 + 7 - 1;
        let mut chunk_decoder = ResponseDecoder::new(max_chunk);
        assert_eq!(
            chunk_decoder.push(chunk_head),
            Err(ResponseError::TooLarge {
                max_bytes: max_chunk
            })
        );
        assert_too_large_byte_by_byte(chunk_head, max_chunk);
        let mut chunk_fits = chunk_head.to_vec();
        chunk_fits.extend_from_slice(b"0123456789\r\n0\r\n\r\n");
        assert_eq!(
            ResponseDecoder::decode_all(&chunk_fits, chunk_fits.len())
                .unwrap()
                .body,
            b"0123456789"
        );

        let zero_head = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n";
        let max_zero = zero_head.len() + 1;
        let mut zero_decoder = ResponseDecoder::new(max_zero);
        assert_eq!(
            zero_decoder.push(zero_head),
            Err(ResponseError::TooLarge {
                max_bytes: max_zero
            })
        );
        assert_too_large_byte_by_byte(zero_head, max_zero);
        let mut zero_fits = zero_head.to_vec();
        zero_fits.extend_from_slice(b"\r\n");
        assert_eq!(
            ResponseDecoder::decode_all(&zero_fits, zero_fits.len())
                .unwrap()
                .body,
            b""
        );

        let trailer_head = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\nX-A: 1\r\n";
        let max_trailer = trailer_head.len() + 1;
        let mut trailer_decoder = ResponseDecoder::new(max_trailer);
        assert_eq!(
            trailer_decoder.push(trailer_head),
            Err(ResponseError::TooLarge {
                max_bytes: max_trailer
            })
        );
        assert_too_large_byte_by_byte(trailer_head, max_trailer);
        let mut trailer_fits = trailer_head.to_vec();
        trailer_fits.extend_from_slice(b"\r\n");
        assert_eq!(
            ResponseDecoder::decode_all(&trailer_fits, trailer_fits.len())
                .unwrap()
                .body,
            b""
        );
    }

    #[test]
    fn scrape_server_default_ignores_pushes_after_decision() {
        let build = BuildInfo {
            sha256: [0; 32],
            version: "v1",
            label: "",
        };
        let pages = MetricsPages {
            build: &build,
            table: &crate::table::TABLE,
            pages: &[],
            topics: None,
        };
        let mut server = ScrapeServer::default();
        assert!(server.wants_input());
        assert!(!server.is_finished());
        server.push(b"GET /other ");
        assert!(server.wants_input());
        server.push(b"HTTP/1.1\r\n\r\n");
        assert!(!server.wants_input());
        server.push(b"extra");
        let wire = drain_server(&mut server, &pages, usize::MAX);
        assert_eq!(Some(wire.as_slice()), Asked::NotFound.fixed_response());
        assert!(server.is_finished());
        server.push(b"more");
        assert_eq!(server.poll_output(&pages), []);
        assert!(server.is_finished());
    }

    #[test]
    fn decoder_rejects_split_push_head_exceeding_max_head() {
        let mut head = b"HTTP/1.1 200 OK\r\nX: ".to_vec();
        head.resize(4096 + 4500 - 4, b'a');
        head.extend_from_slice(b"\r\n\r\n");
        assert_eq!(head.len(), 4096 + 4500);

        let mut decoder = ResponseDecoder::new(64 << 10);
        assert_eq!(decoder.push(&head[..4096]), Ok(()));
        assert_eq!(decoder.status(), None);
        assert_eq!(
            decoder.push(&head[4096..]),
            Err(ResponseError::HeadTooLarge)
        );
    }

    #[test]
    fn response_error_display_formats_every_variant_distinctly() {
        let cases = [
            (
                ResponseError::TooLarge { max_bytes: 512 },
                "the answer is longer than 512 bytes".to_owned(),
            ),
            (
                ResponseError::HeadTooLarge,
                "the answer's head is too large".to_owned(),
            ),
            (
                ResponseError::TruncatedHead,
                "the answer's head is cut short".to_owned(),
            ),
            (
                ResponseError::MalformedHead(httparse::Error::Status),
                format!("the answer's head: {}", httparse::Error::Status),
            ),
            (
                ResponseError::ConflictingFraming,
                "the answer gives both Transfer-Encoding and Content-Length".to_owned(),
            ),
            (
                ResponseError::ConflictingContentLength,
                "the answer gives conflicting Content-Length headers".to_owned(),
            ),
            (
                ResponseError::InvalidContentLength,
                "the answer gives an invalid Content-Length".to_owned(),
            ),
            (
                ResponseError::UnsupportedTransferEncoding,
                "the answer gives an unsupported Transfer-Encoding".to_owned(),
            ),
            (
                ResponseError::LineTooLong,
                "a chunk header or trailer line is too long".to_owned(),
            ),
            (
                ResponseError::InvalidChunkSize,
                "the answer has an invalid chunk size".to_owned(),
            ),
            (
                ResponseError::MalformedChunk,
                "the answer has a malformed chunk".to_owned(),
            ),
            (
                ResponseError::TooManyTrailers,
                "the answer has too many trailers".to_owned(),
            ),
            (
                ResponseError::MalformedTrailer,
                "the answer has a malformed trailer".to_owned(),
            ),
            (
                ResponseError::TruncatedBody,
                "the answer's body is cut short".to_owned(),
            ),
            (
                ResponseError::TrailingBytes,
                "the answer has trailing bytes past its end".to_owned(),
            ),
        ];
        let mut seen = std::collections::HashSet::new();
        for (error, expected) in cases {
            let formatted = error.to_string();
            assert_ne!(formatted, "");
            assert_eq!(formatted, expected);
            assert!(seen.insert(formatted), "duplicate display for {error:?}");
        }
    }

    #[test]
    fn decoder_handles_empty_push_trailing_ows_and_invalid_content_length() {
        let mut decoder = ResponseDecoder::new(1024);
        assert_eq!(decoder.push(&[]), Ok(()));
        assert_eq!(decoder.status(), None);
        assert!(!decoder.is_complete());

        assert_eq!(
            ResponseDecoder::decode_all(
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked  \t \r\n\r\n0\r\n\r\n",
                1024,
            ),
            Ok(DecodedResponse {
                status: 200,
                body: Vec::new(),
            })
        );
        assert_eq!(
            ResponseDecoder::decode_all(
                b"HTTP/1.1 200 OK\r\nContent-Length: 4 \t , 4  \t\r\n\r\nabcd",
                1024,
            ),
            Ok(DecodedResponse {
                status: 200,
                body: b"abcd".to_vec(),
            })
        );
        assert_eq!(
            ResponseDecoder::decode_all(b"HTTP/1.1 200 OK\r\nContent-Length: \xff\r\n\r\n", 1024),
            Err(ResponseError::InvalidContentLength)
        );
        assert_eq!(
            ResponseDecoder::decode_all(
                b"HTTP/1.1 200 OK\r\nContent-Length: 99999999999999999999\r\n\r\n",
                1024,
            ),
            Err(ResponseError::InvalidContentLength)
        );
    }
}
