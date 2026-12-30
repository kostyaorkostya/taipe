use std::fmt::{self, Write as _};
use std::net::Ipv6Addr;
use std::str::FromStr;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use thiserror::Error;

use crate::assets::AssetBundle;
use crate::sha1::Sha1;

macro_rules! fixed_response {
    ($status:literal $(, $extra:literal)*) => {
        concat!(
            "HTTP/1.1 ",
            $status,
            "\r\n",
            $($extra, "\r\n",)*
            "Content-Length: 0\r\n",
            "Content-Security-Policy: default-src 'none'; script-src 'self' 'wasm-unsafe-eval'; style-src 'self'; connect-src 'self'; img-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'\r\n",
            "X-Content-Type-Options: nosniff\r\n",
            "Referrer-Policy: no-referrer\r\n",
            "Cross-Origin-Opener-Policy: same-origin\r\n",
            "Connection: close\r\n\r\n"
        )
        .as_bytes()
    };
}

/// URL scheme accepted for `Origin` and `X-Forwarded-Proto`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Scheme {
    Http,
    Https,
}

impl Scheme {
    pub const fn default_port(self) -> u16 {
        match self {
            Self::Http => 80,
            Self::Https => 443,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::Https => "https",
        }
    }

    /// Parses an HTTP OWS-trimmed `http` or `https` token ASCII case-insensitively.
    pub fn parse(raw: &[u8]) -> Option<Self> {
        let trimmed = trim_ows(raw);
        if trimmed.eq_ignore_ascii_case(b"http") {
            Some(Self::Http)
        } else if trimmed.eq_ignore_ascii_case(b"https") {
            Some(Self::Https)
        } else {
            None
        }
    }
}

impl fmt::Display for Scheme {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Failure parsing an HTTP `Host` value per RFC 9110 §7.2.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Error)]
pub enum HostError {
    #[error("empty host")]
    Empty,
    #[error("invalid character in host")]
    InvalidCharacter,
    #[error("invalid IPv6 literal in host")]
    InvalidIpv6,
    #[error("invalid hostname syntax")]
    InvalidHost,
    #[error("invalid port in host")]
    InvalidPort,
}

/// Normalized `uri-host [":" port]` parsed from a `Host` header or `Origin`.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ParsedHost {
    host: String,
    port: Option<u16>,
}

impl ParsedHost {
    /// Parses a `Host` header value after trimming outer HTTP OWS.
    pub fn parse(raw: &[u8]) -> Result<Self, HostError> {
        Self::parse_untrimmed(trim_ows(raw))
    }

    fn parse_untrimmed(raw: &[u8]) -> Result<Self, HostError> {
        if raw.is_empty() {
            return Err(HostError::Empty);
        }
        if raw[0] == b'[' {
            let close = raw
                .iter()
                .position(|&b| b == b']')
                .ok_or(HostError::InvalidIpv6)?;
            let inner = std::str::from_utf8(&raw[1..close]).map_err(|_| HostError::InvalidIpv6)?;
            let addr = Ipv6Addr::from_str(inner).map_err(|_| HostError::InvalidIpv6)?;
            let rest = &raw[close + 1..];
            let port = if rest.is_empty() {
                None
            } else if let Some(port_bytes) = rest.strip_prefix(b":") {
                Some(Self::parse_port(port_bytes)?)
            } else {
                return Err(HostError::InvalidIpv6);
            };
            return Ok(Self {
                host: format!("[{addr}]"),
                port,
            });
        }

        if raw.contains(&b']') {
            return Err(HostError::InvalidCharacter);
        }

        let (host_bytes, port) = match raw.iter().position(|&b| b == b':') {
            Some(colon) => {
                let port_bytes = &raw[colon + 1..];
                if port_bytes.contains(&b':') {
                    return Err(HostError::InvalidPort);
                }
                (&raw[..colon], Some(Self::parse_port(port_bytes)?))
            }
            None => (raw, None),
        };

        if host_bytes.is_empty() || host_bytes.len() > 253 || host_bytes[0] == b'.' {
            return Err(HostError::InvalidHost);
        }
        let mut prev_dot = false;
        for &byte in host_bytes {
            let valid = byte.is_ascii_alphanumeric() || byte == b'.' || byte == b'-';
            if !valid {
                return Err(HostError::InvalidCharacter);
            }
            if byte == b'.' && prev_dot {
                return Err(HostError::InvalidHost);
            }
            prev_dot = byte == b'.';
        }

        let host = host_bytes
            .iter()
            .map(|&b| char::from(b.to_ascii_lowercase()))
            .collect();
        Ok(Self { host, port })
    }

    pub fn host(&self) -> &str {
        &self.host
    }

    pub const fn port(&self) -> Option<u16> {
        self.port
    }

    fn parse_port(raw: &[u8]) -> Result<u16, HostError> {
        if raw.is_empty() || raw[0] == b'0' || !raw.iter().all(u8::is_ascii_digit) {
            return Err(HostError::InvalidPort);
        }
        let text = std::str::from_utf8(raw).map_err(|_| HostError::InvalidPort)?;
        text.parse::<u16>().map_err(|_| HostError::InvalidPort)
    }
}

/// Failure parsing an HTTP `Origin` value or `web.allowed_origins` entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Error)]
pub enum OriginError {
    #[error("empty origin")]
    Empty,
    #[error("null origin is not allowed")]
    NullOrigin,
    #[error("origin is missing a scheme separator")]
    MissingScheme,
    #[error("origin scheme must be http or https")]
    UnsupportedScheme,
    #[error("invalid origin host: {0}")]
    InvalidHost(#[from] HostError),
}

/// Normalized `(scheme, host, effective_port)` origin tuple.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Origin {
    scheme: Scheme,
    host: String,
    port: u16,
}

impl Origin {
    /// Parses a strict `http` or `https` origin, normalizing host casing,
    /// IPv6 literals, and scheme default ports (`80` / `443`).
    pub fn parse(raw: &[u8]) -> Result<Self, OriginError> {
        let trimmed = trim_ows(raw);
        if trimmed.is_empty() {
            return Err(OriginError::Empty);
        }
        if trimmed.eq_ignore_ascii_case(b"null") {
            return Err(OriginError::NullOrigin);
        }
        let sep = trimmed
            .windows(3)
            .position(|w| w == b"://")
            .ok_or(OriginError::MissingScheme)?;
        let scheme_bytes = &trimmed[..sep];
        let scheme = if scheme_bytes.eq_ignore_ascii_case(b"http") {
            Scheme::Http
        } else if scheme_bytes.eq_ignore_ascii_case(b"https") {
            Scheme::Https
        } else {
            return Err(OriginError::UnsupportedScheme);
        };
        let authority = &trimmed[sep + 3..];
        let parsed = ParsedHost::parse_untrimmed(authority)?;
        let port = parsed.port.unwrap_or_else(|| scheme.default_port());
        Ok(Self {
            scheme,
            host: parsed.host,
            port,
        })
    }

    pub const fn scheme(&self) -> Scheme {
        self.scheme
    }

    pub fn host(&self) -> &str {
        &self.host
    }

    pub const fn port(&self) -> u16 {
        self.port
    }
}

impl FromStr for Origin {
    type Err = OriginError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s.as_bytes())
    }
}

impl fmt::Display for Origin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.port == self.scheme.default_port() {
            write!(f, "{}://{}", self.scheme, self.host)
        } else {
            write!(f, "{}://{}:{}", self.scheme, self.host, self.port)
        }
    }
}

/// Static asset content encoding selected from `Accept-Encoding`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ContentEncoding {
    Identity,
    Zstd,
}

impl ContentEncoding {
    /// Parses RFC 9110 §12.5.3 `Accept-Encoding` header values and returns
    /// `true` only when exact token `zstd` is accepted with a non-zero q-value
    /// and no `zstd;q=0` entry declines it. Wildcard `*` does not opt in.
    pub fn accepts_zstd<'a>(header_values: impl IntoIterator<Item = &'a [u8]>) -> bool {
        let mut saw_positive = false;
        let mut saw_zero = false;

        for value in header_values {
            for item in value.split(|&b| b == b',') {
                let item = trim_ows(item);
                if item.is_empty() {
                    continue;
                }
                let mut parts = item.split(|&b| b == b';');
                let coding = trim_ows(parts.next().unwrap_or_default());
                if !coding.eq_ignore_ascii_case(b"zstd") {
                    continue;
                }
                let Some(weight) = parts.next() else {
                    saw_positive = true;
                    continue;
                };
                if parts.next().is_some() {
                    continue;
                }
                let weight = trim_ows(weight);
                let Some(q_bytes) = Self::strip_q_prefix(weight) else {
                    continue;
                };
                match Self::parse_qvalue(q_bytes) {
                    Some(0) => saw_zero = true,
                    Some(_) => saw_positive = true,
                    None => {}
                }
            }
        }

        saw_positive && !saw_zero
    }

    fn strip_q_prefix(weight: &[u8]) -> Option<&[u8]> {
        if weight.len() >= 2 && weight[0].eq_ignore_ascii_case(&b'q') && weight[1] == b'=' {
            Some(&weight[2..])
        } else {
            None
        }
    }

    fn parse_qvalue(raw: &[u8]) -> Option<u16> {
        match raw {
            b"1" | b"1." | b"1.0" | b"1.00" | b"1.000" => Some(1000),
            b"0" | b"0." => Some(0),
            _ => {
                let frac = raw.strip_prefix(b"0.")?;
                if frac.is_empty() || frac.len() > 3 || !frac.iter().all(u8::is_ascii_digit) {
                    return None;
                }
                let mut val: u16 = 0;
                for &b in frac {
                    val = val * 10 + u16::from(b - b'0');
                }
                for _ in frac.len()..3 {
                    val *= 10;
                }
                Some(val)
            }
        }
    }
}

fn trim_ows(mut bytes: &[u8]) -> &[u8] {
    while let Some((&first, rest)) = bytes.split_first() {
        if first == b' ' || first == b'\t' {
            bytes = rest;
        } else {
            break;
        }
    }
    while let Some((&last, rest)) = bytes.split_last() {
        if last == b' ' || last == b'\t' {
            bytes = rest;
        } else {
            break;
        }
    }
    bytes
}

/// Configuration for [`HttpServer`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HttpConfig {
    pub allowed_origins: Vec<Origin>,
    pub max_head: usize,
    pub max_headers: usize,
}

impl Default for HttpConfig {
    fn default() -> Self {
        Self {
            allowed_origins: Vec::new(),
            max_head: HttpServer::DEFAULT_MAX_HEAD,
            max_headers: HttpServer::DEFAULT_MAX_HEADERS,
        }
    }
}

/// Result of feeding bytes into [`HttpServer::push_input`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HttpEvent {
    /// Request head is incomplete; caller should read more bytes.
    NeedMore,
    /// A non-upgrade HTTP response is ready via [`HttpServer::poll_output`].
    Response { status: u16, origin_rejected: bool },
    /// WebSocket upgrade succeeded; caller writes `response` and feeds
    /// `trailing` into the WebSocket frame parser.
    Upgrade {
        response: Vec<u8>,
        trailing: Vec<u8>,
    },
}

#[derive(Clone, Copy, Debug)]
struct BodyCursor {
    asset_index: usize,
    encoding: ContentEncoding,
    pos: usize,
}

impl BodyCursor {
    fn slice<'a>(&self, assets: &'a AssetBundle) -> &'a [u8] {
        let asset = &assets.as_slice()[self.asset_index];
        match self.encoding {
            ContentEncoding::Zstd => asset.zstd_bytes(),
            // `HttpServer::static_transition` initializes and validates identity bytes before entering `Owned`.
            ContentEncoding::Identity => asset.identity_bytes().expect("validated before 200 OK"),
        }
    }
}

enum HttpState {
    ReadingHead {
        buf: Vec<u8>,
    },
    Fixed {
        status: u16,
        origin_rejected: bool,
        bytes: &'static [u8],
        pos: usize,
    },
    Owned {
        status: u16,
        head: Vec<u8>,
        head_pos: usize,
        body: Option<BodyCursor>,
    },
    Upgraded,
    Done {
        status: u16,
        origin_rejected: bool,
    },
}

/// Sans-IO HTTP/1.1 connection state machine serving static assets and
/// RFC 6455 `/ws` upgrade handshakes.
pub struct HttpServer {
    state: HttpState,
}

impl Default for HttpServer {
    fn default() -> Self {
        Self::new()
    }
}

impl HttpServer {
    pub const DEFAULT_MAX_HEAD: usize = 8192;
    pub const DEFAULT_MAX_HEADERS: usize = 32;
    pub const SECURITY_HEADERS: &'static str = "\
Content-Security-Policy: default-src 'none'; script-src 'self' 'wasm-unsafe-eval'; style-src 'self'; connect-src 'self'; img-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'\r\n\
X-Content-Type-Options: nosniff\r\n\
Referrer-Policy: no-referrer\r\n\
Cross-Origin-Opener-Policy: same-origin\r\n";

    const RESP_400: &[u8] = fixed_response!("400 Bad Request");
    const RESP_403: &[u8] = fixed_response!("403 Forbidden");
    const RESP_404: &[u8] = fixed_response!("404 Not Found");
    const RESP_405_STATIC: &[u8] = fixed_response!("405 Method Not Allowed", "Allow: GET, HEAD");
    const RESP_405_WS: &[u8] = fixed_response!("405 Method Not Allowed", "Allow: GET");
    const RESP_426: &[u8] = fixed_response!("426 Upgrade Required", "Sec-WebSocket-Version: 13");
    const RESP_431: &[u8] = fixed_response!("431 Request Header Fields Too Large");
    const RESP_500: &[u8] = fixed_response!("500 Internal Server Error");
    const RESP_503: &[u8] = fixed_response!("503 Service Unavailable");

    pub fn new() -> Self {
        Self {
            state: HttpState::ReadingHead { buf: Vec::new() },
        }
    }

    pub fn wants_input(&self) -> bool {
        matches!(self.state, HttpState::ReadingHead { .. })
    }

    pub fn is_finished(&self) -> bool {
        matches!(self.state, HttpState::Done { .. } | HttpState::Upgraded)
    }

    pub fn status_code(&self) -> Option<u16> {
        match self.state {
            HttpState::ReadingHead { .. } => None,
            HttpState::Fixed { status, .. }
            | HttpState::Owned { status, .. }
            | HttpState::Done { status, .. } => Some(status),
            HttpState::Upgraded => Some(101),
        }
    }

    pub fn origin_rejected(&self) -> bool {
        match self.state {
            HttpState::Fixed {
                origin_rejected, ..
            }
            | HttpState::Done {
                origin_rejected, ..
            } => origin_rejected,
            _ => false,
        }
    }

    /// Feeds incoming request bytes and returns once a response or WebSocket
    /// upgrade is decided.
    pub fn push_input(
        &mut self,
        bytes: &[u8],
        config: &HttpConfig,
        assets: &AssetBundle,
        can_open_ws: bool,
    ) -> HttpEvent {
        match &mut self.state {
            HttpState::ReadingHead { buf } => {
                let max_head = config.max_head.max(1);
                let room = max_head.saturating_sub(buf.len());
                let take = room.min(bytes.len());
                buf.extend_from_slice(&bytes[..take]);
                let overflow = &bytes[take..];

                let transition = if config.max_headers <= Self::DEFAULT_MAX_HEADERS {
                    let mut storage = [httparse::EMPTY_HEADER; Self::DEFAULT_MAX_HEADERS];
                    let headers = &mut storage[..config.max_headers];
                    let mut req = httparse::Request::new(headers);
                    let parsed = req.parse(buf);
                    Self::decide_request(
                        parsed,
                        &req,
                        buf,
                        max_head,
                        overflow,
                        config,
                        assets,
                        can_open_ws,
                    )
                } else {
                    let mut storage = vec![httparse::EMPTY_HEADER; config.max_headers];
                    let mut req = httparse::Request::new(&mut storage);
                    let parsed = req.parse(buf);
                    Self::decide_request(
                        parsed,
                        &req,
                        buf,
                        max_head,
                        overflow,
                        config,
                        assets,
                        can_open_ws,
                    )
                };

                if let Some((next_state, event)) = transition {
                    self.state = next_state;
                    event
                } else {
                    HttpEvent::NeedMore
                }
            }
            HttpState::Fixed {
                status,
                origin_rejected,
                ..
            }
            | HttpState::Done {
                status,
                origin_rejected,
            } => HttpEvent::Response {
                status: *status,
                origin_rejected: *origin_rejected,
            },
            HttpState::Owned { status, .. } => HttpEvent::Response {
                status: *status,
                origin_rejected: false,
            },
            HttpState::Upgraded => HttpEvent::NeedMore,
        }
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "separates stack- vs heap-allocated httparse header slices without cloning"
    )]
    fn decide_request(
        parsed: httparse::Result<usize>,
        req: &httparse::Request<'_, '_>,
        buf: &[u8],
        max_head: usize,
        overflow: &[u8],
        config: &HttpConfig,
        assets: &AssetBundle,
        can_open_ws: bool,
    ) -> Option<(HttpState, HttpEvent)> {
        let head_len = match parsed {
            Ok(httparse::Status::Complete(len)) => len,
            Ok(httparse::Status::Partial) => {
                if buf.len() < max_head {
                    return None;
                }
                return Some(Self::fixed_transition(431, false, Self::RESP_431));
            }
            Err(httparse::Error::TooManyHeaders) => {
                return Some(Self::fixed_transition(431, false, Self::RESP_431));
            }
            Err(_) => {
                return Some(Self::fixed_transition(400, false, Self::RESP_400));
            }
        };

        let Some(version @ (0 | 1)) = req.version else {
            return Some(Self::fixed_transition(400, false, Self::RESP_400));
        };
        let (Some(method), Some(path)) = (req.method, req.path) else {
            return Some(Self::fixed_transition(400, false, Self::RESP_400));
        };

        let Ok(parsed_host) = Self::validate_framing_and_host(version, req.headers) else {
            return Some(Self::fixed_transition(400, false, Self::RESP_400));
        };

        if path == "/ws" {
            if method != "GET" {
                return Some(Self::fixed_transition(405, false, Self::RESP_405_WS));
            }
            return Some(Self::ws_upgrade_transition(
                version,
                req.headers,
                parsed_host,
                &buf[head_len..],
                overflow,
                config,
                can_open_ws,
            ));
        }

        let Some(asset_index) = assets.index_of(path) else {
            return Some(Self::fixed_transition(404, false, Self::RESP_404));
        };
        if method != "GET" && method != "HEAD" {
            return Some(Self::fixed_transition(405, false, Self::RESP_405_STATIC));
        }

        Some(Self::static_transition(
            method == "HEAD",
            asset_index,
            req.headers,
            assets,
        ))
    }

    fn fixed_transition(
        status: u16,
        origin_rejected: bool,
        bytes: &'static [u8],
    ) -> (HttpState, HttpEvent) {
        (
            HttpState::Fixed {
                status,
                origin_rejected,
                bytes,
                pos: 0,
            },
            HttpEvent::Response {
                status,
                origin_rejected,
            },
        )
    }

    fn static_transition(
        is_head: bool,
        asset_index: usize,
        headers: &[httparse::Header<'_>],
        assets: &AssetBundle,
    ) -> (HttpState, HttpEvent) {
        let asset = &assets.as_slice()[asset_index];
        let use_zstd = ContentEncoding::accepts_zstd(
            headers
                .iter()
                .filter(|h| h.name.eq_ignore_ascii_case("accept-encoding"))
                .map(|h| h.value),
        );
        let (encoding, etag) = if use_zstd {
            (ContentEncoding::Zstd, asset.etag_zstd())
        } else {
            (ContentEncoding::Identity, asset.etag_identity())
        };

        let not_modified = Self::if_none_match_matches(
            headers
                .iter()
                .filter(|h| h.name.eq_ignore_ascii_case("if-none-match"))
                .map(|h| h.value),
            etag,
        );
        if not_modified {
            let mut head = String::with_capacity(512);
            let _ = write!(
                head,
                "HTTP/1.1 304 Not Modified\r\n\
ETag: {etag}\r\n\
Cache-Control: {}\r\n\
Vary: Accept-Encoding\r\n\
{}\
Connection: close\r\n\r\n",
                asset.cache_control(),
                Self::SECURITY_HEADERS,
            );
            return (
                HttpState::Owned {
                    status: 304,
                    head: head.into_bytes(),
                    head_pos: 0,
                    body: None,
                },
                HttpEvent::Response {
                    status: 304,
                    origin_rejected: false,
                },
            );
        }

        let content_len = match encoding {
            ContentEncoding::Zstd => asset.zstd_bytes().len(),
            ContentEncoding::Identity => {
                let Ok(bytes) = asset.identity_bytes() else {
                    return Self::fixed_transition(500, false, Self::RESP_500);
                };
                bytes.len()
            }
        };

        let mut head = String::with_capacity(512);
        let _ = write!(
            head,
            "HTTP/1.1 200 OK\r\n\
Content-Type: {}\r\n\
Cache-Control: {}\r\n\
ETag: {etag}\r\n\
Vary: Accept-Encoding\r\n",
            asset.content_type(),
            asset.cache_control(),
        );
        if encoding == ContentEncoding::Zstd {
            head.push_str("Content-Encoding: zstd\r\n");
        }
        let _ = write!(
            head,
            "Content-Length: {content_len}\r\n\
{}\
Connection: close\r\n\r\n",
            Self::SECURITY_HEADERS,
        );

        let body = if is_head || content_len == 0 {
            None
        } else {
            Some(BodyCursor {
                asset_index,
                encoding,
                pos: 0,
            })
        };
        (
            HttpState::Owned {
                status: 200,
                head: head.into_bytes(),
                head_pos: 0,
                body,
            },
            HttpEvent::Response {
                status: 200,
                origin_rejected: false,
            },
        )
    }

    fn ws_upgrade_transition(
        version: u8,
        headers: &[httparse::Header<'_>],
        parsed_host: Option<ParsedHost>,
        head_tail: &[u8],
        overflow: &[u8],
        config: &HttpConfig,
        can_open_ws: bool,
    ) -> (HttpState, HttpEvent) {
        if version != 1 {
            return Self::fixed_transition(400, false, Self::RESP_400);
        }

        let mut has_upgrade_ws = false;
        let mut has_connection_upgrade = false;
        let mut ws_key: Option<&[u8]> = None;
        let mut ws_key_count = 0usize;
        let mut ws_version: Option<&[u8]> = None;
        let mut ws_version_count = 0usize;
        let mut origin_raw: Option<&[u8]> = None;
        let mut origin_count = 0usize;
        let mut xfp_raw: Option<&[u8]> = None;
        let mut xfp_count = 0usize;

        for header in headers {
            if header.name.eq_ignore_ascii_case("upgrade") {
                if Self::header_has_token(header.value, b"websocket") {
                    has_upgrade_ws = true;
                }
            } else if header.name.eq_ignore_ascii_case("connection") {
                if Self::header_has_token(header.value, b"upgrade") {
                    has_connection_upgrade = true;
                }
            } else if header.name.eq_ignore_ascii_case("sec-websocket-key") {
                ws_key_count += 1;
                ws_key = Some(header.value);
            } else if header.name.eq_ignore_ascii_case("sec-websocket-version") {
                ws_version_count += 1;
                ws_version = Some(header.value);
            } else if header.name.eq_ignore_ascii_case("origin") {
                origin_count += 1;
                origin_raw = Some(header.value);
            } else if header.name.eq_ignore_ascii_case("x-forwarded-proto") {
                xfp_count += 1;
                xfp_raw = Some(header.value);
            }
        }

        if !has_upgrade_ws
            || !has_connection_upgrade
            || ws_key_count != 1
            || !ws_key.is_some_and(Self::is_valid_ws_key)
        {
            return Self::fixed_transition(400, false, Self::RESP_400);
        }

        if ws_version_count != 1 || ws_version.map(trim_ows) != Some(b"13".as_slice()) {
            return Self::fixed_transition(426, false, Self::RESP_426);
        }

        let Some(host) = parsed_host else {
            return Self::fixed_transition(400, false, Self::RESP_400);
        };
        if !Self::validate_ws_origin(origin_count, origin_raw, xfp_count, xfp_raw, &host, config) {
            return Self::fixed_transition(403, true, Self::RESP_403);
        }

        if !can_open_ws {
            return Self::fixed_transition(503, false, Self::RESP_503);
        }

        let accept = Sha1::websocket_accept(trim_ows(ws_key.unwrap_or_default()));
        let mut response = String::with_capacity(512);
        let _ = write!(
            response,
            "HTTP/1.1 101 Switching Protocols\r\n\
Upgrade: websocket\r\n\
Connection: Upgrade\r\n\
Sec-WebSocket-Accept: {accept}\r\n\
{}\r\n",
            Self::SECURITY_HEADERS,
        );

        let mut trailing = Vec::with_capacity(head_tail.len() + overflow.len());
        trailing.extend_from_slice(head_tail);
        trailing.extend_from_slice(overflow);
        (
            HttpState::Upgraded,
            HttpEvent::Upgrade {
                response: response.into_bytes(),
                trailing,
            },
        )
    }

    /// Returns the next contiguous slice of response bytes to write, or an
    /// empty slice when waiting for input, upgraded, or finished.
    pub fn poll_output<'a>(&'a self, assets: &'a AssetBundle) -> &'a [u8] {
        match &self.state {
            HttpState::ReadingHead { .. } | HttpState::Upgraded | HttpState::Done { .. } => &[],
            HttpState::Fixed { bytes, pos, .. } => &bytes[*pos..],
            HttpState::Owned {
                head,
                head_pos,
                body,
                ..
            } => {
                if *head_pos < head.len() {
                    return &head[*head_pos..];
                }
                let Some(cursor) = body else {
                    return &[];
                };
                let slice = cursor.slice(assets);
                &slice[cursor.pos..]
            }
        }
    }

    /// Advances past `n` bytes written to the peer (`n == 0` is a no-op).
    ///
    /// # Panics
    ///
    /// Panics if `n` exceeds the slice currently available from
    /// [`Self::poll_output`].
    pub fn consume_output(&mut self, n: usize, assets: &AssetBundle) {
        if n == 0 {
            return;
        }
        match &mut self.state {
            HttpState::ReadingHead { .. } | HttpState::Upgraded | HttpState::Done { .. } => {
                panic!("consume_output({n}) with no available output");
            }
            HttpState::Fixed {
                status,
                origin_rejected,
                bytes,
                pos,
            } => {
                assert!(n <= bytes.len() - *pos, "consume_output({n}) past end");
                *pos += n;
                if *pos == bytes.len() {
                    self.state = HttpState::Done {
                        status: *status,
                        origin_rejected: *origin_rejected,
                    };
                }
            }
            HttpState::Owned {
                status,
                head,
                head_pos,
                body,
            } => {
                if *head_pos < head.len() {
                    assert!(n <= head.len() - *head_pos, "consume_output({n}) past head");
                    *head_pos += n;
                    if *head_pos == head.len() && body.is_none() {
                        self.state = HttpState::Done {
                            status: *status,
                            origin_rejected: false,
                        };
                    }
                } else if let Some(cursor) = body {
                    let len = cursor.slice(assets).len();
                    assert!(n <= len - cursor.pos, "consume_output({n}) past body");
                    cursor.pos += n;
                    if cursor.pos == len {
                        self.state = HttpState::Done {
                            status: *status,
                            origin_rejected: false,
                        };
                    }
                } else {
                    panic!("consume_output({n}) with empty body");
                }
            }
        }
    }

    fn header_has_token(value: &[u8], expected: &[u8]) -> bool {
        value
            .split(|&b| b == b',')
            .any(|token| trim_ows(token).eq_ignore_ascii_case(expected))
    }

    fn is_valid_ws_key(raw: &[u8]) -> bool {
        let key = trim_ows(raw);
        if key.len() != 24 {
            return false;
        }
        STANDARD
            .decode(key)
            .is_ok_and(|decoded| decoded.len() == 16)
    }

    fn if_none_match_matches<'a>(
        header_values: impl IntoIterator<Item = &'a [u8]>,
        etag: &str,
    ) -> bool {
        let target = etag.as_bytes();
        for value in header_values {
            let mut rest = value;
            while !rest.is_empty() {
                let (item, next) = Self::split_etag_item(rest);
                rest = next;
                let item = trim_ows(item);
                if item.is_empty() {
                    continue;
                }
                if item == b"*" {
                    return true;
                }
                let opaque = item.strip_prefix(b"W/").unwrap_or(item);
                if opaque.len() >= 2
                    && opaque[0] == b'"'
                    && opaque[opaque.len() - 1] == b'"'
                    && opaque == target
                {
                    return true;
                }
            }
        }
        false
    }

    fn split_etag_item(bytes: &[u8]) -> (&[u8], &[u8]) {
        let mut in_quotes = false;
        for (idx, &byte) in bytes.iter().enumerate() {
            if byte == b'"' {
                in_quotes = !in_quotes;
            } else if byte == b',' && !in_quotes {
                return (&bytes[..idx], &bytes[idx + 1..]);
            }
        }
        (bytes, &[])
    }

    fn validate_framing_and_host(
        version: u8,
        headers: &[httparse::Header<'_>],
    ) -> Result<Option<ParsedHost>, ()> {
        let mut content_length_count = 0usize;
        let mut host_raw: Option<&[u8]> = None;
        let mut host_count = 0usize;

        for header in headers {
            if header.name.eq_ignore_ascii_case("transfer-encoding") {
                return Err(());
            }
            if header.name.eq_ignore_ascii_case("content-length") {
                content_length_count += 1;
                if content_length_count > 1 || trim_ows(header.value) != b"0" {
                    return Err(());
                }
            } else if header.name.eq_ignore_ascii_case("host") {
                host_count += 1;
                if host_count > 1 {
                    return Err(());
                }
                host_raw = Some(header.value);
            }
        }

        if version == 1 && host_count == 0 {
            return Err(());
        }

        match host_raw {
            Some(raw) => ParsedHost::parse(raw).map(Some).map_err(|_| ()),
            None => Ok(None),
        }
    }

    fn validate_ws_origin(
        origin_count: usize,
        origin_raw: Option<&[u8]>,
        xfp_count: usize,
        xfp_raw: Option<&[u8]>,
        host: &ParsedHost,
        config: &HttpConfig,
    ) -> bool {
        if origin_count != 1 {
            return false;
        }
        let Ok(parsed_origin) = Origin::parse(origin_raw.unwrap_or_default()) else {
            return false;
        };

        if !config.allowed_origins.is_empty() {
            return config.allowed_origins.contains(&parsed_origin);
        }

        let expected_scheme = match xfp_count {
            0 => Scheme::Https,
            1 => match Scheme::parse(xfp_raw.unwrap_or_default()) {
                Some(scheme) => scheme,
                None => return false,
            },
            _ => return false,
        };
        let expected = Origin {
            scheme: expected_scheme,
            host: host.host.clone(),
            port: host.port.unwrap_or_else(|| expected_scheme.default_port()),
        };
        parsed_origin == expected
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;
    use crate::assets::Asset;

    fn test_bundle() -> AssetBundle {
        let index_raw = b"<!doctype html><html><body>taipe</body></html>";
        let js_raw = b"console.log('taipe');";
        AssetBundle::new(vec![
            Asset::new(
                "/",
                "text/html; charset=utf-8",
                "no-cache",
                "\"idx123-zstd\"",
                "\"idx123\"",
                index_raw.len(),
                zstd::bulk::compress(index_raw, 3).unwrap(),
            ),
            Asset::new(
                "/assets/app.abc.js",
                "text/javascript; charset=utf-8",
                "public, max-age=31536000, immutable",
                "\"js456-zstd\"",
                "\"js456\"",
                js_raw.len(),
                zstd::bulk::compress(js_raw, 3).unwrap(),
            ),
        ])
    }

    fn drain_response(server: &mut HttpServer, assets: &AssetBundle) -> Vec<u8> {
        let mut out = Vec::new();
        while !server.is_finished() {
            let chunk = server.poll_output(assets);
            assert_ne!(chunk, []);
            out.extend_from_slice(chunk);
            let n = chunk.len();
            server.consume_output(n, assets);
        }
        assert_eq!(server.poll_output(assets), []);
        out
    }

    fn assert_has_security_headers(response: &[u8]) {
        let (head, _) = split_response(response);
        assert!(
            head.contains(
                "Content-Security-Policy: default-src 'none'; script-src 'self' 'wasm-unsafe-eval'; style-src 'self'; connect-src 'self'; img-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"
            ),
            "missing CSP in: {head}"
        );
        assert!(head.contains("X-Content-Type-Options: nosniff"));
        assert!(head.contains("Referrer-Policy: no-referrer"));
        assert!(head.contains("Cross-Origin-Opener-Policy: same-origin"));
    }

    fn split_response(raw: &[u8]) -> (&str, &[u8]) {
        let pos = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
        (std::str::from_utf8(&raw[..pos]).unwrap(), &raw[pos + 4..])
    }

    #[test]
    fn parsed_host_normalizes_and_rejects_invalid_inputs() {
        let h = ParsedHost::parse(b"  Example.COM:8443\t").unwrap();
        assert_eq!(h.host(), "example.com");
        assert_eq!(h.port(), Some(8443));

        let v6 = ParsedHost::parse(b"[2001:0DB8:0000:0000::1]:443").unwrap();
        assert_eq!(v6.host(), "[2001:db8::1]");
        assert_eq!(v6.port(), Some(443));

        let v6_noport = ParsedHost::parse(b"[::1]").unwrap();
        assert_eq!(v6_noport.host(), "[::1]");
        assert_eq!(v6_noport.port(), None);

        for bad in [
            b"".as_slice(),
            b"   ",
            b"user@example.com",
            b"example.com/path",
            b"example.com?q=1",
            b"example.com#frag",
            b"example.com%20",
            b"bad host",
            b".leading.dot",
            b"double..dot",
            b"example.com:0",
            b"example.com:080",
            b"example.com:65536",
            b"example.com:",
            b"example.com:abc",
            b"a:1:2",
            b"[::1",
            b"::1]",
            b"[::1]extra",
            b"[fe80::1%25eth0]",
            b"[::1]:0",
        ] {
            assert!(
                ParsedHost::parse(bad).is_err(),
                "expected error for {bad:?}"
            );
        }
    }

    #[test]
    fn origin_parser_normalizes_and_rejects_invalid_inputs() {
        let o1: Origin = "HTTPS://Example.COM".parse().unwrap();
        assert_eq!(o1.scheme(), Scheme::Https);
        assert_eq!(o1.host(), "example.com");
        assert_eq!(o1.port(), 443);
        assert_eq!(o1.to_string(), "https://example.com");

        let o2: Origin = "http://[::1]:8080".parse().unwrap();
        assert_eq!(o2.scheme(), Scheme::Http);
        assert_eq!(o2.host(), "[::1]");
        assert_eq!(o2.port(), 8080);
        assert_eq!(o2.to_string(), "http://[::1]:8080");

        let o3 = Origin::parse(b"https://[2001:0db8::1]:443").unwrap();
        assert_eq!(o3, Origin::parse(b"https://[2001:db8::1]").unwrap());

        for bad in [
            b"".as_slice(),
            b"null",
            b"NULL",
            b"ws://example.com",
            b"wss://example.com",
            b"ftp://example.com",
            b"example.com",
            b"https:// example.com",
            b"https://user@example.com",
            b"https://example.com/",
            b"https://example.com/ws",
            b"https://example.com?a=1",
            b"https://example.com#x",
            b"https://example.com:0",
            b"https://example.com:0443",
        ] {
            assert!(Origin::parse(bad).is_err(), "expected error for {bad:?}");
        }
    }

    #[test]
    fn accept_encoding_obeys_rfc9110_qvalues() {
        assert!(ContentEncoding::accepts_zstd([b"zstd".as_slice()]));
        assert!(ContentEncoding::accepts_zstd([
            b"gzip, br, ZSTD;q=0.5".as_slice()
        ]));
        assert!(ContentEncoding::accepts_zstd([b"zstd;q=1.000".as_slice()]));
        assert!(ContentEncoding::accepts_zstd([b"zstd;q=0.001".as_slice()]));
        assert!(ContentEncoding::accepts_zstd([
            b"gzip".as_slice(),
            b"zstd".as_slice()
        ]));

        assert!(!ContentEncoding::accepts_zstd([b"zstd;q=0".as_slice()]));
        assert!(!ContentEncoding::accepts_zstd([b"zstd;q=0.0".as_slice()]));
        assert!(!ContentEncoding::accepts_zstd([b"zstd;q=0.000".as_slice()]));
        assert!(!ContentEncoding::accepts_zstd([
            b"zstd;q=1, zstd;q=0".as_slice()
        ]));
        assert!(!ContentEncoding::accepts_zstd([
            b"zstd".as_slice(),
            b"zstd;q=0".as_slice()
        ]));
        assert!(!ContentEncoding::accepts_zstd([b"*".as_slice()]));
        assert!(!ContentEncoding::accepts_zstd([b"gzip, *".as_slice()]));
        assert!(!ContentEncoding::accepts_zstd([b"zstd-dict".as_slice()]));
        assert!(!ContentEncoding::accepts_zstd([b"myzstd".as_slice()]));
        assert!(!ContentEncoding::accepts_zstd(
            [b"zstd;q=0.0001".as_slice()]
        ));
        assert!(!ContentEncoding::accepts_zstd([b"zstd;q=1.5".as_slice()]));
        assert!(!ContentEncoding::accepts_zstd([b"zstd;foo=1".as_slice()]));
        assert!(!ContentEncoding::accepts_zstd([
            b"zstd;q=1;extra=1".as_slice()
        ]));
    }

    #[test]
    fn static_routes_serve_zstd_zero_copy_and_identity_fallback() {
        let assets = test_bundle();
        let config = HttpConfig::default();

        let mut srv = HttpServer::new();
        let req = b"GET / HTTP/1.1\r\nHost: taipe.example\r\nAccept-Encoding: gzip, zstd\r\n\r\n";
        let mut ev = HttpEvent::NeedMore;
        for byte in req {
            assert_eq!(ev, HttpEvent::NeedMore);
            assert!(srv.wants_input());
            ev = srv.push_input(std::slice::from_ref(byte), &config, &assets, true);
        }
        assert_eq!(
            ev,
            HttpEvent::Response {
                status: 200,
                origin_rejected: false,
            }
        );
        assert!(!srv.wants_input());
        let raw = drain_response(&mut srv, &assets);
        assert_has_security_headers(&raw);
        let (head, body) = split_response(&raw);
        assert!(head.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(head.contains("Content-Encoding: zstd\r\n"));
        assert!(head.contains("ETag: \"idx123-zstd\"\r\n"));
        assert!(head.contains("Vary: Accept-Encoding\r\n"));
        assert!(head.contains("Cache-Control: no-cache\r\n"));
        assert!(head.contains("Connection: close"));
        assert_eq!(body, assets.get("/").unwrap().zstd_bytes());

        let mut srv = HttpServer::new();
        srv.push_input(
            b"GET / HTTP/1.1\r\nHost: taipe.example\r\nAccept-Encoding: zstd;q=0, gzip\r\n\r\n",
            &config,
            &assets,
            true,
        );
        let raw = drain_response(&mut srv, &assets);
        assert_has_security_headers(&raw);
        let (head, body) = split_response(&raw);
        assert!(!head.contains("Content-Encoding:"));
        assert!(head.contains("ETag: \"idx123\"\r\n"));
        assert_eq!(body, b"<!doctype html><html><body>taipe</body></html>");

        let mut srv = HttpServer::new();
        srv.push_input(
            b"HEAD /assets/app.abc.js HTTP/1.1\r\nHost: taipe.example\r\nAccept-Encoding: zstd\r\n\r\n",
            &config,
            &assets,
            true,
        );
        let raw = drain_response(&mut srv, &assets);
        assert_has_security_headers(&raw);
        let (head, body) = split_response(&raw);
        assert!(head.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(head.contains("Cache-Control: public, max-age=31536000, immutable\r\n"));
        assert!(head.contains(&format!(
            "Content-Length: {}\r\n",
            assets.get("/assets/app.abc.js").unwrap().zstd_bytes().len()
        )));
        assert_eq!(body, []);
    }

    #[test]
    fn static_routes_handle_304_per_encoding_and_reject_query_strings() {
        let assets = test_bundle();
        let config = HttpConfig::default();

        for inm in ["W/\"idx123-zstd\"", "\"other\", \"idx123-zstd\"", "*"] {
            let mut srv = HttpServer::new();
            let req = format!(
                "GET / HTTP/1.1\r\nHost: taipe.example\r\nAccept-Encoding: zstd\r\nIf-None-Match: {inm}\r\n\r\n"
            );
            let ev = srv.push_input(req.as_bytes(), &config, &assets, true);
            assert_eq!(
                ev,
                HttpEvent::Response {
                    status: 304,
                    origin_rejected: false,
                }
            );
            let raw = drain_response(&mut srv, &assets);
            assert_has_security_headers(&raw);
            let (head, body) = split_response(&raw);
            assert!(head.starts_with("HTTP/1.1 304 Not Modified\r\n"));
            assert!(head.contains("ETag: \"idx123-zstd\"\r\n"));
            assert!(head.contains("Vary: Accept-Encoding\r\n"));
            assert!(head.contains("Connection: close"));
            assert_eq!(body, []);
        }

        let mut srv = HttpServer::new();
        let ev = srv.push_input(
            b"GET / HTTP/1.1\r\nHost: taipe.example\r\nAccept-Encoding: zstd\r\nIf-None-Match: \"idx123\"\r\n\r\n",
            &config,
            &assets,
            true,
        );
        assert_eq!(
            ev,
            HttpEvent::Response {
                status: 200,
                origin_rejected: false,
            }
        );

        for query_path in [
            b"GET /?v=1 HTTP/1.1\r\nHost: taipe.example\r\n\r\n".as_slice(),
            b"GET /ws?v=1 HTTP/1.1\r\nHost: taipe.example\r\n\r\n",
        ] {
            let mut srv = HttpServer::new();
            assert_eq!(
                srv.push_input(query_path, &config, &assets, true),
                HttpEvent::Response {
                    status: 404,
                    origin_rejected: false,
                }
            );
        }
    }

    #[test]
    fn corrupt_identity_asset_returns_500_with_security_headers() {
        let assets = AssetBundle::new(vec![Asset::new(
            "/",
            "text/html",
            "no-cache",
            "\"bad-zstd\"",
            "\"bad\"",
            10,
            vec![0xde, 0xad, 0xbe, 0xef],
        )]);
        let mut srv = HttpServer::new();
        let ev = srv.push_input(
            b"GET / HTTP/1.1\r\nHost: taipe.example\r\n\r\n",
            &HttpConfig::default(),
            &assets,
            true,
        );
        assert_eq!(
            ev,
            HttpEvent::Response {
                status: 500,
                origin_rejected: false,
            }
        );
        let raw = drain_response(&mut srv, &assets);
        assert_has_security_headers(&raw);
        assert!(raw.starts_with(b"HTTP/1.1 500 Internal Server Error\r\n"));
    }

    #[test]
    fn framing_size_and_host_smuggling_checks_run_first() {
        let assets = test_bundle();
        let config = HttpConfig::default();

        let mut srv = HttpServer::new();
        let big = format!(
            "GET / HTTP/1.1\r\nHost: a\r\nX-Pad: {}\r\n",
            "a".repeat(9000)
        );
        let ev = srv.push_input(big.as_bytes(), &config, &assets, true);
        assert_eq!(
            ev,
            HttpEvent::Response {
                status: 431,
                origin_rejected: false,
            }
        );
        assert_has_security_headers(&drain_response(&mut srv, &assets));

        let mut req = String::from("GET / HTTP/1.1\r\nHost: a\r\n");
        for i in 0..32 {
            let _ = write!(req, "X-H{i}: v\r\n");
        }
        req.push_str("\r\n");
        let mut srv = HttpServer::new();
        assert_eq!(
            srv.push_input(req.as_bytes(), &config, &assets, true),
            HttpEvent::Response {
                status: 431,
                origin_rejected: false,
            }
        );

        let allowed_cfg = HttpConfig {
            allowed_origins: vec!["https://ui.example".parse().unwrap()],
            ..HttpConfig::default()
        };
        for raw_req in [
            b"GET / HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n".as_slice(),
            b"POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 5\r\n\r\n",
            b"GET / HTTP/1.1\r\nHost: a\r\nContent-Length: 0\r\nContent-Length: 0\r\n\r\n",
            b"GET / HTTP/1.1\r\nHost: a\r\nContent-Length: 00\r\n\r\n",
            b"GET / HTTP/1.1\r\n\r\n",
            b"GET /unknown HTTP/1.1\r\n\r\n",
            b"GET / HTTP/1.1\r\nHost: a\r\nHost: a\r\n\r\n",
            b"GET / HTTP/1.0\r\nHost: bad host/path:0\r\n\r\n",
            b"GET /ws HTTP/1.1\r\nHost: bad host/path:0\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nOrigin: https://ui.example\r\n\r\n",
        ] {
            let mut srv = HttpServer::new();
            let ev = srv.push_input(raw_req, &allowed_cfg, &assets, true);
            assert_eq!(
                ev,
                HttpEvent::Response {
                    status: 400,
                    origin_rejected: false,
                },
                "expected 400 for {:?}",
                std::str::from_utf8(raw_req)
            );
            assert_has_security_headers(&drain_response(&mut srv, &assets));
        }
    }

    #[test]
    fn route_and_method_precedence_emits_exact_allow_headers() {
        let assets = test_bundle();
        let config = HttpConfig::default();

        let mut srv = HttpServer::new();
        assert_eq!(
            srv.push_input(b"GET / HTTP/1.0\r\n\r\n", &config, &assets, true),
            HttpEvent::Response {
                status: 200,
                origin_rejected: false,
            }
        );

        let mut srv = HttpServer::new();
        assert_eq!(
            srv.push_input(
                b"POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 0\r\n\r\n",
                &config,
                &assets,
                true,
            ),
            HttpEvent::Response {
                status: 405,
                origin_rejected: false,
            }
        );
        let raw = drain_response(&mut srv, &assets);
        assert_has_security_headers(&raw);
        assert!(
            std::str::from_utf8(&raw)
                .unwrap()
                .contains("Allow: GET, HEAD\r\n")
        );

        let mut srv = HttpServer::new();
        assert_eq!(
            srv.push_input(
                b"HEAD /ws HTTP/1.1\r\nHost: a\r\n\r\n",
                &config,
                &assets,
                true
            ),
            HttpEvent::Response {
                status: 405,
                origin_rejected: false,
            }
        );
        let raw = drain_response(&mut srv, &assets);
        assert_has_security_headers(&raw);
        assert!(
            std::str::from_utf8(&raw)
                .unwrap()
                .contains("Allow: GET\r\n")
        );

        let mut srv = HttpServer::new();
        assert_eq!(
            srv.push_input(
                b"POST /missing HTTP/1.1\r\nHost: a\r\n\r\n",
                &config,
                &assets,
                true,
            ),
            HttpEvent::Response {
                status: 404,
                origin_rejected: false,
            }
        );
        assert_has_security_headers(&drain_response(&mut srv, &assets));
    }

    #[test]
    fn websocket_upgrade_framing_version_and_capacity_precedence() {
        let assets = test_bundle();
        let config = HttpConfig::default();

        let req = b"GET /ws HTTP/1.1\r\n\
Host: [2001:0DB8::1]:443\r\n\
Upgrade: h2c, WebSocket\r\n\
Connection: keep-alive, Upgrade\r\n\
Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
Sec-WebSocket-Version: 13\r\n\
Origin: https://[2001:db8::1]\r\n\r\n\x82\x80\x01\x02\x03\x04";
        let mut srv = HttpServer::new();
        let ev = srv.push_input(req, &config, &assets, true);
        let HttpEvent::Upgrade { response, trailing } = ev else {
            panic!("expected upgrade, got {ev:?}");
        };
        assert_eq!(srv.status_code(), Some(101));
        assert_has_security_headers(&response);
        let text = std::str::from_utf8(&response).unwrap();
        assert!(text.starts_with("HTTP/1.1 101 Switching Protocols\r\n"));
        assert!(text.contains("Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n"));
        assert!(!text.contains("Connection: close"));
        assert_eq!(trailing, b"\x82\x80\x01\x02\x03\x04");

        let mut srv = HttpServer::new();
        let ev = srv.push_input(
            b"GET /ws HTTP/1.1\r\nHost: a\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 8\r\nOrigin: https://evil.example\r\n\r\n",
            &config,
            &assets,
            true,
        );
        assert_eq!(
            ev,
            HttpEvent::Response {
                status: 426,
                origin_rejected: false,
            }
        );
        let raw = drain_response(&mut srv, &assets);
        assert_has_security_headers(&raw);
        assert!(
            std::str::from_utf8(&raw)
                .unwrap()
                .contains("Sec-WebSocket-Version: 13\r\n")
        );

        for bad_ws in [
            b"GET /ws HTTP/1.0\r\nHost: a\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nOrigin: https://a\r\n\r\n".as_slice(),
            b"GET /ws HTTP/1.1\r\nHost: a\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: AAAAAAAAAAAAAAAAAAAAAAB=\r\nSec-WebSocket-Version: 13\r\nOrigin: https://a\r\n\r\n",
            b"GET /ws HTTP/1.1\r\nHost: a\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ\r\nSec-WebSocket-Version: 13\r\nOrigin: https://a\r\n\r\n",
        ] {
            let mut srv = HttpServer::new();
            assert_eq!(
                srv.push_input(bad_ws, &config, &assets, true),
                HttpEvent::Response {
                    status: 400,
                    origin_rejected: false,
                }
            );
        }

        let mut srv = HttpServer::new();
        assert_eq!(
            srv.push_input(
                b"GET /ws HTTP/1.1\r\nHost: a\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nOrigin: https://evil\r\n\r\n",
                &config,
                &assets,
                false,
            ),
            HttpEvent::Response {
                status: 403,
                origin_rejected: true,
            }
        );

        let mut srv = HttpServer::new();
        assert_eq!(
            srv.push_input(
                b"GET /ws HTTP/1.1\r\nHost: a\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nOrigin: https://a\r\n\r\n",
                &config,
                &assets,
                false,
            ),
            HttpEvent::Response {
                status: 503,
                origin_rejected: false,
            }
        );
        assert_has_security_headers(&drain_response(&mut srv, &assets));
    }

    #[test]
    fn websocket_origin_enforces_d9_loopback_and_closed_world_allowlist() {
        let assets = test_bundle();
        let config = HttpConfig::default();

        for (host, origin) in [
            ("localhost", "http://localhost"),
            ("127.0.0.1", "http://127.0.0.1"),
            ("[::1]", "http://[::1]"),
            ("localhost:8080", "http://localhost:8080"),
        ] {
            let req = format!(
                "GET /ws HTTP/1.1\r\nHost: {host}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nOrigin: {origin}\r\n\r\n"
            );
            let mut srv = HttpServer::new();
            assert_eq!(
                srv.push_input(req.as_bytes(), &config, &assets, true),
                HttpEvent::Response {
                    status: 403,
                    origin_rejected: true,
                },
                "expected 403 for loopback {host} / {origin}"
            );
            assert!(srv.origin_rejected());
            assert_has_security_headers(&drain_response(&mut srv, &assets));
        }

        for bad_origin_req in [
            b"GET /ws HTTP/1.1\r\nHost: a\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n".as_slice(),
            b"GET /ws HTTP/1.1\r\nHost: a\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nOrigin: https://a\r\nOrigin: https://a\r\n\r\n",
            b"GET /ws HTTP/1.1\r\nHost: a\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nOrigin: null\r\n\r\n",
            b"GET /ws HTTP/1.1\r\nHost: a\r\nX-Forwarded-Proto: http\r\nX-Forwarded-Proto: https\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nOrigin: https://a\r\n\r\n",
            b"GET /ws HTTP/1.1\r\nHost: a\r\nX-Forwarded-Proto: ftp\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nOrigin: https://a\r\n\r\n",
        ] {
            let mut srv = HttpServer::new();
            assert_eq!(
                srv.push_input(bad_origin_req, &config, &assets, true),
                HttpEvent::Response {
                    status: 403,
                    origin_rejected: true,
                }
            );
        }

        let mut srv = HttpServer::new();
        assert!(matches!(
            srv.push_input(
                b"GET /ws HTTP/1.1\r\nHost: localhost\r\nX-Forwarded-Proto: http\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nOrigin: http://localhost\r\n\r\n",
                &config,
                &assets,
                true,
            ),
            HttpEvent::Upgrade { .. }
        ));
        let mut srv = HttpServer::new();
        assert_eq!(
            srv.push_input(
                b"GET /ws HTTP/1.1\r\nHost: localhost\r\nX-Forwarded-Proto: http\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nOrigin: https://localhost\r\n\r\n",
                &config,
                &assets,
                true,
            ),
            HttpEvent::Response {
                status: 403,
                origin_rejected: true,
            }
        );

        let allow_http = HttpConfig {
            allowed_origins: vec!["http://localhost".parse().unwrap()],
            ..HttpConfig::default()
        };
        let mut srv = HttpServer::new();
        assert_eq!(
            srv.push_input(
                b"GET /ws HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nOrigin: https://localhost\r\n\r\n",
                &allow_http,
                &assets,
                true,
            ),
            HttpEvent::Response {
                status: 403,
                origin_rejected: true,
            }
        );
        let mut srv = HttpServer::new();
        assert!(matches!(
            srv.push_input(
                b"GET /ws HTTP/1.1\r\nHost: any.valid.host\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nOrigin: http://localhost:80\r\n\r\n",
                &allow_http,
                &assets,
                true,
            ),
            HttpEvent::Upgrade { .. }
        ));
    }

    #[test]
    fn upgrade_preserves_trailing_bytes_past_max_head_read_chunk() {
        let assets = test_bundle();
        let config = HttpConfig {
            max_head: 256,
            ..HttpConfig::default()
        };
        let mut req = b"GET /ws HTTP/1.1\r\n\
Host: a\r\n\
Upgrade: websocket\r\n\
Connection: Upgrade\r\n\
Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
Sec-WebSocket-Version: 13\r\n\
Origin: https://a\r\n\r\n"
            .to_vec();
        let tail: Vec<u8> = (0..512).map(|i| u8::try_from(i % 251).unwrap()).collect();
        req.extend_from_slice(&tail);

        let mut srv = HttpServer::new();
        let HttpEvent::Upgrade { trailing, .. } = srv.push_input(&req, &config, &assets, true)
        else {
            panic!("expected upgrade");
        };
        assert_eq!(trailing, tail);
    }

    #[test]
    fn websocket_upgrade_rejects_missing_non_matching_and_duplicate_headers() {
        let assets = test_bundle();
        let config = HttpConfig::default();

        for bad_400 in [
            b"GET /ws HTTP/1.1\r\nHost: a\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nOrigin: https://a\r\n\r\n".as_slice(),
            b"GET /ws HTTP/1.1\r\nHost: a\r\nUpgrade: h2c\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nOrigin: https://a\r\n\r\n",
            b"GET /ws HTTP/1.1\r\nHost: a\r\nUpgrade: websocket\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nOrigin: https://a\r\n\r\n",
            b"GET /ws HTTP/1.1\r\nHost: a\r\nUpgrade: websocket\r\nConnection: keep-alive\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nOrigin: https://a\r\n\r\n",
            b"GET /ws HTTP/1.1\r\nHost: a\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nOrigin: https://a\r\n\r\n",
            b"GET /ws HTTP/1.1\r\nHost: a\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nOrigin: https://a\r\n\r\n",
            b"GET /ws HTTP/1.1\r\nHost: a\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: AAAAAAAAAAAAAAAAAAAAAAAA\r\nSec-WebSocket-Version: 13\r\nOrigin: https://a\r\n\r\n",
        ] {
            let mut srv = HttpServer::new();
            assert_eq!(
                srv.push_input(bad_400, &config, &assets, true),
                HttpEvent::Response {
                    status: 400,
                    origin_rejected: false,
                }
            );
            assert_has_security_headers(&drain_response(&mut srv, &assets));
        }

        for bad_426 in [
            b"GET /ws HTTP/1.1\r\nHost: a\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nOrigin: https://a\r\n\r\n".as_slice(),
            b"GET /ws HTTP/1.1\r\nHost: a\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Version: 13\r\nOrigin: https://a\r\n\r\n",
        ] {
            let mut srv = HttpServer::new();
            assert_eq!(
                srv.push_input(bad_426, &config, &assets, true),
                HttpEvent::Response {
                    status: 426,
                    origin_rejected: false,
                }
            );
            assert_has_security_headers(&drain_response(&mut srv, &assets));
        }
    }

    #[test]
    fn identity_304_head_consistency_and_port_mismatch_origin() {
        let assets = test_bundle();
        let config = HttpConfig::default();

        let mut srv = HttpServer::new();
        assert_eq!(
            srv.push_input(
                b"GET / HTTP/1.1\r\nHost: a\r\nIf-None-Match: \"idx123\"\r\n\r\n",
                &config,
                &assets,
                true,
            ),
            HttpEvent::Response {
                status: 304,
                origin_rejected: false,
            }
        );
        let raw = drain_response(&mut srv, &assets);
        assert_has_security_headers(&raw);
        let (head, body) = split_response(&raw);
        assert!(head.contains("ETag: \"idx123\"\r\n"));
        assert_eq!(body, []);

        let mut srv = HttpServer::new();
        assert_eq!(
            srv.push_input(
                b"GET / HTTP/1.1\r\nHost: a\r\nIf-None-Match: \"idx123-zstd\"\r\n\r\n",
                &config,
                &assets,
                true,
            ),
            HttpEvent::Response {
                status: 200,
                origin_rejected: false,
            }
        );

        let mut srv = HttpServer::new();
        assert_eq!(
            srv.push_input(
                b"HEAD / HTTP/1.1\r\nHost: a\r\n\r\n",
                &config,
                &assets,
                true
            ),
            HttpEvent::Response {
                status: 200,
                origin_rejected: false,
            }
        );
        let raw = drain_response(&mut srv, &assets);
        let (head, body) = split_response(&raw);
        assert!(head.contains("Content-Length: 46\r\n"));
        assert_eq!(body, []);

        let corrupt = AssetBundle::new(vec![Asset::new(
            "/",
            "text/html",
            "no-cache",
            "\"bad-zstd\"",
            "\"bad\"",
            10,
            vec![0xde, 0xad, 0xbe, 0xef],
        )]);
        let mut srv = HttpServer::new();
        assert_eq!(
            srv.push_input(
                b"HEAD / HTTP/1.1\r\nHost: a\r\n\r\n",
                &config,
                &corrupt,
                true
            ),
            HttpEvent::Response {
                status: 500,
                origin_rejected: false,
            }
        );
        for method in ["GET", "HEAD"] {
            let req = format!("{method} / HTTP/1.1\r\nHost: a\r\nIf-None-Match: \"bad\"\r\n\r\n");
            let mut srv = HttpServer::new();
            assert_eq!(
                srv.push_input(req.as_bytes(), &config, &corrupt, true),
                HttpEvent::Response {
                    status: 304,
                    origin_rejected: false,
                }
            );
        }
    }

    #[test]
    fn websocket_origin_rejects_same_host_port_mismatch() {
        let assets = test_bundle();
        let config = HttpConfig::default();

        for (host, origin) in [
            ("example.com:8443", "https://example.com"),
            ("example.com", "https://example.com:8443"),
        ] {
            let req = format!(
                "GET /ws HTTP/1.1\r\nHost: {host}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nOrigin: {origin}\r\n\r\n"
            );
            let mut srv = HttpServer::new();
            assert_eq!(
                srv.push_input(req.as_bytes(), &config, &assets, true),
                HttpEvent::Response {
                    status: 403,
                    origin_rejected: true,
                }
            );
        }
    }

    #[test]
    fn partial_writes_zero_noop_and_heap_header_cap_work() {
        let assets = test_bundle();
        let cfg = HttpConfig {
            max_headers: 40,
            ..HttpConfig::default()
        };

        let mut req_ok = String::from("GET / HTTP/1.1\r\nHost: a\r\n");
        for i in 0..35 {
            let _ = write!(req_ok, "X-H{i}: v\r\n");
        }
        req_ok.push_str("\r\n");

        let mut srv = HttpServer::new();
        assert_eq!(
            srv.push_input(req_ok.as_bytes(), &cfg, &assets, true),
            HttpEvent::Response {
                status: 200,
                origin_rejected: false,
            }
        );
        let mut streamed = Vec::new();
        while !srv.is_finished() {
            srv.consume_output(0, &assets);
            let chunk = srv.poll_output(&assets);
            assert_ne!(chunk, []);
            streamed.push(chunk[0]);
            srv.consume_output(1, &assets);
        }
        let (_, body) = split_response(&streamed);
        assert_eq!(body, b"<!doctype html><html><body>taipe</body></html>");

        let mut req_over = String::from("GET / HTTP/1.1\r\nHost: a\r\n");
        for i in 0..40 {
            let _ = write!(req_over, "X-H{i}: v\r\n");
        }
        req_over.push_str("\r\n");
        let mut srv = HttpServer::new();
        assert_eq!(
            srv.push_input(req_over.as_bytes(), &cfg, &assets, true),
            HttpEvent::Response {
                status: 431,
                origin_rejected: false,
            }
        );
        let mut fixed_stream = Vec::new();
        while !srv.is_finished() {
            srv.consume_output(0, &assets);
            let chunk = srv.poll_output(&assets);
            fixed_stream.push(chunk[0]);
            srv.consume_output(1, &assets);
        }
        assert!(fixed_stream.starts_with(b"HTTP/1.1 431 "));
    }

    proptest! {
        #[test]
        fn arbitrary_http_input_never_panics_and_always_emits_security_headers(
            data in proptest::collection::vec(any::<u8>(), 0..512),
        ) {
            let assets = test_bundle();
            let config = HttpConfig::default();
            let mut srv = HttpServer::new();
            let ev = srv.push_input(&data, &config, &assets, true);
            match ev {
                HttpEvent::NeedMore => {}
                HttpEvent::Response { .. } => {
                    let raw = drain_response(&mut srv, &assets);
                    assert_has_security_headers(&raw);
                }
                HttpEvent::Upgrade { response, .. } => {
                    assert_has_security_headers(&response);
                }
            }
        }
    }
}
