//! Sans-IO HTTP/1.1, RFC 6455 WebSocket, static asset bundle, and `web-bridge`
//! stream multiplexer for the `web` server process.

pub mod assets;
pub mod http;
pub mod mux;
pub mod sha1;
pub mod ws;

pub use assets::{Asset, AssetBundle, AssetError};
pub use http::{
    ContentEncoding, HostError, HttpConfig, HttpEvent, HttpServer, Origin, OriginError, ParsedHost,
    Scheme,
};
pub use mux::{CloseReason, Mux, MuxConfig, MuxConfigError, MuxError, MuxEvent, MuxRole};
pub use ws::{WsConfig, WsConn, WsError, WsInputEvent, WsTxChunk};
