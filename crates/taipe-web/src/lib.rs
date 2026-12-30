//! Sans-IO HTTP/1.1, RFC 6455 WebSocket, static asset bundle, and `web-bridge`
//! stream multiplexer for the `web` server process.

pub mod assets;
pub mod sha1;

pub use assets::{Asset, AssetBundle, AssetError};
