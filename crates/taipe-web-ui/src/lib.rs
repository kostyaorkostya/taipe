//! Web UI state machine, hash router, credential parser, formatting helpers,
//! request queue, Noise-over-WebSocket query transport, and `web-sys` DOM
//! renderer.

pub mod credential;
#[cfg(target_arch = "wasm32")]
pub mod dom;
pub mod format;
pub mod queue;
pub mod route;
pub mod state;
pub mod transport;
