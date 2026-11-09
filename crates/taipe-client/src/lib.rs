//! What the query CLI and the collector share as clients of the server: the
//! credential that makes them known to it, and a connection over Noise.

mod connection;
mod credential;

pub use connection::{ConnectError, Connection, Error, Protocol};
pub use credential::{Credential, CredentialError};
