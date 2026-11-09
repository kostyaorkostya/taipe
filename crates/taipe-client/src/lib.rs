//! A client's end of the server: the credential that makes it known, and a
//! connection over Noise with blocking I/O.

mod connection;
mod credential;

pub use connection::{ConnectError, Connection, Error, Protocol, Stream};
pub use credential::{Credential, CredentialError};
