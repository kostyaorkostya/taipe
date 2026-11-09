//! A client's end of the server: the credential that makes it known, and a
//! connection over Noise with blocking I/O.

mod connection;
mod credential;
#[cfg(feature = "testing")]
pub mod testing;

pub use connection::{ConnectError, Connection, Error, Stream};
pub use credential::{Credential, CredentialError};
