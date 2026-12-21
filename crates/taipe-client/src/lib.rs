//! A client's end of the server: where it reaches the server, the
//! credential that makes it known and how it makes one, and a connection
//! over Noise with blocking I/O.

mod address;
mod connection;
mod credential;
mod keygen;
#[cfg(feature = "testing")]
pub mod testing;

pub use address::{Reach, ServerAddress, ServerAddressError};
pub use connection::{ConnectError, Connection, Error, Stream, connect_unix_without_waiting};
pub use credential::{Credential, CredentialError, CredentialSetting, TomlError};
pub use keygen::{Keygen, KeygenError};
