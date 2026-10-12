use std::io;

use taipe_core::log::{AppendError, StorageError};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Sqlite(#[from] rusqlite::Error),
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error("schema version is {found}, not {expected}")]
    Version { found: u32, expected: u32 },
    #[error("journal_mode is {0}, not wal")]
    JournalMode(String),
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl From<Error> for StorageError {
    fn from(error: Error) -> Self {
        match error {
            Error::Storage(error) => error,
            error => Self::new(error),
        }
    }
}

impl From<Error> for AppendError {
    fn from(error: Error) -> Self {
        Self::Storage(error.into())
    }
}
