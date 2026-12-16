use std::io;

use taipe_core::log::{AppendError, StorageError, TrainError};
use taipe_core::registry::{BeginError, ChangeError};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Sqlite(#[from] rusqlite::Error),
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error("not a taipe {kind} database: application_id is {found:#010x}, not {expected:#010x}")]
    Application {
        kind: &'static str,
        found: i32,
        expected: i32,
    },
    #[error("the taipe {kind} database already exists")]
    Exists { kind: &'static str },
    #[error("schema version is {found}, not {expected}")]
    Version { found: u32, expected: u32 },
    #[error("journal_mode is {0}, not wal")]
    JournalMode(String),
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    /// Whether a reader with a read-only `-shm` found the WAL index needing
    /// recovery, which it cannot run itself; see
    /// [`retry_recovery`](crate::wal::retry_recovery).
    pub(crate) fn needs_recovery(&self) -> bool {
        matches!(
            self,
            Self::Sqlite(rusqlite::Error::SqliteFailure(failure, _))
                if failure.extended_code.get() == rusqlite::ffi::SQLITE_READONLY_RECOVERY
        )
    }

    /// Whether a statement stopped because its progress handler or
    /// `sqlite3_interrupt` interrupted it.
    pub(crate) fn interrupted(&self) -> bool {
        matches!(
            self,
            Self::Sqlite(error)
                if error.sqlite_error_code() == Some(rusqlite::ErrorCode::OperationInterrupted)
        )
    }
}

impl From<Error> for TrainError {
    fn from(error: Error) -> Self {
        Self::Storage(error.into())
    }
}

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

impl From<Error> for ChangeError {
    fn from(error: Error) -> Self {
        Self::Storage(error.into())
    }
}

impl From<Error> for BeginError {
    fn from(error: Error) -> Self {
        Self::Storage(error.into())
    }
}
