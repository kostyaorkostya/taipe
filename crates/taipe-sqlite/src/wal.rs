//! Sharing a WAL database between its writer and readers that may not write
//! where it lives.

use std::ffi::c_int;
use std::fmt::Write as _;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::thread;
use std::time::Duration;

use rusqlite::{Connection, OpenFlags, ffi};
use taipe_core::log::StorageError;
use taipe_core::search::SearchError;

use crate::error::{Error, Result};

const RECOVERY_RETRIES: u32 = 100;

/// A quarter of SQLite's default, as a process holds a reader per topic it
/// reads.
const READER_CACHE_KIB: i64 = 512;

/// Keeps the database's `-wal` and `-shm` files when its last connection
/// closes: readers cannot create them, and cannot open the database without
/// them.
#[allow(unsafe_code)]
pub(crate) fn persist_wal(conn: &Connection) -> Result<()> {
    let mut persist: c_int = 1;
    // SAFETY: the handle is valid while `conn` lives, the schema name is
    // NUL-terminated, and SQLITE_FCNTL_PERSIST_WAL reads and writes one
    // `c_int` through its argument.
    let code = unsafe {
        ffi::sqlite3_file_control(
            conn.handle(),
            c"main".as_ptr(),
            ffi::SQLITE_FCNTL_PERSIST_WAL,
            (&raw mut persist).cast(),
        )
    };
    if code == ffi::SQLITE_OK {
        Ok(())
    } else {
        Err(rusqlite::Error::SqliteFailure(ffi::Error::new(code), None).into())
    }
}

/// Keeps up to `bytes` of each statement journal of this process in memory,
/// at most `i32::MAX`, before it goes to a file in SQLite's temporary
/// directory; 0 sends every one to a file. Applies to the whole process,
/// and only while it has one thread and has opened no database.
///
/// # Errors
///
/// Returns an error unless the process has one thread, and SQLite's error
/// once a database has been opened.
#[allow(unsafe_code)]
pub fn spill_statement_journals_past(bytes: u32) -> Result<(), StorageError> {
    let threads = std::fs::read_dir("/proc/self/task")
        .map_err(|error| StorageError::new(format!("cannot count threads: {error}")))?
        .count();
    if threads != 1 {
        return Err(StorageError::new(format!(
            "cannot set the statement journal's spill with {threads} threads running"
        )));
    }
    let bytes = c_int::try_from(bytes).unwrap_or(c_int::MAX);
    // SAFETY: SQLITE_CONFIG_STMTJRNL_SPILL reads one `int` argument; no
    // other thread runs to call into SQLite meanwhile, which
    // `sqlite3_config` requires; and it refuses the option once SQLite is
    // initialized.
    let code = unsafe { ffi::sqlite3_config(ffi::SQLITE_CONFIG_STMTJRNL_SPILL, bytes) };
    if code == ffi::SQLITE_OK {
        Ok(())
    } else {
        Err(StorageError::new(format!(
            "cannot set the statement journal's spill: {}",
            ffi::Error::new(code)
        )))
    }
}

/// Opens the database at `path` read-only, mapping its WAL index read-only
/// too, so that the reader needs no write access to the database's
/// directory as long as its `-wal` and `-shm` files exist.
pub(crate) fn open_reader(path: &Path) -> Result<Connection> {
    let conn = Connection::open_with_flags(
        uri(path),
        OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_URI
            | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    conn.pragma_update(None, "cache_size", -READER_CACHE_KIB)?;
    Ok(conn)
}

fn uri(path: &Path) -> String {
    let mut uri = String::from("file:");
    for &byte in path.as_os_str().as_bytes() {
        if byte.is_ascii_alphanumeric() || b"-._~/".contains(&byte) {
            uri.push(char::from(byte));
        } else {
            let _ = write!(uri, "%{byte:02X}");
        }
    }
    uri.push_str("?readonly_shm=1");
    uri
}

/// Runs `read` again while it fails with `SQLITE_READONLY_RECOVERY`.
///
/// A reader whose WAL index is read-only fails that way, without waiting,
/// when it finds the writer updating the index's header (`walIndexReadHdr`
/// in SQLite's wal.c); reading again sees the finished header. A WAL left
/// for recovery by a crashed writer fails until a writer opens it, so the
/// retries are bounded.
pub(crate) fn retry_recovery<T, E: StorageFailure>(
    mut read: impl FnMut() -> Result<T, E>,
) -> Result<T, E> {
    let mut retries = 0;
    loop {
        match read() {
            Err(error)
                if retries < RECOVERY_RETRIES
                    && error.sqlite().is_some_and(Error::needs_recovery) =>
            {
                retries += 1;
                thread::sleep(Duration::from_millis(1));
            }
            result => return result,
        }
    }
}

/// An error that may be the store's own.
pub(crate) trait StorageFailure {
    fn storage(&self) -> Option<&StorageError>;

    /// Returns the error SQLite failed with, if it is one.
    fn sqlite(&self) -> Option<&Error> {
        self.storage()?.get_ref().downcast_ref()
    }
}

impl StorageFailure for StorageError {
    fn storage(&self) -> Option<&StorageError> {
        Some(self)
    }
}

impl StorageFailure for SearchError {
    fn storage(&self) -> Option<&StorageError> {
        match self {
            SearchError::Storage(error) => Some(error),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use rusqlite::Connection;

    use super::{READER_CACHE_KIB, open_reader, uri};

    #[test]
    fn a_reader_holds_a_small_page_cache() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("log.db");
        let writer = Connection::open(&path).unwrap();
        writer
            .execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t (x);")
            .unwrap();
        let reader = open_reader(&path).unwrap();
        let cache: i64 = reader
            .pragma_query_value(None, "cache_size", |row| row.get(0))
            .unwrap();
        assert_eq!(cache, -READER_CACHE_KIB);
    }

    #[test]
    fn a_path_becomes_a_uri_that_names_only_it() {
        assert_eq!(
            uri(Path::new("/data/logs/ab-01/log.db")),
            "file:/data/logs/ab-01/log.db?readonly_shm=1"
        );
        assert_eq!(
            uri(Path::new("/d a/t?x#y%z/log.db")),
            "file:/d%20a/t%3Fx%23y%25z/log.db?readonly_shm=1"
        );
    }
}
