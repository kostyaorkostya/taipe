//! Beats from within SQLite's statements, through its progress handler.

use std::ffi::c_int;
use std::sync::Arc;

use rusqlite::Connection;
use taipe_core::Beat;

/// How many SQLite VM instructions run between two calls of a connection's
/// progress handler.
pub(crate) const PROGRESS_OPS: c_int = 1000;

/// A beat no one listens to.
pub(crate) fn unheard() -> Arc<dyn Beat + Send + Sync> {
    Arc::new(())
}

/// Has every statement `conn` runs beat `beat` every [`PROGRESS_OPS`]
/// instructions, on the thread that steps it.
pub(crate) fn beat_with(
    conn: &mut Connection,
    beat: Arc<dyn Beat + Send + Sync>,
) -> rusqlite::Result<()> {
    conn.progress_handler(
        PROGRESS_OPS,
        Some(move || {
            beat.beat();
            false
        }),
    )
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;

    #[derive(Default)]
    struct Counting(AtomicU64);

    impl Beat for Counting {
        fn beat(&self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn a_statement_beats_every_progress_ops_instructions_it_runs() {
        let mut conn = Connection::open_in_memory().unwrap();
        let counting = Arc::new(Counting::default());
        beat_with(
            &mut conn,
            Arc::clone(&counting) as Arc<dyn Beat + Send + Sync>,
        )
        .unwrap();
        let rows: i64 = conn
            .query_row(
                "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 100000)
                 SELECT count(*) FROM c",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(rows, 100_000);
        assert!(counting.0.load(Ordering::Relaxed) >= 100);
    }
}
