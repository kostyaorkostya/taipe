//! Each case runs in a fresh copy of this binary, as the spill applies to a
//! whole process and only before it opens a database, and the harness's
//! threads would make setting it refuse.

use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};
use std::sync::mpsc;
use std::thread;

use rusqlite::Connection;
use taipe_sqlite::spill_statement_journals_past;

const CASE_VAR: &str = "TAIPE_SPILL_CASE";

type Case = fn(&Path);

const CASES: &[(&str, Case)] = &[
    (
        "a_spill_of_zero_sends_a_statement_journal_to_a_file",
        zero_spill,
    ),
    (
        "statement_journals_stay_in_memory_by_default",
        default_spill,
    ),
    (
        "the_spill_is_refused_while_another_thread_runs",
        another_thread,
    ),
    ("the_spill_is_refused_once_a_database_is_open", after_open),
];

fn main() -> ExitCode {
    if let Ok(name) = env::var(CASE_VAR) {
        let (_, case) = CASES.iter().find(|(case, _)| *case == name).unwrap();
        case(&PathBuf::from(env::var_os("SQLITE_TMPDIR").unwrap()));
        return ExitCode::SUCCESS;
    }
    let mut failed = 0;
    for (name, _) in CASES {
        let temp = tempfile::tempdir().unwrap();
        let status = Command::new(env::current_exe().unwrap())
            .env(CASE_VAR, name)
            .env("SQLITE_TMPDIR", temp.path())
            .status()
            .unwrap();
        let outcome = if status.success() { "ok" } else { "FAILED" };
        println!("test {name} ... {outcome}");
        failed += usize::from(!status.success());
    }
    if failed == 0 {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

/// Runs a statement that needs a statement journal inside a transaction,
/// and returns how many of this process's descriptors are files in `temp`
/// while the transaction is open.
fn journal_files(temp: &Path) -> usize {
    let dir = tempfile::tempdir().unwrap();
    let mut conn = Connection::open(dir.path().join("db")).unwrap();
    conn.execute_batch(
        "CREATE TABLE t (v TEXT UNIQUE);
         INSERT INTO t VALUES ('a'), ('b'), ('c');",
    )
    .unwrap();
    let tx = conn.transaction().unwrap();
    tx.execute("INSERT INTO t VALUES ('d')", []).unwrap();
    tx.execute("UPDATE t SET v = v || 'x'", []).unwrap();
    let held = fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(|entry| fs::read_link(entry.unwrap().path()).ok())
        .filter(|target| target.starts_with(temp))
        .count();
    tx.commit().unwrap();
    held
}

fn zero_spill(temp: &Path) {
    spill_statement_journals_past(0).unwrap();
    assert_eq!(journal_files(temp), 1);
}

fn default_spill(temp: &Path) {
    assert_eq!(journal_files(temp), 0);
}

fn another_thread(_: &Path) {
    let (stop, stopped) = mpsc::channel::<()>();
    let other = thread::spawn(move || stopped.recv());
    let error = spill_statement_journals_past(0).unwrap_err();
    assert!(error.to_string().contains("2 threads"), "{error}");
    drop(stop);
    let _ = other.join();
}

fn after_open(_: &Path) {
    let _conn = Connection::open_in_memory().unwrap();
    let error = spill_statement_journals_past(0).unwrap_err();
    assert!(error.to_string().contains("spill"), "{error}");
}
