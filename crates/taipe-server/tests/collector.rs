//! The collector against the server as it runs: its upload over Noise,
//! and a Claude Code tree collected, resumed and fenced.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::time::Duration;

use taipe_client::Credential;
use taipe_collector::{
    Harness, Ingestion, RootConfig, RootName, Roots, Server as Upload, Upload as _, UploadError,
};
use taipe_core::log::{Kept, LogRead, Lsn, ReadLimit};
use taipe_sqlite::{SqliteReader, log_path};
use tempfile::TempDir;
use zeroize::Zeroizing;

mod support;

use support::{Server, TOPIC, WRITER_KEY, register};

/// A server running on a data directory where [`support::WRITER`] may
/// write, and the credential it writes with.
fn served(dir: &Path) -> (Server, Credential) {
    fs::create_dir(dir.join("data")).unwrap();
    register(dir);
    let server = Server::start(dir, "");
    let credential = Credential {
        private_key: Zeroizing::new(WRITER_KEY),
        server_key: server.public(),
    };
    (server, credential)
}

async fn connect(server: &Server, credential: Credential) -> Upload {
    Upload::connect(vec![server.address("ingest")], credential)
        .await
        .unwrap()
}

/// Returns what the topic's log holds, as (stream, generation, text).
fn stored(dir: &Path) -> Vec<(String, u32, String)> {
    SqliteReader::open(log_path(&dir.join("data"), TOPIC))
        .unwrap()
        .read(Lsn(0), ReadLimit::UNLIMITED)
        .unwrap()
        .into_iter()
        .map(|entry| {
            let Kept::Whole(bytes) = entry.kept else {
                panic!("a stub")
            };
            (
                entry.stream.path.display().to_string(),
                entry.generation,
                String::from_utf8(bytes.to_vec()).unwrap(),
            )
        })
        .collect()
}

/// Runs the collector over `tree` for `long`.
async fn collect(server: &Server, credential: Credential, tree: &Path, long: Duration) {
    let mut upload = connect(server, credential).await;
    let roots = Roots::open(
        &[RootConfig {
            name: RootName::try_from("claude".to_owned()).unwrap(),
            path: tree.to_owned(),
            harness: Harness::ClaudeCode,
        }],
        Duration::from_secs(3600),
    )
    .unwrap();
    let mut ingestion = Ingestion::new(&mut upload).unwrap();
    let ran = compio::time::timeout(long, ingestion.run(Box::new(roots))).await;
    assert!(ran.is_err(), "the collector stopped: {ran:?}");
}

#[compio::test]
async fn the_server_is_an_upload() {
    let dir = TempDir::new().unwrap();
    let (server, credential) = served(dir.path());
    let mut upload = connect(&server, credential).await;
    taipe_collector::conformance::run(&mut upload).await;
}

#[compio::test]
async fn a_tree_is_collected_and_a_restart_resumes_where_it_left_off() {
    let dir = TempDir::new().unwrap();
    let tree = TempDir::new().unwrap();
    let (server, credential) = served(dir.path());
    let transcript = tree.path().join("p/s.jsonl");
    fs::create_dir_all(tree.path().join("p/s/tool-results")).unwrap();
    fs::write(&transcript, "{\"a\":1}\n{\"b\":2}\n").unwrap();
    fs::write(tree.path().join("p/s/tool-results/t.txt"), "output").unwrap();

    let again = Credential {
        private_key: credential.private_key.clone(),
        server_key: credential.server_key,
    };
    collect(&server, credential, tree.path(), Duration::from_secs(4)).await;
    let mut first = stored(dir.path());
    first.sort();
    assert_eq!(
        first,
        [
            ("claude/p/s.jsonl".into(), 0, "{\"a\":1}\n".into()),
            ("claude/p/s.jsonl".into(), 0, "{\"b\":2}\n".into()),
            ("claude/p/s/tool-results/t.txt".into(), 0, "output".into()),
        ]
    );

    let mut file = OpenOptions::new().append(true).open(&transcript).unwrap();
    file.write_all(b"{\"c\":3}\n").unwrap();
    collect(&server, again, tree.path(), Duration::from_secs(1)).await;
    let after = stored(dir.path());
    assert_eq!(after.len(), 4, "{after:?}");
    assert_eq!(
        after[3],
        ("claude/p/s.jsonl".into(), 0, "{\"c\":3}\n".into())
    );
}

#[compio::test]
async fn a_second_connection_of_an_identity_fences_the_first() {
    let dir = TempDir::new().unwrap();
    let (server, credential) = served(dir.path());
    let again = Credential {
        private_key: credential.private_key.clone(),
        server_key: credential.server_key,
    };
    let mut first = connect(&server, credential).await;
    let _second = connect(&server, again).await;
    first.head(Path::new("claude/p/s.jsonl")).unwrap();
    assert!(matches!(first.answer().await, Err(UploadError::Fenced)));
}
