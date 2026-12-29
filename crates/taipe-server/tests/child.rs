//! A process run as the starter runs it, alone, to see what it refuses of
//! what it was handed.
//!
//! The descriptors a process inherits must lose `FD_CLOEXEC` before it is
//! spawned, and a process spawned meanwhile from any other thread inherits
//! them too. So this binary spawns nothing else, and runs one process at a
//! time.

use std::io::Write;
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::process::{Command, Stdio};
use std::sync::Mutex;

use rustix::fs::{MemfdFlags, SealFlags, fcntl_add_seals, memfd_create};
use rustix::io::{FdFlags, fcntl_setfd};
use taipe_metrics::MetricsPage;
use taipe_metrics::table::TABLE;
use tempfile::TempDir;

const BIN: &str = env!("CARGO_BIN_EXE_taipe-server");
/// The byte that tells a process to start, `Control::Start`.
const START: u8 = 1;
const ALL_SEALS: SealFlags = SealFlags::WRITE
    .union(SealFlags::GROW)
    .union(SealFlags::SHRINK)
    .union(SealFlags::SEAL);

/// Held while a process is spawned and runs, so that no two tests hand
/// descriptors at once.
static SPAWNING: Mutex<()> = Mutex::new(());

/// Returns a memfd holding `bytes`, sealed with `seals`.
fn memfd(bytes: &[u8], seals: SealFlags) -> OwnedFd {
    let fd = memfd_create("test", MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING).unwrap();
    let mut file = std::fs::File::from(fd);
    file.write_all(bytes).unwrap();
    let fd = OwnedFd::from(file);
    fcntl_add_seals(&fd, seals).unwrap();
    fd
}

/// Runs `role` as the starter does, handing it a configuration of its own,
/// its control channel, a metrics page and the descriptors `named`, with
/// `TAIPE_SERVER_KEY` unless `server_key` is false; starts it unless it
/// stopped before reading its control channel, then closes the channel, so
/// that a process still running stops; and returns what it wrote to
/// standard error by the time it exited, which it must do with a failure.
fn run_child(role: &str, named: Vec<(&str, OwnedFd)>, server_key: bool) -> String {
    run_child_with_page(
        role,
        MetricsPage::create(&TABLE).unwrap(),
        named,
        server_key,
    )
}

/// Runs `role` as [`run_child`] does, handing it `page` as its metrics page.
fn run_child_with_page(
    role: &str,
    page: OwnedFd,
    named: Vec<(&str, OwnedFd)>,
    server_key: bool,
) -> String {
    let dir = TempDir::new().unwrap();
    let data = dir.path().join("data");
    taipe_sqlite::Trees::of(&data).create().unwrap();
    std::fs::create_dir_all(data.join("tmp").join(hex::encode([3; 32])).join(role)).unwrap();
    let config = dir.path().join("server.toml");
    std::fs::write(
        &config,
        format!(
            "data = \"{}\"\nkey = \"server.key\"\n[log]\nformat = \"json\"\n\
             [ingest.worker]\nrules = []\n",
            data.display()
        ),
    )
    .unwrap();
    let (control, theirs) = UnixStream::pair().unwrap();
    let mut handed: Vec<(&str, OwnedFd)> = vec![
        ("control", OwnedFd::from(theirs)),
        (
            "config",
            OwnedFd::from(std::fs::File::open(&config).unwrap()),
        ),
        ("metrics", page),
        ("heartbeat", taipe_server::HeartbeatPage::create().unwrap()),
    ];
    handed.extend(named);
    let mut command = Command::new(BIN);
    command
        .args(["process", role])
        .env("TAIPE_STARTER", std::process::id().to_string())
        .env("TAIPE_INCARNATION", hex::encode([3; 32]))
        .env_remove("TAIPE_SERVER_KEY")
        .env_remove("TAIPE_RESTORE")
        .env_remove("TAIPE_BUILD_SHA256")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    if server_key {
        command.env("TAIPE_SERVER_KEY", hex::encode([9; 32]));
    }
    let spawning = SPAWNING
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let listed: Vec<String> = handed
        .iter()
        .map(|(name, fd)| {
            fcntl_setfd(fd, FdFlags::empty()).unwrap();
            format!("{name}:{}", fd.as_raw_fd())
        })
        .collect();
    let child = command.env("TAIPE_FDS", listed.join(",")).spawn().unwrap();
    drop(handed);
    if let Err(error) = (&control).write_all(&[START]) {
        assert_eq!(error.kind(), std::io::ErrorKind::BrokenPipe, "{error}");
    }
    drop(control);
    let ran = child.wait_with_output().unwrap();
    drop(spawning);
    assert!(!ran.status.success());
    String::from_utf8(ran.stderr).unwrap()
}

/// Returns each set of seals short of the starter's: each three of the
/// four, and none.
fn partial_seals() -> Vec<SealFlags> {
    let mut partial: Vec<SealFlags> = ALL_SEALS
        .iter()
        .map(|missing| ALL_SEALS.difference(missing))
        .collect();
    partial.push(SealFlags::empty());
    partial
}

/// Returns the descriptors that `role` takes before its group key `name`,
/// each as the starter makes it.
fn before_group_key(role: &'static str, name: &str) -> Vec<(&'static str, OwnedFd)> {
    let sealed = || memfd(&[5; 32], ALL_SEALS);
    let mut fds = match role {
        "ingest-worker" | "query-worker" => vec![
            (
                "topic-manifest",
                memfd(&taipe_metrics::TopicManifest::empty().encode(), ALL_SEALS),
            ),
            (
                "topic-metrics",
                taipe_metrics::TopicMetricsPage::create(
                    &taipe_metrics::topic::TOPIC_TABLE,
                    role,
                    0,
                )
                .unwrap(),
            ),
        ],
        _ => Vec::new(),
    };
    match (role, name) {
        ("ingest-acl", "voucher-key") => fds.push(("ticket-key", sealed())),
        ("ingest-key-holder", "ticket-key") => {
            fds.push(("key", memfd(&[7; 32], SealFlags::empty())));
        }
        ("ingest-key-holder", "connection-key-root") => {
            fds.push(("key", memfd(&[7; 32], SealFlags::empty())));
            fds.push(("ticket-key", sealed()));
        }
        ("ingest-worker" | "query-worker", "connection-key-root") => {
            fds.push(("voucher-key", sealed()));
        }
        _ => {}
    }
    fds
}

#[test]
fn each_process_handed_a_group_key_not_as_the_starter_makes_it_stops() {
    let keys = [
        ("ingest-acl", "ticket-key"),
        ("ingest-acl", "voucher-key"),
        ("ingest-key-holder", "ticket-key"),
        ("ingest-key-holder", "connection-key-root"),
        ("ingest-worker", "voucher-key"),
        ("ingest-worker", "connection-key-root"),
        ("query-worker", "voucher-key"),
        ("query-worker", "connection-key-root"),
    ];
    for (role, name) in keys {
        let size = format!("`{name}` is not of a size the starter makes it");
        let seals = format!("`{name}` is not sealed as the starter seals it");
        let mut cases = vec![
            (&[5; 31][..], ALL_SEALS, &size),
            (&[5; 33], ALL_SEALS, &size),
        ];
        cases.extend(
            partial_seals()
                .into_iter()
                .map(|partial| (&[5; 32][..], partial, &seals)),
        );
        for (key, sealed, error) in cases {
            let (_front, theirs) = UnixStream::pair().unwrap();
            let mut named = before_group_key(role, name);
            named.push(("front", OwnedFd::from(theirs)));
            named.push((name, memfd(key, sealed)));
            let reported = run_child(role, named, true);
            assert!(
                reported.contains(error.as_str()),
                "{role} {name} {sealed:?}: {reported}"
            );
        }
    }
}

#[test]
fn a_process_handed_a_metrics_page_not_as_the_starter_makes_it_stops() {
    let unsealed = memfd(&vec![0; TABLE.slots() * 8], SealFlags::empty());
    let smaller = memfd(&vec![0; TABLE.slots() * 8 - 8], ALL_SEALS);
    for (page, error) in [
        (unsealed, "the table is not sealed against resizing"),
        (smaller, "the table does not hold the slots asked for"),
    ] {
        let reported = run_child_with_page("admin", page, Vec::new(), true);
        assert!(
            reported.contains("the process did not start") && reported.contains(error),
            "{reported}"
        );
    }
}

#[test]
fn a_ticket_key_in_a_file_that_cannot_be_sealed_stops_a_key_holder() {
    let dir = TempDir::new().unwrap();
    let key = dir.path().join("key");
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&key)
        .unwrap();
    file.write_all(&[7; 32]).unwrap();
    let unsealable = dir.path().join("ticket-key");
    std::fs::write(&unsealable, [5; 32]).unwrap();
    let (_front, theirs) = UnixStream::pair().unwrap();
    let reported = run_child(
        "ingest-key-holder",
        vec![
            ("key", OwnedFd::from(std::fs::File::open(&key).unwrap())),
            ("front", OwnedFd::from(theirs)),
            (
                "ticket-key",
                OwnedFd::from(std::fs::File::open(&unsealable).unwrap()),
            ),
        ],
        true,
    );
    assert!(
        reported.contains("`ticket-key` is not sealed as the starter seals it"),
        "{reported}"
    );
}

#[test]
fn an_acl_server_without_the_servers_public_key_stops() {
    let (_front, theirs) = UnixStream::pair().unwrap();
    let reported = run_child(
        "query-acl",
        vec![
            ("front", OwnedFd::from(theirs)),
            ("ticket-key", memfd(&[5; 32], ALL_SEALS)),
            ("voucher-key", memfd(&[6; 32], ALL_SEALS)),
        ],
        false,
    );
    assert!(
        reported.contains("TAIPE_SERVER_KEY is not set as the starter sets it"),
        "{reported}"
    );
}

#[test]
fn a_front_handed_public_keys_not_as_the_starter_makes_them_stops() {
    let size = "`public-keys` is not of a size the starter makes it";
    let seals = "`public-keys` is not sealed as the starter seals it";
    let mut cases = vec![(&[][..], ALL_SEALS, size), (&[7; 33], ALL_SEALS, size)];
    cases.extend(
        partial_seals()
            .into_iter()
            .map(|partial| (&[7; 32][..], partial, seals)),
    );
    for (keys, sealed, error) in cases {
        let reported = run_child(
            "ingest-front",
            vec![("public-keys", memfd(keys, sealed))],
            true,
        );
        assert!(reported.contains(error), "{sealed:?}: {reported}");
    }
}

#[test]
fn a_metrics_server_handed_a_page_that_is_not_a_file_stops() {
    let (_page, theirs) = UnixStream::pair().unwrap();
    let reported = run_child(
        "metrics",
        vec![("metrics-starter", OwnedFd::from(theirs))],
        true,
    );
    assert!(
        reported.contains("descriptor metrics-starter is not a regular file"),
        "{reported}"
    );
}

#[test]
fn a_metrics_server_without_its_listener_stops() {
    let manifest = memfd(&taipe_metrics::TopicManifest::empty().encode(), ALL_SEALS);
    let reported = run_child("metrics", vec![("topic-manifest", manifest)], true);
    assert!(
        reported.contains("no descriptor named listener was inherited"),
        "{reported}"
    );
}

#[test]
fn a_metrics_server_without_the_builds_digest_stops() {
    let dir = TempDir::new().unwrap();
    let listener = UnixListener::bind(dir.path().join("metrics.sock")).unwrap();
    let manifest = memfd(&taipe_metrics::TopicManifest::empty().encode(), ALL_SEALS);
    let reported = run_child(
        "metrics",
        vec![
            ("topic-manifest", manifest),
            ("listener", OwnedFd::from(listener)),
        ],
        true,
    );
    assert!(
        reported.contains("TAIPE_BUILD_SHA256 is not set as the starter sets it"),
        "{reported}"
    );
}

#[test]
fn a_metrics_server_handed_bad_topic_manifest_or_topic_page_stops() {
    let empty = taipe_metrics::TopicManifest::empty().encode();
    for partial in partial_seals() {
        let reported = run_child(
            "metrics",
            vec![("topic-manifest", memfd(&empty, partial))],
            true,
        );
        assert!(
            reported.contains("`topic-manifest` is not sealed as the starter seals it"),
            "{partial:?}: {reported}"
        );
    }

    let oversized = memfd(
        &vec![0; taipe_metrics::TopicManifest::MAX_BYTES + 1],
        ALL_SEALS,
    );
    let reported = run_child("metrics", vec![("topic-manifest", oversized)], true);
    assert!(
        reported.contains("`topic-manifest` is not of a size the starter makes it"),
        "{reported}"
    );

    let corrupt = memfd(&[1, 0, 0, 0], ALL_SEALS);
    let reported = run_child("metrics", vec![("topic-manifest", corrupt)], true);
    assert!(
        reported.contains("cannot read the topic manifest"),
        "{reported}"
    );

    let too_many_entries: Vec<taipe_metrics::TopicEntry> = (0..65u8)
        .map(|i| taipe_metrics::TopicEntry {
            id: [i; 16],
            name: format!("t{i}"),
        })
        .collect();
    let too_many = taipe_metrics::TopicManifest::new(too_many_entries)
        .unwrap()
        .encode();
    let reported = run_child(
        "metrics",
        vec![("topic-manifest", memfd(&too_many, ALL_SEALS))],
        true,
    );
    assert!(
        reported.contains("`topic-manifest` is not of a size the starter makes it"),
        "{reported}"
    );

    let unknown_owner = run_child(
        "metrics",
        vec![
            ("topic-manifest", memfd(&empty, ALL_SEALS)),
            ("topic-metrics-verifier", memfd(&[0; 16], ALL_SEALS)),
        ],
        true,
    );
    assert!(
        unknown_owner.contains("unknown per-topic metrics owner `verifier`"),
        "{unknown_owner}"
    );

    let wrong_size_page = run_child(
        "metrics",
        vec![
            ("topic-manifest", memfd(&empty, ALL_SEALS)),
            ("topic-metrics-starter", memfd(&[0; 8], ALL_SEALS)),
        ],
        true,
    );
    assert!(
        wrong_size_page.contains("the table does not hold the slots asked for"),
        "{wrong_size_page}"
    );
}

#[test]
fn a_topic_metrics_owner_handed_bad_topic_manifest_or_topic_page_stops() {
    let empty = taipe_metrics::TopicManifest::empty().encode();
    let too_many_entries: Vec<taipe_metrics::TopicEntry> = (0..65u8)
        .map(|i| taipe_metrics::TopicEntry {
            id: [i; 16],
            name: format!("t{i}"),
        })
        .collect();
    let too_many = taipe_metrics::TopicManifest::new(too_many_entries)
        .unwrap()
        .encode();

    for role in ["ingest-worker", "indexer", "query-worker"] {
        for partial in partial_seals() {
            let reported = run_child(role, vec![("topic-manifest", memfd(&empty, partial))], true);
            assert!(
                reported.contains("`topic-manifest` is not sealed as the starter seals it"),
                "{role} {partial:?}: {reported}"
            );
        }

        let oversized = memfd(
            &vec![0; taipe_metrics::TopicManifest::MAX_BYTES + 1],
            ALL_SEALS,
        );
        let reported = run_child(role, vec![("topic-manifest", oversized)], true);
        assert!(
            reported.contains("`topic-manifest` is not of a size the starter makes it"),
            "{role}: {reported}"
        );

        let corrupt = memfd(&[1, 0, 0, 0], ALL_SEALS);
        let reported = run_child(role, vec![("topic-manifest", corrupt)], true);
        assert!(
            reported.contains("cannot read the topic manifest"),
            "{role}: {reported}"
        );

        let reported = run_child(
            role,
            vec![("topic-manifest", memfd(&too_many, ALL_SEALS))],
            true,
        );
        assert!(
            reported.contains("`topic-manifest` is not of a size the starter makes it"),
            "{role}: {reported}"
        );

        let unsealed_slots = taipe_metrics::topic::TOPIC_TABLE.slots_for(role) * 8;
        let reported = run_child(
            role,
            vec![
                ("topic-manifest", memfd(&empty, ALL_SEALS)),
                (
                    "topic-metrics",
                    memfd(&vec![0; unsealed_slots], SealFlags::empty()),
                ),
            ],
            true,
        );
        assert!(
            reported.contains("the table is not sealed against resizing"),
            "{role}: {reported}"
        );

        let reported = run_child(
            role,
            vec![
                ("topic-manifest", memfd(&empty, ALL_SEALS)),
                ("topic-metrics", memfd(&[0; 8], ALL_SEALS)),
            ],
            true,
        );
        assert!(
            reported.contains("the table does not hold the slots asked for"),
            "{role}: {reported}"
        );
    }
}

#[test]
fn a_process_without_its_descriptors_listed_stops() {
    let spawning = SPAWNING
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let ran = Command::new(BIN)
        .args(["process", "metrics"])
        .env_remove("TAIPE_FDS")
        .stdin(Stdio::null())
        .output()
        .unwrap();
    drop(spawning);
    assert!(!ran.status.success());
    let reported = String::from_utf8(ran.stderr).unwrap();
    assert!(
        reported.contains("TAIPE_FDS is not a list of names and descriptors"),
        "{reported}"
    );
}

fn max_bytes_manifest() -> (taipe_metrics::TopicManifest, Vec<u8>) {
    let entries: Vec<taipe_metrics::TopicEntry> = (0..taipe_metrics::TopicManifest::MAX_TOPICS)
        .map(|i| {
            #[expect(clippy::cast_possible_truncation)]
            let byte = i as u8;
            let name = format!(
                "{i:03}-{}",
                "x".repeat(taipe_metrics::TopicManifest::MAX_NAME_BYTES - 4)
            );
            assert_eq!(name.len(), taipe_metrics::TopicManifest::MAX_NAME_BYTES);
            taipe_metrics::TopicEntry {
                id: [byte; 16],
                name,
            }
        })
        .collect();
    let manifest = taipe_metrics::TopicManifest::new(entries).unwrap();
    let encoded = manifest.encode();
    assert_eq!(encoded.len(), taipe_metrics::TopicManifest::MAX_BYTES);
    (manifest, encoded)
}

#[test]
fn a_metrics_server_accepts_a_max_bytes_topic_manifest() {
    use std::io::Read as _;
    use std::time::Duration;

    let (manifest, encoded) = max_bytes_manifest();
    let dir = TempDir::new().unwrap();
    let data = dir.path().join("data");
    taipe_sqlite::Trees::of(&data).create().unwrap();
    std::fs::create_dir_all(data.join("tmp").join(hex::encode([3; 32])).join("metrics")).unwrap();
    let config = dir.path().join("server.toml");
    std::fs::write(
        &config,
        format!(
            "data = \"{}\"\nkey = \"server.key\"\n[log]\nformat = \"json\"\n\
             [starter]\nmetrics_max_topics = {}\n\
             [ingest.worker]\nrules = []\n",
            data.display(),
            taipe_metrics::TopicManifest::MAX_TOPICS,
        ),
    )
    .unwrap();
    let socket_path = dir.path().join("metrics.sock");
    let listener = UnixListener::bind(&socket_path).unwrap();
    let starter_page = taipe_metrics::TopicMetricsPage::create(
        &taipe_metrics::topic::TOPIC_TABLE,
        "starter",
        manifest.len(),
    )
    .unwrap();
    let starter_page_ro = OwnedFd::from(
        std::fs::File::open(format!("/proc/self/fd/{}", starter_page.as_raw_fd())).unwrap(),
    );

    let (control, theirs) = UnixStream::pair().unwrap();
    let handed: Vec<(&str, OwnedFd)> = vec![
        ("control", OwnedFd::from(theirs)),
        (
            "config",
            OwnedFd::from(std::fs::File::open(&config).unwrap()),
        ),
        ("metrics", MetricsPage::create(&TABLE).unwrap()),
        ("heartbeat", taipe_server::HeartbeatPage::create().unwrap()),
        ("listener", OwnedFd::from(listener)),
        ("topic-manifest", memfd(&encoded, ALL_SEALS)),
        ("topic-metrics-starter", starter_page_ro),
    ];

    let mut command = Command::new(BIN);
    command
        .args(["process", "metrics"])
        .env("TAIPE_STARTER", std::process::id().to_string())
        .env("TAIPE_INCARNATION", hex::encode([3; 32]))
        .env("TAIPE_BUILD_SHA256", hex::encode([4; 32]))
        .env_remove("TAIPE_SERVER_KEY")
        .env_remove("TAIPE_RESTORE")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());

    let spawning = SPAWNING
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let listed: Vec<String> = handed
        .iter()
        .map(|(name, fd)| {
            fcntl_setfd(fd, FdFlags::empty()).unwrap();
            format!("{name}:{}", fd.as_raw_fd())
        })
        .collect();
    let child = command.env("TAIPE_FDS", listed.join(",")).spawn().unwrap();
    drop(handed);
    (&control).write_all(&[START]).unwrap();

    let mut client = UnixStream::connect(&socket_path).unwrap();
    client
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    client
        .write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .unwrap();
    let mut response = Vec::new();
    client.read_to_end(&mut response).unwrap();
    drop(client);
    drop(control);
    let ran = child.wait_with_output().unwrap();
    drop(spawning);

    assert!(
        ran.status.success(),
        "{}",
        String::from_utf8_lossy(&ran.stderr)
    );
    let decoded = taipe_metrics::ResponseDecoder::decode_all(&response, 4 << 20).unwrap();
    assert_eq!(decoded.status, 200);
    let body = String::from_utf8(decoded.body).unwrap();
    for entry in manifest.entries() {
        let expected = format!(
            "taipe_topic_info{{topic=\"{}\",name=\"{}\"}} 1",
            hex::encode(entry.id),
            entry.name
        );
        assert!(
            body.lines().any(|line| line == expected),
            "missing {expected}"
        );
    }
}
