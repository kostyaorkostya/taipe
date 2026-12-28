use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::Path;
use std::str::FromStr;

use bytes::Bytes;
use rusqlite::Connection;
use taipe_core::index::{
    Checkpoint, DocId, DocKey, EntryResolution, HandlePrefix, Header, IndexRead, Kind, Link,
    RefPrefix, SessionHandle, SessionRow, Timestamp,
};
use taipe_core::log::{
    Digest, End, Harness, IdentityId, Kept, LogRead, Lsn, Problem, ProblemKind, ReadLimit, Scrub,
    StreamId, TopicId, section, stub,
};
use taipe_core::registry::{
    Audited, Capabilities, Change, PublicKey, RegistryRead, RegistryWrite, TopicState,
};
use taipe_core::search::{Counts, Filter, Interrupt, Order, PlainSeal, Query, Search};
use taipe_sqlite::{
    FORMAT, SqliteIndex, SqliteIndexReader, SqliteLog, SqliteReader, SqliteRegistry,
    SqliteRegistryReader, Trees, control_path,
};
use tempfile::TempDir;

const TOPIC_LIVE: TopicId = TopicId([0x11; 16]);
const TOPIC_ARCHIVED: TopicId = TopicId([0x22; 16]);
const TOPIC_DELETED: TopicId = TopicId([0x33; 16]);

const ID_WRITER: IdentityId = IdentityId([0x41; 16]);
const ID_READER: IdentityId = IdentityId([0x42; 16]);
const ID_REVOKED: IdentityId = IdentityId([0x43; 16]);

const KEY_WRITER: PublicKey = PublicKey([0x51; 32]);
const KEY_READER: PublicKey = PublicKey([0x52; 32]);
const KEY_REVOKED: PublicKey = PublicKey([0x53; 32]);

const LINE_CEILING: u64 = 1 << 20;

const FROZEN_CONTROL_DB: &[u8] = include_bytes!("fixtures/v1/control.db");
const FROZEN_LOG_DB: &[u8] = include_bytes!("fixtures/v1/log.db");
const FROZEN_INDEX_DB: &[u8] = include_bytes!("fixtures/v1/index.db");

const CONTROL_APP_ID: i32 = i32::from_be_bytes(*b"tpct");
const LOG_APP_ID: i32 = i32::from_be_bytes(*b"tplg");
const INDEX_APP_ID: i32 = i32::from_be_bytes(*b"tpix");

const CONTROL_SCHEMA: &[(&str, &str, &str, &str)] = &[
    (
        "index",
        "live_identity_names",
        "identities",
        "CREATE UNIQUE INDEX live_identity_names ON identities (name) WHERE revoked = 0",
    ),
    (
        "index",
        "undeleted_topic_names",
        "topics",
        "CREATE UNIQUE INDEX undeleted_topic_names ON topics (name) WHERE state != 2",
    ),
    (
        "table",
        "allowances",
        "allowances",
        "CREATE TABLE allowances ( identity BLOB NOT NULL REFERENCES identities (id), topic BLOB NOT NULL REFERENCES topics (id), can_read INTEGER NOT NULL CHECK (can_read IN (0, 1)), can_search INTEGER NOT NULL CHECK (can_search IN (0, 1)), CHECK (can_read = 1 OR can_search = 1), PRIMARY KEY (identity, topic) ) STRICT, WITHOUT ROWID",
    ),
    (
        "table",
        "audit",
        "audit",
        "CREATE TABLE audit ( seq INTEGER PRIMARY KEY, at INTEGER NOT NULL, uid INTEGER CHECK (uid BETWEEN 0 AND 4294967295), kind INTEGER NOT NULL CHECK (kind BETWEEN 0 AND 8), topic BLOB, lsn INTEGER, topic_chain BLOB CHECK (length(topic_chain) = 32), identity BLOB, name TEXT, public_key BLOB, can_read INTEGER, can_search INTEGER, list INTEGER ) STRICT",
    ),
    (
        "table",
        "audit_allowances",
        "audit_allowances",
        "CREATE TABLE audit_allowances ( seq INTEGER NOT NULL REFERENCES audit (seq), topic BLOB NOT NULL CHECK (length(topic) = 16), can_read INTEGER NOT NULL CHECK (can_read IN (0, 1)), can_search INTEGER NOT NULL CHECK (can_search IN (0, 1)), PRIMARY KEY (seq, topic) ) STRICT, WITHOUT ROWID",
    ),
    (
        "table",
        "identities",
        "identities",
        "CREATE TABLE identities ( id BLOB PRIMARY KEY CHECK (length(id) = 16), name TEXT NOT NULL, public_key BLOB NOT NULL UNIQUE CHECK (length(public_key) = 32), write_topic BLOB REFERENCES topics (id), list INTEGER NOT NULL CHECK (list IN (0, 1)), revoked INTEGER NOT NULL CHECK (revoked IN (0, 1)), CHECK (write_topic IS NULL OR list = 0) ) STRICT, WITHOUT ROWID",
    ),
    (
        "table",
        "operation",
        "operation",
        "CREATE TABLE operation ( only INTEGER PRIMARY KEY CHECK (only = 0), id BLOB NOT NULL CHECK (length(id) = 16), kind INTEGER NOT NULL CHECK (kind IN (0, 1, 2, 3)), topic BLOB CHECK (length(topic) = 16), CHECK ((kind IN (2, 3)) = (topic IS NOT NULL)) ) STRICT",
    ),
    (
        "table",
        "restore",
        "restore",
        "CREATE TABLE restore ( only INTEGER PRIMARY KEY CHECK (only = 0), id BLOB NOT NULL CHECK (length(id) = 16), replay_ended INTEGER NOT NULL CHECK (replay_ended IN (0, 1)) ) STRICT",
    ),
    (
        "table",
        "topics",
        "topics",
        "CREATE TABLE topics ( id BLOB PRIMARY KEY CHECK (length(id) = 16), name TEXT NOT NULL, state INTEGER NOT NULL CHECK (state IN (0, 1, 2)), archived_lsn INTEGER, archived_chain BLOB CHECK (length(archived_chain) = 32), CHECK ((archived_lsn IS NULL) = (archived_chain IS NULL) AND (state != 1 OR archived_lsn IS NOT NULL) AND (state != 2 OR archived_lsn IS NULL)) ) STRICT, WITHOUT ROWID",
    ),
];

const LOG_SCHEMA: &[(&str, &str, &str, &str)] = &[
    (
        "table",
        "dictionaries",
        "dictionaries",
        "CREATE TABLE dictionaries ( id INTEGER PRIMARY KEY, trained INTEGER NOT NULL UNIQUE, bytes BLOB NOT NULL, digest BLOB NOT NULL CHECK (length(digest) = 32) ) STRICT",
    ),
    (
        "table",
        "entries",
        "entries",
        "CREATE TABLE entries ( lsn INTEGER PRIMARY KEY, stream INTEGER NOT NULL, generation INTEGER NOT NULL, seq INTEGER NOT NULL, offset INTEGER NOT NULL, len INTEGER NOT NULL, harness INTEGER NOT NULL REFERENCES harnesses (id), stored INTEGER NOT NULL, digest BLOB NOT NULL, stored_digest BLOB, topic_chain BLOB NOT NULL, codec INTEGER, dictionary INTEGER REFERENCES dictionaries (id), bytes BLOB, suffix_len INTEGER, redacted_len INTEGER, chaining_values BLOB, CHECK (dictionary IS NULL OR codec = 1), CHECK ((codec IS NULL) = (bytes IS NULL)), CHECK (bytes IS NOT NULL OR (suffix_len IS NULL AND chaining_values IS NULL)), CHECK (chaining_values IS NULL OR (length(chaining_values) > 0 AND length(chaining_values) % 32 = 0)), CHECK ((chaining_values IS NOT NULL) = (suffix_len IS NOT NULL AND redacted_len IS NULL)), FOREIGN KEY (stream, generation) REFERENCES heads (stream, generation), UNIQUE (stream, generation, seq), UNIQUE (stream, generation, offset) ) STRICT",
    ),
    (
        "table",
        "harnesses",
        "harnesses",
        "CREATE TABLE harnesses ( id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE ) STRICT",
    ),
    (
        "table",
        "heads",
        "heads",
        "CREATE TABLE heads ( stream INTEGER NOT NULL REFERENCES streams (id), generation INTEGER NOT NULL, end INTEGER NOT NULL, seq INTEGER NOT NULL, chain BLOB NOT NULL, appended INTEGER NOT NULL, PRIMARY KEY (stream, generation) ) STRICT, WITHOUT ROWID",
    ),
    (
        "table",
        "streams",
        "streams",
        "CREATE TABLE streams ( id INTEGER PRIMARY KEY, identity BLOB NOT NULL CHECK (length(identity) = 16), path BLOB NOT NULL, UNIQUE (identity, path) ) STRICT",
    ),
    (
        "table",
        "topic",
        "topic",
        "CREATE TABLE topic ( id BLOB NOT NULL CHECK (length(id) = 16), trainable INTEGER NOT NULL DEFAULT 0, stopped_lsn INTEGER, stopped_chain BLOB CHECK (length(stopped_chain) = 32), stopped_operation BLOB CHECK (length(stopped_operation) = 16), CHECK ((stopped_lsn IS NULL) = (stopped_chain IS NULL) AND (stopped_lsn IS NULL) = (stopped_operation IS NULL)) ) STRICT",
    ),
];

const INDEX_SCHEMA: &[(&str, &str, &str, &str)] = &[
    (
        "index",
        "checkpoints_refs",
        "checkpoints",
        "CREATE INDEX checkpoints_refs ON checkpoints (substr(topic_chain, 1, 4))",
    ),
    (
        "index",
        "docs_calls",
        "docs",
        "CREATE INDEX docs_calls ON docs (session, call, lsn, n) WHERE kind = 2",
    ),
    (
        "index",
        "docs_mains",
        "docs",
        "CREATE INDEX docs_mains ON docs (main, ifnull(ts, -9223372036854775807 - 1), lsn, n)",
    ),
    (
        "index",
        "docs_sessions",
        "docs",
        "CREATE INDEX docs_sessions ON docs (session, ifnull(ts, -9223372036854775807 - 1), lsn, n)",
    ),
    (
        "index",
        "docs_time",
        "docs",
        "CREATE INDEX docs_time ON docs (ifnull(ts, -9223372036854775807 - 1), lsn, n)",
    ),
    (
        "index",
        "links_lsns",
        "links",
        "CREATE INDEX links_lsns ON links (lsn)",
    ),
    (
        "index",
        "links_parents",
        "links",
        "CREATE INDEX links_parents ON links (parent)",
    ),
    (
        "table",
        "checkpoints",
        "checkpoints",
        "CREATE TABLE checkpoints ( lsn INTEGER PRIMARY KEY, topic_chain BLOB NOT NULL ) STRICT",
    ),
    (
        "table",
        "dictionaries",
        "dictionaries",
        "CREATE TABLE dictionaries ( id INTEGER PRIMARY KEY, trained INTEGER NOT NULL UNIQUE, digest BLOB NOT NULL CHECK (length(digest) = 32), bytes BLOB NOT NULL ) STRICT",
    ),
    (
        "table",
        "docs",
        "docs",
        "CREATE TABLE docs ( id INTEGER PRIMARY KEY, lsn INTEGER NOT NULL, n INTEGER NOT NULL, key_kind INTEGER NOT NULL, key BLOB NOT NULL, ts INTEGER, session INTEGER REFERENCES sessions (id), main INTEGER REFERENCES sessions (id), kind INTEGER NOT NULL, tool TEXT, call TEXT, truncated INTEGER NOT NULL, codec INTEGER NOT NULL, dictionary INTEGER, len INTEGER NOT NULL, bytes BLOB NOT NULL, UNIQUE (lsn, n), UNIQUE (key_kind, key, n) ) STRICT",
    ),
    (
        "table",
        "docs_fts",
        "docs_fts",
        "CREATE VIRTUAL TABLE docs_fts USING fts5 ( text, content = '', contentless_delete = 1, tokenize = 'trigram', detail = none )",
    ),
    (
        "table",
        "header",
        "header",
        "CREATE TABLE header ( topic BLOB NOT NULL CHECK (length(topic) = 16), parsers INTEGER NOT NULL, line_ceiling INTEGER NOT NULL, trainable INTEGER NOT NULL DEFAULT 0, skipped_training INTEGER ) STRICT",
    ),
    (
        "table",
        "links",
        "links",
        "CREATE TABLE links ( child BLOB PRIMARY KEY CHECK (length(child) = 16), parent BLOB NOT NULL CHECK (length(parent) = 16), lsn INTEGER NOT NULL ) STRICT, WITHOUT ROWID",
    ),
    (
        "table",
        "sessions",
        "sessions",
        "CREATE TABLE sessions ( id INTEGER PRIMARY KEY, handle BLOB NOT NULL UNIQUE CHECK (length(handle) = 16), harness TEXT NOT NULL, harness_id TEXT NOT NULL ) STRICT",
    ),
];

fn normalize_sql(sql: &str) -> String {
    sql.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn assert_schema(path: &Path, expected_app_id: i32, expected: &[(&str, &str, &str, &str)]) {
    let conn = Connection::open(path).unwrap();
    let app_id: i32 = conn
        .pragma_query_value(None, "application_id", |r| r.get(0))
        .unwrap();
    let user_version: u32 = conn
        .pragma_query_value(None, "user_version", |r| r.get(0))
        .unwrap();
    assert_eq!(app_id, expected_app_id);
    assert_eq!(user_version, FORMAT);

    let mut stmt = conn
        .prepare(
            "SELECT type, name, tbl_name, sql
             FROM sqlite_schema
             WHERE sql IS NOT NULL
               AND NOT (name GLOB 'docs_fts_*' OR tbl_name GLOB 'docs_fts_*')
             ORDER BY type, name",
        )
        .unwrap();
    let rows: Vec<(String, String, String, String)> = stmt
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                normalize_sql(&r.get::<_, String>(3)?),
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    let actual: Vec<(&str, &str, &str, &str)> = rows
        .iter()
        .map(|(ty, name, tbl, sql)| (ty.as_str(), name.as_str(), tbl.as_str(), sql.as_str()))
        .collect();
    assert_eq!(actual, expected);
}

/// Holds an open read-write connection on a copied WAL-mode fixture so SQLite
/// materializes the `-wal` and `-shm` sidecars needed by `?readonly_shm=1`
/// readers without modifying the `.db` file itself.
fn mount_wal_fixture(path: &Path, bytes: &[u8]) -> Connection {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    std::fs::write(path, bytes).unwrap();
    let holder = Connection::open(path).unwrap();
    let _: i64 = holder
        .query_row("SELECT 1 FROM sqlite_schema LIMIT 1", [], |r| r.get(0))
        .unwrap();
    assert_eq!(std::fs::read(path).unwrap(), bytes);
    holder
}

fn expected_audits() -> Vec<Audited> {
    let entry = |seq: u64, uid: Option<u32>, change: Change| Audited {
        seq,
        at: Timestamp(1_700_000_000_000 + i64::try_from(seq).unwrap() * 1000),
        uid,
        change,
    };
    vec![
        entry(
            1,
            Some(1000),
            Change::CreateTopic {
                id: TOPIC_LIVE,
                name: "v1-live".into(),
            },
        ),
        entry(
            2,
            Some(1000),
            Change::CreateTopic {
                id: TOPIC_ARCHIVED,
                name: "v1-archived".into(),
            },
        ),
        entry(
            3,
            Some(1000),
            Change::CreateTopic {
                id: TOPIC_DELETED,
                name: "v1-deleted".into(),
            },
        ),
        entry(
            4,
            Some(1000),
            Change::ArchiveTopic {
                id: TOPIC_ARCHIVED,
                end: End {
                    lsn: Lsn(7),
                    topic_chain: Digest::of(b"archived-end"),
                },
            },
        ),
        entry(5, Some(1000), Change::DeleteTopic { id: TOPIC_DELETED }),
        entry(
            6,
            Some(1000),
            Change::AddIdentity {
                id: ID_WRITER,
                name: "v1-writer".into(),
                key: KEY_WRITER,
                write_topic: Some(TOPIC_LIVE),
                allowances: BTreeMap::new(),
                list: false,
            },
        ),
        entry(
            7,
            None,
            Change::AddIdentity {
                id: ID_READER,
                name: "v1-reader".into(),
                key: KEY_READER,
                write_topic: None,
                allowances: BTreeMap::from([(
                    TOPIC_LIVE,
                    Capabilities {
                        read: true,
                        search: true,
                    },
                )]),
                list: true,
            },
        ),
        entry(
            8,
            Some(1000),
            Change::AddIdentity {
                id: ID_REVOKED,
                name: "v1-revoked".into(),
                key: KEY_REVOKED,
                write_topic: None,
                allowances: BTreeMap::from([(
                    TOPIC_LIVE,
                    Capabilities {
                        read: true,
                        search: false,
                    },
                )]),
                list: false,
            },
        ),
        entry(9, Some(1000), Change::RevokeIdentity { id: ID_REVOKED }),
    ]
}

fn expected_log_entries() -> Vec<section::Entry> {
    let mut base_line = String::from(
        "{\"type\":\"assistant\",\"sessionId\":\"sess-main\",\"message\":\"taipe v1 compatibility record ",
    );
    for i in 0..160 {
        let _ = write!(
            base_line,
            "segment-{i:03} alpha beta gamma delta epsilon zeta eta theta "
        );
    }
    base_line.push_str("\"}\n");

    let mut entries = Vec::new();
    for i in 0..8u64 {
        let bytes = format!("{base_line}entry-{i}\n").into_bytes();
        entries.push(section::Entry {
            stream: StreamId::new(ID_WRITER, "claude/main.jsonl"),
            harness: Harness::from("claude-code-cli"),
            generation: 0,
            len: bytes.len() as u64,
            digest: Digest::of(&bytes),
            kept: Kept::Whole(Bytes::from(bytes)),
            redacted: false,
            stored: Timestamp(1_700_000_000_000 + i64::try_from(i).unwrap() * 1000),
        });
    }

    let post_line = format!("{base_line}post-dict-entry-marker\n").into_bytes();
    let redacted_orig = b"original-secret-token-value\n";
    let stub_orig: Vec<u8> = (0..4096u32).map(|i| b'a' + (i % 26) as u8).collect();
    let stub = stub::Stub::of(&stub_orig, 1024, 1024).unwrap();
    entries.extend([
        section::Entry {
            stream: StreamId::new(ID_WRITER, "claude/main.jsonl"),
            harness: Harness::from("claude-code-cli"),
            generation: 0,
            len: post_line.len() as u64,
            digest: Digest::of(&post_line),
            kept: Kept::Whole(Bytes::from(post_line)),
            redacted: false,
            stored: Timestamp(1_700_000_010_000),
        },
        section::Entry {
            stream: StreamId::new(ID_WRITER, "claude/main.jsonl"),
            harness: Harness::from("claude-code-cli"),
            generation: 0,
            len: redacted_orig.len() as u64,
            digest: Digest::of(redacted_orig),
            kept: Kept::Whole(Bytes::from_static(b"[REDACTED]\n")),
            redacted: true,
            stored: Timestamp(1_700_000_011_000),
        },
        section::Entry {
            stream: StreamId::new(ID_WRITER, "claude/other.jsonl"),
            harness: Harness::from("claude-code-cli"),
            generation: 0,
            len: stub_orig.len() as u64,
            digest: stub.digest(),
            kept: Kept::Stub {
                prefix: stub.prefix().clone(),
                suffix: stub.suffix().clone(),
                chaining_values: stub.chaining_values().clone(),
            },
            redacted: false,
            stored: Timestamp(1_700_000_012_000),
        },
        section::Entry {
            stream: StreamId::new(ID_WRITER, "claude/other.jsonl"),
            harness: Harness::from("claude-code-cli"),
            generation: 1,
            len: 64,
            digest: Digest::of(b"lost-line-original-bytes"),
            kept: Kept::Lost {
                stored_digest: Digest::of(b"lost-line-stored-bytes"),
            },
            redacted: false,
            stored: Timestamp(1_700_000_013_000),
        },
    ]);
    entries
}

fn expected_index_body() -> String {
    let mut body = String::from("taipe v1 index doc text ");
    for i in 0..160 {
        let _ = write!(
            body,
            "clause-{i:03} alpha beta gamma delta epsilon zeta eta theta "
        );
    }
    body
}

#[test]
fn v1_format_application_ids_and_schemas_are_frozen() {
    assert_eq!(FORMAT, 1);
    let tmp = TempDir::new().unwrap();
    Trees::of(tmp.path()).create().unwrap();

    drop(SqliteRegistry::open(tmp.path()).unwrap());
    let log_path = tmp.path().join("log.db");
    drop(SqliteLog::create(&log_path, TOPIC_LIVE).unwrap());
    let index_path = tmp.path().join("index.db");
    drop(SqliteIndex::open(&index_path, LINE_CEILING).unwrap());

    assert_schema(&control_path(tmp.path()), CONTROL_APP_ID, CONTROL_SCHEMA);
    assert_schema(&log_path, LOG_APP_ID, LOG_SCHEMA);
    assert_schema(&index_path, INDEX_APP_ID, INDEX_SCHEMA);

    let frozen = TempDir::new().unwrap();
    let f_control = frozen.path().join("control.db");
    let f_log = frozen.path().join("log.db");
    let f_index = frozen.path().join("index.db");
    std::fs::write(&f_control, FROZEN_CONTROL_DB).unwrap();
    std::fs::write(&f_log, FROZEN_LOG_DB).unwrap();
    std::fs::write(&f_index, FROZEN_INDEX_DB).unwrap();
    assert_schema(&f_control, CONTROL_APP_ID, CONTROL_SCHEMA);
    assert_schema(&f_log, LOG_APP_ID, LOG_SCHEMA);
    assert_schema(&f_index, INDEX_APP_ID, INDEX_SCHEMA);
}

#[test]
fn frozen_v1_control_db_opens_and_reads_every_record() {
    let tmp = TempDir::new().unwrap();
    let path = control_path(tmp.path());
    let _holder = mount_wal_fixture(&path, FROZEN_CONTROL_DB);

    let mut reader = SqliteRegistryReader::new(tmp.path());
    let registry = reader.refresh().unwrap().expect("initial refresh");

    let live = registry.topic(TOPIC_LIVE).unwrap();
    assert_eq!(live.name, "v1-live");
    assert_eq!(live.state, TopicState::Live { unarchived: None });

    let archived = registry.topic(TOPIC_ARCHIVED).unwrap();
    assert_eq!(archived.name, "v1-archived");
    assert_eq!(
        archived.state,
        TopicState::Archived(End {
            lsn: Lsn(7),
            topic_chain: Digest::of(b"archived-end"),
        })
    );

    let deleted = registry.topic(TOPIC_DELETED).unwrap();
    assert_eq!(deleted.name, "v1-deleted");
    assert_eq!(deleted.state, TopicState::Deleted);

    let writer = registry.identity(ID_WRITER).unwrap();
    assert_eq!(writer.name, "v1-writer");
    assert_eq!(writer.key, KEY_WRITER);
    assert_eq!(writer.write_topic, Some(TOPIC_LIVE));
    assert!(!writer.list && !writer.revoked);

    let query_id = registry.identity(ID_READER).unwrap();
    assert_eq!(query_id.name, "v1-reader");
    assert_eq!(query_id.key, KEY_READER);
    assert_eq!(
        query_id.allowances,
        BTreeMap::from([(
            TOPIC_LIVE,
            Capabilities {
                read: true,
                search: true,
            },
        )])
    );
    assert!(query_id.list && !query_id.revoked);

    let revoked = registry.identity(ID_REVOKED).unwrap();
    assert_eq!(revoked.name, "v1-revoked");
    assert_eq!(revoked.key, KEY_REVOKED);
    assert!(revoked.revoked);

    assert_eq!(std::fs::read(&path).unwrap(), FROZEN_CONTROL_DB);

    let tmp_audit = TempDir::new().unwrap();
    let audit_path = control_path(tmp_audit.path());
    std::fs::create_dir_all(audit_path.parent().unwrap()).unwrap();
    std::fs::write(&audit_path, FROZEN_CONTROL_DB).unwrap();
    let reg = SqliteRegistry::open(tmp_audit.path()).unwrap();
    assert_eq!(reg.audit(0, 100).unwrap(), expected_audits());
}

#[test]
fn frozen_v1_log_db_opens_scrubs_and_reads_every_entry() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("log.db");
    let holder = mount_wal_fixture(&path, FROZEN_LOG_DB);

    let dict_compressed: i64 = holder
        .query_row(
            "SELECT count(*) FROM entries WHERE codec = 1 AND dictionary IS NOT NULL",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(dict_compressed >= 1);

    let reader = SqliteReader::open_for(&path, TOPIC_LIVE).unwrap();
    assert_eq!(reader.topic(), TOPIC_LIVE);

    let report = reader.scrub().unwrap();
    assert_eq!(report.streams, 2);
    assert_eq!(report.generations, 3);
    assert_eq!(report.entries, 12);
    assert_eq!(report.topic_problems, []);
    assert_eq!(
        report.problems,
        vec![Problem {
            stream: StreamId::new(ID_WRITER, "claude/other.jsonl"),
            generation: 1,
            kind: ProblemKind::Lost { seq: 0 },
        }]
    );

    let entries = reader.read(Lsn(0), ReadLimit::UNLIMITED).unwrap();
    let expected = expected_log_entries();
    assert_eq!(entries.len(), expected.len());
    for (entry, want) in entries.iter().zip(&expected) {
        assert_eq!(section::Entry::from(entry.clone()), *want);
    }

    let end = reader.end().unwrap();
    assert_eq!(end.lsn, Lsn(12));
    assert_eq!(end.topic_chain, entries.last().unwrap().topic_chain);

    let streams = reader.streams(None, 10).unwrap();
    assert_eq!(
        streams,
        vec![
            (
                StreamId::new(ID_WRITER, "claude/main.jsonl"),
                Timestamp(1_700_000_014_000)
            ),
            (
                StreamId::new(ID_WRITER, "claude/other.jsonl"),
                Timestamp(1_700_000_014_000)
            ),
        ]
    );
    assert_eq!(reader.identities().unwrap().len(), 1);
    assert_eq!(std::fs::read(&path).unwrap(), FROZEN_LOG_DB);
}

#[test]
fn frozen_v1_index_db_opens_searches_and_shows_every_doc() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("index.db");
    let holder = mount_wal_fixture(&path, FROZEN_INDEX_DB);

    let dict_docs: i64 = holder
        .query_row(
            "SELECT count(*) FROM docs WHERE codec = 1 AND dictionary IS NOT NULL",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let nodict_docs: i64 = holder
        .query_row(
            "SELECT count(*) FROM docs WHERE dictionary IS NULL",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(dict_docs >= 1 && nodict_docs >= 1);

    let reader = SqliteIndexReader::open(&path, LINE_CEILING).unwrap();
    assert_eq!(
        reader.header().unwrap(),
        Some(Header {
            topic: TOPIC_LIVE,
            parsers: 1,
            line_ceiling: LINE_CEILING,
        })
    );
    let pos = reader.position().unwrap();
    assert_eq!(pos.lsn, Lsn(10));

    let harness = Harness::from("claude-code-cli");
    let parent = SessionHandle::derive(TOPIC_LIVE, &harness, "sess-parent");
    let child = SessionHandle::derive(TOPIC_LIVE, &harness, "sess-child");
    assert_eq!(
        reader.session(parent).unwrap(),
        Some(SessionRow {
            harness: harness.clone(),
            session: "sess-parent".into(),
        })
    );
    assert_eq!(
        reader.session(child).unwrap(),
        Some(SessionRow {
            harness: harness.clone(),
            session: "sess-child".into(),
        })
    );
    let expected_link = Link {
        child,
        parent,
        lsn: Lsn(9),
    };
    assert_eq!(reader.link(child).unwrap(), Some(expected_link));
    assert_eq!(reader.children(parent).unwrap(), vec![expected_link]);
    assert_eq!(reader.links_at(Lsn(9)).unwrap(), vec![expected_link]);

    let docs = reader.scan(None, Lsn(10), 100).unwrap();
    assert_eq!(docs.len(), 10);
    let body = expected_index_body();
    for (i, doc) in docs.iter().take(8).enumerate() {
        assert_eq!(
            doc.id,
            DocId {
                lsn: Lsn((i + 1) as u64),
                n: 0
            }
        );
        assert_eq!(doc.key, DocKey::Record(format!("rec-{i}")));
        assert_eq!(doc.text, format!("{body} pre-dict-needle-{i}"));
        assert_eq!(doc.session, Some(parent));
    }
    assert_eq!(docs[8].text, format!("{body} post-dict-subagent-needle"));
    assert_eq!(docs[8].kind, Kind::ToolCall);
    assert_eq!(docs[8].tool.as_deref(), Some("Bash"));
    assert_eq!(docs[8].call.as_deref(), Some("call-1"));
    assert_eq!(docs[8].session, Some(child));
    assert_eq!(docs[9].text, "short-uncompressed-output");
    assert_eq!(docs[9].kind, Kind::ToolOutput);
    assert!(docs[9].truncated);

    assert_index_search_and_show(&reader, parent, &body);
    assert_eq!(std::fs::read(&path).unwrap(), FROZEN_INDEX_DB);
}

fn assert_index_search_and_show(reader: &SqliteIndexReader, parent: SessionHandle, body: &str) {
    let counts = Counts::default();
    let pre = reader
        .search(
            &Query {
                terms: vec!["pre-dict-needle-3".into()],
                ..Query::default()
            },
            &PlainSeal,
            &Interrupt::NEVER,
            &counts,
        )
        .unwrap();
    assert_eq!(pre.hits.len(), 1);
    assert!(pre.hits[0].snippet.text.contains("pre-dict-needle-3"));

    let post = reader
        .search(
            &Query {
                terms: vec!["post-dict-subagent-needle".into()],
                filter: Filter {
                    kinds: vec![Kind::ToolCall],
                    tools: vec!["Bash".into()],
                    sessions: vec![
                        HandlePrefix::from_str(&reader.printed_session(parent).unwrap().0).unwrap(),
                    ],
                    ..Filter::default()
                },
                ..Query::default()
            },
            &PlainSeal,
            &Interrupt::NEVER,
            &counts,
        )
        .unwrap();
    assert_eq!(post.hits.len(), 1);
    assert_eq!(post.hits[0].kind, Kind::ToolCall);
    assert_eq!(post.hits[0].tool.as_deref(), Some("Bash"));

    let mut total_hits = 0usize;
    let mut after = None;
    loop {
        let page = reader
            .search(
                &Query {
                    order: Order::Newest,
                    limit: 3,
                    after,
                    ..Query::default()
                },
                &PlainSeal,
                &Interrupt::NEVER,
                &counts,
            )
            .unwrap();
        total_hits += page.hits.len();
        after = page.next;
        if after.is_none() {
            break;
        }
    }
    assert_eq!(total_hits, 10);

    let cp9: Checkpoint = reader.checkpoint_at_or_before(Lsn(9)).unwrap();
    let cp10: Checkpoint = reader.checkpoint_at_or_before(Lsn(10)).unwrap();
    let printed = reader.printed_entry(cp9).unwrap();
    let prefix = RefPrefix::from_str(&printed.0).unwrap();
    assert_eq!(
        reader.resolve_entry(&prefix).unwrap(),
        EntryResolution::One(cp9)
    );
    let shown_docs = reader.docs_of(&[cp9, cp10]).unwrap();
    assert_eq!(shown_docs.len(), 2);
    assert_eq!(shown_docs[0].as_ref().unwrap().docs.len(), 1);
    assert_eq!(shown_docs[1].as_ref().unwrap().docs.len(), 1);
    assert_eq!(
        reader.texts_of(cp9, 0..1).unwrap(),
        Some(vec![format!("{body} post-dict-subagent-needle")])
    );
    assert_eq!(
        reader.texts_of(cp10, 0..1).unwrap(),
        Some(vec!["short-uncompressed-output".into()])
    );
}
