use std::ffi::OsString;
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::path::Path;

use rusqlite::types::Type;
use rusqlite::{
    Connection, OptionalExtension, Row, Transaction, TransactionBehavior, named_params,
};
use taipe_core::index::{
    Batch, Checkpoint, Doc, DocId, DocKey, Header, IndexRead, IndexWrite, Kind, SessionId,
    Timestamp,
};
use taipe_core::log::{Digest, IdentityId, Lsn, StorageError, StreamId};

use crate::checkpoint::{self, CheckpointMode, WalCheckpoint};
use crate::error::Result;
use crate::schema::Schema;

// Also spelled out in `docs_calls` and the query that uses it: SQLite uses a
// partial index only for queries that repeat its WHERE term.
const TOOL_CALL: i64 = 2;

const SCHEMA: Schema = Schema::new(
    1,
    "
CREATE TABLE header (
    seed BLOB NOT NULL CHECK (length(seed) = 32),
    parsers INTEGER NOT NULL
) STRICT;

CREATE TABLE checkpoints (
    lsn INTEGER PRIMARY KEY,
    topic_chain BLOB NOT NULL
) STRICT;

CREATE TABLE docs (
    id INTEGER PRIMARY KEY,
    lsn INTEGER NOT NULL,
    n INTEGER NOT NULL,
    key_kind INTEGER NOT NULL,
    key BLOB NOT NULL,
    ts INTEGER,
    session TEXT,
    agent TEXT,
    kind INTEGER NOT NULL,
    tool TEXT,
    call TEXT,
    text TEXT NOT NULL,
    truncated INTEGER NOT NULL,
    UNIQUE (lsn, n),
    UNIQUE (key_kind, key, n)
) STRICT;

CREATE INDEX docs_calls ON docs (call, lsn, n) WHERE kind = 2;

CREATE VIRTUAL TABLE docs_fts USING fts5 (
    text,
    content = '',
    contentless_delete = 1,
    tokenize = 'trigram'
);
",
);

/// [`IndexWrite`] and [`IndexRead`] over one topic's index database, kept
/// apart from the topic's log database.
pub struct SqliteIndex {
    conn: Connection,
}

impl SqliteIndex {
    /// Opens the index database at `path`, creating it if needed.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the database cannot be opened, is not in
    /// WAL mode afterwards, or has another schema version.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        Ok(Self {
            conn: SCHEMA.open(path.as_ref())?,
        })
    }

    /// # Errors
    ///
    /// Returns [`StorageError`] if SQLite fails.
    pub fn open_in_memory() -> Result<Self, StorageError> {
        Ok(Self {
            conn: SCHEMA.open_in_memory()?,
        })
    }

    /// Copies committed pages from the WAL back into the database, returning
    /// `None` if the database is not in WAL mode.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if SQLite fails.
    pub fn checkpoint(&self, mode: CheckpointMode) -> Result<Option<WalCheckpoint>, StorageError> {
        Ok(checkpoint::checkpoint(&self.conn, mode)?)
    }

    fn stored_header(&self) -> Result<Option<Header>> {
        Ok(self
            .conn
            .query_row("SELECT seed, parsers FROM header", [], |row| {
                Ok(Header {
                    seed: Digest::from_bytes(row.get(0)?),
                    parsers: row.get(1)?,
                })
            })
            .optional()?)
    }

    fn docs(&self, after: Option<DocId>, upto: Lsn, limit: usize) -> Result<Vec<Doc>> {
        let (lsn, n) = after.map_or((-1, 0), |after| (bound(after.lsn), i64::from(after.n)));
        let mut stmt = self.conn.prepare_cached(
            "SELECT lsn, n, key_kind, key, ts, session, agent, kind, tool, call, text,
                    truncated
             FROM docs
             WHERE (lsn, n) > (:lsn, :n) AND lsn <= :upto
             ORDER BY lsn, n
             LIMIT :limit",
        )?;
        let docs = stmt.query_map(
            named_params! {
                ":lsn": lsn,
                ":n": n,
                ":upto": bound(upto),
                ":limit": i64::try_from(limit).unwrap_or(i64::MAX),
            },
            doc,
        )?;
        Ok(docs.collect::<rusqlite::Result<_>>()?)
    }
}

impl IndexRead for SqliteIndex {
    fn header(&self) -> Result<Option<Header>, StorageError> {
        Ok(self.stored_header()?)
    }

    fn position(&self) -> Result<Checkpoint, StorageError> {
        Ok(self.conn.checkpoint_at_or_before(Lsn::MAX)?)
    }

    fn checkpoint_at_or_before(&self, lsn: Lsn) -> Result<Checkpoint, StorageError> {
        Ok(self.conn.checkpoint_at_or_before(lsn)?)
    }

    fn scan(
        &self,
        after: Option<DocId>,
        upto: Lsn,
        limit: usize,
    ) -> Result<Vec<Doc>, StorageError> {
        Ok(self.docs(after, upto, limit)?)
    }
}

impl IndexWrite for SqliteIndex {
    fn reset(&mut self, header: Header) -> Result<(), StorageError> {
        let tx = IndexTx::begin(&mut self.conn)?;
        tx.reset(header)?;
        Ok(tx.commit()?)
    }

    fn apply(&mut self, batch: Batch) -> Result<(), StorageError> {
        let tx = IndexTx::begin(&mut self.conn)?;
        tx.apply(&batch)?;
        Ok(tx.commit()?)
    }

    fn rewind(&mut self, to: Lsn) -> Result<(), StorageError> {
        let tx = IndexTx::begin(&mut self.conn)?;
        tx.rewind(to)?;
        Ok(tx.commit()?)
    }
}

/// Queries that read the index on any connection, inside a transaction or not.
trait IndexLookups {
    fn checkpoint_at_or_before(&self, lsn: Lsn) -> Result<Checkpoint>;
}

impl IndexLookups for Connection {
    fn checkpoint_at_or_before(&self, lsn: Lsn) -> Result<Checkpoint> {
        let found = self
            .prepare_cached(
                "SELECT lsn, topic_chain FROM checkpoints WHERE lsn <= ?1 ORDER BY lsn DESC LIMIT 1",
            )?
            .query_row([bound(lsn)], |row| {
                Ok(Checkpoint {
                    lsn: Lsn(row.get(0)?),
                    topic_chain: Digest::from_bytes(row.get(1)?),
                })
            })
            .optional()?;
        Ok(found.unwrap_or(Checkpoint {
            lsn: Lsn(0),
            topic_chain: Digest::EMPTY_CHAIN,
        }))
    }
}

/// A write transaction on the index: every change to it is made through one,
/// so the docs, the FTS table and the checkpoints change together.
struct IndexTx<'c>(Transaction<'c>);

impl<'c> IndexTx<'c> {
    fn begin(conn: &'c mut Connection) -> Result<Self> {
        Ok(conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map(Self)?)
    }

    fn commit(self) -> Result<()> {
        Ok(self.0.commit()?)
    }

    fn reset(&self, header: Header) -> Result<()> {
        self.0.execute_batch(
            "DELETE FROM docs;
             INSERT INTO docs_fts (docs_fts) VALUES ('delete-all');
             DELETE FROM checkpoints;
             DELETE FROM header;",
        )?;
        self.0.execute(
            "INSERT INTO header (seed, parsers) VALUES (?1, ?2)",
            (header.seed.as_bytes(), header.parsers),
        )?;
        self.0.execute(
            "INSERT INTO checkpoints (lsn, topic_chain) VALUES (0, ?1)",
            [header.seed.as_bytes()],
        )?;
        Ok(())
    }

    fn apply(&self, batch: &Batch) -> Result<()> {
        assert!(self.has_header()?, "apply before reset");
        batch.assert_follows(self.0.checkpoint_at_or_before(Lsn::MAX)?.lsn);
        for doc in &batch.docs {
            self.insert(doc)?;
        }
        self.0.execute(
            "INSERT INTO checkpoints (lsn, topic_chain) VALUES (?1, ?2)",
            (batch.upto.lsn.0, batch.upto.topic_chain.as_bytes()),
        )?;
        Ok(())
    }

    fn rewind(&self, to: Lsn) -> Result<()> {
        let to = bound(to);
        let found = self
            .0
            .query_row("SELECT 1 FROM checkpoints WHERE lsn = ?1", [to], |_| Ok(()))
            .optional()?;
        assert!(found.is_some(), "rewind to a non-checkpoint");
        self.0.execute(
            "DELETE FROM docs_fts WHERE rowid IN (SELECT id FROM docs WHERE lsn > ?1)",
            [to],
        )?;
        self.0.execute("DELETE FROM docs WHERE lsn > ?1", [to])?;
        self.0
            .execute("DELETE FROM checkpoints WHERE lsn > ?1", [to])?;
        Ok(())
    }

    fn has_header(&self) -> Result<bool> {
        Ok(self
            .0
            .query_row("SELECT EXISTS (SELECT 1 FROM header)", [], |row| row.get(0))?)
    }

    fn insert(&self, doc: &Doc) -> Result<()> {
        let tool = match (&doc.tool, doc.kind, &doc.call) {
            (None, Kind::ToolOutput, Some(call)) => self
                .0
                .prepare_cached(
                    "SELECT tool FROM docs WHERE kind = 2 AND call = ?1 ORDER BY lsn, n LIMIT 1",
                )?
                .query_row([call], |row| row.get::<_, Option<String>>(0))
                .optional()?
                .flatten(),
            _ => doc.tool.clone(),
        };
        let (key_kind, key) = encode_key(&doc.key);
        let id: Option<i64> = self
            .0
            .prepare_cached(
                "INSERT INTO docs (lsn, n, key_kind, key, ts, session, agent, kind, tool, call,
                                   text, truncated)
                 VALUES (:lsn, :n, :key_kind, :key, :ts, :session, :agent, :kind, :tool, :call,
                         :text, :truncated)
                 ON CONFLICT (key_kind, key, n) DO NOTHING
                 RETURNING id",
            )?
            .query_row(
                named_params! {
                    ":lsn": doc.id.lsn.0,
                    ":n": doc.id.n,
                    ":key_kind": key_kind,
                    ":key": key,
                    ":ts": doc.ts.map(|ts| ts.0),
                    ":session": doc.session.as_ref().map(|session| &session.0),
                    ":agent": doc.agent,
                    ":kind": kind_id(doc.kind),
                    ":tool": tool,
                    ":call": doc.call,
                    ":text": doc.text,
                    ":truncated": doc.truncated,
                },
                |row| row.get(0),
            )
            .optional()?;
        if let Some(id) = id {
            self.0
                .prepare_cached("INSERT INTO docs_fts (rowid, text) VALUES (?1, ?2)")?
                .execute((id, &doc.text))?;
        }
        Ok(())
    }
}

/// Clamps `lsn` into SQLite's integer range, for use as a bound only: stored
/// LSNs never exceed `i64::MAX`.
fn bound(lsn: Lsn) -> i64 {
    i64::try_from(lsn.0).unwrap_or(i64::MAX)
}

fn doc(row: &Row<'_>) -> rusqlite::Result<Doc> {
    let kind: i64 = row.get(7)?;
    Ok(Doc {
        id: DocId {
            lsn: Lsn(row.get(0)?),
            n: row.get(1)?,
        },
        key: decode_key(row.get(2)?, &row.get::<_, Vec<u8>>(3)?).ok_or_else(|| {
            rusqlite::Error::FromSqlConversionFailure(3, Type::Blob, "bad doc key".into())
        })?,
        ts: row.get::<_, Option<i64>>(4)?.map(Timestamp),
        session: row.get::<_, Option<String>>(5)?.map(SessionId),
        agent: row.get(6)?,
        kind: kind_of(kind).ok_or(rusqlite::Error::IntegralValueOutOfRange(7, kind))?,
        tool: row.get(8)?,
        call: row.get(9)?,
        text: row.get(10)?,
        truncated: row.get(11)?,
    })
}

fn kind_id(kind: Kind) -> i64 {
    match kind {
        Kind::Prompt => 0,
        Kind::Response => 1,
        Kind::ToolCall => TOOL_CALL,
        Kind::ToolOutput => 3,
        Kind::Other => 4,
    }
}

fn kind_of(id: i64) -> Option<Kind> {
    Some(match id {
        0 => Kind::Prompt,
        1 => Kind::Response,
        TOOL_CALL => Kind::ToolCall,
        3 => Kind::ToolOutput,
        4 => Kind::Other,
        _ => return None,
    })
}

/// Encodes a [`DocKey::Line`] as identity and digest, which have fixed
/// widths, followed by the path, so distinct keys never share an encoding.
fn encode_key(key: &DocKey) -> (i64, Vec<u8>) {
    match key {
        DocKey::Record(id) => (0, id.as_bytes().to_vec()),
        DocKey::Line { stream, digest } => {
            let mut bytes = Vec::new();
            bytes.extend_from_slice(&stream.identity.0.to_le_bytes());
            bytes.extend_from_slice(digest.as_bytes());
            bytes.extend_from_slice(stream.path.as_os_str().as_bytes());
            (1, bytes)
        }
    }
}

fn decode_key(kind: i64, bytes: &[u8]) -> Option<DocKey> {
    match kind {
        0 => String::from_utf8(bytes.to_vec()).ok().map(DocKey::Record),
        1 => {
            let (identity, rest) = bytes.split_first_chunk::<8>()?;
            let (digest, path) = rest.split_first_chunk::<32>()?;
            Some(DocKey::Line {
                stream: StreamId::new(
                    IdentityId(u64::from_le_bytes(*identity)),
                    OsString::from_vec(path.to_vec()),
                ),
                digest: Digest::from_bytes(*digest),
            })
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use bytes::Bytes;
    use taipe_core::index::{
        Batch, Checkpoint, Doc, DocId, DocKey, Header, IndexRead, IndexWrite, Indexer, Kind,
        Parser, Parsers, Recovery, Step,
    };
    use taipe_core::log::{
        Append, Appended, Digest, Entry, Harness, IdentityId, Line, LogWrite, Lsn, ReadLimit,
        StreamId,
    };
    use tempfile::TempDir;

    use super::SqliteIndex;
    use crate::{SqliteLog, SqliteReader};

    taipe_core::index_conformance!(in_memory);

    fn in_memory() -> SqliteIndex {
        SqliteIndex::open_in_memory().unwrap()
    }

    const HEADER: Header = Header {
        seed: Digest::from_bytes([7; 32]),
        parsers: 1,
    };

    fn doc(lsn: u64, key: &str, text: &str) -> Doc {
        Doc {
            id: DocId {
                lsn: Lsn(lsn),
                n: 0,
            },
            key: DocKey::Record(key.to_owned()),
            ts: None,
            session: None,
            agent: None,
            kind: Kind::Other,
            tool: None,
            call: None,
            text: text.to_owned(),
            truncated: false,
        }
    }

    fn apply(index: &mut SqliteIndex, upto: u64, docs: Vec<Doc>) {
        index
            .apply(Batch {
                docs,
                upto: Checkpoint {
                    lsn: Lsn(upto),
                    topic_chain: Digest::of(&upto.to_le_bytes()),
                },
            })
            .unwrap();
    }

    fn ids(index: &SqliteIndex, sql: &str, term: &str) -> BTreeSet<i64> {
        index
            .conn
            .prepare(sql)
            .unwrap()
            .query_map([term], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }

    /// Asserts that FTS holds exactly the stored docs: `integrity-check`
    /// cannot compare a contentless table with anything.
    fn assert_fts_matches_docs(index: &SqliteIndex, terms: &[&str]) {
        index
            .conn
            .execute(
                "INSERT INTO docs_fts (docs_fts) VALUES ('integrity-check')",
                [],
            )
            .unwrap();
        for term in terms {
            let fts = ids(
                index,
                "SELECT rowid FROM docs_fts WHERE docs_fts MATCH '\"' || ?1 || '\"'",
                term,
            );
            let docs = ids(
                index,
                "SELECT id FROM docs WHERE instr(lower(text), lower(?1)) > 0",
                term,
            );
            assert_eq!(fts, docs, "term {term:?}");
        }
    }

    #[test]
    fn fts_follows_docs_through_dedup_rewind_and_reset() {
        let mut index = in_memory();
        index.reset(HEADER).unwrap();
        let terms = ["alpha", "beta", "gamma", "delta", "Mixed Case", "ase wi"];
        apply(&mut index, 1, vec![doc(1, "a", "alpha beta")]);
        apply(
            &mut index,
            3,
            vec![
                doc(2, "a", "gamma copy"),
                doc(3, "c", "gamma Mixed Case with"),
            ],
        );
        assert_fts_matches_docs(&index, &terms);
        assert_eq!(
            ids(
                &index,
                "SELECT rowid FROM docs_fts WHERE docs_fts MATCH ?1",
                "gamma"
            )
            .len(),
            1
        );

        index.rewind(Lsn(1)).unwrap();
        assert_fts_matches_docs(&index, &terms);
        apply(&mut index, 2, vec![doc(2, "d", "delta gamma")]);
        assert_fts_matches_docs(&index, &terms);

        index.reset(HEADER).unwrap();
        assert_fts_matches_docs(&index, &terms);
        apply(&mut index, 1, vec![doc(1, "a", "beta again")]);
        assert_fts_matches_docs(&index, &terms);
    }

    fn plan(index: &SqliteIndex, sql: &str) -> String {
        index
            .conn
            .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
            .unwrap()
            .query_map([], |row| row.get::<_, String>(3))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
            .join("; ")
    }

    #[test]
    fn hot_queries_use_indexes() {
        let index = in_memory();
        let cases = [
            (
                "SELECT tool FROM docs WHERE kind = 2 AND call = 'x' ORDER BY lsn, n LIMIT 1",
                "docs_calls",
            ),
            (
                "SELECT text FROM docs WHERE (lsn, n) > (1, 0) AND lsn <= 9 ORDER BY lsn, n LIMIT 5",
                "sqlite_autoindex_docs_1",
            ),
            (
                "SELECT id FROM docs WHERE lsn > 5",
                "sqlite_autoindex_docs_1",
            ),
            (
                "SELECT lsn FROM checkpoints WHERE lsn <= 5 ORDER BY lsn DESC LIMIT 1",
                "INTEGER PRIMARY KEY",
            ),
        ];
        for (sql, index_name) in cases {
            let plan = plan(&index, sql);
            assert!(plan.contains(index_name), "{sql}: {plan}");
            assert!(!plan.contains("TEMP B-TREE"), "{sql}: {plan}");
        }
    }

    #[test]
    fn reopened_file_keeps_the_index() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("topic.index.sqlite");
        let mut index = SqliteIndex::open(&path).unwrap();
        index.reset(HEADER).unwrap();
        apply(&mut index, 2, vec![doc(1, "a", "one"), doc(2, "b", "two")]);
        let position = index.position().unwrap();
        let docs = index.scan(None, Lsn::MAX, usize::MAX).unwrap();
        drop(index);

        let index = SqliteIndex::open(&path).unwrap();
        assert_eq!(index.header().unwrap(), Some(HEADER));
        assert_eq!(index.position().unwrap(), position);
        assert_eq!(index.scan(None, Lsn::MAX, usize::MAX).unwrap(), docs);
    }

    struct Lines;

    impl Parser for Lines {
        fn parse(&self, entry: &Entry) -> Vec<Doc> {
            vec![Doc {
                key: DocKey::Line {
                    stream: entry.stream.clone(),
                    digest: entry.digest,
                },
                ..doc(
                    entry.lsn.0,
                    "",
                    std::str::from_utf8(&entry.bytes).unwrap().trim_end(),
                )
            }]
        }
    }

    fn append(log: &mut SqliteLog, path: &str, lines: &[&str]) {
        let stream = StreamId::new(IdentityId(1), path);
        let head = log
            .head(&stream)
            .unwrap()
            .unwrap_or(taipe_core::log::Head::empty(0));
        let lines: Vec<Bytes> = lines
            .iter()
            .map(|line| Bytes::from(format!("{line}\n")))
            .collect();
        let append = Append {
            harness: Harness::from("lines"),
            generation: head.generation,
            start: head.end,
            before: head.chain,
            after: head
                .chain
                .link_lines(lines.iter().map(|line| Digest::of(line))),
            lines: lines.into_iter().map(Line::Whole).collect(),
        };
        assert!(matches!(
            log.append(&stream, append).unwrap(),
            Appended::Committed(_)
        ));
    }

    #[test]
    fn indexer_resumes_over_log_and_index_files() {
        let dir = TempDir::new().unwrap();
        let log_path = dir.path().join("topic.sqlite");
        let index_path = dir.path().join("topic.index.sqlite");
        let mut log = SqliteLog::open(&log_path).unwrap();
        append(&mut log, "a", &["one", "two"]);
        append(&mut log, "b", &["one", "three"]);
        let indexer = || {
            Indexer::new(
                Parsers::new(1).with(Harness::from("lines"), Box::new(Lines)),
                ReadLimit::entries(3),
            )
        };
        let run = |indexer: &Indexer| -> Vec<String> {
            let reader = SqliteReader::open(&log_path).unwrap();
            let mut index = SqliteIndex::open(&index_path).unwrap();
            indexer.recover(&reader, &mut index).unwrap();
            while let Step::Indexed(_) = indexer.step(&reader, &mut index).unwrap() {}
            index
                .scan(None, Lsn::MAX, usize::MAX)
                .unwrap()
                .into_iter()
                .map(|doc| doc.text)
                .collect()
        };

        assert_eq!(run(&indexer()), ["one", "two", "one", "three"]);
        append(&mut log, "a", &["four"]);
        let reader = SqliteReader::open(&log_path).unwrap();
        let mut index = SqliteIndex::open(&index_path).unwrap();
        assert_eq!(
            indexer().recover(&reader, &mut index).unwrap(),
            Recovery::Resumed(Lsn(4))
        );
        drop(index);
        assert_eq!(run(&indexer()), ["one", "two", "one", "three", "four"]);
    }
}
