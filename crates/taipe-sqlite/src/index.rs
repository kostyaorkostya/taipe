use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io;
use std::iter;
use std::mem::DropGuard;
use std::ops::Range;
use std::path::Path;
use std::sync::{Arc, Mutex};

use rusqlite::types::{Assign, FromSql, FromSqlError, FromSqlResult, ToSql, Type, ValueRef};
use rusqlite::{
    Connection, OptionalExtension, Row, Transaction, TransactionBehavior, named_params,
};
use taipe_core::Beat;
use taipe_core::index::{
    self, Batch, Checkpoint, Doc, DocId, DocKey, DocMeta, DocRef, EntryDocs, EntryResolution,
    HandlePrefix, Header, IndexRead, IndexWrite, KeyRef, Kind, Link, Printed, RefPrefix,
    SessionHandle, SessionRow, SessionTree, TimeKey, Timestamp,
};
use taipe_core::log::Harness;
use taipe_core::log::{
    Digest, IdentityId, Lsn, StorageError, StreamId, TopicId, TrainError, Trainable, Trained,
};
use taipe_core::search::{Counts, CursorSeal, Interrupt, Page, Query, Search, SearchError};
use tracing::warn;

use crate::checkpoint::{self, CheckpointMode, WalCheckpoint};
use crate::codec::{Codec, Decoders, DictionaryId, Encoder};
use crate::error::Result;
use crate::sample::Sample;
use crate::schema::Schema;
use crate::sql::{RowExt, bound};
use crate::wal::retry_recovery;

// Also spelled out in `docs_calls` and the query that uses it: SQLite uses a
// partial index only for queries that repeat its WHERE term.
const TOOL_CALL: i64 = 2;

/// A doc's time as the time orders sort it, with a missing one as the
/// earliest (`TimeKey::UNDATED`). Queries must spell it exactly as the
/// indexes on it do for SQLite to use them.
macro_rules! time_key {
    () => {
        "ifnull(ts, -9223372036854775807 - 1)"
    };
}
pub(crate) use time_key;

/// The columns [`IndexDb::text`] reads a doc's text from. `bytes` is
/// selected only as a blob within `:bound`, which every statement using
/// them binds to the reader's line ceiling, so that SQLite never loads a
/// longer value or converts one.
macro_rules! text_columns {
    () => {
        "docs.codec, docs.dictionary, docs.len, octet_length(docs.bytes) AS stored,
         CASE WHEN typeof(docs.bytes) = 'blob' AND octet_length(docs.bytes) <= :bound
         THEN docs.bytes END AS bytes"
    };
}
pub(crate) use text_columns;

macro_rules! doc_columns {
    () => {
        concat!(
            "docs.lsn, docs.n, key_kind, key, ts, sessions.handle AS session,
             mains.handle AS main, kind, tool, call, truncated, ",
            text_columns!()
        )
    };
}
pub(crate) use doc_columns;

/// Joins to `docs` the rows it names its session and its stored main session
/// by, the latter as `mains`, whose handles a reader of the index gets in
/// their place. Every statement that reads them from `docs` spells the join
/// through this macro, and names the columns of `docs` it shares with the
/// joined tables, `id`, by table.
macro_rules! handles {
    () => {
        " LEFT JOIN sessions ON sessions.id = docs.session
          LEFT JOIN sessions AS mains ON mains.id = docs.main "
    };
}
pub(crate) use handles;

/// The first 4 bytes of a checkpoint's topic chain, the 8 letters an entry
/// reference prints at least, which `checkpoints_refs` indexes. Queries must
/// spell it exactly as the index does for SQLite to use it, naming the
/// table as the index cannot.
macro_rules! chain_key {
    () => {
        "substr(topic_chain, 1, 4)"
    };
    ($table:literal) => {
        concat!("substr(", $table, ".topic_chain, 1, 4)")
    };
}

pub(crate) use chain_key;

/// Sorts past every handle, as the end of the range of a prefix of `f`s.
const PAST_EVERY_HANDLE: [u8; 17] = [0xff; 17];

/// Sorts past the first 4 bytes of every topic chain, as the end of the
/// range of a prefix of `k`s.
const PAST_EVERY_KEY: [u8; 5] = [0xff; 5];

/// Sorts past every topic chain, as the end of the range of a prefix of
/// `k`s.
const PAST_EVERY_CHAIN: [u8; 33] = [0xff; 33];

const SCHEMA: Schema = Schema::new(
    "index",
    *b"tpix",
    concat!(
        "
CREATE TABLE header (
    topic BLOB NOT NULL CHECK (length(topic) = 16),
    parsers INTEGER NOT NULL,
    line_ceiling INTEGER NOT NULL,
    trainable INTEGER NOT NULL DEFAULT 0,
    skipped_training INTEGER
) STRICT;

CREATE TABLE dictionaries (
    id INTEGER PRIMARY KEY,
    trained INTEGER NOT NULL UNIQUE,
    digest BLOB NOT NULL CHECK (length(digest) = 32),
    bytes BLOB NOT NULL
) STRICT;

CREATE TABLE checkpoints (
    lsn INTEGER PRIMARY KEY,
    topic_chain BLOB NOT NULL
) STRICT;

CREATE INDEX checkpoints_refs ON checkpoints (",
        chain_key!(),
        ");

CREATE TABLE sessions (
    id INTEGER PRIMARY KEY,
    handle BLOB NOT NULL UNIQUE CHECK (length(handle) = 16),
    harness TEXT NOT NULL,
    harness_id TEXT NOT NULL
) STRICT;

CREATE TABLE links (
    child BLOB PRIMARY KEY CHECK (length(child) = 16),
    parent BLOB NOT NULL CHECK (length(parent) = 16),
    lsn INTEGER NOT NULL
) STRICT, WITHOUT ROWID;

CREATE INDEX links_parents ON links (parent);

CREATE INDEX links_lsns ON links (lsn);

CREATE TABLE docs (
    id INTEGER PRIMARY KEY,
    lsn INTEGER NOT NULL,
    n INTEGER NOT NULL,
    key_kind INTEGER NOT NULL,
    key BLOB NOT NULL,
    ts INTEGER,
    session INTEGER REFERENCES sessions (id),
    main INTEGER REFERENCES sessions (id),
    kind INTEGER NOT NULL,
    tool TEXT,
    call TEXT,
    truncated INTEGER NOT NULL,
    codec INTEGER NOT NULL,
    dictionary INTEGER,
    len INTEGER NOT NULL,
    bytes BLOB NOT NULL,
    UNIQUE (lsn, n),
    UNIQUE (key_kind, key, n)
) STRICT;

CREATE INDEX docs_calls ON docs (session, call, lsn, n) WHERE kind = 2;

CREATE INDEX docs_time ON docs (",
        time_key!(),
        ", lsn, n);

CREATE INDEX docs_sessions ON docs (session, ",
        time_key!(),
        ", lsn, n);

CREATE INDEX docs_mains ON docs (main, ",
        time_key!(),
        ", lsn, n);

CREATE VIRTUAL TABLE docs_fts USING fts5 (
    text,
    content = '',
    contentless_delete = 1,
    tokenize = 'trigram',
    detail = none
);
"
    ),
);

/// [`IndexWrite`] and [`IndexRead`] over one topic's index database, kept
/// apart from the topic's log database.
pub struct SqliteIndex {
    pub(crate) db: IndexDb,
    encoder: Encoder,
}

impl SqliteIndex {
    /// Opens the index database at `path`, creating it if needed, to read
    /// no doc's text longer than `line_ceiling`.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the database cannot be opened, is not in
    /// WAL mode afterwards, or has another schema version.
    pub fn open(path: impl AsRef<Path>, line_ceiling: u64) -> Result<Self, StorageError> {
        Self::with(SCHEMA.open(path.as_ref())?, line_ceiling)
    }

    pub fn open_in_memory(line_ceiling: u64) -> Result<Self, StorageError> {
        Self::with(SCHEMA.create_in_memory(|_| Ok(()))?, line_ceiling)
    }

    fn with(conn: Connection, line_ceiling: u64) -> Result<Self, StorageError> {
        let mut index = Self {
            db: IndexDb::new(conn, line_ceiling)?,
            encoder: Encoder::checksummed().map_err(crate::error::Error::from)?,
        };
        index.compress_with_the_newest()?;
        Ok(index)
    }

    /// Stores `dictionary`, trained at `trained` on `sample`, once the
    /// encoder has compressed the sample with it: zstd parses a dictionary
    /// only as it first compresses with it, and a crash there is to be the
    /// training's. On a failure the encoder goes back to the newest stored
    /// dictionary.
    fn store_dictionary(
        &mut self,
        trained: u64,
        dictionary: &[u8],
        sample: &Sample,
    ) -> Result<(), TrainError> {
        let tx = IndexTx::begin(&mut self.db.conn)?;
        let id = tx.insert_dictionary(trained, dictionary)?;
        tx.clear_skipped_training()?;
        let stored = Self::compress_sample(&mut self.encoder, id, dictionary, sample)
            .map_err(|error| TrainError::Failed(error.into()))
            .and_then(|()| Ok(tx.commit()?));
        if stored.is_err() {
            self.compress_with_the_newest()?;
        }
        stored
    }

    fn compress_sample(
        encoder: &mut Encoder,
        id: DictionaryId,
        dictionary: &[u8],
        sample: &Sample,
    ) -> io::Result<()> {
        encoder.set_dictionary(id, dictionary)?;
        for item in sample.items() {
            encoder.encode(item)?;
        }
        encoder.encode(sample.bytes())?;
        Ok(())
    }

    fn compress_with_the_newest(&mut self) -> Result<()> {
        self.encoder.clear_dictionary()?;
        let loaded = self.db.newest_dictionary().and_then(|newest| match newest {
            Some((id, dictionary)) => self.encoder.set_dictionary(id, &dictionary),
            None => Ok(()),
        });
        if let Err(error) = loaded {
            self.db.report_failed_load(&error);
        }
        Ok(())
    }

    /// Copies committed pages from the WAL back into the database, returning
    /// `None` if the database is not in WAL mode.
    pub fn checkpoint(&self, mode: CheckpointMode) -> Result<Option<WalCheckpoint>, StorageError> {
        Ok(checkpoint::checkpoint(&self.db.conn, mode)?)
    }
}

/// [`IndexRead`] over a read-only connection to a topic's index database.
///
/// Each reading thread opens its own; a [`SqliteIndex`] must have created
/// the database first.
pub struct SqliteIndexReader {
    db: IndexDb,
}

impl SqliteIndexReader {
    /// Opens the index at `path` to read no doc's text longer than
    /// `line_ceiling`.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the database does not exist, cannot be
    /// opened, or has a schema other than the current one.
    pub fn open(path: impl AsRef<Path>, line_ceiling: u64) -> Result<Self, StorageError> {
        let path = path.as_ref();
        retry_recovery(|| {
            Ok(Self {
                db: IndexDb::new(SCHEMA.open_read_only(path)?, line_ceiling)?,
            })
        })
    }

    /// Has the index's statements beat `beat`.
    pub(crate) fn beat_with(&self, beat: Arc<dyn Beat + Send + Sync>) {
        self.db.beat_with(beat);
    }
}

impl IndexRead for SqliteIndexReader {
    fn header(&self) -> Result<Option<Header>, StorageError> {
        retry_recovery(|| IndexRead::header(&self.db))
    }

    fn position(&self) -> Result<Checkpoint, StorageError> {
        retry_recovery(|| self.db.position())
    }

    fn checkpoint_at_or_before(&self, lsn: Lsn) -> Result<Checkpoint, StorageError> {
        retry_recovery(|| self.db.checkpoint_at_or_before(lsn))
    }

    fn scan(
        &self,
        after: Option<DocId>,
        upto: Lsn,
        limit: usize,
    ) -> Result<Vec<Doc>, StorageError> {
        retry_recovery(|| self.db.scan(after, upto, limit))
    }

    fn docs_of(&self, entries: &[Checkpoint]) -> Result<Vec<Option<EntryDocs>>, StorageError> {
        retry_recovery(|| self.db.docs_of(entries))
    }

    fn texts_of(
        &self,
        entry: Checkpoint,
        docs: Range<u32>,
    ) -> Result<Option<Vec<String>>, StorageError> {
        retry_recovery(|| self.db.texts_of(entry, docs.clone()))
    }

    fn copy_of(&self, key: KeyRef<'_>, n: u32) -> Result<Option<DocId>, StorageError> {
        retry_recovery(|| self.db.copy_of(key, n))
    }

    fn first_call(
        &self,
        session: SessionHandle,
        call: &str,
        upto: Lsn,
    ) -> Result<Option<(DocId, Option<String>)>, StorageError> {
        retry_recovery(|| self.db.first_call(session, call, upto))
    }

    fn session(&self, handle: SessionHandle) -> Result<Option<SessionRow>, StorageError> {
        retry_recovery(|| IndexRead::session(&self.db, handle))
    }

    fn unnamed(&self) -> Result<Vec<SessionHandle>, StorageError> {
        retry_recovery(|| self.db.unnamed())
    }

    fn link(&self, child: SessionHandle) -> Result<Option<Link>, StorageError> {
        retry_recovery(|| self.db.link(child))
    }

    fn links_at(&self, lsn: Lsn) -> Result<Vec<Link>, StorageError> {
        retry_recovery(|| self.db.links_at(lsn))
    }

    fn children(&self, parent: SessionHandle) -> Result<Vec<Link>, StorageError> {
        retry_recovery(|| self.db.children(parent))
    }

    fn sessions_starting(
        &self,
        prefix: &HandlePrefix,
        limit: usize,
    ) -> Result<Vec<SessionHandle>, StorageError> {
        retry_recovery(|| self.db.sessions_starting(prefix, limit))
    }

    fn printed_session(&self, handle: SessionHandle) -> Result<Printed, StorageError> {
        retry_recovery(|| self.db.printed_session(handle))
    }

    fn newest_of(&self, session: SessionHandle) -> Result<Doc, StorageError> {
        retry_recovery(|| self.db.newest_of(session))
    }

    fn printed_entry(&self, entry: Checkpoint) -> Result<Printed, StorageError> {
        retry_recovery(|| self.db.printed_entry(entry))
    }

    fn resolve_entry(&self, prefix: &RefPrefix) -> Result<EntryResolution, StorageError> {
        retry_recovery(|| self.db.resolve_entry(prefix))
    }
}

impl Search for SqliteIndexReader {
    fn search(
        &self,
        query: &Query,
        seal: &dyn CursorSeal,
        interrupt: &Interrupt,
        counts: &Counts,
    ) -> Result<Page, SearchError> {
        retry_recovery(|| self.db.search(query, seal, interrupt, counts))
    }
}

/// The index's read queries, shared by every connection that reads it.
pub(crate) struct IndexDb {
    pub(crate) conn: Connection,
    pub(crate) interrupt: Arc<Mutex<Interrupt>>,
    /// What the index's statements beat.
    pub(crate) beat: Arc<Mutex<Arc<dyn Beat + Send + Sync>>>,
    pub(crate) line_ceiling: u64,
    pub(crate) decoders: RefCell<Decoders>,
}

impl IndexDb {
    fn header(&self) -> Result<Option<Header>> {
        Ok(self
            .conn
            .query_row(
                "SELECT topic, parsers, line_ceiling FROM header",
                [],
                |row| {
                    Ok(Header {
                        topic: TopicId(row.get("topic")?),
                        parsers: row.get("parsers")?,
                        line_ceiling: row.get("line_ceiling")?,
                    })
                },
            )
            .optional()?)
    }

    fn docs(&self, after: Option<DocId>, upto: Lsn, limit: usize) -> Result<Vec<Doc>> {
        let (lsn, n) = after.map_or((-1, 0), |after| (bound(after.lsn.0), i64::from(after.n)));
        let mut stmt = self.conn.prepare_cached(concat!(
            "SELECT ",
            doc_columns!(),
            " FROM docs",
            handles!(),
            "WHERE (docs.lsn, docs.n) > (:lsn, :n) AND docs.lsn <= :upto
             ORDER BY docs.lsn, docs.n
             LIMIT :limit"
        ))?;
        let docs = stmt.query_map(
            named_params! {
                ":lsn": lsn,
                ":n": n,
                ":upto": bound(upto.0),
                ":limit": bound(limit),
                ":bound": bound(self.line_ceiling),
            },
            |row| self.doc(row),
        )?;
        Ok(docs.collect::<rusqlite::Result<_>>()?)
    }

    /// Runs `read` in one read transaction, so that an indexer rewinding
    /// meanwhile cannot pair a checkpoint with the docs of the entry that
    /// replaced it.
    fn in_one_read<T>(&self, read: impl FnOnce() -> Result<T>) -> Result<T> {
        let tx = self.conn.unchecked_transaction()?;
        let read = read()?;
        tx.finish()?;
        Ok(read)
    }

    /// Returns whether the index holds `entry` with its topic chain.
    fn holds(&self, entry: Checkpoint) -> Result<bool> {
        Ok(entry.lsn != Lsn(0) && self.conn.checkpoint_at_or_before(entry.lsn)? == entry)
    }

    fn doc_metas(&self, lsn: Lsn) -> Result<Vec<DocMeta>> {
        let mut stmt = self.conn.prepare_cached(concat!(
            "SELECT docs.lsn, docs.n, ts, sessions.handle AS session, kind, tool, call,
                    truncated, docs.len
             FROM docs",
            handles!(),
            "WHERE docs.lsn = :lsn
             ORDER BY docs.n"
        ))?;
        let rows = stmt.query_map(named_params! { ":lsn": bound(lsn.0) }, |row| {
            let len: u64 = row.get("len")?;
            if len > self.line_ceiling {
                return Err(TextError::Length(len).at(row, "len"));
            }
            let meta = doc_meta(row)?;
            Ok((row.get::<_, Option<[u8; 16]>>("session")?, meta))
        })?;
        rows.map(|row| {
            let (session, meta) = row?;
            let tool = Doc::printed_tool_of(
                self,
                meta.tool.as_deref(),
                meta.kind,
                session.map(SessionHandle),
                meta.call.as_deref(),
                Lsn::MAX,
            )?;
            Ok(DocMeta {
                tool,
                session: session.map(|session| self.printed(session)).transpose()?,
                ..meta
            })
        })
        .collect()
    }

    /// Returns `handle` as printed among the sessions the index holds: as
    /// long as it takes to tell it from its two neighbours in handle order.
    fn printed(&self, handle: [u8; 16]) -> Result<Printed> {
        let mut neighbours = Vec::with_capacity(4);
        for sql in SESSION_NEIGHBOURS {
            let neighbour = self
                .conn
                .prepare_cached(sql)?
                .query_row(named_params! { ":handle": handle }, |row| {
                    row.get::<_, [u8; 16]>(0)
                })
                .optional()?;
            neighbours.extend(neighbour);
        }
        let past = [&handle[..], &[0]].concat();
        let without_a_row = [
            self.held_among(iter::empty(), &[], &handle, true, 1)?,
            self.held_among(iter::empty(), &past, &PAST_EVERY_HANDLE, false, 1)?,
        ];
        neighbours.extend(without_a_row.concat().into_iter().map(|session| session.0));
        Ok(Printed::handle(&handle, neighbours))
    }

    fn handles_starting(&self, prefix: &HandlePrefix, limit: usize) -> Result<Vec<SessionHandle>> {
        let (lo, hi) = prefix.range();
        let hi = hi.unwrap_or_else(|| PAST_EVERY_HANDLE.to_vec());
        let mut stmt = self.conn.prepare_cached(SESSIONS_STARTING)?;
        let rows = stmt.query_map(
            named_params! { ":lo": lo, ":hi": hi, ":limit": bound(limit) },
            |row| row.get(0).map(SessionHandle),
        )?;
        self.held_among(rows, &lo, &hi, false, limit)
    }

    /// Returns up to `limit` of the sessions the index holds: `rows`, sessions
    /// with a row in ascending handle order, merged with the sessions without
    /// a row whose handles lie in `[lo, hi)`, read in ascending handle order,
    /// or in descending order if `descending`, which needs `rows` empty.
    fn held_among(
        &self,
        rows: impl Iterator<Item = rusqlite::Result<SessionHandle>>,
        lo: &[u8],
        hi: &[u8],
        descending: bool,
        limit: usize,
    ) -> Result<Vec<SessionHandle>> {
        let mut stmt = self
            .conn
            .prepare_cached(PARENTS_WITHOUT_A_ROW[usize::from(descending)])?;
        let parents = stmt.query_map(named_params! { ":lo": lo, ":hi": hi }, |row| {
            row.get(0).map(SessionHandle)
        })?;
        Self::first_held(
            rows,
            parents,
            |parent| self.tree_holds_a_main(parent),
            limit,
        )
    }

    /// Merges `rows`, which are held, and `parents`, both in ascending handle
    /// order unless `rows` is empty, into the first `limit` held sessions,
    /// reading each only as far as it needs and testing a parent with `held`
    /// only once it comes before the next row.
    fn first_held(
        mut rows: impl Iterator<Item = rusqlite::Result<SessionHandle>>,
        mut parents: impl Iterator<Item = rusqlite::Result<SessionHandle>>,
        mut held: impl FnMut(SessionHandle) -> Result<bool>,
        limit: usize,
    ) -> Result<Vec<SessionHandle>> {
        let mut first = Vec::new();
        let (mut row, mut parent) = (None, None);
        while first.len() < limit {
            if row.is_none() {
                row = rows.next().transpose()?;
            }
            if parent.is_none() {
                parent = parents.next().transpose()?;
            }
            match (row, parent) {
                (Some(next), None) => {
                    first.push(next);
                    row = None;
                }
                (Some(next), Some(other)) if next < other => {
                    first.push(next);
                    row = None;
                }
                (_, Some(other)) => {
                    if held(other)? {
                        first.push(other);
                    }
                    parent = None;
                }
                (None, None) => break,
            }
        }
        Ok(first)
    }

    /// Returns whether the tree of `session` holds a doc whose stored main
    /// session is in that tree.
    fn tree_holds_a_main(&self, session: SessionHandle) -> Result<bool> {
        for member in SessionTree::of(self, session, Lsn::MAX)?.sessions() {
            let mut stmt = self.conn.prepare_cached(IS_A_STORED_MAIN)?;
            if stmt.exists(named_params! { ":session": member.0 })? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn checkpoints_starting(&self, prefix: &RefPrefix, limit: usize) -> Result<Vec<Checkpoint>> {
        let (key_lo, key_hi) = prefix.first(2 * KEY_BYTES).range();
        let key_hi = key_hi.unwrap_or_else(|| PAST_EVERY_KEY.to_vec());
        let (lo, hi) = prefix.range();
        let hi = hi.unwrap_or_else(|| PAST_EVERY_CHAIN.to_vec());
        let mut stmt = self.conn.prepare_cached(ENTRIES_STARTING)?;
        let entries = stmt.query_map(
            named_params! {
                ":key_lo": key_lo,
                ":key_hi": key_hi,
                ":lo": lo,
                ":hi": hi,
                ":limit": bound(limit),
            },
            |row| {
                Ok(Checkpoint {
                    lsn: Lsn(row.get("lsn")?),
                    topic_chain: row.digest("topic_chain")?,
                })
            },
        )?;
        Ok(entries.collect::<rusqlite::Result<_>>()?)
    }

    /// Returns the reference of `entry` as printed among the entries with
    /// docs: against those whose topic chains share its first 4 bytes.
    pub(crate) fn printed_ref(&self, entry: Checkpoint) -> Result<Printed> {
        let mut stmt = self.conn.prepare_cached(PRINTED_ENTRY)?;
        let neighbours = stmt.query_map(
            named_params! {
                ":key": &entry.topic_chain.as_bytes()[..KEY_BYTES],
                ":lsn": bound(entry.lsn.0),
            },
            |row| row.digest("topic_chain"),
        )?;
        Ok(Printed::reference(
            &entry.topic_chain,
            neighbours.collect::<rusqlite::Result<Vec<_>>>()?,
        ))
    }

    fn newest_doc(&self, session: SessionHandle) -> Result<Doc> {
        let newest = |sql, session: SessionHandle| -> Result<Option<Doc>> {
            Ok(self
                .conn
                .prepare_cached(sql)?
                .query_row(
                    named_params! {
                        ":session": session.0,
                        ":bound": bound(self.line_ceiling),
                    },
                    |row| self.doc(row),
                )
                .optional()?)
        };
        if let Some(doc) = newest(NEWEST_OF, session)? {
            return Ok(doc);
        }
        let mut found = None;
        for member in SessionTree::of(self, session, Lsn::MAX)?.sessions() {
            found = found
                .into_iter()
                .chain(newest(NEWEST_OF_MAIN, member)?)
                .max_by_key(|doc: &Doc| TimeKey::new(doc.ts, doc.id));
        }
        Ok(found.ok_or_else(|| StorageError::new("no doc offers the session"))?)
    }

    fn session_row(&self, handle: SessionHandle) -> Result<Option<SessionRow>> {
        Ok(self
            .conn
            .prepare_cached(SESSION_ROW)?
            .query_row(named_params! { ":handle": handle.0 }, |row| {
                Ok(SessionRow {
                    harness: Harness(row.get("harness")?),
                    session: row.get("harness_id")?,
                })
            })
            .optional()?)
    }

    fn unnamed_rows(&self) -> Result<Vec<SessionHandle>> {
        let mut stmt = self.conn.prepare_cached(UNNAMED_SESSIONS)?;
        let handles = stmt.query_map([], |row| row.get(0).map(SessionHandle))?;
        Ok(handles.collect::<rusqlite::Result<_>>()?)
    }

    fn link_of(&self, child: SessionHandle) -> Result<Option<Link>> {
        Ok(self
            .conn
            .prepare_cached(LINK)?
            .query_row(named_params! { ":child": child.0 }, |row| {
                Ok(Link {
                    child,
                    parent: SessionHandle(row.get("parent")?),
                    lsn: Lsn(row.get("lsn")?),
                })
            })
            .optional()?)
    }

    fn links_stated_at(&self, lsn: Lsn) -> Result<Vec<Link>> {
        let mut stmt = self.conn.prepare_cached(LINKS_AT)?;
        let links = stmt.query_map(named_params! { ":lsn": bound(lsn.0) }, |row| {
            Ok(Link {
                child: SessionHandle(row.get("child")?),
                parent: SessionHandle(row.get("parent")?),
                lsn,
            })
        })?;
        Ok(links.collect::<rusqlite::Result<_>>()?)
    }

    fn links_naming(&self, parent: SessionHandle) -> Result<Vec<Link>> {
        let mut stmt = self.conn.prepare_cached(CHILDREN)?;
        let links = stmt.query_map(named_params! { ":parent": parent.0 }, |row| {
            Ok(Link {
                child: SessionHandle(row.get("child")?),
                parent,
                lsn: Lsn(row.get("lsn")?),
            })
        })?;
        Ok(links.collect::<rusqlite::Result<_>>()?)
    }

    fn texts(&self, lsn: Lsn, docs: Range<u32>) -> Result<Vec<String>> {
        let mut stmt = self.conn.prepare_cached(concat!(
            "SELECT ",
            text_columns!(),
            " FROM docs
             WHERE lsn = :lsn AND n >= :start AND n < :end
             ORDER BY n"
        ))?;
        let texts = stmt.query_map(
            named_params! {
                ":lsn": bound(lsn.0),
                ":start": docs.start,
                ":end": docs.end,
                ":bound": bound(self.line_ceiling),
            },
            |row| self.text(row),
        )?;
        Ok(texts.collect::<rusqlite::Result<_>>()?)
    }

    /// Reads a doc's text from the [`text_columns`] of `row`. Fails the
    /// row if its stored length or bytes are past the line ceiling, or if
    /// the bytes are not exactly that length of UTF-8 once decoded.
    pub(crate) fn text(&self, row: &Row<'_>) -> rusqlite::Result<String> {
        let len: u64 = row.get("len")?;
        let stored: u64 = row.get("stored")?;
        if len > self.line_ceiling {
            return Err(TextError::Length(len).at(row, "len"));
        }
        if stored > self.line_ceiling {
            return Err(TextError::Stored(stored).at(row, "bytes"));
        }
        let bytes = row.get_ref("bytes")?.as_blob()?;
        let decoded = match row.codec()? {
            Codec::Raw => bytes.to_vec(),
            Codec::Zstd(dictionary) => self
                .decoders
                .borrow_mut()
                .decode(dictionary, bytes, len, |id| self.dictionary(id))
                .map_err(|error| TextError::Frame(error).at(row, "bytes"))?,
        };
        if decoded.len() as u64 != len {
            return Err(TextError::Decoded(decoded.len()).at(row, "bytes"));
        }
        String::from_utf8(decoded).map_err(|error| TextError::Utf8(error).at(row, "bytes"))
    }

    /// Reads a doc's text as [`Self::text`] does, but gives `None`, and
    /// reports it, for a doc whose bytes do not decode to its text. A stored
    /// length or stored bytes past the line ceiling, and a failure to read
    /// the index, still fail.
    pub(crate) fn readable_text(&self, row: &Row<'_>) -> rusqlite::Result<Option<String>> {
        match self.text(row) {
            Ok(text) => Ok(Some(text)),
            Err(error) if TextError::does_not_read_back(&error) => {
                let topic = self
                    .header()
                    .ok()
                    .flatten()
                    .map(|header| tracing::field::debug(header.topic));
                let doc = DocId {
                    lsn: Lsn(row.get("lsn")?),
                    n: row.get("n")?,
                };
                warn!(topic, doc = ?doc, %error, "a doc does not read back");
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    /// Runs `read`, which decodes docs' text, keeping the dictionaries it
    /// loads only until it returns: a rewind can drop a dictionary and a
    /// later training store another under its id.
    pub(crate) fn decoding<T>(&self, read: impl FnOnce() -> T) -> T {
        let _loaded = DropGuard::new(&self.decoders, |decoders| decoders.borrow_mut().clear());
        read()
    }

    fn dictionary(&self, id: DictionaryId) -> io::Result<Vec<u8>> {
        let invalid = |problem: &str| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("dictionary {} {problem}", id.0),
            )
        };
        let (digest, bytes) = self
            .conn
            .prepare_cached(DICTIONARY)
            .and_then(|mut stmt| {
                stmt.query_row(
                    named_params! {
                        ":id": id,
                        ":bound": bound(Sample::LARGEST_DICTIONARY),
                    },
                    |row| {
                        Ok((
                            row.digest("digest")?,
                            row.get::<_, Option<Vec<u8>>>("bytes")?,
                        ))
                    },
                )
                .optional()
            })
            .map_err(io::Error::other)?
            .ok_or_else(|| invalid("is missing"))?;
        let bytes = bytes.ok_or_else(|| invalid("is past the largest a training makes"))?;
        if Digest::of(&bytes) != digest {
            return Err(invalid("does not match its digest"));
        }
        Ok(bytes)
    }

    fn report_failed_load(&self, error: &io::Error) {
        let topic = self
            .header()
            .ok()
            .flatten()
            .map(|header| tracing::field::debug(header.topic));
        warn!(topic, %error, "cannot load the index's dictionary");
    }

    fn newest_dictionary(&self) -> io::Result<Option<(DictionaryId, Vec<u8>)>> {
        let newest = self
            .conn
            .prepare_cached("SELECT id FROM dictionaries ORDER BY trained DESC LIMIT 1")
            .and_then(|mut stmt| stmt.query_row([], |row| row.get(0)).optional())
            .map_err(io::Error::other)?;
        newest.map(|id| Ok((id, self.dictionary(id)?))).transpose()
    }

    fn trainable(&self) -> Result<Trainable> {
        Ok(self.conn.query_row(
            "SELECT (SELECT coalesce(max(trainable), 0) FROM header) AS bytes,
                    (SELECT coalesce(max(trained), 0) FROM dictionaries) AS trained",
            [],
            |row| {
                Ok(Trainable {
                    bytes: row.get("bytes")?,
                    trained: row.get("trained")?,
                })
            },
        )?)
    }

    fn skipped_training(&self) -> Result<Option<u64>> {
        Ok(self
            .conn
            .query_row("SELECT skipped_training FROM header", [], |row| row.get(0))
            .optional()?
            .flatten())
    }

    fn fill(&self, sample: &mut Sample) -> Result<()> {
        self.decoding(|| {
            let mut stmt = self.conn.prepare_cached(concat!(
                "SELECT truncated, ",
                text_columns!(),
                " FROM docs ORDER BY lsn DESC, n DESC"
            ))?;
            let mut rows = stmt.query(named_params! { ":bound": bound(self.line_ceiling) })?;
            while !sample.is_full()
                && let Some(row) = rows.next()?
            {
                let trainable = Doc::trainable(row.get("len")?, row.get("truncated")?);
                if trainable > 0 {
                    sample.push(self.text(row)?.as_bytes(), trainable);
                }
            }
            Ok(())
        })
    }

    pub(crate) fn doc(&self, row: &Row<'_>) -> rusqlite::Result<Doc> {
        Self::doc_with(row, self.text(row)?)
    }

    /// Reads the doc of `row`, or `None` if its text does not read back, as
    /// [`Self::readable_text`] does.
    pub(crate) fn readable_doc(&self, row: &Row<'_>) -> rusqlite::Result<Option<Doc>> {
        self.readable_text(row)?
            .map(|text| Self::doc_with(row, text))
            .transpose()
    }

    fn doc_with(row: &Row<'_>, text: String) -> rusqlite::Result<Doc> {
        let key_column = row.as_ref().column_index("key")?;
        let key = StoredKey {
            kind: row.get("key_kind")?,
            bytes: Cow::Owned(row.get(key_column)?),
        };
        Ok(Doc {
            id: DocId {
                lsn: Lsn(row.get("lsn")?),
                n: row.get("n")?,
            },
            key: key.try_into().map_err(|error: FromSqlError| {
                rusqlite::Error::FromSqlConversionFailure(key_column, Type::Blob, error.into())
            })?,
            ts: row.get::<_, Option<i64>>("ts")?.map(Timestamp),
            session: row
                .get::<_, Option<[u8; 16]>>("session")?
                .map(SessionHandle),
            main: row.get::<_, Option<[u8; 16]>>("main")?.map(SessionHandle),
            kind: row.get::<_, KindCode>("kind")?.0,
            tool: row.get("tool")?,
            call: row.get("call")?,
            text,
            truncated: row.get("truncated")?,
        })
    }
}

#[derive(Debug, thiserror::Error)]
enum TextError {
    #[error("a stored length of {0} bytes is past the line ceiling")]
    Length(u64),
    #[error("{0} stored bytes are past the line ceiling")]
    Stored(u64),
    #[error("the text does not decode: {0}")]
    Frame(io::Error),
    #[error("the text decodes to {0} bytes, not its stored length")]
    Decoded(usize),
    #[error("the text is not UTF-8: {0}")]
    Utf8(std::string::FromUtf8Error),
}

impl TextError {
    /// Whether `error`, from [`IndexDb::text`], says the doc's bytes do not
    /// decode to its text, rather than that they are past the line ceiling
    /// or that the index could not be read.
    fn does_not_read_back(error: &rusqlite::Error) -> bool {
        match error {
            rusqlite::Error::IntegralValueOutOfRange(_, _) => true,
            rusqlite::Error::FromSqlConversionFailure(_, _, cause) => {
                match cause.downcast_ref::<Self>() {
                    Some(Self::Frame(error)) => error
                        .get_ref()
                        .is_none_or(|inner| !inner.is::<rusqlite::Error>()),
                    Some(Self::Decoded(_) | Self::Utf8(_)) => true,
                    Some(Self::Length(_) | Self::Stored(_)) | None => false,
                }
            }
            _ => false,
        }
    }

    fn at(self, row: &Row<'_>, column: &str) -> rusqlite::Error {
        match row.as_ref().column_index(column) {
            Ok(index) => {
                rusqlite::Error::FromSqlConversionFailure(index, Type::Blob, Box::new(self))
            }
            Err(error) => error,
        }
    }
}

impl IndexRead for IndexDb {
    fn header(&self) -> Result<Option<Header>, StorageError> {
        Ok(IndexDb::header(self)?)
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
        Ok(self.decoding(|| self.docs(after, upto, limit))?)
    }

    fn docs_of(&self, entries: &[Checkpoint]) -> Result<Vec<Option<EntryDocs>>, StorageError> {
        Ok(self.in_one_read(|| {
            entries
                .iter()
                .map(|&entry| {
                    if !self.holds(entry)? {
                        return Ok(None);
                    }
                    Ok(Some(EntryDocs {
                        reference: self.printed_ref(entry)?,
                        docs: self.doc_metas(entry.lsn)?,
                    }))
                })
                .collect()
        })?)
    }

    fn texts_of(
        &self,
        entry: Checkpoint,
        docs: Range<u32>,
    ) -> Result<Option<Vec<String>>, StorageError> {
        Ok(self.decoding(|| {
            self.in_one_read(|| {
                if self.holds(entry)? {
                    self.texts(entry.lsn, docs).map(Some)
                } else {
                    Ok(None)
                }
            })
        })?)
    }

    fn copy_of(&self, key: KeyRef<'_>, n: u32) -> Result<Option<DocId>, StorageError> {
        Ok(self.conn.stored_copy(key, n)?)
    }

    fn first_call(
        &self,
        session: SessionHandle,
        call: &str,
        upto: Lsn,
    ) -> Result<Option<(DocId, Option<String>)>, StorageError> {
        Ok(self.conn.first_call(session, call, upto)?)
    }

    fn session(&self, handle: SessionHandle) -> Result<Option<SessionRow>, StorageError> {
        Ok(self.session_row(handle)?)
    }

    fn unnamed(&self) -> Result<Vec<SessionHandle>, StorageError> {
        Ok(self.unnamed_rows()?)
    }

    fn link(&self, child: SessionHandle) -> Result<Option<Link>, StorageError> {
        Ok(self.link_of(child)?)
    }

    fn links_at(&self, lsn: Lsn) -> Result<Vec<Link>, StorageError> {
        Ok(self.links_stated_at(lsn)?)
    }

    fn children(&self, parent: SessionHandle) -> Result<Vec<Link>, StorageError> {
        Ok(self.links_naming(parent)?)
    }

    fn sessions_starting(
        &self,
        prefix: &HandlePrefix,
        limit: usize,
    ) -> Result<Vec<SessionHandle>, StorageError> {
        Ok(self.handles_starting(prefix, limit)?)
    }

    fn printed_session(&self, handle: SessionHandle) -> Result<Printed, StorageError> {
        Ok(self.printed(handle.0)?)
    }

    fn newest_of(&self, session: SessionHandle) -> Result<Doc, StorageError> {
        Ok(self.decoding(|| self.newest_doc(session))?)
    }

    fn entries_starting(
        &self,
        prefix: &RefPrefix,
        limit: usize,
    ) -> Result<Vec<Checkpoint>, StorageError> {
        Ok(self.checkpoints_starting(prefix, limit)?)
    }

    fn printed_entry(&self, entry: Checkpoint) -> Result<Printed, StorageError> {
        Ok(self.printed_ref(entry)?)
    }

    fn resolve_entry(&self, prefix: &RefPrefix) -> Result<EntryResolution, StorageError> {
        Ok(self.in_one_read(|| Ok(index::resolve_entry(self, prefix)?))?)
    }
}

/// The statements that read the session handles just before and just after
/// `:handle`.
const SESSION_NEIGHBOURS: [&str; 2] = [
    "SELECT handle FROM sessions WHERE handle < :handle ORDER BY handle DESC LIMIT 1",
    "SELECT handle FROM sessions WHERE handle > :handle ORDER BY handle LIMIT 1",
];

/// The newest doc in the time orders of those whose session or stored main
/// session is `:session`: the newer of the newest in each of the two orders.
const NEWEST_OF: &str = concat!(
    "SELECT ",
    doc_columns!(),
    " FROM docs",
    handles!(),
    "WHERE docs.id = (
         SELECT id FROM (
             SELECT * FROM (
                 SELECT id, ",
    time_key!(),
    " AS t, lsn, n FROM docs
                 WHERE session = (SELECT id FROM sessions WHERE handle = :session)
                 ORDER BY ",
    time_key!(),
    " DESC, lsn DESC, n DESC
                 LIMIT 1)
             UNION ALL
             SELECT * FROM (
                 SELECT id, ",
    time_key!(),
    " AS t, lsn, n FROM docs
                 WHERE main = (SELECT id FROM sessions WHERE handle = :session)
                 ORDER BY ",
    time_key!(),
    " DESC, lsn DESC, n DESC
                 LIMIT 1))
         ORDER BY t DESC, lsn DESC, n DESC
         LIMIT 1)"
);

/// The newest doc in the time orders of those whose stored main session is
/// `:session`.
const NEWEST_OF_MAIN: &str = concat!(
    "SELECT ",
    doc_columns!(),
    " FROM docs",
    handles!(),
    "WHERE docs.id = (
         SELECT id FROM docs
         WHERE main = (SELECT id FROM sessions WHERE handle = :session)
         ORDER BY ",
    time_key!(),
    " DESC, lsn DESC, n DESC
         LIMIT 1)"
);

/// Whether a doc's stored main session is `:session`.
const IS_A_STORED_MAIN: &str = "SELECT 1 FROM docs
     WHERE main = (SELECT id FROM sessions WHERE handle = :session)";

/// The sessions that parent links name as parent that have no row, with
/// handles in `[:lo, :hi)`: in handle order, then in reverse.
const PARENTS_WITHOUT_A_ROW: [&str; 2] = [
    "SELECT DISTINCT parent FROM links
     WHERE parent >= :lo AND parent < :hi
       AND NOT EXISTS (SELECT 1 FROM sessions WHERE handle = links.parent)
     ORDER BY parent",
    "SELECT DISTINCT parent FROM links
     WHERE parent >= :lo AND parent < :hi
       AND NOT EXISTS (SELECT 1 FROM sessions WHERE handle = links.parent)
     ORDER BY parent DESC",
];

const LINK: &str = "SELECT parent, lsn FROM links WHERE child = :child";

const LINKS_AT: &str = "SELECT child, parent FROM links WHERE lsn = :lsn ORDER BY child";

const CHILDREN: &str = "SELECT child, lsn FROM links WHERE parent = :parent ORDER BY child";

const SESSION_ROW: &str = "SELECT harness, harness_id FROM sessions WHERE handle = :handle";

/// A dictionary's digest, and its bytes if they are a blob within `:bound`,
/// so that SQLite never loads a longer value.
const DICTIONARY: &str = "SELECT digest,
            CASE WHEN typeof(bytes) = 'blob' AND octet_length(bytes) <= :bound
            THEN bytes END AS bytes
     FROM dictionaries WHERE id = :id";

/// Bytes of a topic chain that `checkpoints_refs` keys it by.
const KEY_BYTES: usize = 4;

/// The checkpoints of the entries with docs whose topic chains lie in
/// `[:lo, :hi)`, found by their keys in `[:key_lo, :key_hi)`, in the index's
/// order.
const ENTRIES_STARTING: &str = concat!(
    "SELECT c.lsn, c.topic_chain FROM checkpoints c
     WHERE ",
    chain_key!("c"),
    " >= :key_lo AND ",
    chain_key!("c"),
    " < :key_hi
       AND c.topic_chain >= :lo AND c.topic_chain < :hi
       AND EXISTS (SELECT 1 FROM docs WHERE docs.lsn = c.lsn)
     ORDER BY ",
    chain_key!("c"),
    ", c.lsn
     LIMIT :limit"
);

/// The topic chains of the entries with docs other than `:lsn` whose key is
/// `:key`.
const PRINTED_ENTRY: &str = concat!(
    "SELECT c.topic_chain FROM checkpoints c
     WHERE ",
    chain_key!("c"),
    " = :key AND c.lsn != :lsn
       AND EXISTS (SELECT 1 FROM docs WHERE docs.lsn = c.lsn)"
);

const SESSIONS_STARTING: &str = "SELECT handle FROM sessions
     WHERE handle >= :lo AND handle < :hi
     ORDER BY handle
     LIMIT :limit";

/// Deletes the session row `:id` if no doc names it, as its session or as
/// its stored main session.
const DROP_SESSION: &str = "DELETE FROM sessions
     WHERE id = :id
       AND NOT EXISTS (SELECT 1 FROM docs WHERE session = :id)
       AND NOT EXISTS (SELECT 1 FROM docs WHERE main = :id)";

const UNNAMED_SESSIONS: &str = "SELECT handle FROM sessions
     WHERE NOT EXISTS (SELECT 1 FROM docs WHERE docs.session = sessions.id)
       AND NOT EXISTS (SELECT 1 FROM docs WHERE docs.main = sessions.id)
     ORDER BY handle";

const FIRST_CALL: &str = "SELECT lsn, n, tool FROM docs
     WHERE kind = 2
       AND session = (SELECT id FROM sessions WHERE handle = :session)
       AND call = :call
       AND lsn <= :upto
     ORDER BY lsn, n
     LIMIT 1";

macro_rules! read_through_db {
    ($type:ty) => {
        impl IndexRead for $type {
            fn header(&self) -> Result<Option<Header>, StorageError> {
                IndexRead::header(&self.db)
            }

            fn position(&self) -> Result<Checkpoint, StorageError> {
                self.db.position()
            }

            fn checkpoint_at_or_before(&self, lsn: Lsn) -> Result<Checkpoint, StorageError> {
                self.db.checkpoint_at_or_before(lsn)
            }

            fn scan(
                &self,
                after: Option<DocId>,
                upto: Lsn,
                limit: usize,
            ) -> Result<Vec<Doc>, StorageError> {
                self.db.scan(after, upto, limit)
            }

            fn docs_of(
                &self,
                entries: &[Checkpoint],
            ) -> Result<Vec<Option<EntryDocs>>, StorageError> {
                self.db.docs_of(entries)
            }

            fn texts_of(
                &self,
                entry: Checkpoint,
                docs: Range<u32>,
            ) -> Result<Option<Vec<String>>, StorageError> {
                self.db.texts_of(entry, docs)
            }

            fn copy_of(&self, key: KeyRef<'_>, n: u32) -> Result<Option<DocId>, StorageError> {
                self.db.copy_of(key, n)
            }

            fn first_call(
                &self,
                session: SessionHandle,
                call: &str,
                upto: Lsn,
            ) -> Result<Option<(DocId, Option<String>)>, StorageError> {
                self.db.first_call(session, call, upto)
            }

            fn session(&self, handle: SessionHandle) -> Result<Option<SessionRow>, StorageError> {
                IndexRead::session(&self.db, handle)
            }

            fn unnamed(&self) -> Result<Vec<SessionHandle>, StorageError> {
                self.db.unnamed()
            }

            fn link(&self, child: SessionHandle) -> Result<Option<Link>, StorageError> {
                self.db.link(child)
            }

            fn links_at(&self, lsn: Lsn) -> Result<Vec<Link>, StorageError> {
                self.db.links_at(lsn)
            }

            fn children(&self, parent: SessionHandle) -> Result<Vec<Link>, StorageError> {
                self.db.children(parent)
            }

            fn sessions_starting(
                &self,
                prefix: &HandlePrefix,
                limit: usize,
            ) -> Result<Vec<SessionHandle>, StorageError> {
                self.db.sessions_starting(prefix, limit)
            }

            fn printed_session(&self, handle: SessionHandle) -> Result<Printed, StorageError> {
                self.db.printed_session(handle)
            }

            fn newest_of(&self, session: SessionHandle) -> Result<Doc, StorageError> {
                self.db.newest_of(session)
            }

            fn entries_starting(
                &self,
                prefix: &RefPrefix,
                limit: usize,
            ) -> Result<Vec<Checkpoint>, StorageError> {
                self.db.entries_starting(prefix, limit)
            }

            fn printed_entry(&self, entry: Checkpoint) -> Result<Printed, StorageError> {
                self.db.printed_entry(entry)
            }

            fn resolve_entry(&self, prefix: &RefPrefix) -> Result<EntryResolution, StorageError> {
                self.db.resolve_entry(prefix)
            }
        }

        impl Search for $type {
            fn search(
                &self,
                query: &Query,
                seal: &dyn CursorSeal,
                interrupt: &Interrupt,
                counts: &Counts,
            ) -> Result<Page, SearchError> {
                self.db.search(query, seal, interrupt, counts)
            }
        }
    };
}

read_through_db!(SqliteIndex);

impl IndexWrite for SqliteIndex {
    fn reset(&mut self, header: Header) -> Result<(), StorageError> {
        let tx = IndexTx::begin(&mut self.db.conn)?;
        tx.reset(header)?;
        tx.commit()?;
        Ok(self.compress_with_the_newest()?)
    }

    fn apply(&mut self, batch: Batch<'_>) -> Result<(), StorageError> {
        let tx = IndexTx::begin(&mut self.db.conn)?;
        tx.apply(&batch, &mut self.encoder)?;
        Ok(tx.commit()?)
    }

    fn rewind(&mut self, to: Lsn) -> Result<(), StorageError> {
        let tx = IndexTx::begin(&mut self.db.conn)?;
        tx.rewind(to)?;
        tx.commit()?;
        Ok(self.compress_with_the_newest()?)
    }

    fn trainable(&self) -> Result<Trainable, StorageError> {
        Ok(self.db.trainable()?)
    }

    fn train(&mut self, sample: u64) -> Result<Option<Trained>, TrainError> {
        let trainable = self.db.trainable()?;
        if trainable.since_trained() == 0 {
            return Ok(None);
        }
        let mut taken = Sample::new(sample, trainable);
        self.db.fill(&mut taken)?;
        let (dictionary, trained) = taken.train()?;
        self.store_dictionary(trainable.bytes, &dictionary, &taken)?;
        Ok(Some(trained))
    }

    fn skipped_training(&self) -> Result<Option<u64>, StorageError> {
        Ok(self.db.skipped_training()?)
    }

    fn skip_training(&mut self, trained: u64) -> Result<(), StorageError> {
        let tx = IndexTx::begin(&mut self.db.conn)?;
        tx.skip_training(trained)?;
        Ok(tx.commit()?)
    }
}

/// Queries that read the index on any connection, inside a transaction or not.
trait IndexLookups {
    fn checkpoint_at_or_before(&self, lsn: Lsn) -> Result<Checkpoint>;

    /// Returns the first copy stored of the doc `key` and `n` name.
    fn stored_copy(&self, key: KeyRef<'_>, n: u32) -> Result<Option<DocId>>;

    /// Returns what [`IndexRead::first_call`] does.
    fn first_call(
        &self,
        session: SessionHandle,
        call: &str,
        upto: Lsn,
    ) -> Result<Option<(DocId, Option<String>)>>;
}

impl IndexLookups for Connection {
    fn stored_copy(&self, key: KeyRef<'_>, n: u32) -> Result<Option<DocId>> {
        let key = StoredKey::from(&key);
        Ok(self
            .prepare_cached(
                "SELECT lsn, n FROM docs WHERE key_kind = :key_kind AND key = :key AND n = :n",
            )?
            .query_row(
                named_params! { ":key_kind": key.kind, ":key": key.bytes, ":n": n },
                |row| {
                    Ok(DocId {
                        lsn: Lsn(row.get("lsn")?),
                        n: row.get("n")?,
                    })
                },
            )
            .optional()?)
    }

    fn first_call(
        &self,
        session: SessionHandle,
        call: &str,
        upto: Lsn,
    ) -> Result<Option<(DocId, Option<String>)>> {
        Ok(self
            .prepare_cached(FIRST_CALL)?
            .query_row(
                named_params! { ":session": session.0, ":call": call, ":upto": bound(upto.0) },
                |row| {
                    let id = DocId {
                        lsn: Lsn(row.get("lsn")?),
                        n: row.get("n")?,
                    };
                    Ok((id, row.get("tool")?))
                },
            )
            .optional()?)
    }

    fn checkpoint_at_or_before(&self, lsn: Lsn) -> Result<Checkpoint> {
        let found = self
            .prepare_cached(
                "SELECT lsn, topic_chain FROM checkpoints
                 WHERE lsn <= :lsn
                 ORDER BY lsn DESC
                 LIMIT 1",
            )?
            .query_row(named_params! { ":lsn": bound(lsn.0) }, |row| {
                Ok(Checkpoint {
                    lsn: Lsn(row.get("lsn")?),
                    topic_chain: row.digest("topic_chain")?,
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
             DELETE FROM links;
             DELETE FROM sessions;
             DELETE FROM checkpoints;
             DELETE FROM dictionaries;
             DELETE FROM header;",
        )?;
        self.0.execute(
            "INSERT INTO header (topic, parsers, line_ceiling)
             VALUES (:topic, :parsers, :line_ceiling)",
            named_params! {
                ":topic": header.topic.0,
                ":parsers": header.parsers,
                ":line_ceiling": header.line_ceiling,
            },
        )?;
        self.0.execute(
            "INSERT INTO checkpoints (lsn, topic_chain) VALUES (0, :seed)",
            named_params! { ":seed": header.topic.seed().as_bytes() },
        )?;
        Ok(())
    }

    fn apply(&self, batch: &Batch<'_>, encoder: &mut Encoder) -> Result<()> {
        let topic = self.topic()?.expect("apply before reset");
        let position = self.0.checkpoint_at_or_before(Lsn::MAX)?.lsn;
        batch.assert_follows(position);
        let mut trainable = 0;
        let mut inserted = Vec::with_capacity(batch.docs.len());
        for doc in &batch.docs {
            if let Some(id) = self.insert(topic, doc, encoder)? {
                trainable += Doc::trainable(doc.text.len() as u64, doc.truncated);
                inserted.push((id, doc.text));
            }
        }
        // FTS5 flushes its pending terms to a new segment at the start of each
        // statement that writes `docs`, so the batch's docs are added to
        // `docs_fts` after all of them, as one segment.
        let mut fts = self
            .0
            .prepare_cached("INSERT INTO docs_fts (rowid, text) VALUES (:id, :text)")?;
        for (id, text) in inserted {
            fts.execute(named_params! { ":id": id, ":text": text })?;
        }
        self.0
            .prepare_cached("UPDATE header SET trainable = trainable + :trainable")?
            .execute(named_params! { ":trainable": trainable })?;
        let mut link = self.0.prepare_cached(
            "INSERT INTO links (child, parent, lsn) VALUES (:child, :parent, :lsn)
             ON CONFLICT (child) DO NOTHING",
        )?;
        for stated in batch.links.iter().filter_map(|link| link.to_link(topic)) {
            link.execute(named_params! {
                ":child": stated.child.0,
                ":parent": stated.parent.0,
                ":lsn": stated.lsn.0,
            })?;
        }
        let mut insert = self.0.prepare_cached(
            "INSERT INTO checkpoints (lsn, topic_chain) VALUES (:lsn, :topic_chain)",
        )?;
        for checkpoint in batch.checkpoints(position) {
            insert.execute(named_params! {
                ":lsn": checkpoint.lsn.0,
                ":topic_chain": checkpoint.topic_chain.as_bytes(),
            })?;
        }
        Ok(())
    }

    fn rewind(&self, to: Lsn) -> Result<()> {
        let to = named_params! { ":to": bound(to.0) };
        let found = self
            .0
            .query_row("SELECT 1 FROM checkpoints WHERE lsn = :to", to, |_| Ok(()))
            .optional()?;
        assert!(found.is_some(), "rewind to a non-checkpoint");
        self.0.execute(
            "DELETE FROM docs_fts WHERE rowid IN (SELECT id FROM docs WHERE lsn > :to)",
            to,
        )?;
        let mut sessions = BTreeSet::new();
        let mut trainable = 0;
        {
            let mut deleted = self.0.prepare(
                "DELETE FROM docs WHERE lsn > :to RETURNING session, main, len, truncated",
            )?;
            let mut rows = deleted.query(to)?;
            while let Some(row) = rows.next()? {
                sessions.extend(row.get::<_, Option<i64>>("session")?);
                sessions.extend(row.get::<_, Option<i64>>("main")?);
                trainable += Doc::trainable(row.get("len")?, row.get("truncated")?);
            }
        }
        self.0.execute(
            "UPDATE header SET trainable = trainable - :trainable, skipped_training = NULL",
            named_params! { ":trainable": trainable },
        )?;
        self.0.execute(
            "DELETE FROM dictionaries WHERE trained > (SELECT trainable FROM header)",
            [],
        )?;
        let mut drop_session = self.0.prepare_cached(DROP_SESSION)?;
        for id in sessions {
            drop_session.execute(named_params! { ":id": id })?;
        }
        self.0.execute("DELETE FROM links WHERE lsn > :to", to)?;
        self.0
            .execute("DELETE FROM checkpoints WHERE lsn > :to", to)?;
        Ok(())
    }

    fn topic(&self) -> Result<Option<TopicId>> {
        Ok(self
            .0
            .query_row("SELECT topic FROM header", [], |row| {
                row.get(0).map(TopicId)
            })
            .optional()?)
    }

    /// Returns the id of the row `row` names under `handle`, adding the row
    /// if there is none.
    fn session_id(&self, handle: SessionHandle, row: &SessionRow) -> Result<i64> {
        Ok(self
            .0
            .prepare_cached(
                "INSERT INTO sessions (handle, harness, harness_id)
                 VALUES (:handle, :harness, :harness_id)
                 ON CONFLICT (handle) DO UPDATE SET handle = excluded.handle
                 RETURNING id",
            )?
            .query_row(
                named_params! {
                    ":handle": handle.0,
                    ":harness": row.harness.0,
                    ":harness_id": row.session,
                },
                |row| row.get(0),
            )?)
    }

    fn skip_training(&self, trained: u64) -> Result<()> {
        self.0.execute(
            "UPDATE header SET skipped_training = :trained",
            named_params! { ":trained": trained },
        )?;
        Ok(())
    }

    fn clear_skipped_training(&self) -> Result<()> {
        self.0
            .execute("UPDATE header SET skipped_training = NULL", [])?;
        Ok(())
    }

    fn insert_dictionary(&self, trained: u64, dictionary: &[u8]) -> Result<DictionaryId> {
        Ok(self.0.query_row(
            "INSERT INTO dictionaries (trained, digest, bytes)
             VALUES (:trained, :digest, :bytes)
             RETURNING id",
            named_params! {
                ":trained": trained,
                ":digest": Digest::of(dictionary).as_bytes(),
                ":bytes": dictionary,
            },
            |row| row.get(0),
        )?)
    }

    /// Adds `doc` to `docs` but not to `docs_fts`, unless a copy of it is
    /// stored, and returns its row's id.
    fn insert(
        &self,
        topic: TopicId,
        doc: &DocRef<'_>,
        encoder: &mut Encoder,
    ) -> Result<Option<i64>> {
        if self.0.stored_copy(doc.key, doc.id.n)?.is_some() {
            return Ok(None);
        }
        let key = StoredKey::from(&doc.key);
        let rows = doc.rows(topic);
        let looked_up: Option<String>;
        let tool = match (doc.tool, doc.kind, &rows.session, doc.call) {
            (None, Kind::ToolOutput, Some((session, _)), Some(call)) => {
                looked_up = self
                    .0
                    .first_call(*session, call, Lsn::MAX)?
                    .and_then(|(_, tool)| tool);
                looked_up.as_deref()
            }
            _ => doc.tool,
        };
        let text = encoder.encode(doc.text.as_bytes())?;
        let session = rows
            .session
            .map(|(handle, row)| self.session_id(handle, &row))
            .transpose()?;
        let main = rows
            .main
            .map(|(handle, row)| self.session_id(handle, &row))
            .transpose()?;
        let id: i64 = self
            .0
            .prepare_cached(
                "INSERT INTO docs (lsn, n, key_kind, key, ts, session, main, kind, tool,
                                   call, truncated, codec, dictionary, len, bytes)
                 VALUES (:lsn, :n, :key_kind, :key, :ts, :session, :main, :kind, :tool,
                         :call, :truncated, :codec, :dictionary, :len, :bytes)
                 RETURNING id",
            )?
            .query_row(
                named_params! {
                    ":lsn": doc.id.lsn.0,
                    ":n": doc.id.n,
                    ":key_kind": key.kind,
                    ":key": key.bytes,
                    ":ts": doc.ts.map(|ts| ts.0),
                    ":session": session,
                    ":main": main,
                    ":kind": KindCode(doc.kind),
                    ":tool": tool,
                    ":call": doc.call,
                    ":truncated": doc.truncated,
                    ":codec": text.codec,
                    ":dictionary": text.codec.dictionary(),
                    ":len": doc.text.len(),
                    ":bytes": text.bytes,
                },
                |row| row.get("id"),
            )?;
        Ok(Some(id))
    }
}

/// Reads a [`DocMeta`] but its handles.
fn doc_meta(row: &Row<'_>) -> rusqlite::Result<DocMeta> {
    Ok(DocMeta {
        id: DocId {
            lsn: Lsn(row.get("lsn")?),
            n: row.get("n")?,
        },
        ts: row.get::<_, Option<i64>>("ts")?.map(Timestamp),
        session: None,
        kind: row.get::<_, KindCode>("kind")?.0,
        tool: row.get("tool")?,
        call: row.get("call")?,
        len: row.get("len")?,
        truncated: row.get("truncated")?,
    })
}

/// A [`Kind`] as stored.
pub(crate) struct KindCode(pub(crate) Kind);

impl ToSql for KindCode {
    fn to_sql(&self, a: Assign<'_>) -> rusqlite::Result<()> {
        a.assign_int(match self.0 {
            Kind::Prompt => 0,
            Kind::Response => 1,
            Kind::ToolCall => TOOL_CALL,
            Kind::ToolOutput => 3,
            Kind::Other => 4,
            Kind::Thinking => 5,
        })
    }
}

impl FromSql for KindCode {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        Ok(Self(match value.as_i64()? {
            0 => Kind::Prompt,
            1 => Kind::Response,
            TOOL_CALL => Kind::ToolCall,
            3 => Kind::ToolOutput,
            4 => Kind::Other,
            5 => Kind::Thinking,
            code => return Err(FromSqlError::OutOfRange(code)),
        }))
    }
}

/// A [`DocKey`] as stored. A [`DocKey::Line`] or a [`DocKey::Placeholder`]
/// is its identity and digest, which have fixed widths, followed by its path,
/// so distinct keys of a kind never share an encoding.
struct StoredKey<'k> {
    kind: i64,
    bytes: Cow<'k, [u8]>,
}

impl<'k> From<&'k KeyRef<'k>> for StoredKey<'k> {
    fn from(key: &'k KeyRef<'k>) -> Self {
        match key {
            KeyRef::Record(id) => Self {
                kind: 0,
                bytes: Cow::Borrowed(id.as_bytes()),
            },
            KeyRef::Line { stream, digest } => Self::line(1, stream, digest),
            KeyRef::Stub(digest) => Self {
                kind: 2,
                bytes: Cow::Borrowed(digest.as_bytes()),
            },
            KeyRef::Placeholder { stream, digest } => Self::line(3, stream, digest),
        }
    }
}

impl StoredKey<'_> {
    fn line(kind: i64, stream: &StreamId, digest: &Digest) -> Self {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&stream.identity.0);
        bytes.extend_from_slice(digest.as_bytes());
        bytes.extend_from_slice(&stream.path[..]);
        Self {
            kind,
            bytes: Cow::Owned(bytes),
        }
    }

    fn to_line(&self) -> Option<(StreamId, Digest)> {
        let (identity, rest) = self.bytes.split_first_chunk::<16>()?;
        let (digest, path) = rest.split_first_chunk::<32>()?;
        Some((
            StreamId::new(IdentityId(*identity), path.to_vec()),
            Digest::from_bytes(*digest),
        ))
    }
}

impl TryFrom<StoredKey<'_>> for DocKey {
    type Error = FromSqlError;

    fn try_from(key: StoredKey<'_>) -> FromSqlResult<Self> {
        let decoded = match key.kind {
            0 => String::from_utf8(key.bytes.into_owned())
                .ok()
                .map(DocKey::Record),
            1 => key
                .to_line()
                .map(|(stream, digest)| DocKey::Line { stream, digest }),
            2 => <[u8; 32]>::try_from(key.bytes.as_ref())
                .ok()
                .map(|digest| DocKey::Stub(Digest::from_bytes(digest))),
            3 => key
                .to_line()
                .map(|(stream, digest)| DocKey::Placeholder { stream, digest }),
            _ => None,
        };
        decoded.ok_or_else(|| FromSqlError::Other("bad doc key".into()))
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::collections::BTreeSet;

    use taipe_core::index::{
        Bump, DocId, DocRef, IndexRead, IndexWrite, Indexer, KeyRef, Kind, Parser, Parsers,
        Recovery, Step, Watch, Yielded, match_expression, trigrams,
    };
    use taipe_core::log::{Entry, Harness, Kept, Lsn, ReadLimit, TopicId};
    use tempfile::TempDir;

    use taipe_core::index::conformance::{HEADER, apply, doc};
    use taipe_core::log::conformance::{push, stream};

    use super::{
        CHILDREN, DROP_SESSION, ENTRIES_STARTING, FIRST_CALL, IS_A_STORED_MAIN, IndexDb, KEY_BYTES,
        LINK, LINKS_AT, NEWEST_OF, NEWEST_OF_MAIN, PARENTS_WITHOUT_A_ROW, PRINTED_ENTRY,
        SESSION_NEIGHBOURS, SESSION_ROW, SESSIONS_STARTING, SqliteIndex, SqliteIndexReader,
        UNNAMED_SESSIONS,
    };
    use crate::{SqliteLog, SqliteReader};
    use taipe_core::index::SessionHandle;

    taipe_core::index_conformance!(in_memory);

    mod search {
        taipe_core::search_conformance!(super::in_memory);
    }

    fn in_memory() -> SqliteIndex {
        SqliteIndex::open_in_memory(1 << 20).unwrap()
    }

    fn ids(index: &SqliteIndex, sql: &str, term: &str) -> BTreeSet<i64> {
        index
            .db
            .conn
            .prepare(sql)
            .unwrap()
            .query_map([term], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }

    /// Returns the docs FTS names as candidates for `term`: those holding
    /// every trigram of it, which is all a `detail=none` table can answer.
    fn candidates(index: &SqliteIndex, term: &str) -> BTreeSet<i64> {
        let mut query = String::new();
        match_expression([term], &mut query).unwrap();
        ids(
            index,
            "SELECT rowid FROM docs_fts WHERE docs_fts MATCH ?1",
            &query,
        )
    }

    /// Asserts that FTS holds exactly the stored docs: the candidates for each
    /// term are the docs whose text holds every trigram of it, no fewer and
    /// no stale rows. `integrity-check` cannot compare a contentless table
    /// with anything.
    fn assert_fts_matches_docs(index: &SqliteIndex, terms: &[&str]) {
        index
            .db
            .conn
            .execute(
                "INSERT INTO docs_fts (docs_fts) VALUES ('integrity-check')",
                [],
            )
            .unwrap();
        let docs: Vec<(i64, String)> = index
            .db
            .conn
            .prepare(concat!("SELECT id, ", text_columns!(), " FROM docs"))
            .unwrap()
            .query_map(
                rusqlite::named_params! { ":bound": index.db.line_ceiling },
                |row| Ok((row.get("id")?, index.db.text(row)?)),
            )
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        for term in terms {
            let expected: BTreeSet<i64> = docs
                .iter()
                .filter(|(_, text)| {
                    let text = text.to_lowercase();
                    trigrams(term).all(|t| text.contains(&t.to_lowercase()))
                })
                .map(|(id, _)| *id)
                .collect();
            assert_eq!(candidates(index, term), expected, "term {term:?}");
        }
    }

    #[test]
    fn match_expression_finds_case_multibyte_and_quotes_as_fts5_folds_them() {
        let mut index = in_memory();
        index.reset(HEADER).unwrap();
        apply(
            &mut index,
            3,
            vec![
                doc(1, 0, "a", "Grüße aus Köln"),
                doc(2, 0, "b", r#"say "hi" now"#),
                doc(3, 0, "c", "plain text"),
            ],
        );
        let found = |term: &str| candidates(&index, term).into_iter().collect::<Vec<_>>();
        assert_eq!(found("GRÜẞE"), [1]);
        assert_eq!(found("GRÜßE"), [1]);
        assert_eq!(found("köln"), [1]);
        assert_eq!(found(r#""hi""#), [2]);
        assert_eq!(found("PLAIN"), [3]);
    }

    /// Returns the segments of `docs_fts`, from its structure record: a
    /// 4-byte cookie, a 4-byte version for a structure V2, then the levels
    /// and the segments as varints, each below 128 here.
    fn fts_segments(index: &SqliteIndex) -> u8 {
        let structure: Vec<u8> = index
            .db
            .conn
            .query_row("SELECT block FROM docs_fts_data WHERE id = 10", [], |row| {
                row.get(0)
            })
            .unwrap();
        let at = if structure[4..8] == *b"\xff\x00\x00\x01" {
            8
        } else {
            4
        };
        assert!(structure[at] < 0x80 && structure[at + 1] < 0x80);
        structure[at + 1]
    }

    #[test]
    fn a_batch_adds_one_fts_segment() {
        let mut index = in_memory();
        index.reset(HEADER).unwrap();
        let docs: Vec<_> = (1..=40)
            .map(|lsn| doc(lsn, 0, &format!("k{lsn}"), &format!("doc {lsn} term{lsn}")))
            .collect();
        apply(&mut index, 40, docs);
        assert_eq!(fts_segments(&index), 1);
        apply(&mut index, 41, vec![doc(41, 0, "k41", "doc 41")]);
        assert_eq!(fts_segments(&index), 2);
    }

    #[test]
    fn fts_follows_docs_through_dedup_rewind_and_reset() {
        let mut index = in_memory();
        index.reset(HEADER).unwrap();
        let terms = ["alpha", "beta", "gamma", "delta", "Mixed Case", "ase wi"];
        apply(&mut index, 1, vec![doc(1, 0, "a", "alpha beta")]);
        apply(
            &mut index,
            3,
            vec![
                doc(2, 0, "a", "gamma copy"),
                doc(3, 0, "c", "gamma Mixed Case with"),
            ],
        );
        assert_fts_matches_docs(&index, &terms);
        assert_eq!(candidates(&index, "gamma").len(), 1);

        index.rewind(Lsn(1)).unwrap();
        assert_fts_matches_docs(&index, &terms);
        apply(&mut index, 2, vec![doc(2, 0, "d", "delta gamma")]);
        assert_fts_matches_docs(&index, &terms);

        index.reset(HEADER).unwrap();
        assert_fts_matches_docs(&index, &terms);
        apply(&mut index, 1, vec![doc(1, 0, "a", "beta again")]);
        assert_fts_matches_docs(&index, &terms);
    }

    fn plan(index: &SqliteIndex, sql: &str) -> String {
        let mut stmt = index
            .db
            .conn
            .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
            .unwrap();
        let mut rows = stmt.raw_query();
        let mut plan = Vec::new();
        while let Some(row) = rows.next().unwrap() {
            plan.push(row.get::<_, String>(3).unwrap());
        }
        plan.join("; ")
    }

    #[test]
    fn hot_queries_use_indexes() {
        let index = in_memory();
        let cases = [
            (
                "SELECT bytes FROM docs WHERE (lsn, n) > (1, 0) AND lsn <= 9 ORDER BY lsn, n LIMIT 5",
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
    fn the_handles_statements_seek_their_indexes() {
        let index = in_memory();
        let cases = [
            (
                DROP_SESSION,
                &["docs_sessions (session=?)", "docs_mains (main=?)"][..],
            ),
            (
                UNNAMED_SESSIONS,
                &["docs_sessions (session=?)", "docs_mains (main=?)"],
            ),
            (LINK, &["PRIMARY KEY (child=?)"]),
            (LINKS_AT, &["links_lsns (lsn=?)"]),
            (CHILDREN, &["links_parents (parent=?)"]),
            (
                FIRST_CALL,
                &[
                    "docs_calls (session=? AND call=? AND lsn<?)",
                    "sqlite_autoindex_sessions_1 (handle=?)",
                ],
            ),
            (
                SESSIONS_STARTING,
                &["sqlite_autoindex_sessions_1 (handle>? AND handle<?)"],
            ),
            (SESSION_ROW, &["sqlite_autoindex_sessions_1 (handle=?)"]),
            (
                PARENTS_WITHOUT_A_ROW[0],
                &[
                    "links_parents (parent>? AND parent<?)",
                    "sqlite_autoindex_sessions_1 (handle=?)",
                ],
            ),
            (
                PARENTS_WITHOUT_A_ROW[1],
                &[
                    "links_parents (parent>? AND parent<?)",
                    "sqlite_autoindex_sessions_1 (handle=?)",
                ],
            ),
            (
                IS_A_STORED_MAIN,
                &[
                    "docs_mains (main=?)",
                    "sqlite_autoindex_sessions_1 (handle=?)",
                ],
            ),
            (
                NEWEST_OF_MAIN,
                &[
                    "docs_mains (main=?)",
                    "sqlite_autoindex_sessions_1 (handle=?)",
                ],
            ),
            (
                SESSION_NEIGHBOURS[0],
                &["sqlite_autoindex_sessions_1 (handle<?)"],
            ),
            (
                SESSION_NEIGHBOURS[1],
                &["sqlite_autoindex_sessions_1 (handle>?)"],
            ),
            (
                concat!(
                    "SELECT ",
                    doc_columns!(),
                    " FROM docs",
                    handles!(),
                    "WHERE docs.lsn = 1"
                ),
                &[
                    "SEARCH sessions USING INTEGER PRIMARY KEY",
                    "SEARCH mains USING INTEGER PRIMARY KEY",
                ],
            ),
        ];
        for (sql, seeks) in cases {
            let plan = plan(&index, sql);
            for seek in seeks {
                assert!(plan.contains(seek), "{sql}: {plan}");
            }
            assert!(!plan.contains("SCAN docs"), "{sql}: {plan}");
            assert!(!plan.contains("TEMP B-TREE"), "{sql}: {plan}");
        }
    }

    #[test]
    fn a_prefix_reads_at_most_one_held_session_past_those_it_takes() {
        let session = |byte: u8| SessionHandle([byte; 16]);
        let rows = [2, 4, 6, 8].map(session);
        let parents = [1, 3, 5, 7].map(session);
        for limit in 0..=9 {
            let read = Cell::new(0);
            let first = IndexDb::first_held(
                rows.iter().map(|&row| {
                    read.set(read.get() + 1);
                    Ok(row)
                }),
                parents.iter().map(|&parent| Ok(parent)),
                |parent| {
                    let held = parent != session(5);
                    read.set(read.get() + usize::from(held));
                    Ok(held)
                },
                limit,
            )
            .unwrap();
            let mut expected: Vec<SessionHandle> = (rows.iter().chain(&parents))
                .copied()
                .filter(|&held| held != session(5))
                .collect();
            expected.sort_unstable();
            expected.truncate(limit);
            assert_eq!(first, expected, "{limit}");
            assert!(read.get() <= limit + 1, "{limit}: {}", read.get());
        }
    }

    #[test]
    fn the_newest_doc_is_read_from_the_end_of_two_slices() {
        let index = in_memory();
        let plan = plan(&index, NEWEST_OF);
        for seek in [
            "docs_sessions (session=?)",
            "docs_mains (main=?)",
            "sqlite_autoindex_sessions_1 (handle=?)",
        ] {
            assert!(plan.contains(seek), "{plan}");
        }
        assert!(!plan.contains("SCAN docs"), "{plan}");
        assert_eq!(plan.matches("TEMP B-TREE").count(), 1, "{plan}");
    }

    #[test]
    fn the_key_bound_is_as_wide_as_the_key_indexed() {
        assert_eq!(chain_key!(), format!("substr(topic_chain, 1, {KEY_BYTES})"));
        assert_eq!(
            chain_key!("c"),
            format!("substr(c.topic_chain, 1, {KEY_BYTES})")
        );
    }

    #[test]
    fn the_reference_statements_seek_the_key_of_the_topic_chain() {
        let index = in_memory();
        let refs = "SEARCH c USING INDEX checkpoints_refs";
        for (sql, seek) in [
            (ENTRIES_STARTING, format!("{refs} (<expr>>? AND <expr><?)")),
            (PRINTED_ENTRY, format!("{refs} (<expr>=?)")),
        ] {
            let plan = plan(&index, sql);
            assert!(plan.contains(&seek), "{sql}: {plan}");
            assert!(
                plan.contains("sqlite_autoindex_docs_1 (lsn=?)"),
                "{sql}: {plan}"
            );
            assert!(!plan.contains("SCAN"), "{sql}: {plan}");
            assert!(!plan.contains("TEMP B-TREE"), "{sql}: {plan}");
        }
    }

    #[test]
    fn a_row_no_doc_names_is_unnamed() {
        let mut index = in_memory();
        index.reset(HEADER).unwrap();
        apply(&mut index, 1, [doc(1, 0, "a", "one").of("s", Some("m"))]);
        assert_eq!(index.unnamed().unwrap(), []);
        index
            .db
            .conn
            .execute_batch(
                "INSERT INTO sessions (handle, harness, harness_id)
                 VALUES (x'00000000000000000000000000000001', 'words', 'lost');",
            )
            .unwrap();
        assert_eq!(
            index.unnamed().unwrap(),
            [SessionHandle([
                0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1
            ])]
        );
    }

    #[test]
    fn deleting_a_row_a_doc_names_fails_its_foreign_key() {
        let mut index = in_memory();
        index.reset(HEADER).unwrap();
        apply(&mut index, 1, [doc(1, 0, "a", "one").of("s", None)]);
        apply(&mut index, 2, [doc(2, 0, "b", "two").of("s", None)]);
        let before = index.scan(None, Lsn::MAX, usize::MAX).unwrap();
        let tx = index.db.conn.transaction().unwrap();
        let deleted = tx.execute("DELETE FROM sessions", []);
        assert!(deleted.is_err(), "{deleted:?}");
        drop(tx);
        index.rewind(Lsn(1)).unwrap();
        assert_eq!(index.scan(None, Lsn::MAX, usize::MAX).unwrap(), before[..1]);
        assert!(
            IndexRead::session(&index, before[0].session.unwrap())
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn reader_sees_what_the_writer_applied() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("topic.index.sqlite");
        let mut index = SqliteIndex::open(&path, 1 << 20).unwrap();
        index.reset(HEADER).unwrap();
        apply(
            &mut index,
            2,
            vec![doc(1, 0, "a", "one"), doc(2, 0, "b", "two")],
        );
        let reader = SqliteIndexReader::open(&path, 1 << 20).unwrap();
        let same = |reader: &SqliteIndexReader, index: &SqliteIndex| {
            assert_eq!(reader.header().unwrap(), index.header().unwrap());
            assert_eq!(reader.position().unwrap(), index.position().unwrap());
            assert_eq!(
                reader.checkpoint_at_or_before(Lsn(1)).unwrap(),
                index.checkpoint_at_or_before(Lsn(1)).unwrap()
            );
            assert_eq!(
                reader.scan(None, Lsn::MAX, usize::MAX).unwrap(),
                index.scan(None, Lsn::MAX, usize::MAX).unwrap()
            );
            let entry = index.checkpoint_at_or_before(Lsn(1)).unwrap();
            assert_eq!(
                reader.printed_entry(entry).unwrap(),
                index.printed_entry(entry).unwrap()
            );
            for prefix in ["z", "k", "zz"] {
                let prefix = prefix.parse().unwrap();
                assert_eq!(
                    reader.entries_starting(&prefix, 6).unwrap(),
                    index.entries_starting(&prefix, 6).unwrap()
                );
                assert_eq!(
                    reader.resolve_entry(&prefix).unwrap(),
                    index.resolve_entry(&prefix).unwrap()
                );
            }
        };
        same(&reader, &index);

        apply(&mut index, 3, vec![doc(3, 0, "c", "three")]);
        same(&reader, &index);
        assert_eq!(reader.position().unwrap().lsn, Lsn(3));
    }

    #[test]
    fn reader_refuses_a_missing_database() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("absent.index.sqlite");
        assert!(SqliteIndexReader::open(&path, 1 << 20).is_err());
        assert!(!path.exists());
    }

    #[test]
    fn reader_connection_rejects_writes() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("topic.index.sqlite");
        SqliteIndex::open(&path, 1 << 20)
            .unwrap()
            .reset(HEADER)
            .unwrap();
        let reader = SqliteIndexReader::open(&path, 1 << 20).unwrap();
        assert!(reader.db.conn.execute("DELETE FROM header", []).is_err());
    }

    #[test]
    fn reopened_file_keeps_the_index() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("topic.index.sqlite");
        let mut index = SqliteIndex::open(&path, 1 << 20).unwrap();
        index.reset(HEADER).unwrap();
        apply(
            &mut index,
            2,
            vec![doc(1, 0, "a", "one"), doc(2, 0, "b", "two")],
        );
        let position = index.position().unwrap();
        let docs = index.scan(None, Lsn::MAX, usize::MAX).unwrap();
        drop(index);

        let index = SqliteIndex::open(&path, 1 << 20).unwrap();
        assert_eq!(index.header().unwrap(), Some(HEADER));
        assert_eq!(index.position().unwrap(), position);
        assert_eq!(index.scan(None, Lsn::MAX, usize::MAX).unwrap(), docs);
    }

    struct Lines;

    impl Parser for Lines {
        fn parse<'b>(&self, entry: &'b Entry, _: &'b Bump, out: &mut Yielded<'b>) {
            let Kept::Whole(bytes) = &entry.kept else {
                panic!("test lines are whole");
            };
            out.docs.push(DocRef {
                id: DocId {
                    lsn: entry.lsn,
                    n: 0,
                },
                key: KeyRef::Line {
                    stream: &entry.stream,
                    digest: entry.digest,
                },
                ts: None,
                harness: &entry.harness,
                session: None,
                main: None,
                kind: Kind::Other,
                tool: None,
                call: None,
                text: std::str::from_utf8(bytes).unwrap().trim_end(),
                truncated: false,
            });
        }
    }

    fn append(log: &mut SqliteLog, path: &str, lines: &[&str]) {
        let lines: Vec<String> = lines.iter().map(|line| format!("{line}\n")).collect();
        push(log, &stream(1, path), "lines", &lines);
    }

    #[test]
    fn indexer_resumes_over_log_and_index_files() {
        let dir = TempDir::new().unwrap();
        let log_path = dir.path().join("topic.sqlite");
        let index_path = dir.path().join("topic.index.sqlite");
        let mut log = SqliteLog::create(&log_path, TopicId([1; 16])).unwrap();
        append(&mut log, "a", &["one", "two"]);
        append(&mut log, "b", &["one", "three"]);
        let indexer = || {
            Indexer::new(
                Parsers::new(1, 1 << 20).with(Harness::from("lines"), Box::new(Lines)),
                ReadLimit::entries(3),
            )
        };
        let run = |indexer: &Indexer| -> Vec<String> {
            let reader = SqliteReader::open(&log_path).unwrap();
            let mut index = SqliteIndex::open(&index_path, 1 << 20).unwrap();
            indexer.recover(&reader, &mut index).unwrap();
            while let Step::Indexed(_) = indexer.step(&reader, &mut index, Watch::NONE).unwrap() {}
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
        let mut index = SqliteIndex::open(&index_path, 1 << 20).unwrap();
        assert_eq!(
            indexer().recover(&reader, &mut index).unwrap(),
            Recovery::Resumed(Lsn(4))
        );
        drop(index);
        assert_eq!(run(&indexer()), ["one", "two", "one", "three", "four"]);
    }

    mod text {
        use rusqlite::named_params;
        use taipe_core::index::conformance::{HEADER, apply, doc};
        use taipe_core::index::{IndexRead, IndexWrite};
        use taipe_core::log::{Lsn, StorageError};

        use super::super::{Codec, Encoder, SqliteIndex};

        const B: u64 = 4352;
        const B_BYTES: usize = 4352;

        fn compressible(len: usize) -> String {
            "the same words again ".repeat(400)[..len].to_owned()
        }

        fn holding(texts: &[&str]) -> SqliteIndex {
            let mut index = SqliteIndex::open_in_memory(B).unwrap();
            index.reset(HEADER).unwrap();
            let docs: Vec<_> = (1..)
                .zip(texts)
                .map(|(lsn, text)| doc(lsn, 0, &format!("k{lsn}"), text))
                .collect();
            apply(&mut index, texts.len() as u64, docs);
            index
        }

        fn read(index: &SqliteIndex, lsn: u64) -> Result<String, StorageError> {
            let entry = index.checkpoint_at_or_before(Lsn(lsn)).unwrap();
            let texts = index.texts_of(entry, 0..1)?.unwrap();
            let scanned = index.scan(None, Lsn(lsn), usize::MAX)?;
            assert_eq!(scanned.last().unwrap().text, texts[0]);
            Ok(texts[0].clone())
        }

        fn meta_len(index: &SqliteIndex, lsn: u64) -> Result<usize, StorageError> {
            let entry = index.checkpoint_at_or_before(Lsn(lsn)).unwrap();
            Ok(index.docs_of(&[entry])?[0].as_ref().unwrap().docs[0].len)
        }

        fn stored(index: &SqliteIndex, lsn: u64) -> (i64, u64, Vec<u8>) {
            index
                .db
                .conn
                .query_row(
                    "SELECT codec, len, bytes FROM docs WHERE lsn = ?1",
                    [lsn],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .unwrap()
        }

        fn store(index: &SqliteIndex, lsn: u64, codec: i64, len: u64, bytes: &[u8]) {
            index
                .db
                .conn
                .execute(
                    "UPDATE docs SET codec = ?2, len = ?3, bytes = ?4 WHERE lsn = ?1",
                    rusqlite::params![lsn, codec, len, bytes],
                )
                .unwrap();
        }

        fn frame(text: &[u8]) -> Vec<u8> {
            let encoded = Encoder::checksummed().unwrap().encode(text).unwrap();
            assert_eq!(encoded.codec, Codec::Zstd(None));
            encoded.bytes.into_owned()
        }

        #[test]
        fn text_round_trips_compressed_and_raw() {
            let long = compressible(3000);
            let index = holding(&["short", &long, ""]);
            assert_eq!(stored(&index, 1).0, Codec::RAW);
            let (codec, len, bytes) = stored(&index, 2);
            assert_eq!((codec, len), (Codec::ZSTD, 3000));
            assert!(bytes.len() < 3000);
            assert_eq!(read(&index, 1).unwrap(), "short");
            assert_eq!(read(&index, 2).unwrap(), long);
            assert_eq!(read(&index, 3).unwrap(), "");
        }

        #[test]
        fn doc_metas_report_the_decoded_length() {
            let long = compressible(3000);
            let index = holding(&["short", &long]);
            assert_eq!(meta_len(&index, 1).unwrap(), 5);
            assert_eq!(meta_len(&index, 2).unwrap(), 3000);
        }

        #[test]
        fn text_of_the_line_ceiling_reads_and_one_byte_more_fails() {
            let text = compressible(B_BYTES);
            let longer = format!("{text}y");
            let index = holding(&[&text, &longer]);
            assert_eq!(stored(&index, 2).0, Codec::ZSTD);
            assert_eq!(read(&index, 1).unwrap(), text);
            assert_eq!(meta_len(&index, 1).unwrap(), B_BYTES);
            assert!(read(&index, 2).is_err());
            assert!(meta_len(&index, 2).is_err());

            let text = "x".repeat(B_BYTES);
            store(&index, 1, Codec::RAW, B, text.as_bytes());
            store(&index, 2, Codec::RAW, B + 1, format!("{text}y").as_bytes());
            assert_eq!(read(&index, 1).unwrap(), text);
            assert_eq!(meta_len(&index, 1).unwrap(), B_BYTES);
            assert!(read(&index, 2).is_err());
            assert!(meta_len(&index, 2).is_err());
        }

        #[test]
        fn a_codec_other_than_raw_or_zstd_fails() {
            let index = holding(&["four"]);
            store(&index, 1, 2, 4, b"four");
            assert!(read(&index, 1).is_err());
        }

        #[test]
        fn a_frame_declaring_more_than_its_stored_length_fails() {
            let index = holding(&["placeholder"]);
            let text = compressible(B_BYTES + 1);
            store(&index, 1, Codec::ZSTD, B, &frame(text.as_bytes()));
            assert!(read(&index, 1).is_err());
        }

        #[test]
        fn a_frame_shorter_than_its_stored_length_fails() {
            let index = holding(&["placeholder"]);
            let text = compressible(3000);
            store(&index, 1, Codec::ZSTD, 3001, &frame(text.as_bytes()));
            assert!(read(&index, 1).is_err());
        }

        #[test]
        fn raw_bytes_of_another_length_than_stored_fail() {
            let index = holding(&["twelve bytes"]);
            store(&index, 1, Codec::RAW, 11, b"twelve bytes");
            assert!(read(&index, 1).is_err());
            store(&index, 1, Codec::RAW, 13, b"twelve bytes");
            assert!(read(&index, 1).is_err());
        }

        #[test]
        fn bytes_past_the_line_ceiling_are_not_loaded_and_fail_the_read() {
            let index = holding(&["placeholder"]);
            store(&index, 1, Codec::RAW, B, &vec![b'x'; B_BYTES + 1]);
            let loaded: Option<Vec<u8>> = index
                .db
                .conn
                .query_row(
                    concat!("SELECT ", text_columns!(), " FROM docs WHERE lsn = 1"),
                    named_params! { ":bound": B },
                    |row| row.get("bytes"),
                )
                .unwrap();
            assert_eq!(loaded, None);
            assert!(read(&index, 1).is_err());
        }

        #[test]
        fn a_flipped_byte_in_a_frame_fails_on_its_checksum() {
            let text = format!("{}UNIQUE", compressible(3000));
            let index = holding(&[&text]);
            let (codec, len, mut bytes) = stored(&index, 1);
            assert_eq!(codec, Codec::ZSTD);
            let at = bytes
                .windows(6)
                .position(|window| window == b"UNIQUE")
                .expect("the literal is stored raw");
            bytes[at] = b'V';
            store(&index, 1, codec, len, &bytes);
            assert!(read(&index, 1).is_err());
        }

        #[test]
        fn bytes_that_are_not_utf8_fail() {
            let index = holding(&["four"]);
            store(&index, 1, Codec::RAW, 4, b"fo\xffr");
            assert!(read(&index, 1).is_err());
        }

        #[test]
        fn a_negative_stored_length_fails() {
            let index = holding(&["four"]);
            store_len(&index, -1);
            assert!(read(&index, 1).is_err());
            assert!(meta_len(&index, 1).is_err());
        }

        fn store_len(index: &SqliteIndex, len: i64) {
            index
                .db
                .conn
                .execute("UPDATE docs SET len = ?1", [len])
                .unwrap();
        }

        /// A column after `bytes` would load an over-bound blob's overflow
        /// pages whenever it is read.
        #[test]
        fn bytes_is_the_last_column_of_docs() {
            let columns = index_columns(&SqliteIndex::open_in_memory(B).unwrap());
            assert_eq!(columns.last().map(String::as_str), Some("bytes"));
        }

        fn index_columns(index: &SqliteIndex) -> Vec<String> {
            index
                .db
                .conn
                .prepare("SELECT name FROM pragma_table_info('docs') ORDER BY cid")
                .unwrap()
                .query_map([], |row| row.get(0))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap()
        }
    }

    mod dictionaries {
        use std::ops::RangeInclusive;
        use std::path::Path;
        use std::time::Duration;

        use rusqlite::{Connection, ErrorCode, StatementStatus, named_params};
        use taipe_core::index::conformance::{HEADER, Parsed, apply, doc, harness, held};
        use taipe_core::index::{DocId, IndexRead, IndexWrite, SessionHandle};
        use taipe_core::log::{Digest, Lsn, StorageError, TrainError, Trained};
        use taipe_core::search::conformance::interrupt_after;
        use taipe_core::search::{Counts, Order, PlainSeal, Query, Search};
        use tempfile::TempDir;

        use super::super::{DICTIONARY, SqliteIndex, SqliteIndexReader};
        use crate::codec::DictionaryId;
        use crate::error::Error;
        use crate::sample::Sample;
        use crate::testing::reported;
        use crate::wal::StorageFailure;

        const CEILING: u64 = 1 << 20;
        const SAMPLE: u64 = 2 << 20;

        fn wide(first: u64, count: u64) -> Vec<Parsed> {
            (first..first + count)
                .map(|lsn| {
                    let text = format!(
                        "{lsn}: {} {}",
                        "lorem ipsum dolor sit amet ".repeat(400),
                        lsn * 7919
                    );
                    doc(lsn, 0, &format!("w{lsn}"), &text)
                })
                .collect()
        }

        fn apply_all(index: &mut SqliteIndex, docs: &[Parsed]) {
            apply(index, docs.last().unwrap().id.lsn.0, docs);
        }

        fn train(index: &mut SqliteIndex) {
            index.train(SAMPLE).unwrap().expect("trained");
        }

        fn in_memory() -> SqliteIndex {
            let mut index = SqliteIndex::open_in_memory(CEILING).unwrap();
            index.reset(HEADER).unwrap();
            index
        }

        fn fresh(path: &Path) -> SqliteIndex {
            let mut index = SqliteIndex::open(path, CEILING).unwrap();
            index.reset(HEADER).unwrap();
            index
        }

        fn trained(mut index: SqliteIndex, twice: bool) -> SqliteIndex {
            apply_all(&mut index, &wide(1, 10));
            train(&mut index);
            apply_all(&mut index, &wide(11, 10));
            if twice {
                train(&mut index);
                apply_all(&mut index, &wide(21, 10));
            }
            index
        }

        fn column(index: &SqliteIndex, sql: &str) -> Vec<Option<u64>> {
            index
                .db
                .conn
                .prepare(sql)
                .unwrap()
                .query_map([], |row| row.get(0))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap()
        }

        fn used(index: &SqliteIndex) -> Vec<Option<u64>> {
            column(index, "SELECT dictionary FROM docs ORDER BY lsn, n")
        }

        fn ids(index: &SqliteIndex) -> Vec<Option<u64>> {
            column(index, "SELECT id FROM dictionaries ORDER BY id")
        }

        fn stored_bytes(index: &SqliteIndex, lsns: RangeInclusive<u64>) -> u64 {
            index
                .db
                .conn
                .query_row(
                    "SELECT sum(length(bytes)) FROM docs WHERE lsn BETWEEN ?1 AND ?2",
                    [lsns.start(), lsns.end()],
                    |row| row.get(0),
                )
                .unwrap()
        }

        fn read(index: &dyn IndexRead, lsn: u64) -> Result<String, StorageError> {
            let entry = index.checkpoint_at_or_before(Lsn(lsn)).unwrap();
            Ok(index.texts_of(entry, 0..1)?.unwrap().remove(0))
        }

        fn reads(index: &dyn IndexRead, lsns: RangeInclusive<u64>) -> Vec<bool> {
            lsns.map(|lsn| read(index, lsn).is_ok()).collect()
        }

        fn runs<T: Clone>(runs: &[(T, usize)]) -> Vec<T> {
            runs.iter()
                .flat_map(|(value, count)| vec![value.clone(); *count])
                .collect()
        }

        #[test]
        fn docs_applied_after_a_training_use_it_and_every_doc_reads_back() {
            let index = trained(in_memory(), false);
            assert_eq!(used(&index), runs(&[(None, 10), (Some(1), 10)]));
            let docs = [wide(1, 10), wide(11, 10)].concat();
            assert_eq!(index.scan(None, Lsn::MAX, usize::MAX).unwrap(), held(&docs));

            let mut untrained = in_memory();
            apply_all(&mut untrained, &docs);
            assert!(stored_bytes(&index, 11..=20) < stored_bytes(&untrained, 11..=20));
        }

        #[test]
        fn a_rewind_past_a_training_drops_its_dictionary_and_later_docs_use_the_earlier_one() {
            let mut index = trained(in_memory(), true);
            assert_eq!(ids(&index), [Some(1), Some(2)]);
            let ((), reports) = reported(|| index.rewind(Lsn(15)).unwrap());
            assert_eq!(reports, "");
            assert_eq!(ids(&index), [Some(1)]);
            apply_all(&mut index, &wide(16, 10));
            assert_eq!(used(&index), runs(&[(None, 10), (Some(1), 15)]));
            assert_eq!(reads(&index, 1..=25), [true; 25]);
        }

        #[test]
        fn a_reset_drops_every_dictionary() {
            let mut index = trained(in_memory(), false);
            index.reset(HEADER).unwrap();
            assert_eq!(ids(&index), []);
            apply_all(&mut index, &wide(1, 10));
            assert_eq!(used(&index), [None; 10]);
        }

        #[test]
        fn a_reopened_index_compresses_with_its_newest_dictionary() {
            let dir = TempDir::new().unwrap();
            let path = dir.path().join("index.db");
            drop(trained(fresh(&path), true));
            let (mut index, reports) = reported(|| SqliteIndex::open(&path, CEILING).unwrap());
            assert_eq!(reports, "");
            apply_all(&mut index, &wide(31, 5));
            assert_eq!(used(&index)[30..], [Some(2); 5]);
        }

        fn assert_warned(reports: &str, sql: &str) {
            assert_eq!(reports.lines().count(), 1, "{sql}: {reports}");
            assert!(reports.contains("WARN"), "{sql}: {reports}");
            assert!(
                reports.contains("cannot load the index's dictionary"),
                "{sql}: {reports}"
            );
            let topic = format!("topic={:?}", HEADER.topic);
            assert!(reports.contains(&topic), "{sql}: {reports}");
        }

        fn damage(path: &Path, sql: &str) {
            let over = vec![b'x'; Sample::LARGEST_DICTIONARY + 1];
            let conn = Connection::open(path).unwrap();
            let changed = if sql.contains(":over") {
                conn.execute(
                    sql,
                    named_params! { ":over": over, ":digest": Digest::of(&over).as_bytes() },
                )
            } else {
                conn.execute(sql, [])
            };
            assert_eq!(changed.unwrap(), usize::from(sql != DROPPED), "{sql}");
        }

        const DROPPED: &str = "DROP TABLE dictionaries";

        const DAMAGES: [&str; 3] = [
            "UPDATE dictionaries SET bytes = zeroblob(length(bytes)) WHERE id = 1",
            "UPDATE dictionaries SET digest = zeroblob(32) WHERE id = 1",
            "UPDATE dictionaries SET bytes = :over, digest = :digest WHERE id = 1",
        ];

        #[test]
        fn a_writer_whose_dictionary_fails_to_load_at_open_compresses_with_none() {
            for sql in DAMAGES.into_iter().chain([DROPPED]) {
                let dir = TempDir::new().unwrap();
                let path = dir.path().join("index.db");
                drop(trained(fresh(&path), false));
                damage(&path, sql);
                let (mut index, reports) = reported(|| SqliteIndex::open(&path, CEILING).unwrap());
                assert_warned(&reports, sql);
                apply_all(&mut index, &wide(21, 10));
                assert_eq!(
                    used(&index),
                    runs(&[(None, 10), (Some(1), 10), (None, 10)]),
                    "{sql}"
                );
                let expected = runs(&[(true, 10), (false, 10), (true, 10)]);
                assert_eq!(reads(&index, 1..=30), expected, "{sql}");
                let reader = SqliteIndexReader::open(&path, CEILING).unwrap();
                assert_eq!(reads(&reader, 1..=30), expected, "{sql}");
                let after = DocId { lsn: Lsn(20), n: 0 };
                let applied = index.scan(Some(after), Lsn::MAX, 10).unwrap();
                assert_eq!(applied, held(&wide(21, 10)), "{sql}");
                assert!(index.scan(None, Lsn::MAX, 30).is_err(), "{sql}");
            }
        }

        #[test]
        fn a_search_leaves_out_the_docs_of_a_dictionary_that_fails_to_load() {
            let query = Query {
                terms: vec!["lorem".to_owned()],
                order: Order::Oldest,
                limit: 30,
                ..Query::default()
            };
            let search = |index: &SqliteIndex| {
                index.search(
                    &query,
                    &PlainSeal,
                    &interrupt_after(usize::MAX).0,
                    &Counts::default(),
                )
            };
            for sql in DAMAGES {
                let dir = TempDir::new().unwrap();
                let path = dir.path().join("index.db");
                drop(trained(fresh(&path), false));
                damage(&path, sql);
                let index = SqliteIndex::open(&path, CEILING).unwrap();
                let (page, reports) = reported(|| search(&index).unwrap());
                let hits: Vec<&str> = page
                    .hits
                    .iter()
                    .map(|hit| {
                        assert_eq!(hit.snippet.start, 0);
                        hit.snippet.text.split_once(':').unwrap().0
                    })
                    .collect();
                let expected: Vec<String> = (1..=10).map(|lsn| lsn.to_string()).collect();
                assert_eq!(hits, expected, "{sql}");
                assert_eq!(
                    reports.matches("a doc does not read back").count(),
                    10,
                    "{sql}: {reports}"
                );
            }
            let dir = TempDir::new().unwrap();
            let path = dir.path().join("index.db");
            drop(trained(fresh(&path), false));
            let index = SqliteIndex::open(&path, CEILING).unwrap();
            damage(&path, DROPPED);
            let (failed, reports) = reported(|| search(&index));
            assert!(failed.is_err(), "{failed:?}");
            assert!(!reports.contains("a doc does not read back"), "{reports}");
        }

        #[test]
        fn a_failed_load_is_reported_without_a_topic_when_the_header_cannot_be_read() {
            let dir = TempDir::new().unwrap();
            let path = dir.path().join("index.db");
            drop(trained(fresh(&path), false));
            damage(&path, DAMAGES[0]);
            Connection::open(&path)
                .unwrap()
                .execute_batch("DROP TABLE header")
                .unwrap();
            let (opened, reports) = reported(|| SqliteIndex::open(&path, CEILING));
            assert!(opened.is_ok(), "{:?}", opened.err());
            assert_eq!(reports.lines().count(), 1, "{reports}");
            assert!(reports.contains("WARN"), "{reports}");
            assert!(
                reports.contains("cannot load the index's dictionary"),
                "{reports}"
            );
            assert!(!reports.contains("topic="), "{reports}");
        }

        #[test]
        fn a_writer_whose_dictionary_fails_to_load_after_a_rewind_compresses_with_none() {
            for sql in DAMAGES {
                let dir = TempDir::new().unwrap();
                let path = dir.path().join("index.db");
                let mut index = trained(fresh(&path), true);
                damage(&path, sql);
                let ((), reports) = reported(|| index.rewind(Lsn(15)).unwrap());
                assert_warned(&reports, sql);
                apply_all(&mut index, &wide(16, 10));
                assert_eq!(
                    used(&index),
                    runs(&[(None, 10), (Some(1), 5), (None, 10)]),
                    "{sql}"
                );
                let expected = runs(&[(true, 10), (false, 5), (true, 10)]);
                assert_eq!(reads(&index, 1..=25), expected, "{sql}");
            }
        }

        #[test]
        fn a_doc_naming_a_dictionary_not_in_the_index_fails_its_read() {
            let index = trained(in_memory(), false);
            index
                .db
                .conn
                .execute("DELETE FROM dictionaries", [])
                .unwrap();
            let error = read(&index, 11).unwrap_err();
            assert!(error.to_string().contains("missing"), "{error}");
            assert_eq!(reads(&index, 1..=20), runs(&[(true, 10), (false, 10)]));
        }

        #[test]
        fn a_dictionary_past_the_largest_a_training_makes_is_not_loaded() {
            let index = in_memory();
            let largest = Sample::LARGEST_DICTIONARY;
            for (trained, len) in [(1, largest), (2, largest + 1)] {
                let bytes = vec![b'x'; len];
                index
                    .db
                    .conn
                    .execute(
                        "INSERT INTO dictionaries (trained, digest, bytes) VALUES (?1, ?2, ?3)",
                        rusqlite::params![trained, Digest::of(&bytes).as_bytes(), bytes],
                    )
                    .unwrap();
            }
            let loaded = |id: u64| -> Option<Vec<u8>> {
                index
                    .db
                    .conn
                    .query_row(
                        DICTIONARY,
                        named_params! { ":id": id, ":bound": largest },
                        |row| row.get("bytes"),
                    )
                    .unwrap()
            };
            assert_eq!(loaded(1).map(|bytes| bytes.len()), Some(largest));
            assert_eq!(loaded(2), None);
            assert_eq!(index.db.dictionary(DictionaryId(1)).unwrap().len(), largest);
            let error = index.db.dictionary(DictionaryId(2)).unwrap_err();
            assert!(error.to_string().contains("largest"), "{error}");
        }

        #[test]
        fn a_training_whose_sample_meets_a_doc_that_does_not_decode_fails() {
            for damage in [
                "UPDATE docs SET bytes = zeroblob(length(bytes)) WHERE lsn = 5",
                "UPDATE docs SET len = -1 WHERE lsn = 5",
            ] {
                let mut index = in_memory();
                apply_all(&mut index, &wide(1, 10));
                index.db.conn.execute(damage, []).unwrap();
                let trained = index.train(SAMPLE);
                assert!(matches!(trained, Err(TrainError::Storage(_))), "{damage}");
                assert_eq!(ids(&index), [], "{damage}");
                assert_eq!(index.trainable().unwrap().trained, 0, "{damage}");
            }
        }

        #[test]
        fn a_training_does_not_read_a_truncated_doc() {
            let mut docs = wide(1, 10);
            docs[9].truncated = true;
            let mut index = in_memory();
            apply_all(&mut index, &docs);
            index
                .db
                .conn
                .execute(
                    "UPDATE docs SET bytes = zeroblob(length(bytes)) WHERE lsn = 10",
                    [],
                )
                .unwrap();
            assert!(read(&index, 10).is_err());
            train(&mut index);
            assert_eq!(ids(&index), [Some(1)]);
        }

        #[test]
        fn a_training_whose_dictionary_fails_to_commit_fails_and_leaves_none_in_use() {
            let mut index = in_memory();
            apply_all(&mut index, &wide(1, 10));
            index.db.conn.commit_hook(Some(|| true)).unwrap();
            let trained = index.train(SAMPLE);
            assert!(matches!(trained, Err(TrainError::Storage(_))));
            index.db.conn.commit_hook(None::<fn() -> bool>).unwrap();
            assert_eq!(ids(&index), []);
            apply_all(&mut index, &wide(11, 10));
            assert_eq!(used(&index), [None; 20]);
        }

        fn sqlite_failure(
            trained: Result<Option<Trained>, TrainError>,
        ) -> (rusqlite::ffi::Error, Option<String>) {
            let Err(TrainError::Storage(error)) = trained else {
                panic!("{trained:?}");
            };
            match error.sqlite() {
                Some(Error::Sqlite(rusqlite::Error::SqliteFailure(failure, message))) => {
                    (*failure, message.clone())
                }
                other => panic!("{other:?}"),
            }
        }

        #[test]
        fn a_training_that_cannot_store_its_dictionary_fails_and_leaves_none_in_use() {
            let dir = TempDir::new().unwrap();
            let path = dir.path().join("index.db");
            let mut index = fresh(&path);
            apply_all(&mut index, &wide(1, 10));
            index.db.conn.busy_timeout(Duration::ZERO).unwrap();
            let other = Connection::open(&path).unwrap();
            other.execute_batch("BEGIN IMMEDIATE").unwrap();
            let (busy, _) = sqlite_failure(index.train(SAMPLE));
            assert_eq!(busy.code, ErrorCode::DatabaseBusy);
            other.execute_batch("ROLLBACK").unwrap();
            other
                .execute_batch(
                    "CREATE TRIGGER refused BEFORE INSERT ON dictionaries
                     BEGIN SELECT RAISE(ABORT, 'refused'); END",
                )
                .unwrap();
            let (refused, message) = sqlite_failure(index.train(SAMPLE));
            assert_eq!(refused.code, ErrorCode::ConstraintViolation);
            assert_eq!(message.as_deref(), Some("refused"));
            assert_eq!(ids(&index), []);
            apply_all(&mut index, &wide(11, 10));
            assert_eq!(used(&index), [None; 20]);
        }

        #[test]
        fn a_negative_trainable_total_fails_to_read() {
            let mut index = trained(in_memory(), false);
            index
                .db
                .conn
                .execute("UPDATE header SET trainable = -1", [])
                .unwrap();
            assert!(index.trainable().is_err());
            assert!(matches!(index.train(SAMPLE), Err(TrainError::Storage(_))));
        }

        fn dictionary_loads(index: &SqliteIndex) -> i32 {
            index
                .db
                .conn
                .prepare_cached(DICTIONARY)
                .unwrap()
                .get_status(StatementStatus::Run)
        }

        #[test]
        fn a_search_that_mixes_dictionaries_loads_each_once_and_keeps_none() {
            let index = trained(in_memory(), true);
            let query = Query {
                terms: vec!["lorem".to_owned()],
                order: Order::Oldest,
                limit: 40,
                ..Query::default()
            };
            let search = || {
                index
                    .search(
                        &query,
                        &PlainSeal,
                        &interrupt_after(usize::MAX).0,
                        &Counts::default(),
                    )
                    .unwrap()
            };
            let before = dictionary_loads(&index);
            assert_eq!(search().hits.len(), 30);
            assert_eq!(dictionary_loads(&index) - before, 2);
            search();
            assert_eq!(dictionary_loads(&index) - before, 4);
        }

        fn retrain_under_the_same_id(index: &mut SqliteIndex) -> String {
            index.rewind(Lsn(10)).unwrap();
            let other: Vec<Parsed> = (11..=21)
                .map(|lsn| {
                    let text = format!("{lsn} {}", "other words entirely ".repeat(500));
                    doc(lsn, 0, &format!("o{lsn}"), &text)
                })
                .collect();
            apply_all(index, &other[..10]);
            train(index);
            apply_all(index, &other[10..]);
            assert_eq!(ids(index), [Some(1), Some(2)]);
            assert_eq!(used(index)[20], Some(2));
            other[10].text.clone()
        }

        #[test]
        fn a_reader_keeps_no_dictionary_from_one_call_to_the_next() {
            let session = SessionHandle::derive(HEADER.topic, &harness(), "s");
            for name in ["texts_of", "scan", "newest_of"] {
                let dir = TempDir::new().unwrap();
                let path = dir.path().join("index.db");
                let mut index = fresh(&path);
                apply_all(&mut index, &wide(1, 10));
                train(&mut index);
                apply_all(&mut index, &wide(11, 10));
                train(&mut index);
                apply_all(&mut index, &[wide(21, 1).remove(0).of("s", None)]);
                assert_eq!(used(&index)[20], Some(2));
                let reader = SqliteIndexReader::open(&path, CEILING).unwrap();
                match name {
                    "texts_of" => drop(read(&reader, 21).unwrap()),
                    "scan" => {
                        assert_eq!(reader.scan(None, Lsn::MAX, usize::MAX).unwrap().len(), 21);
                    }
                    _ => assert_eq!(reader.newest_of(session).unwrap().id.lsn, Lsn(21)),
                }
                let text = retrain_under_the_same_id(&mut index);
                assert_eq!(read(&reader, 21).unwrap(), text, "{name}");
            }
        }

        #[test]
        fn a_training_keeps_no_dictionary_past_its_sample() {
            let mut index = trained(in_memory(), true);
            train(&mut index);
            let text = retrain_under_the_same_id(&mut index);
            assert_eq!(read(&index, 21).unwrap(), text);
        }

        fn sample(index: &SqliteIndex) -> Sample {
            let mut sample = Sample::new(SAMPLE, index.trainable().unwrap());
            index.db.fill(&mut sample).unwrap();
            sample
        }

        #[test]
        fn a_dictionary_zstd_cannot_compress_with_is_not_stored_nor_used() {
            let mut index = trained(in_memory(), false);
            index.skip_training(5).unwrap();
            let mut corrupt = 0xEC30_A437_u32.to_le_bytes().to_vec();
            corrupt.extend([0xff; 1024]);
            let sample = sample(&index);
            let stored = index.store_dictionary(999, &corrupt, &sample);
            assert!(matches!(stored, Err(TrainError::Failed(_))), "{stored:?}");
            assert_eq!(ids(&index), [Some(1)]);
            assert_eq!(index.skipped_training().unwrap(), Some(5));
            apply_all(&mut index, &wide(21, 1));
            assert_eq!(used(&index)[20], Some(1));
        }

        #[test]
        fn docs_applied_after_a_training_of_either_size_read_back() {
            let mut index = trained(in_memory(), false);
            train(&mut index);
            let large = format!("{} large", "lorem ipsum dolor sit amet ".repeat(1000));
            assert!(large.len() > 16 << 10);
            apply_all(
                &mut index,
                &[wide(21, 1).remove(0), doc(22, 0, "large", &large)],
            );
            assert_eq!(&used(&index)[20..], [Some(2), Some(2)]);
            assert_eq!(read(&index, 21).unwrap(), wide(21, 1)[0].text);
            assert_eq!(read(&index, 22).unwrap(), large);
        }

        #[test]
        fn bytes_is_the_last_column_of_dictionaries() {
            let index = in_memory();
            let last: String = index
                .db
                .conn
                .query_row(
                    "SELECT name FROM pragma_table_info('dictionaries') ORDER BY cid DESC LIMIT 1",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(last, "bytes");
        }
    }
}
