use std::borrow::Cow;
use std::collections::BTreeSet;
use std::ffi::OsString;
use std::ops::Range;
use std::os::unix::ffi::OsStringExt;
use std::path::Path;
use std::sync::{Arc, Mutex};

use rusqlite::types::{FromSql, FromSqlError, FromSqlResult, ToSql, ToSqlOutput, Type, ValueRef};
use rusqlite::{
    Connection, OptionalExtension, Row, Transaction, TransactionBehavior, named_params,
};
use taipe_core::index::{
    self, Batch, Checkpoint, Doc, DocId, DocKey, DocMeta, DocRef, EntryDocs, EntryResolution,
    HandlePrefix, Header, IndexRead, IndexWrite, KeyRef, Kind, Printed, RefPrefix, SessionHandle,
    SessionRow, SubagentHandle, SubagentRow, Timestamp, Unnamed,
};
use taipe_core::log::Harness;
use taipe_core::log::{Digest, IdentityId, Lsn, StorageError, StreamId, TopicId};
use taipe_core::search::{CursorSeal, Interrupt, Page, Query, Search, SearchError};

use crate::checkpoint::{self, CheckpointMode, WalCheckpoint};
use crate::error::Result;
use crate::schema::Schema;
use crate::sql::{RowExt, bound, path_bytes};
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

/// The columns [`doc`] reads a row of `docs` from, joined by [`handles`].
macro_rules! doc_columns {
    () => {
        "docs.lsn, docs.n, key_kind, key, ts, sessions.handle AS session,
         subagents.handle AS subagent, kind, tool, call, docs.text, truncated"
    };
}
pub(crate) use doc_columns;

/// Joins to `docs` the rows it names its session and subagent by, whose
/// handles a reader of the index gets in their place. Every statement that
/// reads them from `docs` spells the join through this macro, and names
/// the columns of `docs` it shares with the joined tables, `session` and
/// `id`, by table.
macro_rules! handles {
    () => {
        " LEFT JOIN sessions ON sessions.id = docs.session
          LEFT JOIN subagents ON subagents.id = docs.subagent "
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
    1,
    concat!(
        "
CREATE TABLE header (
    topic BLOB NOT NULL CHECK (length(topic) = 16),
    parsers INTEGER NOT NULL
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

CREATE TABLE subagents (
    id INTEGER PRIMARY KEY,
    session INTEGER NOT NULL REFERENCES sessions (id),
    handle BLOB NOT NULL UNIQUE CHECK (length(handle) = 16),
    harness_id TEXT NOT NULL
) STRICT;

CREATE INDEX subagents_sessions ON subagents (session);

CREATE TABLE docs (
    id INTEGER PRIMARY KEY,
    lsn INTEGER NOT NULL,
    n INTEGER NOT NULL,
    key_kind INTEGER NOT NULL,
    key BLOB NOT NULL,
    ts INTEGER,
    session INTEGER REFERENCES sessions (id),
    subagent INTEGER REFERENCES subagents (id),
    kind INTEGER NOT NULL,
    tool TEXT,
    call TEXT,
    text TEXT NOT NULL,
    truncated INTEGER NOT NULL,
    UNIQUE (lsn, n),
    UNIQUE (key_kind, key, n)
) STRICT;

CREATE INDEX docs_calls ON docs (call, lsn, n) WHERE kind = 2;

CREATE INDEX docs_time ON docs (",
        time_key!(),
        ", lsn, n);

CREATE INDEX docs_sessions ON docs (session, ",
        time_key!(),
        ", lsn, n);

CREATE INDEX docs_subagents ON docs (subagent);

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
            db: IndexDb::new(SCHEMA.open(path.as_ref())?)?,
        })
    }

    pub fn open_in_memory() -> Result<Self, StorageError> {
        Ok(Self {
            db: IndexDb::new(SCHEMA.create_in_memory(|_| Ok(()))?)?,
        })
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
    /// # Errors
    ///
    /// Returns [`StorageError`] if the database does not exist, cannot be
    /// opened, or has a schema other than the current one.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        let path = path.as_ref();
        retry_recovery(|| {
            Ok(Self {
                db: IndexDb::new(SCHEMA.open_read_only(path)?)?,
            })
        })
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

    fn first_call(&self, call: &str) -> Result<Option<(DocId, Option<String>)>, StorageError> {
        retry_recovery(|| self.db.first_call(call))
    }

    fn session(&self, handle: SessionHandle) -> Result<Option<SessionRow>, StorageError> {
        retry_recovery(|| IndexRead::session(&self.db, handle))
    }

    fn subagent(&self, handle: SubagentHandle) -> Result<Option<SubagentRow>, StorageError> {
        retry_recovery(|| IndexRead::subagent(&self.db, handle))
    }

    fn unnamed(&self) -> Result<Unnamed, StorageError> {
        retry_recovery(|| self.db.unnamed())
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

    fn printed_subagent(&self, handle: SubagentHandle) -> Result<Printed, StorageError> {
        retry_recovery(|| self.db.printed_subagent(handle))
    }

    fn newest_of(&self, session: SessionHandle) -> Result<Doc, StorageError> {
        retry_recovery(|| self.db.newest_of(session))
    }

    fn entries_starting(
        &self,
        prefix: &RefPrefix,
        limit: usize,
    ) -> Result<Vec<Checkpoint>, StorageError> {
        retry_recovery(|| self.db.entries_starting(prefix, limit))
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
    ) -> Result<Page, SearchError> {
        retry_recovery(|| self.db.search(query, seal, interrupt))
    }
}

/// The index's read queries, shared by every connection that reads it.
pub(crate) struct IndexDb {
    pub(crate) conn: Connection,
    pub(crate) interrupt: Arc<Mutex<Interrupt>>,
}

impl IndexDb {
    fn header(&self) -> Result<Option<Header>> {
        Ok(self
            .conn
            .query_row("SELECT topic, parsers FROM header", [], |row| {
                Ok(Header {
                    topic: TopicId(row.get("topic")?),
                    parsers: row.get("parsers")?,
                })
            })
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
            },
            doc,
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
            "SELECT docs.lsn, docs.n, ts, sessions.handle AS session,
                    subagents.handle AS subagent, kind, tool, call,
                    octet_length(docs.text) AS len
             FROM docs",
            handles!(),
            "WHERE docs.lsn = :lsn
             ORDER BY docs.n"
        ))?;
        let rows = stmt.query_map(named_params! { ":lsn": bound(lsn.0) }, |row| {
            Ok((
                row.get::<_, Option<[u8; 16]>>("session")?,
                row.get::<_, Option<[u8; 16]>>("subagent")?,
                doc_meta(row)?,
            ))
        })?;
        rows.map(|row| {
            let (session, subagent, meta) = row?;
            Ok(DocMeta {
                session: session
                    .map(|session| self.printed(Table::Sessions, session))
                    .transpose()?,
                subagent: subagent
                    .map(|subagent| self.printed(Table::Subagents, subagent))
                    .transpose()?,
                ..meta
            })
        })
        .collect()
    }

    /// Returns `handle` as printed among the handles of `table`: as long as
    /// it takes to tell it from its two neighbours in handle order.
    fn printed(&self, table: Table, handle: [u8; 16]) -> Result<Printed> {
        let mut neighbours = Vec::with_capacity(2);
        for sql in table.neighbours() {
            let neighbour = self
                .conn
                .prepare_cached(sql)?
                .query_row(named_params! { ":handle": handle }, |row| {
                    row.get::<_, [u8; 16]>(0)
                })
                .optional()?;
            neighbours.extend(neighbour);
        }
        Ok(Printed::handle(&handle, neighbours))
    }

    fn handles_starting(&self, prefix: &HandlePrefix, limit: usize) -> Result<Vec<SessionHandle>> {
        let (lo, hi) = prefix.range();
        let hi = hi.unwrap_or_else(|| PAST_EVERY_HANDLE.to_vec());
        let mut stmt = self.conn.prepare_cached(SESSIONS_STARTING)?;
        let handles = stmt.query_map(
            named_params! { ":lo": lo, ":hi": hi, ":limit": bound(limit) },
            |row| row.get(0).map(SessionHandle),
        )?;
        Ok(handles.collect::<rusqlite::Result<_>>()?)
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
        Ok(self
            .conn
            .prepare_cached(NEWEST_OF)?
            .query_row(named_params! { ":session": session.0 }, doc)?)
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

    fn subagent_row(&self, handle: SubagentHandle) -> Result<Option<SubagentRow>> {
        Ok(self
            .conn
            .prepare_cached(SUBAGENT_ROW)?
            .query_row(named_params! { ":handle": handle.0 }, |row| {
                Ok(SubagentRow {
                    session: SessionHandle(row.get("session")?),
                    agent: row.get("harness_id")?,
                })
            })
            .optional()?)
    }

    fn unnamed_rows(&self) -> Result<Unnamed> {
        self.in_one_read(|| {
            let read = |sql: &str| -> Result<Vec<[u8; 16]>> {
                let mut stmt = self.conn.prepare_cached(sql)?;
                let handles = stmt.query_map([], |row| row.get(0))?;
                Ok(handles.collect::<rusqlite::Result<_>>()?)
            };
            Ok(Unnamed {
                sessions: read(UNNAMED_SESSIONS)?
                    .into_iter()
                    .map(SessionHandle)
                    .collect(),
                subagents: read(UNNAMED_SUBAGENTS)?
                    .into_iter()
                    .map(SubagentHandle)
                    .collect(),
            })
        })
    }

    fn texts(&self, lsn: Lsn, docs: Range<u32>) -> Result<Vec<String>> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT text FROM docs
             WHERE lsn = :lsn AND n >= :start AND n < :end
             ORDER BY n",
        )?;
        let texts = stmt.query_map(
            named_params! {
                ":lsn": bound(lsn.0),
                ":start": docs.start,
                ":end": docs.end,
            },
            |row| row.get("text"),
        )?;
        Ok(texts.collect::<rusqlite::Result<_>>()?)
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
        Ok(self.docs(after, upto, limit)?)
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
        Ok(self.in_one_read(|| {
            if self.holds(entry)? {
                self.texts(entry.lsn, docs).map(Some)
            } else {
                Ok(None)
            }
        })?)
    }

    fn copy_of(&self, key: KeyRef<'_>, n: u32) -> Result<Option<DocId>, StorageError> {
        Ok(self.conn.stored_copy(key, n)?)
    }

    fn first_call(&self, call: &str) -> Result<Option<(DocId, Option<String>)>, StorageError> {
        Ok(self.first_tool_call(call)?)
    }

    fn session(&self, handle: SessionHandle) -> Result<Option<SessionRow>, StorageError> {
        Ok(self.session_row(handle)?)
    }

    fn subagent(&self, handle: SubagentHandle) -> Result<Option<SubagentRow>, StorageError> {
        Ok(self.subagent_row(handle)?)
    }

    fn unnamed(&self) -> Result<Unnamed, StorageError> {
        Ok(self.unnamed_rows()?)
    }

    fn sessions_starting(
        &self,
        prefix: &HandlePrefix,
        limit: usize,
    ) -> Result<Vec<SessionHandle>, StorageError> {
        Ok(self.handles_starting(prefix, limit)?)
    }

    fn printed_session(&self, handle: SessionHandle) -> Result<Printed, StorageError> {
        Ok(self.printed(Table::Sessions, handle.0)?)
    }

    fn printed_subagent(&self, handle: SubagentHandle) -> Result<Printed, StorageError> {
        Ok(self.printed(Table::Subagents, handle.0)?)
    }

    fn newest_of(&self, session: SessionHandle) -> Result<Doc, StorageError> {
        Ok(self.newest_doc(session)?)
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

/// A table of handles.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Table {
    Sessions,
    Subagents,
}

impl Table {
    /// Returns the statements that read the handles of the table just
    /// before and just after `:handle`.
    fn neighbours(self) -> [&'static str; 2] {
        match self {
            Self::Sessions => [
                "SELECT handle FROM sessions WHERE handle < :handle ORDER BY handle DESC LIMIT 1",
                "SELECT handle FROM sessions WHERE handle > :handle ORDER BY handle LIMIT 1",
            ],
            Self::Subagents => [
                "SELECT handle FROM subagents WHERE handle < :handle ORDER BY handle DESC LIMIT 1",
                "SELECT handle FROM subagents WHERE handle > :handle ORDER BY handle LIMIT 1",
            ],
        }
    }
}

const NEWEST_OF: &str = concat!(
    "SELECT ",
    doc_columns!(),
    " FROM docs",
    handles!(),
    "WHERE docs.session = (SELECT id FROM sessions WHERE handle = :session)
     ORDER BY ",
    time_key!(),
    " DESC, docs.lsn DESC, docs.n DESC
     LIMIT 1"
);

const SESSION_ROW: &str = "SELECT harness, harness_id FROM sessions WHERE handle = :handle";

const SUBAGENT_ROW: &str = "SELECT sessions.handle AS session, subagents.harness_id
     FROM subagents JOIN sessions ON sessions.id = subagents.session
     WHERE subagents.handle = :handle";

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

/// Deletes the subagent row `:id` if no doc names it.
const DROP_SUBAGENT: &str = "DELETE FROM subagents
     WHERE id = :id AND NOT EXISTS (SELECT 1 FROM docs WHERE subagent = :id)";

/// Deletes the session row `:id` if no doc names it.
const DROP_SESSION: &str = "DELETE FROM sessions
     WHERE id = :id AND NOT EXISTS (SELECT 1 FROM docs WHERE session = :id)";

const UNNAMED_SESSIONS: &str = "SELECT handle FROM sessions
     WHERE NOT EXISTS (SELECT 1 FROM docs WHERE docs.session = sessions.id)
     ORDER BY handle";

const UNNAMED_SUBAGENTS: &str = "SELECT handle FROM subagents
     WHERE NOT EXISTS (SELECT 1 FROM docs WHERE docs.subagent = subagents.id)
     ORDER BY handle";

impl IndexDb {
    fn first_tool_call(&self, call: &str) -> Result<Option<(DocId, Option<String>)>> {
        Ok(self
            .conn
            .prepare_cached(
                "SELECT lsn, n, tool FROM docs WHERE kind = 2 AND call = :call
                 ORDER BY lsn, n LIMIT 1",
            )?
            .query_row(named_params! { ":call": call }, |row| {
                let id = DocId {
                    lsn: Lsn(row.get("lsn")?),
                    n: row.get("n")?,
                };
                Ok((id, row.get("tool")?))
            })
            .optional()?)
    }
}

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
                call: &str,
            ) -> Result<Option<(DocId, Option<String>)>, StorageError> {
                self.db.first_call(call)
            }

            fn session(&self, handle: SessionHandle) -> Result<Option<SessionRow>, StorageError> {
                IndexRead::session(&self.db, handle)
            }

            fn subagent(
                &self,
                handle: SubagentHandle,
            ) -> Result<Option<SubagentRow>, StorageError> {
                IndexRead::subagent(&self.db, handle)
            }

            fn unnamed(&self) -> Result<Unnamed, StorageError> {
                self.db.unnamed()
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

            fn printed_subagent(&self, handle: SubagentHandle) -> Result<Printed, StorageError> {
                self.db.printed_subagent(handle)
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
            ) -> Result<Page, SearchError> {
                self.db.search(query, seal, interrupt)
            }
        }
    };
}

read_through_db!(SqliteIndex);

impl IndexWrite for SqliteIndex {
    fn reset(&mut self, header: Header) -> Result<(), StorageError> {
        let tx = IndexTx::begin(&mut self.db.conn)?;
        tx.reset(header)?;
        Ok(tx.commit()?)
    }

    fn apply(&mut self, batch: Batch<'_>) -> Result<(), StorageError> {
        let tx = IndexTx::begin(&mut self.db.conn)?;
        tx.apply(&batch)?;
        Ok(tx.commit()?)
    }

    fn rewind(&mut self, to: Lsn) -> Result<(), StorageError> {
        let tx = IndexTx::begin(&mut self.db.conn)?;
        tx.rewind(to)?;
        Ok(tx.commit()?)
    }
}

/// Queries that read the index on any connection, inside a transaction or not.
trait IndexLookups {
    fn checkpoint_at_or_before(&self, lsn: Lsn) -> Result<Checkpoint>;

    /// Returns the first copy stored of the doc `key` and `n` name.
    fn stored_copy(&self, key: KeyRef<'_>, n: u32) -> Result<Option<DocId>>;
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
             DELETE FROM subagents;
             DELETE FROM sessions;
             DELETE FROM checkpoints;
             DELETE FROM header;",
        )?;
        self.0.execute(
            "INSERT INTO header (topic, parsers) VALUES (:topic, :parsers)",
            named_params! { ":topic": header.topic.0, ":parsers": header.parsers },
        )?;
        self.0.execute(
            "INSERT INTO checkpoints (lsn, topic_chain) VALUES (0, :seed)",
            named_params! { ":seed": header.topic.seed().as_bytes() },
        )?;
        Ok(())
    }

    fn apply(&self, batch: &Batch<'_>) -> Result<()> {
        let topic = self.topic()?.expect("apply before reset");
        let position = self.0.checkpoint_at_or_before(Lsn::MAX)?.lsn;
        batch.assert_follows(position);
        for doc in &batch.docs {
            self.insert(topic, doc)?;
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
        let mut subagents = BTreeSet::new();
        {
            let mut deleted = self
                .0
                .prepare("DELETE FROM docs WHERE lsn > :to RETURNING session, subagent")?;
            let mut rows = deleted.query(to)?;
            while let Some(row) = rows.next()? {
                sessions.extend(row.get::<_, Option<i64>>("session")?);
                subagents.extend(row.get::<_, Option<i64>>("subagent")?);
            }
        }
        let mut drop_subagent = self.0.prepare_cached(DROP_SUBAGENT)?;
        for id in subagents {
            drop_subagent.execute(named_params! { ":id": id })?;
        }
        let mut drop_session = self.0.prepare_cached(DROP_SESSION)?;
        for id in sessions {
            drop_session.execute(named_params! { ":id": id })?;
        }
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

    fn subagent_id(&self, session: i64, handle: SubagentHandle, row: &SubagentRow) -> Result<i64> {
        Ok(self
            .0
            .prepare_cached(
                "INSERT INTO subagents (session, handle, harness_id)
                 VALUES (:session, :handle, :harness_id)
                 ON CONFLICT (handle) DO UPDATE SET handle = excluded.handle
                 RETURNING id",
            )?
            .query_row(
                named_params! {
                    ":session": session,
                    ":handle": handle.0,
                    ":harness_id": row.agent,
                },
                |row| row.get(0),
            )?)
    }

    fn insert(&self, topic: TopicId, doc: &DocRef<'_>) -> Result<()> {
        if self.0.stored_copy(doc.key, doc.id.n)?.is_some() {
            return Ok(());
        }
        let key = StoredKey::from(&doc.key);
        let looked_up: Option<String>;
        let tool = match (doc.tool, doc.kind, doc.call) {
            (None, Kind::ToolOutput, Some(call)) => {
                looked_up = self
                    .0
                    .prepare_cached(
                        "SELECT tool FROM docs WHERE kind = 2 AND call = :call ORDER BY lsn, n LIMIT 1",
                    )?
                    .query_row(named_params! { ":call": call }, |row| {
                        row.get::<_, Option<String>>("tool")
                    })
                    .optional()?
                    .flatten();
                looked_up.as_deref()
            }
            _ => doc.tool,
        };
        let rows = doc.rows(topic);
        let session = rows
            .session
            .map(|(handle, row)| self.session_id(handle, &row))
            .transpose()?;
        let subagent = session
            .zip(rows.subagent)
            .map(|(session, (handle, row))| self.subagent_id(session, handle, &row))
            .transpose()?;
        let id: i64 = self
            .0
            .prepare_cached(
                "INSERT INTO docs (lsn, n, key_kind, key, ts, session, subagent, kind, tool,
                                   call, text, truncated)
                 VALUES (:lsn, :n, :key_kind, :key, :ts, :session, :subagent, :kind, :tool,
                         :call, :text, :truncated)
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
                    ":subagent": subagent,
                    ":kind": KindCode(doc.kind),
                    ":tool": tool,
                    ":call": doc.call,
                    ":text": doc.text,
                    ":truncated": doc.truncated,
                },
                |row| row.get("id"),
            )?;
        self.0
            .prepare_cached("INSERT INTO docs_fts (rowid, text) VALUES (:id, :text)")?
            .execute(named_params! { ":id": id, ":text": doc.text })?;
        Ok(())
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
        subagent: None,
        kind: row.get::<_, KindCode>("kind")?.0,
        tool: row.get("tool")?,
        call: row.get("call")?,
        len: row.get("len")?,
    })
}

pub(crate) fn doc(row: &Row<'_>) -> rusqlite::Result<Doc> {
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
        subagent: row
            .get::<_, Option<[u8; 16]>>("subagent")?
            .map(SubagentHandle),
        kind: row.get::<_, KindCode>("kind")?.0,
        tool: row.get("tool")?,
        call: row.get("call")?,
        text: row.get("text")?,
        truncated: row.get("truncated")?,
    })
}

/// A [`Kind`] as stored.
pub(crate) struct KindCode(pub(crate) Kind);

impl ToSql for KindCode {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        Ok(ToSqlOutput::from(match self.0 {
            Kind::Prompt => 0,
            Kind::Response => 1,
            Kind::ToolCall => TOOL_CALL,
            Kind::ToolOutput => 3,
            Kind::Other => 4,
            Kind::Thinking => 5,
        }))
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

/// A [`DocKey`] as stored. A [`DocKey::Line`] is its identity and digest,
/// which have fixed widths, followed by its path, so distinct keys never
/// share an encoding.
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
            KeyRef::Line { stream, digest } => {
                let mut bytes = Vec::new();
                bytes.extend_from_slice(&stream.identity.0);
                bytes.extend_from_slice(digest.as_bytes());
                bytes.extend_from_slice(path_bytes(stream));
                Self {
                    kind: 1,
                    bytes: Cow::Owned(bytes),
                }
            }
            KeyRef::Stub(digest) => Self {
                kind: 2,
                bytes: Cow::Borrowed(digest.as_bytes()),
            },
        }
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
                .bytes
                .split_first_chunk::<16>()
                .and_then(|(identity, rest)| {
                    let (digest, path) = rest.split_first_chunk::<32>()?;
                    Some(DocKey::Line {
                        stream: StreamId::new(
                            IdentityId(*identity),
                            OsString::from_vec(path.to_vec()),
                        ),
                        digest: Digest::from_bytes(*digest),
                    })
                }),
            2 => <[u8; 32]>::try_from(key.bytes.as_ref())
                .ok()
                .map(|digest| DocKey::Stub(Digest::from_bytes(digest))),
            _ => None,
        };
        decoded.ok_or_else(|| FromSqlError::Other("bad doc key".into()))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use taipe_core::index::{
        Bump, DocId, DocRef, IndexRead, IndexWrite, Indexer, KeyRef, Kind, Parser, Parsers,
        Recovery, Step, Watch, match_expression, trigrams,
    };
    use taipe_core::log::{Entry, Harness, Kept, Lsn, ReadLimit, TopicId};
    use tempfile::TempDir;

    use taipe_core::index::conformance::{HEADER, apply, doc};
    use taipe_core::log::conformance::{push, stream};

    use super::{
        DROP_SESSION, DROP_SUBAGENT, ENTRIES_STARTING, KEY_BYTES, NEWEST_OF, PRINTED_ENTRY,
        SESSION_ROW, SESSIONS_STARTING, SUBAGENT_ROW, SqliteIndex, SqliteIndexReader, Table,
        UNNAMED_SESSIONS, UNNAMED_SUBAGENTS,
    };
    use crate::{SqliteLog, SqliteReader};
    use taipe_core::index::{SessionHandle, SubagentHandle, Unnamed};

    taipe_core::index_conformance!(in_memory);

    mod search {
        taipe_core::search_conformance!(super::in_memory);
    }

    fn in_memory() -> SqliteIndex {
        SqliteIndex::open_in_memory().unwrap()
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
            .prepare("SELECT id, text FROM docs")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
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
    fn the_handles_statements_seek_their_indexes() {
        let index = in_memory();
        let cases = [
            (DROP_SUBAGENT, &["docs_subagents (subagent=?)"][..]),
            (DROP_SESSION, &["docs_sessions (session=?)"]),
            (UNNAMED_SUBAGENTS, &["docs_subagents (subagent=?)"]),
            (UNNAMED_SESSIONS, &["docs_sessions (session=?)"]),
            (
                NEWEST_OF,
                &[
                    "docs_sessions (session=?)",
                    "sqlite_autoindex_sessions_1 (handle=?)",
                ],
            ),
            (
                SESSIONS_STARTING,
                &["sqlite_autoindex_sessions_1 (handle>? AND handle<?)"],
            ),
            (SESSION_ROW, &["sqlite_autoindex_sessions_1 (handle=?)"]),
            (
                SUBAGENT_ROW,
                &[
                    "sqlite_autoindex_subagents_1 (handle=?)",
                    "SEARCH sessions USING INTEGER PRIMARY KEY",
                ],
            ),
            (
                Table::Sessions.neighbours()[0],
                &["sqlite_autoindex_sessions_1 (handle<?)"],
            ),
            (
                Table::Sessions.neighbours()[1],
                &["sqlite_autoindex_sessions_1 (handle>?)"],
            ),
            (
                Table::Subagents.neighbours()[0],
                &["sqlite_autoindex_subagents_1 (handle<?)"],
            ),
            (
                Table::Subagents.neighbours()[1],
                &["sqlite_autoindex_subagents_1 (handle>?)"],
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
                    "SEARCH subagents USING INTEGER PRIMARY KEY",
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
        apply(&mut index, 1, [doc(1, 0, "a", "one").of("s", Some("a"))]);
        assert_eq!(index.unnamed().unwrap(), Unnamed::default());
        index
            .db
            .conn
            .execute_batch(
                "INSERT INTO sessions (handle, harness, harness_id)
                 VALUES (x'00000000000000000000000000000001', 'words', 'lost');
                 INSERT INTO subagents (session, handle, harness_id)
                 VALUES (1, x'00000000000000000000000000000002', 'lost');",
            )
            .unwrap();
        assert_eq!(
            index.unnamed().unwrap(),
            Unnamed {
                sessions: vec![SessionHandle([
                    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1
                ])],
                subagents: vec![SubagentHandle([
                    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2
                ])],
            }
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
        let mut index = SqliteIndex::open(&path).unwrap();
        index.reset(HEADER).unwrap();
        apply(
            &mut index,
            2,
            vec![doc(1, 0, "a", "one"), doc(2, 0, "b", "two")],
        );
        let reader = SqliteIndexReader::open(&path).unwrap();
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
        assert!(SqliteIndexReader::open(&path).is_err());
        assert!(!path.exists());
    }

    #[test]
    fn reader_connection_rejects_writes() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("topic.index.sqlite");
        SqliteIndex::open(&path).unwrap().reset(HEADER).unwrap();
        let reader = SqliteIndexReader::open(&path).unwrap();
        assert!(reader.db.conn.execute("DELETE FROM header", []).is_err());
    }

    #[test]
    fn reopened_file_keeps_the_index() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("topic.index.sqlite");
        let mut index = SqliteIndex::open(&path).unwrap();
        index.reset(HEADER).unwrap();
        apply(
            &mut index,
            2,
            vec![doc(1, 0, "a", "one"), doc(2, 0, "b", "two")],
        );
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
        fn parse<'b>(&self, entry: &'b Entry, _: &'b Bump, out: &mut Vec<DocRef<'b>>) {
            let Kept::Whole(bytes) = &entry.kept else {
                panic!("test lines are whole");
            };
            out.push(DocRef {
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
                agent: None,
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
                Parsers::new(1).with(Harness::from("lines"), Box::new(Lines)),
                ReadLimit::entries(3),
            )
        };
        let run = |indexer: &Indexer| -> Vec<String> {
            let reader = SqliteReader::open(&log_path).unwrap();
            let mut index = SqliteIndex::open(&index_path).unwrap();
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
        let mut index = SqliteIndex::open(&index_path).unwrap();
        assert_eq!(
            indexer().recover(&reader, &mut index).unwrap(),
            Recovery::Resumed(Lsn(4))
        );
        drop(index);
        assert_eq!(run(&indexer()), ["one", "two", "one", "three", "four"]);
    }
}
