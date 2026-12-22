use std::cell::{RefCell, RefMut};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use rusqlite::types::FromSqlError;
use rusqlite::{Connection, OptionalExtension, Row, TransactionBehavior, named_params};
use taipe_core::Beat;
use taipe_core::clock::Clock;
use taipe_core::index::Timestamp;
use taipe_core::log::{Digest, End, IdentityId, Lsn, StorageError, TopicId};
use taipe_core::registry::{
    Audited, BeginError, Capabilities, Change, ChangeError, Identity, Operation, OperationId,
    PublicKey, Refusal, Registry, RegistryRead, RegistryWrite, RestoreRecord, Topic, TopicState,
};

use crate::Checkpointer;
use crate::error::{Error, Result};
use crate::layout::{self, CONTROL_FILE, create_in_place};
use crate::progress;
use crate::schema::Schema;
use crate::sql::bound;
use crate::wal::retry_recovery;

const SCHEMA: Schema = Schema::new(
    "control",
    *b"tpct",
    1,
    "
CREATE TABLE topics (
    id BLOB PRIMARY KEY CHECK (length(id) = 16),
    name TEXT NOT NULL,
    state INTEGER NOT NULL CHECK (state IN (0, 1, 2)),
    archived_lsn INTEGER,
    archived_chain BLOB CHECK (length(archived_chain) = 32),
    CHECK ((archived_lsn IS NULL) = (archived_chain IS NULL)
           AND (state != 1 OR archived_lsn IS NOT NULL)
           AND (state != 2 OR archived_lsn IS NULL))
) STRICT, WITHOUT ROWID;

CREATE UNIQUE INDEX undeleted_topic_names ON topics (name) WHERE state != 2;

CREATE TABLE identities (
    id BLOB PRIMARY KEY CHECK (length(id) = 16),
    name TEXT NOT NULL,
    public_key BLOB NOT NULL UNIQUE CHECK (length(public_key) = 32),
    write_topic BLOB REFERENCES topics (id),
    list INTEGER NOT NULL CHECK (list IN (0, 1)),
    revoked INTEGER NOT NULL CHECK (revoked IN (0, 1)),
    CHECK (write_topic IS NULL OR list = 0)
) STRICT, WITHOUT ROWID;

CREATE UNIQUE INDEX live_identity_names ON identities (name) WHERE revoked = 0;

CREATE TABLE allowances (
    identity BLOB NOT NULL REFERENCES identities (id),
    topic BLOB NOT NULL REFERENCES topics (id),
    can_read INTEGER NOT NULL CHECK (can_read IN (0, 1)),
    can_search INTEGER NOT NULL CHECK (can_search IN (0, 1)),
    CHECK (can_read = 1 OR can_search = 1),
    PRIMARY KEY (identity, topic)
) STRICT, WITHOUT ROWID;

CREATE TABLE operation (
    only INTEGER PRIMARY KEY CHECK (only = 0),
    id BLOB NOT NULL CHECK (length(id) = 16),
    kind INTEGER NOT NULL CHECK (kind IN (0, 1, 2, 3)),
    topic BLOB CHECK (length(topic) = 16),
    CHECK ((kind IN (2, 3)) = (topic IS NOT NULL))
) STRICT;

CREATE TABLE restore (
    only INTEGER PRIMARY KEY CHECK (only = 0),
    id BLOB NOT NULL CHECK (length(id) = 16),
    replay_ended INTEGER NOT NULL CHECK (replay_ended IN (0, 1))
) STRICT;

CREATE TABLE audit (
    seq INTEGER PRIMARY KEY,
    at INTEGER NOT NULL,
    uid INTEGER CHECK (uid BETWEEN 0 AND 4294967295),
    kind INTEGER NOT NULL CHECK (kind BETWEEN 0 AND 8),
    topic BLOB,
    lsn INTEGER,
    topic_chain BLOB CHECK (length(topic_chain) = 32),
    identity BLOB,
    name TEXT,
    public_key BLOB,
    can_read INTEGER,
    can_search INTEGER,
    list INTEGER
) STRICT;

CREATE TABLE audit_allowances (
    seq INTEGER NOT NULL REFERENCES audit (seq),
    topic BLOB NOT NULL CHECK (length(topic) = 16),
    can_read INTEGER NOT NULL CHECK (can_read IN (0, 1)),
    can_search INTEGER NOT NULL CHECK (can_search IN (0, 1)),
    PRIMARY KEY (seq, topic)
) STRICT, WITHOUT ROWID;
",
);

/// [`RegistryWrite`] over the control database under a data directory, at
/// [`control_path`](crate::control_path): the one connection that writes it.
///
/// Each call first checks that the file is still the one it opened, and
/// opens the one there if not, so a database restored over it while it runs
/// is written rather than the replaced file.
pub struct SqliteRegistry {
    data: PathBuf,
    opened: RefCell<Opened>,
    /// What every statement on the control database beats.
    beat: Arc<dyn Beat + Send + Sync>,
}

/// A connection to the control database, with the file it was opened on.
struct Opened {
    conn: Connection,
    file: FileId,
}

type FileId = (u64, u64);

impl SqliteRegistry {
    /// Opens the control database under `data`, creating it in place if
    /// there is none.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the database cannot be created or
    /// opened, or has a schema other than the current one.
    pub fn open(data: impl Into<PathBuf>) -> Result<Self, StorageError> {
        let data = data.into();
        let beat = progress::unheard();
        let opened = Self::open_at(&layout::control_path(&data), &beat)?;
        Ok(Self {
            data,
            opened: RefCell::new(opened),
            beat,
        })
    }

    /// Has every statement on the control database beat `beat`.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the connection refuses it.
    pub fn beating(mut self, beat: Arc<dyn Beat + Send + Sync>) -> Result<Self, StorageError> {
        progress::beat_with(&mut self.opened.get_mut().conn, Arc::clone(&beat))
            .map_err(Error::from)?;
        self.beat = beat;
        Ok(self)
    }

    fn open_at(path: &Path, beat: &Arc<dyn Beat + Send + Sync>) -> Result<Opened, StorageError> {
        if !layout::is_file(path)? {
            create_in_place(path, |staging| Ok(SCHEMA.open(staging).map(drop)?))?;
        }
        let file = layout::file_id(path)?
            .ok_or_else(|| StorageError::new(format!("{} vanished", path.display())))?;
        let mut conn = SCHEMA.open_existing(path)?;
        conn.pragma_update(None, "synchronous", "FULL")
            .map_err(Error::from)?;
        progress::beat_with(&mut conn, Arc::clone(beat)).map_err(Error::from)?;
        Ok(Opened { conn, file })
    }

    /// Returns the connection to the database now at the control path.
    fn current(&self) -> Result<RefMut<'_, Opened>, StorageError> {
        let path = layout::control_path(&self.data);
        let mut opened = self.opened.borrow_mut();
        if layout::file_id(&path)? != Some(opened.file) {
            *opened = Self::open_at(&path, &self.beat)?;
        }
        Ok(opened)
    }

    /// Starts checkpointing the control database, see [`Checkpointer`].
    ///
    /// # Errors
    ///
    /// Returns the error of spawning its thread.
    pub fn checkpointer(
        &self,
        every: Duration,
        wal_limit: u64,
        clock: Arc<dyn Clock + Send + Sync>,
        on_checkpoint: impl FnMut(Duration) + Send + 'static,
        on_error: impl FnMut(&Path, StorageError) + Send + 'static,
    ) -> std::io::Result<Checkpointer> {
        Checkpointer::spawn(
            layout::control(&self.data),
            CONTROL_FILE,
            every,
            wal_limit,
            clock,
            on_checkpoint,
            on_error,
        )
    }
}

impl RegistryWrite for SqliteRegistry {
    fn registry(&self) -> Result<Registry, StorageError> {
        let opened = self.current()?;
        let tx = opened.conn.unchecked_transaction().map_err(Error::from)?;
        Ok(Tables(&tx).load()?)
    }

    fn apply_all_by(
        &mut self,
        changes: &[Change],
        at: Timestamp,
        uid: Option<u32>,
    ) -> Result<(), ChangeError> {
        let mut opened = self.current()?;
        let tx = opened
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(Error::from)?;
        let tables = Tables(&tx);
        let mut registry = tables.load()?;
        let mut seq = tables.last_seq()?;
        for change in changes {
            registry.check(change)?;
            registry.apply(change);
            tables.write(change)?;
            seq += 1;
            tables.record(seq, change, at, uid)?;
        }
        if registry.operation().is_some_and(|operation| {
            changes
                .iter()
                .any(|change| operation.is_completed_by(change))
        }) {
            tables.end_operation()?;
        }
        tx.commit().map_err(Error::from)?;
        Ok(())
    }

    fn audit(&self, after: u64, limit: usize) -> Result<Vec<Audited>, StorageError> {
        Ok(Tables(&self.current()?.conn).audit(after, limit)?)
    }

    fn replay(&mut self, records: &[Audited]) -> Result<u64, ChangeError> {
        let mut opened = self.current()?;
        let tx = opened
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(Error::from)?;
        let tables = Tables(&tx);
        let mut registry = tables.load()?;
        registry.check_replay()?;
        let mut last = tables.last_seq()?;
        if records.is_empty() {
            return Ok(last);
        }
        for audited in records {
            if audited.seq != last + 1 {
                return Err(Refusal::OutOfOrder.into());
            }
            registry.check(&audited.change)?;
            registry.apply(&audited.change);
            tables.write(&audited.change)?;
            tables.record(audited.seq, &audited.change, audited.at, audited.uid)?;
            last = audited.seq;
        }
        tx.commit().map_err(Error::from)?;
        Ok(last)
    }

    fn begin(&mut self, operation: Operation) -> Result<(), BeginError> {
        let mut opened = self.current()?;
        let tx = opened
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(Error::from)?;
        let tables = Tables(&tx);
        tables.load()?.check_begin(operation)?;
        tables.begin(operation)?;
        tx.commit().map_err(Error::from)?;
        Ok(())
    }

    fn end_operation(&mut self) -> Result<(), StorageError> {
        Ok(Tables(&self.current()?.conn).end_operation()?)
    }

    fn end_replay(&mut self) -> Result<u64, StorageError> {
        let mut opened = self.current()?;
        let tx = opened
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(Error::from)?;
        let tables = Tables(&tx);
        if tables.restore()?.is_none() {
            return Err(StorageError::new("no restore has begun"));
        }
        tables.end_replay()?;
        let last = tables.last_seq()?;
        tx.commit().map_err(Error::from)?;
        Ok(last)
    }
}

/// [`RegistryRead`] over a read-only connection to the control database
/// under a data directory. Until the database exists the registry reads as
/// empty; once the file at its path is another one than it opened, as after
/// a restore, it opens that one and reads it in full.
pub struct SqliteRegistryReader {
    path: PathBuf,
    opened: Option<ReadOpened>,
    seen_missing: bool,
    /// What every statement on the control database beats.
    beat: Arc<dyn Beat + Send + Sync>,
}

/// A read-only connection, the file it was opened on, and the
/// `data_version` last read through it.
struct ReadOpened {
    conn: Connection,
    file: FileId,
    seen: Option<u64>,
}

impl SqliteRegistryReader {
    pub fn new(data: impl AsRef<Path>) -> Self {
        Self {
            path: layout::control_path(data.as_ref()),
            opened: None,
            seen_missing: false,
            beat: progress::unheard(),
        }
    }

    /// Has every statement on the control database beat `beat`.
    #[must_use]
    pub fn beating(self, beat: Arc<dyn Beat + Send + Sync>) -> Self {
        Self { beat, ..self }
    }
}

impl RegistryRead for SqliteRegistryReader {
    fn refresh(&mut self) -> Result<Option<Registry>, StorageError> {
        let Some(file) = layout::file_id(&self.path)? else {
            self.opened = None;
            let first = !self.seen_missing;
            self.seen_missing = true;
            return Ok(first.then(Registry::default));
        };
        self.seen_missing = false;
        if self
            .opened
            .as_ref()
            .is_none_or(|opened| opened.file != file)
        {
            let mut conn = retry_recovery(|| -> Result<_, StorageError> {
                Ok(SCHEMA.open_read_only(&self.path)?)
            })?;
            progress::beat_with(&mut conn, Arc::clone(&self.beat)).map_err(Error::from)?;
            self.opened = Some(ReadOpened {
                conn,
                file,
                seen: None,
            });
        }
        let Some(opened) = &mut self.opened else {
            return Ok(None);
        };
        let (version, registry) = retry_recovery(|| -> Result<_, StorageError> {
            let version: u64 = opened
                .conn
                .pragma_query_value(None, "data_version", |row| row.get(0))
                .map_err(Error::from)?;
            if opened.seen == Some(version) {
                return Ok((version, None));
            }
            let tx = opened.conn.unchecked_transaction().map_err(Error::from)?;
            Ok((version, Some(Tables(&tx).load()?)))
        })?;
        opened.seen = Some(version);
        Ok(registry)
    }
}

/// The control database's tables, as one connection reaches them, inside
/// a transaction or not.
#[derive(Clone, Copy)]
struct Tables<'c>(&'c Connection);

impl Tables<'_> {
    fn load(self) -> Result<Registry> {
        let Self(conn) = self;
        let topics = conn
            .prepare_cached("SELECT id, name, state, archived_lsn, archived_chain FROM topics")?
            .query_map([], |row| {
                Ok(Topic {
                    id: TopicId(row.get("id")?),
                    name: row.get("name")?,
                    state: Self::state(row)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let mut identities = conn
            .prepare_cached(
                "SELECT id, name, public_key, write_topic, list, revoked FROM identities",
            )?
            .query_map([], |row| {
                let id = IdentityId(row.get("id")?);
                let identity = Identity {
                    id,
                    name: row.get("name")?,
                    key: PublicKey(row.get("public_key")?),
                    write_topic: row.get::<_, Option<_>>("write_topic")?.map(TopicId),
                    allowances: BTreeMap::new(),
                    list: row.get("list")?,
                    revoked: row.get("revoked")?,
                };
                Ok((id, identity))
            })?
            .collect::<rusqlite::Result<BTreeMap<_, _>>>()?;
        let allowances = conn
            .prepare_cached("SELECT identity, topic, can_read, can_search FROM allowances")?
            .query_map([], |row| {
                Ok((
                    IdentityId(row.get("identity")?),
                    TopicId(row.get("topic")?),
                    Self::capabilities(row)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for (identity, topic, capabilities) in allowances {
            if let Some(identity) = identities.get_mut(&identity) {
                identity.allowances.insert(topic, capabilities);
            }
        }
        let identities = identities.into_values();
        Ok(Registry::new(
            topics,
            identities,
            self.operation()?,
            self.restore()?,
        ))
    }

    const BACKUP: i64 = 0;
    const RESTORE: i64 = 1;
    const ARCHIVING: i64 = 2;
    const UNARCHIVING: i64 = 3;

    fn operation(self) -> Result<Option<Operation>> {
        Ok(self
            .0
            .prepare_cached(
                "SELECT operation.id, kind, topic, archived_lsn, archived_chain \
                 FROM operation LEFT JOIN topics ON topics.id = operation.topic",
            )?
            .query_row([], |row| {
                let id = OperationId(row.get("id")?);
                let topic = || row.get("topic").map(TopicId);
                Ok(match row.get::<_, i64>("kind")? {
                    Self::BACKUP => Operation::Backup { id },
                    Self::RESTORE => Operation::Restore { id },
                    Self::ARCHIVING => Operation::Archiving {
                        id,
                        topic: topic()?,
                    },
                    Self::UNARCHIVING => Operation::Unarchiving {
                        id,
                        topic: topic()?,
                        end: End {
                            lsn: Lsn(row.get("archived_lsn")?),
                            topic_chain: Digest::from_bytes(row.get("archived_chain")?),
                        },
                    },
                    kind => {
                        return Err(rusqlite::Error::IntegralValueOutOfRange(
                            row.as_ref().column_index("kind")?,
                            kind,
                        ));
                    }
                })
            })
            .optional()?)
    }

    fn restore(self) -> Result<Option<RestoreRecord>> {
        Ok(self
            .0
            .prepare_cached("SELECT id, replay_ended FROM restore")?
            .query_row([], |row| {
                Ok(RestoreRecord {
                    id: OperationId(row.get("id")?),
                    replay_ended: row.get("replay_ended")?,
                })
            })
            .optional()?)
    }

    fn end_replay(self) -> Result<()> {
        self.0
            .prepare_cached("UPDATE restore SET replay_ended = 1")?
            .execute([])?;
        Ok(())
    }

    fn begin(self, operation: Operation) -> Result<()> {
        let (kind, topic) = match operation {
            Operation::Backup { .. } => (Self::BACKUP, None),
            Operation::Restore { .. } => (Self::RESTORE, None),
            Operation::Archiving { topic, .. } => (Self::ARCHIVING, Some(topic.0)),
            Operation::Unarchiving { topic, .. } => (Self::UNARCHIVING, Some(topic.0)),
        };
        self.0
            .prepare_cached(
                "INSERT INTO operation (only, id, kind, topic) VALUES (0, :id, :kind, :topic)",
            )?
            .execute(named_params! {
                ":id": operation.id().0,
                ":kind": kind,
                ":topic": topic,
            })?;
        if let Operation::Restore { id } = operation {
            self.0
                .prepare_cached("INSERT INTO restore (only, id, replay_ended) VALUES (0, :id, 0)")?
                .execute(named_params! { ":id": id.0 })?;
        }
        Ok(())
    }

    fn end_operation(self) -> Result<()> {
        self.0
            .prepare_cached("DELETE FROM operation")?
            .execute([])?;
        Ok(())
    }

    fn state(row: &Row<'_>) -> rusqlite::Result<TopicState> {
        match row.get::<_, i64>("state")? {
            Self::LIVE => {
                let lsn: Option<u64> = row.get("archived_lsn")?;
                let chain: Option<[u8; 32]> = row.get("archived_chain")?;
                Ok(TopicState::Live {
                    unarchived: lsn.zip(chain).map(|(lsn, chain)| End {
                        lsn: Lsn(lsn),
                        topic_chain: Digest::from_bytes(chain),
                    }),
                })
            }
            Self::ARCHIVED => Ok(TopicState::Archived(End {
                lsn: Lsn(row.get("archived_lsn")?),
                topic_chain: Digest::from_bytes(row.get("archived_chain")?),
            })),
            Self::DELETED => Ok(TopicState::Deleted),
            state => Err(rusqlite::Error::IntegralValueOutOfRange(
                row.as_ref().column_index("state")?,
                state,
            )),
        }
    }

    const LIVE: i64 = 0;
    const ARCHIVED: i64 = 1;
    const DELETED: i64 = 2;

    fn capabilities(row: &Row<'_>) -> rusqlite::Result<Capabilities> {
        Ok(Capabilities {
            read: row.get("can_read")?,
            search: row.get("can_search")?,
        })
    }

    /// Stores `change`, which the registry has admitted.
    fn write(self, change: &Change) -> Result<()> {
        let Self(conn) = self;
        match change {
            Change::CreateTopic { id, name } => {
                conn.prepare_cached(
                    "INSERT INTO topics (id, name, state) VALUES (:id, :name, :live)",
                )?
                .execute(named_params! { ":id": id.0, ":name": name, ":live": Self::LIVE })?;
            }
            Change::RenameTopic { id, name } => {
                conn.prepare_cached("UPDATE topics SET name = :name WHERE id = :id")?
                    .execute(named_params! { ":id": id.0, ":name": name })?;
            }
            Change::DeleteTopic { id } => {
                conn.prepare_cached(
                    "UPDATE topics
                     SET state = :deleted, archived_lsn = NULL, archived_chain = NULL
                     WHERE id = :id",
                )?
                .execute(named_params! { ":id": id.0, ":deleted": Self::DELETED })?;
            }
            Change::ArchiveTopic { id, end } => {
                conn.prepare_cached(
                    "UPDATE topics
                     SET state = :archived, archived_lsn = :lsn, archived_chain = :chain
                     WHERE id = :id",
                )?
                .execute(named_params! {
                    ":id": id.0,
                    ":archived": Self::ARCHIVED,
                    ":lsn": end.lsn.0,
                    ":chain": end.topic_chain.as_bytes(),
                })?;
            }
            Change::UnarchiveTopic { id } => {
                conn.prepare_cached("UPDATE topics SET state = :live WHERE id = :id")?
                    .execute(named_params! { ":id": id.0, ":live": Self::LIVE })?;
            }
            Change::AddIdentity {
                id,
                name,
                key,
                write_topic,
                allowances,
                list,
            } => {
                conn.prepare_cached(
                    "INSERT INTO identities (id, name, public_key, write_topic, list, revoked)
                     VALUES (:id, :name, :key, :write_topic, :list, 0)",
                )?
                .execute(named_params! {
                    ":id": id.0,
                    ":name": name,
                    ":key": key.0,
                    ":write_topic": write_topic.map(|topic| topic.0),
                    ":list": list,
                })?;
                for (topic, capabilities) in allowances {
                    self.allow(*id, *topic, *capabilities)?;
                }
            }
            Change::Allow {
                id,
                allowance: Some((topic, capabilities)),
            } => self.allow(*id, *topic, *capabilities)?,
            Change::Allow {
                id,
                allowance: None,
            } => {
                conn.prepare_cached("UPDATE identities SET list = 1 WHERE id = :id")?
                    .execute(named_params! { ":id": id.0 })?;
            }
            Change::Disallow {
                id,
                topic: Some(topic),
            } => {
                conn.prepare_cached(
                    "DELETE FROM allowances WHERE identity = :id AND topic = :topic",
                )?
                .execute(named_params! { ":id": id.0, ":topic": topic.0 })?;
            }
            Change::Disallow { id, topic: None } => {
                conn.prepare_cached("UPDATE identities SET list = 0 WHERE id = :id")?
                    .execute(named_params! { ":id": id.0 })?;
            }
            Change::RevokeIdentity { id } => {
                conn.prepare_cached("UPDATE identities SET revoked = 1 WHERE id = :id")?
                    .execute(named_params! { ":id": id.0 })?;
            }
        }
        Ok(())
    }

    fn allow(self, identity: IdentityId, topic: TopicId, capabilities: Capabilities) -> Result<()> {
        self.0
            .prepare_cached(
                "INSERT INTO allowances (identity, topic, can_read, can_search)
                 VALUES (:identity, :topic, :read, :search)
                 ON CONFLICT (identity, topic)
                 DO UPDATE SET can_read = :read, can_search = :search",
            )?
            .execute(named_params! {
                ":identity": identity.0,
                ":topic": topic.0,
                ":read": capabilities.read,
                ":search": capabilities.search,
            })?;
        Ok(())
    }

    fn last_seq(self) -> Result<u64> {
        Ok(self
            .0
            .prepare_cached("SELECT coalesce(max(seq), 0) FROM audit")?
            .query_row([], |row| row.get(0))?)
    }

    fn record(self, seq: u64, change: &Change, at: Timestamp, uid: Option<u32>) -> Result<()> {
        let Self(conn) = self;
        let row = AuditRow::from(change);
        conn.prepare_cached(
            "INSERT INTO audit
                 (seq, at, uid, kind, topic, lsn, topic_chain, identity, name, public_key,
                  can_read, can_search, list)
             VALUES (:seq, :at, :uid, :kind, :topic, :lsn, :topic_chain, :identity, :name, :key,
                     :read, :search, :list)",
        )?
        .execute(named_params! {
            ":seq": seq,
            ":at": at.0,
            ":uid": uid,
            ":kind": row.kind,
            ":topic": row.topic,
            ":lsn": row.end.map(|end| end.lsn.0),
            ":topic_chain": row.end.map(|end| *end.topic_chain.as_bytes()),
            ":identity": row.identity,
            ":name": row.name,
            ":key": row.key,
            ":read": row.capabilities.map(|capabilities| capabilities.read),
            ":search": row.capabilities.map(|capabilities| capabilities.search),
            ":list": row.list,
        })?;
        for (topic, capabilities) in &row.allowances {
            conn.prepare_cached(
                "INSERT INTO audit_allowances (seq, topic, can_read, can_search)
                 VALUES (:seq, :topic, :read, :search)",
            )?
            .execute(named_params! {
                ":seq": seq,
                ":topic": topic.0,
                ":read": capabilities.read,
                ":search": capabilities.search,
            })?;
        }
        Ok(())
    }

    fn audit(self, after: u64, limit: usize) -> Result<Vec<Audited>> {
        let mut stmt = self.0.prepare_cached(
            "SELECT seq, at, uid, kind, topic, lsn, topic_chain, identity, name, public_key,
                    can_read, can_search, list
             FROM audit WHERE seq > :after ORDER BY seq LIMIT :limit",
        )?;
        let rows = stmt
            .query_map(
                named_params! { ":after": bound(after), ":limit": bound(limit) },
                AuditRow::read,
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        rows.into_iter()
            .map(|(seq, at, uid, mut row)| {
                if row.kind == AuditRow::ADD_IDENTITY {
                    row.allowances = self.audit_allowances(seq)?;
                }
                let change = row.into_change().ok_or_else(|| {
                    rusqlite::Error::FromSqlConversionFailure(
                        0,
                        rusqlite::types::Type::Integer,
                        Box::new(FromSqlError::Other("bad audit row".into())),
                    )
                })?;
                Ok(Audited {
                    seq,
                    at,
                    uid,
                    change,
                })
            })
            .collect()
    }

    fn audit_allowances(self, seq: u64) -> Result<BTreeMap<TopicId, Capabilities>> {
        Ok(self
            .0
            .prepare_cached(
                "SELECT topic, can_read, can_search FROM audit_allowances WHERE seq = :seq",
            )?
            .query_map(named_params! { ":seq": seq }, |row| {
                Ok((TopicId(row.get("topic")?), Tables::capabilities(row)?))
            })?
            .collect::<rusqlite::Result<_>>()?)
    }
}

/// The audit columns that hold a change, those it does not use left null,
/// with the allowances an `AddIdentity` gives, which `audit_allowances`
/// holds.
#[derive(Default)]
struct AuditRow {
    kind: i64,
    topic: Option<[u8; 16]>,
    end: Option<End>,
    identity: Option<[u8; 16]>,
    name: Option<String>,
    key: Option<[u8; 32]>,
    capabilities: Option<Capabilities>,
    list: Option<bool>,
    allowances: BTreeMap<TopicId, Capabilities>,
}

impl From<&Change> for AuditRow {
    fn from(change: &Change) -> Self {
        match change {
            Change::CreateTopic { id, name } => Self {
                kind: Self::CREATE_TOPIC,
                topic: Some(id.0),
                name: Some(name.clone()),
                ..Self::default()
            },
            Change::RenameTopic { id, name } => Self {
                kind: Self::RENAME_TOPIC,
                topic: Some(id.0),
                name: Some(name.clone()),
                ..Self::default()
            },
            Change::DeleteTopic { id } => Self {
                kind: Self::DELETE_TOPIC,
                topic: Some(id.0),
                ..Self::default()
            },
            Change::ArchiveTopic { id, end } => Self {
                kind: Self::ARCHIVE_TOPIC,
                topic: Some(id.0),
                end: Some(*end),
                ..Self::default()
            },
            Change::UnarchiveTopic { id } => Self {
                kind: Self::UNARCHIVE_TOPIC,
                topic: Some(id.0),
                ..Self::default()
            },
            Change::AddIdentity {
                id,
                name,
                key,
                write_topic,
                allowances,
                list,
            } => Self {
                kind: Self::ADD_IDENTITY,
                topic: write_topic.map(|topic| topic.0),
                identity: Some(id.0),
                name: Some(name.clone()),
                key: Some(key.0),
                list: Some(*list),
                allowances: allowances.clone(),
                ..Self::default()
            },
            Change::Allow { id, allowance } => Self {
                kind: Self::ALLOW,
                identity: Some(id.0),
                topic: allowance.map(|(topic, _)| topic.0),
                capabilities: allowance.map(|(_, capabilities)| capabilities),
                ..Self::default()
            },
            Change::Disallow { id, topic } => Self {
                kind: Self::DISALLOW,
                identity: Some(id.0),
                topic: topic.map(|topic| topic.0),
                ..Self::default()
            },
            Change::RevokeIdentity { id } => Self {
                kind: Self::REVOKE_IDENTITY,
                identity: Some(id.0),
                ..Self::default()
            },
        }
    }
}

impl AuditRow {
    const CREATE_TOPIC: i64 = 0;
    const RENAME_TOPIC: i64 = 1;
    const DELETE_TOPIC: i64 = 2;
    const ADD_IDENTITY: i64 = 3;
    const ALLOW: i64 = 4;
    const REVOKE_IDENTITY: i64 = 5;
    const ARCHIVE_TOPIC: i64 = 6;
    const UNARCHIVE_TOPIC: i64 = 7;
    const DISALLOW: i64 = 8;

    fn into_change(self) -> Option<Change> {
        let topic = self.topic.map(TopicId);
        let identity = self.identity.map(IdentityId);
        Some(match self.kind {
            Self::CREATE_TOPIC => Change::CreateTopic {
                id: topic?,
                name: self.name?,
            },
            Self::RENAME_TOPIC => Change::RenameTopic {
                id: topic?,
                name: self.name?,
            },
            Self::DELETE_TOPIC => Change::DeleteTopic { id: topic? },
            Self::ADD_IDENTITY => Change::AddIdentity {
                id: identity?,
                name: self.name?,
                key: PublicKey(self.key?),
                write_topic: topic,
                allowances: self.allowances,
                list: self.list?,
            },
            Self::ALLOW => Change::Allow {
                id: identity?,
                allowance: match (topic, self.capabilities) {
                    (Some(topic), Some(capabilities)) => Some((topic, capabilities)),
                    (None, None) => None,
                    _ => return None,
                },
            },
            Self::REVOKE_IDENTITY => Change::RevokeIdentity { id: identity? },
            Self::ARCHIVE_TOPIC => Change::ArchiveTopic {
                id: topic?,
                end: self.end?,
            },
            Self::UNARCHIVE_TOPIC => Change::UnarchiveTopic { id: topic? },
            Self::DISALLOW => Change::Disallow {
                id: identity?,
                topic,
            },
            _ => return None,
        })
    }

    /// Reads an audit row as its `seq`, time, user and columns, without the
    /// allowances an `AddIdentity` gives.
    fn read(row: &Row<'_>) -> rusqlite::Result<(u64, Timestamp, Option<u32>, Self)> {
        let capabilities = row
            .get::<_, Option<bool>>("can_read")?
            .map(|_| Tables::capabilities(row))
            .transpose()?;
        let end = match (row.get("lsn")?, row.get("topic_chain")?) {
            (Some(lsn), Some(chain)) => Some(End {
                lsn: Lsn(lsn),
                topic_chain: Digest::from_bytes(chain),
            }),
            _ => None,
        };
        let columns = Self {
            kind: row.get("kind")?,
            topic: row.get("topic")?,
            end,
            identity: row.get("identity")?,
            name: row.get("name")?,
            key: row.get("public_key")?,
            capabilities,
            list: row.get("list")?,
            allowances: BTreeMap::new(),
        };
        Ok((
            row.get("seq")?,
            Timestamp(row.get("at")?),
            row.get("uid")?,
            columns,
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};
    use std::thread;
    use std::time::{Duration, Instant};

    use taipe_core::clock::SystemClock;
    use taipe_core::registry::conformance::{Registries, create_topic};
    use taipe_core::registry::{
        BeginError, Operation, OperationId, Refusal, Registry, RegistryRead, RegistryWrite,
        RestoreRecord,
    };
    use tempfile::TempDir;

    use super::{SqliteRegistry, SqliteRegistryReader};
    use crate::layout::control_path;

    struct WriterAndReader {
        writer: SqliteRegistry,
        reader: SqliteRegistryReader,
        _dir: TempDir,
    }

    impl Registries for WriterAndReader {
        fn writer(&mut self) -> &mut dyn RegistryWrite {
            &mut self.writer
        }

        fn reader(&mut self) -> &mut dyn RegistryRead {
            &mut self.reader
        }
    }

    fn writer_and_reader() -> WriterAndReader {
        let dir = tempfile::tempdir().unwrap();
        WriterAndReader {
            writer: SqliteRegistry::open(dir.path()).unwrap(),
            reader: SqliteRegistryReader::new(dir.path()),
            _dir: dir,
        }
    }

    taipe_core::registry_conformance!(writer_and_reader);

    const AT: taipe_core::index::Timestamp = taipe_core::index::Timestamp(1);

    #[test]
    fn missing_database_reads_as_empty_until_it_is_created() {
        let dir = tempfile::tempdir().unwrap();
        let mut reader = SqliteRegistryReader::new(dir.path());
        assert_eq!(reader.refresh().unwrap(), Some(Registry::default()));
        assert_eq!(reader.refresh().unwrap(), None);

        let mut writer = SqliteRegistry::open(dir.path()).unwrap();
        writer.apply(create_topic(1, "a"), AT).unwrap();
        let registry = reader.refresh().unwrap().expect("changed");
        assert_eq!(registry, writer.registry().unwrap());
        assert_eq!(reader.refresh().unwrap(), None);
    }

    #[test]
    fn reopened_database_keeps_the_registry_and_its_audit() {
        let dir = tempfile::tempdir().unwrap();
        let mut writer = SqliteRegistry::open(dir.path()).unwrap();
        writer.apply(create_topic(1, "a"), AT).unwrap();
        let (registry, audit) = (writer.registry().unwrap(), writer.audit(0, 10).unwrap());
        drop(writer);

        let writer = SqliteRegistry::open(dir.path()).unwrap();
        assert_eq!(writer.registry().unwrap(), registry);
        assert_eq!(writer.audit(0, 10).unwrap(), audit);
    }

    #[test]
    fn reopened_database_keeps_the_restore_begun() {
        let dir = tempfile::tempdir().unwrap();
        let mut writer = SqliteRegistry::open(dir.path()).unwrap();
        let restore = Operation::Restore {
            id: OperationId([1; 16]),
        };
        writer.begin(restore).unwrap();
        writer.end_replay().unwrap();
        writer.end_operation().unwrap();
        drop(writer);

        let mut writer = SqliteRegistry::open(dir.path()).unwrap();
        assert_eq!(
            writer.registry().unwrap().restore(),
            Some(RestoreRecord {
                id: OperationId([1; 16]),
                replay_ended: true,
            })
        );
        assert!(matches!(
            writer.begin(Operation::Restore {
                id: OperationId([2; 16]),
            }),
            Err(BeginError::Refused(Refusal::RestoreBegun))
        ));
    }

    #[test]
    fn writer_syncs_every_commit() {
        let dir = tempfile::tempdir().unwrap();
        let writer = SqliteRegistry::open(dir.path()).unwrap();
        let synchronous: i64 = writer
            .opened
            .borrow()
            .conn
            .pragma_query_value(None, "synchronous", |row| row.get(0))
            .unwrap();
        assert_eq!(synchronous, 2);
    }

    #[test]
    fn the_checkpointer_truncates_the_control_databases_wal() {
        let dir = tempfile::tempdir().unwrap();
        let mut writer = SqliteRegistry::open(dir.path()).unwrap();
        for n in 1..=20 {
            writer.apply(create_topic(n, &n.to_string()), AT).unwrap();
        }
        let mut wal = control_path(dir.path()).into_os_string();
        wal.push("-wal");
        let wal_len = || std::fs::metadata(&wal).unwrap().len();
        assert!(wal_len() > 0);

        let errors = Arc::new(Mutex::new(Vec::new()));
        let checkpointer = writer
            .checkpointer(
                Duration::from_millis(10),
                0,
                Arc::new(SystemClock),
                |_| {},
                {
                    let errors = Arc::clone(&errors);
                    move |_, error| errors.lock().unwrap().push(error.to_string())
                },
            )
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        while wal_len() > 0 && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        drop(checkpointer);
        assert_eq!(wal_len(), 0);
        assert_eq!(*errors.lock().unwrap(), Vec::<String>::new());
    }

    // The writer opens the restored file before the reader: within one
    // process SQLite shares a file's -shm mapping, and a read-only first
    // opener would leave the writer unable to write (see Processes).
    #[test]
    fn a_database_restored_over_the_open_one_is_read_and_written() {
        let dir = tempfile::tempdir().unwrap();
        let backup = tempfile::tempdir().unwrap();
        let mut writer = SqliteRegistry::open(dir.path()).unwrap();
        let mut reader = SqliteRegistryReader::new(dir.path());
        writer.apply(create_topic(1, "live"), AT).unwrap();
        SqliteRegistry::open(backup.path())
            .unwrap()
            .apply(create_topic(2, "restored"), AT)
            .unwrap();
        assert!(
            reader
                .refresh()
                .unwrap()
                .unwrap()
                .topic_named("live")
                .is_some()
        );

        let registry_dir = |data: &std::path::Path| control_path(data).parent().unwrap().to_owned();
        std::fs::rename(
            registry_dir(dir.path()),
            dir.path().join("control/replaced"),
        )
        .unwrap();
        std::fs::rename(registry_dir(backup.path()), registry_dir(dir.path())).unwrap();

        writer.apply(create_topic(3, "after"), AT).unwrap();
        let restored = reader.refresh().unwrap().expect("the restored database");
        assert!(restored.topic_named("restored").is_some());
        assert!(restored.topic_named("after").is_some());
        assert!(restored.topic_named("live").is_none());
        assert_eq!(writer.registry().unwrap(), restored);
    }

    #[test]
    fn database_keeps_its_wal_files_for_readers() {
        let dir = tempfile::tempdir().unwrap();
        let path = control_path(dir.path());
        drop(SqliteRegistry::open(dir.path()).unwrap());
        for suffix in ["-wal", "-shm"] {
            let mut file = path.clone().into_os_string();
            file.push(suffix);
            assert!(std::path::Path::new(&file).is_file(), "{suffix} is missing");
        }
    }

    #[test]
    fn the_registry_and_its_reader_beat_from_within_their_statements() {
        use crate::testing::Counting;
        let dir = tempfile::tempdir().unwrap();
        let writing = Arc::new(Counting::default());
        let mut writer = SqliteRegistry::open(dir.path())
            .unwrap()
            .beating(writing.clone())
            .unwrap();
        for n in 1..=250 {
            writer.apply(create_topic(n, &n.to_string()), AT).unwrap();
        }
        assert!(writing.beats() > 0);
        let reading = Arc::new(Counting::default());
        let mut reader = SqliteRegistryReader::new(dir.path()).beating(reading.clone());
        assert_eq!(reader.refresh().unwrap().unwrap().topics().count(), 250);
        assert!(reading.beats() > 0);
    }

    #[test]
    fn the_registry_beats_from_within_the_statements_of_a_database_it_reopened() {
        use crate::testing::Counting;
        let dir = tempfile::tempdir().unwrap();
        let replacement = tempfile::tempdir().unwrap();
        let writing = Arc::new(Counting::default());
        let mut writer = SqliteRegistry::open(dir.path())
            .unwrap()
            .beating(writing.clone())
            .unwrap();
        drop(SqliteRegistry::open(replacement.path()).unwrap());
        let registry_dir = |data: &std::path::Path| control_path(data).parent().unwrap().to_owned();
        std::fs::rename(
            registry_dir(dir.path()),
            dir.path().join("control/replaced"),
        )
        .unwrap();
        std::fs::rename(registry_dir(replacement.path()), registry_dir(dir.path())).unwrap();

        let before = writing.beats();
        for n in 1..=250 {
            writer.apply(create_topic(n, &n.to_string()), AT).unwrap();
        }

        assert_eq!(writer.registry().unwrap().topics().count(), 250);
        assert!(writing.beats() > before);
    }
}
