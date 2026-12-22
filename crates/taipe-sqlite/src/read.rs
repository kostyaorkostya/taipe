use std::cell::RefCell;
use std::io;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use rusqlite::types::Type;
use rusqlite::{Connection, OptionalExtension, Row, named_params};
use taipe_core::Beat;
use taipe_core::index::Timestamp;
use taipe_core::log::backend::{GenerationCheck, TopicCheck, missing_generations};
use taipe_core::log::{
    Digest, End, Entry, EntryMeta, Harness, IdentityId, IdentityStreams, Kept, Leaf, LogRead, Lsn,
    Problem, ReadLimit, Report, Scrub, Stopped, StorageError, StreamId, TopicId, TopicProblem,
};
use taipe_core::registry::OperationId;

use crate::codec::{Decoder, DictionaryId};
use crate::error::Result;
use crate::progress;
use crate::sample::Sample;
use crate::schema;
use crate::sql::{RowExt, bound};

// The columns `entry` reads.
macro_rules! entry_columns {
    () => {
        "e.lsn, s.identity, s.path, h.name, e.generation, e.seq, e.offset,
         e.digest, e.codec, e.dictionary, e.bytes, e.suffix_len, e.redacted_len,
         e.chaining_values, e.len, coalesce(e.stored_digest, e.digest) AS stored_digest,
         e.topic_chain, e.stored"
    };
}

// The append time of the stream of `s`: its newest generation's.
macro_rules! appended {
    () => {
        "(SELECT h.appended FROM heads h
           WHERE h.stream = s.id
           ORDER BY h.generation DESC
           LIMIT 1)"
    };
}

pub const TOPIC_BATCH: i64 = 10_000;

pub(crate) const CHAINS_AFTER: &str = "SELECT topic_chain FROM entries
     WHERE lsn > :after
     ORDER BY lsn
     LIMIT :limit";

/// A connection to a topic's log database, with the topic's seed and a
/// decoder for the entries it reads.
pub struct LogDb {
    conn: Connection,
    topic: TopicId,
    seed: Digest,
    decoder: RefCell<Decoder>,
    /// What a scrub and a training's sample beat at each row, as its
    /// statements do through the progress handler.
    beat: Arc<dyn Beat + Send + Sync>,
}

impl LogDb {
    pub fn new(conn: Connection) -> Result<Self> {
        let topic = schema::topic_id(&conn)?;
        Ok(Self {
            topic,
            seed: topic.seed(),
            decoder: RefCell::new(Decoder::new()?),
            conn,
            beat: progress::unheard(),
        })
    }

    /// Has the log's statements, and its scrubs and samples at each row,
    /// beat `beat`.
    pub fn beat_with(&mut self, beat: Arc<dyn Beat + Send + Sync>) -> Result<()> {
        progress::beat_with(&mut self.conn, Arc::clone(&beat))?;
        self.beat = beat;
        Ok(())
    }

    pub fn conn(&self) -> &Connection {
        &self.conn
    }

    pub fn conn_mut(&mut self) -> &mut Connection {
        &mut self.conn
    }

    pub fn seed(&self) -> Digest {
        self.seed
    }

    /// Returns where the log on `conn`, whose seed is `seed`, ends.
    pub fn end_of(conn: &Connection, seed: Digest) -> rusqlite::Result<End> {
        Ok(conn
            .prepare_cached("SELECT lsn, topic_chain FROM entries ORDER BY lsn DESC LIMIT 1")?
            .query_row([], |row| {
                Ok(End {
                    lsn: Lsn(row.get("lsn")?),
                    topic_chain: row.digest("topic_chain")?,
                })
            })
            .optional()?
            .unwrap_or(End {
                lsn: Lsn(0),
                topic_chain: seed,
            }))
    }

    /// Returns where the writer of the log on `conn` stopped, if it did.
    pub fn stopped_on(conn: &Connection) -> rusqlite::Result<Option<Stopped>> {
        conn.prepare_cached(
            "SELECT stopped_lsn, stopped_chain, stopped_operation FROM topic
             WHERE stopped_lsn IS NOT NULL",
        )?
        .query_row([], |row| {
            Ok(Stopped {
                end: End {
                    lsn: Lsn(row.get("stopped_lsn")?),
                    topic_chain: row.digest("stopped_chain")?,
                },
                operation: OperationId(row.get("stopped_operation")?),
            })
        })
        .optional()
    }

    pub fn latest_dictionary(&self) -> io::Result<Option<(DictionaryId, Vec<u8>)>> {
        let latest = self
            .conn
            .prepare_cached("SELECT max(id) FROM dictionaries")
            .and_then(|mut stmt| stmt.query_row([], |row| row.get::<_, Option<DictionaryId>>(0)))
            .map_err(io::Error::other)?;
        latest.map(|id| Ok((id, self.dictionary(id)?))).transpose()
    }

    /// Fills `sample` from the newest entries back, passing over those that
    /// cannot be decoded, which the scrub reports, so that one damaged entry
    /// does not stop the log from training.
    pub fn fill(&self, sample: &mut Sample) -> Result<()> {
        let mut decoder = self.decoder.borrow_mut();
        let mut statement = self.conn.prepare_cached(concat!(
            "SELECT ",
            entry_columns!(),
            " FROM entries e
              JOIN streams s ON s.id = e.stream
              JOIN harnesses h ON h.id = e.harness
              ORDER BY e.lsn DESC",
        ))?;
        let mut rows = statement.query([])?;
        while !sample.is_full()
            && let Some(row) = rows.next()?
        {
            self.beat.beat();
            if let Ok(entry) = self.entry(row, &mut decoder)
                && let Kept::Whole(bytes) = &entry.kept
            {
                sample.push(bytes, entry.kept.trainable());
            }
        }
        Ok(())
    }

    /// Returns the bytes of dictionary `id`, refusing them unless they match
    /// its digest: entries decoded with a damaged dictionary would come out
    /// wrong rather than fail.
    fn dictionary(&self, id: DictionaryId) -> io::Result<Vec<u8>> {
        let invalid = |problem| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("dictionary {} {problem}", id.0),
            )
        };
        let (bytes, digest) = self
            .conn
            .prepare_cached("SELECT bytes, digest FROM dictionaries WHERE id = :id")
            .and_then(|mut statement| {
                statement
                    .query_row(named_params! { ":id": id }, |row| {
                        Ok((row.get::<_, Vec<u8>>("bytes")?, row.digest("digest")?))
                    })
                    .optional()
            })
            .map_err(io::Error::other)?
            .ok_or_else(|| invalid("is missing"))?;
        if Digest::of(&bytes) != digest {
            return Err(invalid("does not match its digest"));
        }
        Ok(bytes)
    }

    fn damaged_dictionaries(&self) -> Result<Vec<DictionaryId>> {
        let ids: Vec<DictionaryId> = self
            .conn
            .prepare_cached("SELECT id FROM dictionaries ORDER BY id")?
            .query_map([], |row| row.get("id"))?
            .collect::<rusqlite::Result<_>>()?;
        let mut damaged = Vec::new();
        for id in ids {
            self.beat.beat();
            match self.dictionary(id) {
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::InvalidData => damaged.push(id),
                Err(error) => return Err(error.into()),
            }
        }
        Ok(damaged)
    }

    fn entries(&self, from: Lsn, limit: ReadLimit) -> Result<Vec<Entry>> {
        let Ok(from) = i64::try_from(from.0) else {
            return Ok(Vec::new());
        };
        let mut decoder = self.decoder.borrow_mut();
        let mut stmt = self.conn.prepare_cached(concat!(
            "SELECT ",
            entry_columns!(),
            " FROM entries e
              JOIN streams s ON s.id = e.stream
              JOIN harnesses h ON h.id = e.harness
              WHERE e.lsn >= :from
              ORDER BY e.lsn
              LIMIT :limit",
        ))?;
        let rows = stmt.query_map(
            named_params! { ":from": from, ":limit": bound(limit.entries) },
            |row| self.entry(row, &mut decoder),
        )?;
        Ok(limit.take(rows)?)
    }

    fn stream_entries(
        &self,
        stream: &StreamId,
        generation: u32,
        seqs: Range<u64>,
    ) -> Result<Vec<EntryMeta>> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT e.lsn, h.name, e.generation, e.seq, e.offset, e.digest, e.suffix_len,
                    e.redacted_len, e.len,
                    coalesce(e.stored_digest, e.digest) AS stored_digest, e.topic_chain
             FROM streams s
             JOIN entries e ON e.stream = s.id
             JOIN harnesses h ON h.id = e.harness
             WHERE s.identity = :identity AND s.path = :path
               AND e.generation = :generation
               AND e.seq >= :start AND e.seq < :end
             ORDER BY e.seq",
        )?;
        let rows = stmt.query_map(
            named_params! {
                ":identity": stream.identity.0,
                ":path": &stream.path[..],
                ":generation": generation,
                ":start": bound(seqs.start),
                ":end": bound(seqs.end),
            },
            entry_meta,
        )?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    fn stream_times(
        &self,
        after: Option<&StreamId>,
        limit: usize,
    ) -> Result<Vec<(StreamId, Timestamp)>> {
        let read = |row: &Row<'_>| Ok((row.stream()?, Timestamp(row.get("appended")?)));
        let streams = if let Some(after) = after {
            self.conn
                .prepare_cached(concat!(
                    "SELECT s.identity, s.path, ",
                    appended!(),
                    " AS appended
                      FROM streams s
                      WHERE (s.identity, s.path) > (:identity, :path)
                      ORDER BY s.identity, s.path
                      LIMIT :limit",
                ))?
                .query_map(
                    named_params! {
                        ":identity": after.identity.0,
                        ":path": &after.path[..],
                        ":limit": bound(limit),
                    },
                    read,
                )?
                .collect::<rusqlite::Result<_>>()?
        } else {
            self.conn
                .prepare_cached(concat!(
                    "SELECT s.identity, s.path, ",
                    appended!(),
                    " AS appended
                      FROM streams s
                      ORDER BY s.identity, s.path
                      LIMIT :limit",
                ))?
                .query_map(named_params! { ":limit": bound(limit) }, read)?
                .collect::<rusqlite::Result<_>>()?
        };
        Ok(streams)
    }

    fn identity_times(&self) -> Result<Vec<IdentityStreams>> {
        let identities = self
            .conn
            .prepare_cached(concat!(
                "SELECT s.identity, count(*) AS streams, max(",
                appended!(),
                ") AS last_append
                 FROM streams s
                 GROUP BY s.identity
                 ORDER BY s.identity",
            ))?
            .query_map([], |row| {
                Ok(IdentityStreams {
                    identity: IdentityId(row.get("identity")?),
                    streams: row.get("streams")?,
                    last_append: Timestamp(row.get("last_append")?),
                })
            })?
            .collect::<rusqlite::Result<_>>()?;
        Ok(identities)
    }

    fn chains_past(&self, after: Lsn, limit: usize) -> Result<Vec<Digest>> {
        let mut stmt = self.conn.prepare_cached(CHAINS_AFTER)?;
        let chains = stmt.query_map(
            named_params! { ":after": bound(after.0), ":limit": bound(limit) },
            |row| row.digest("topic_chain"),
        )?;
        Ok(chains.collect::<rusqlite::Result<_>>()?)
    }

    fn chain_at(&self, lsn: Lsn) -> Result<Option<Digest>> {
        if lsn == Lsn(0) {
            return Ok(Some(self.seed));
        }
        let Ok(lsn) = i64::try_from(lsn.0) else {
            return Ok(None);
        };
        Ok(self
            .conn
            .prepare_cached("SELECT topic_chain FROM entries WHERE lsn = :lsn")?
            .query_row(named_params! { ":lsn": lsn }, |row| {
                row.digest("topic_chain")
            })
            .optional()?)
    }

    /// Checks every generation, then walks the topic chain in bounded
    /// batches.
    fn check(&self) -> Result<Report> {
        let mut report = Report::default();
        let damaged = self.damaged_dictionaries()?;
        for (stream_row, stream) in self.streams()? {
            report.streams += 1;
            let generations = self.generations(stream_row)?;
            report
                .problems
                .extend(missing_generations(&stream, &generations));
            for generation in generations {
                let (entries, problems) =
                    self.check_generation(stream_row, &stream, generation, &damaged)?;
                report.generations += 1;
                report.entries += entries;
                report.problems.extend(problems);
            }
        }
        report.topic_problems = damaged
            .iter()
            .map(|id| TopicProblem::Dictionary { id: id.0 })
            .chain(self.check_topic()?)
            .collect();
        Ok(report)
    }

    fn streams(&self) -> rusqlite::Result<Vec<(i64, StreamId)>> {
        self.conn
            .prepare_cached("SELECT id, identity, path FROM streams ORDER BY id")?
            .query_map([], |row| Ok((row.get("id")?, row.stream()?)))?
            .collect()
    }

    fn generations(&self, stream: i64) -> rusqlite::Result<Vec<u32>> {
        self.conn
            .prepare_cached(
                "SELECT generation FROM heads WHERE stream = :stream
                 UNION
                 SELECT generation FROM entries WHERE stream = :stream
                 ORDER BY generation",
            )?
            .query_map(named_params! { ":stream": stream }, |row| {
                row.get("generation")
            })?
            .collect()
    }

    /// Checks one generation in its own read transaction, so its head and
    /// entries come from one snapshot.
    fn check_generation(
        &self,
        stream_row: i64,
        stream: &StreamId,
        generation: u32,
        damaged: &[DictionaryId],
    ) -> rusqlite::Result<(u64, Vec<Problem>)> {
        let tx = self.conn.unchecked_transaction()?;
        let stored = tx
            .prepare_cached(
                "SELECT generation, end, seq, chain FROM heads
                 WHERE stream = :stream AND generation = :generation",
            )?
            .query_row(
                named_params! { ":stream": stream_row, ":generation": generation },
                |row| row.head(),
            )
            .optional()?;

        let mut decoder = self.decoder.borrow_mut();
        let mut check = GenerationCheck::new(stream.clone(), generation);
        let mut statement = tx.prepare_cached(concat!(
            "SELECT ",
            entry_columns!(),
            " FROM entries e
              JOIN streams s ON s.id = e.stream
              LEFT JOIN harnesses h ON h.id = e.harness
              WHERE e.stream = :stream AND e.generation = :generation
              ORDER BY e.seq",
        ))?;
        let mut rows =
            statement.query(named_params! { ":stream": stream_row, ":generation": generation })?;
        while let Some(row) = rows.next()? {
            self.beat.beat();
            let (seq, offset, len, digest) = (
                row.get("seq")?,
                row.get("offset")?,
                row.get("len")?,
                row.digest("digest")?,
            );
            if row
                .get::<_, Option<DictionaryId>>("dictionary")?
                .is_some_and(|id| damaged.contains(&id))
            {
                check.undecoded(seq, offset, len, digest);
                continue;
            }
            match self.kept(row, &mut decoder) {
                Ok(kept) => check.entry(&Self::entry_keeping(row, kept)?),
                Err(error) => check.unreadable(seq, offset, len, digest, error.to_string()),
            }
        }
        Ok(check.finish(stored))
    }

    /// Walks the topic chain in batches of [`TOPIC_BATCH`] LSNs, each one
    /// statement and so one short read transaction. Entry bytes are not read.
    fn check_topic(&self) -> rusqlite::Result<Vec<TopicProblem>> {
        let mut check = TopicCheck::new(self.seed);
        let mut after = 0;
        loop {
            let mut statement = self.conn.prepare_cached(
                "SELECT e.lsn, s.identity, s.path, h.name, e.generation, e.seq, e.offset, e.len,
                        e.digest, coalesce(e.stored_digest, e.digest) AS stored_digest,
                        e.redacted_len IS NOT NULL AS redacted, e.topic_chain
                 FROM entries e
                 JOIN streams s ON s.id = e.stream
                 LEFT JOIN harnesses h ON h.id = e.harness
                 WHERE e.lsn > :after
                 ORDER BY e.lsn
                 LIMIT :limit",
            )?;
            let mut rows =
                statement.query(named_params! { ":after": after, ":limit": TOPIC_BATCH })?;
            let mut rows_in_batch = 0;
            while let Some(row) = rows.next()? {
                self.beat.beat();
                let lsn: u64 = row.get("lsn")?;
                let stream = row.stream()?;
                let harness = Harness(row.get::<_, Option<String>>("name")?.unwrap_or_default());
                let leaf = Leaf {
                    stream: &stream,
                    harness: &harness,
                    generation: row.get("generation")?,
                    seq: row.get("seq")?,
                    offset: row.get("offset")?,
                    len: row.get("len")?,
                    digest: row.digest("digest")?,
                    stored_digest: row.digest("stored_digest")?,
                    redacted: row.get("redacted")?,
                };
                check.entry(Lsn(lsn), leaf.digest(), row.digest("topic_chain")?);
                after = lsn;
                rows_in_batch += 1;
            }
            if rows_in_batch < TOPIC_BATCH {
                return Ok(check.finish());
            }
        }
    }

    /// Reads the entry of `row`, as lost if its bytes do not decode.
    fn entry(&self, row: &Row<'_>, decoder: &mut Decoder) -> rusqlite::Result<Entry> {
        let kept = match self.kept(row, decoder) {
            Ok(kept) => kept,
            Err(_) => Kept::Lost {
                stored_digest: row.digest("stored_digest")?,
            },
        };
        Self::entry_keeping(row, kept)
    }

    /// Reads what the entry of `row` keeps, failing if its bytes do not
    /// decode. A restore's lost entry has no bytes.
    fn kept(&self, row: &Row<'_>, decoder: &mut Decoder) -> rusqlite::Result<Kept> {
        let bytes_column = row.as_ref().column_index("bytes")?;
        let Some(stored) = row.get_ref(bytes_column)?.as_blob_or_null()? else {
            return Ok(Kept::Lost {
                stored_digest: row.digest("stored_digest")?,
            });
        };
        let len = row.get("len")?;
        let redacted_len: Option<u64> = row.get("redacted_len")?;
        let bytes = decoder
            .decode(row.codec()?, stored, redacted_len.unwrap_or(len), |id| {
                self.dictionary(id)
            })
            .map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(bytes_column, Type::Blob, Box::new(error))
            })?;
        Ok(match row.get::<_, Option<usize>>("suffix_len")? {
            None => Kept::Whole(bytes),
            Some(suffix_len) => {
                let split = bytes.len().checked_sub(suffix_len).ok_or_else(|| {
                    rusqlite::Error::FromSqlConversionFailure(
                        bytes_column,
                        Type::Blob,
                        format!("suffix of {suffix_len} bytes in a stub of {}", bytes.len()).into(),
                    )
                })?;
                Kept::Stub {
                    prefix: bytes.slice(..split),
                    suffix: bytes.slice(split..),
                    chaining_values: row
                        .get::<_, Option<Vec<u8>>>("chaining_values")?
                        .map_or_else(Bytes::new, Bytes::from),
                }
            }
        })
    }

    fn entry_keeping(row: &Row<'_>, kept: Kept) -> rusqlite::Result<Entry> {
        let redacted_len: Option<u64> = row.get("redacted_len")?;
        Ok(Entry {
            lsn: Lsn(row.get("lsn")?),
            stream: row.stream()?,
            harness: Harness(row.get("name")?),
            generation: row.get("generation")?,
            seq: row.get("seq")?,
            offset: row.get("offset")?,
            len: row.get("len")?,
            digest: row.digest("digest")?,
            kept,
            redacted: redacted_len.is_some(),
            stored_digest: row.digest("stored_digest")?,
            topic_chain: row.digest("topic_chain")?,
            stored: Timestamp(row.get("stored")?),
        })
    }
}

impl LogRead for LogDb {
    fn topic(&self) -> TopicId {
        self.topic
    }

    fn read(&self, from: Lsn, limit: ReadLimit) -> Result<Vec<Entry>, StorageError> {
        Ok(self.entries(from, limit)?)
    }

    fn read_stream(
        &self,
        stream: &StreamId,
        generation: u32,
        seqs: Range<u64>,
    ) -> Result<Vec<EntryMeta>, StorageError> {
        Ok(self.stream_entries(stream, generation, seqs)?)
    }

    fn end(&self) -> Result<End, StorageError> {
        Ok(Self::end_of(&self.conn, self.seed).map_err(crate::error::Error::from)?)
    }

    fn stopped(&self) -> Result<Option<Stopped>, StorageError> {
        Ok(Self::stopped_on(&self.conn).map_err(crate::error::Error::from)?)
    }

    fn topic_chain(&self, lsn: Lsn) -> Result<Option<Digest>, StorageError> {
        Ok(self.chain_at(lsn)?)
    }

    fn chains_after(&self, after: Lsn, limit: usize) -> Result<Vec<Digest>, StorageError> {
        Ok(self.chains_past(after, limit)?)
    }

    fn streams(
        &self,
        after: Option<&StreamId>,
        limit: usize,
    ) -> Result<Vec<(StreamId, Timestamp)>, StorageError> {
        Ok(self.stream_times(after, limit)?)
    }

    fn identities(&self) -> Result<Vec<IdentityStreams>, StorageError> {
        Ok(self.identity_times()?)
    }
}

impl Scrub for LogDb {
    fn scrub(&self) -> Result<Report, StorageError> {
        Ok(self.check()?)
    }
}

fn entry_meta(row: &Row<'_>) -> rusqlite::Result<EntryMeta> {
    let redacted_len: Option<u64> = row.get("redacted_len")?;
    Ok(EntryMeta {
        lsn: Lsn(row.get("lsn")?),
        harness: Harness(row.get("name")?),
        generation: row.get("generation")?,
        seq: row.get("seq")?,
        offset: row.get("offset")?,
        len: row.get("len")?,
        digest: row.digest("digest")?,
        stub: row.get::<_, Option<u64>>("suffix_len")?.is_some(),
        redacted: redacted_len.is_some(),
        stored_digest: row.digest("stored_digest")?,
        topic_chain: row.digest("topic_chain")?,
    })
}

#[cfg(test)]
mod tests {
    use taipe_core::log::conformance::{push, stream};

    use super::*;
    use crate::SqliteLog;
    use crate::testing::{Counting, RECORD, add_dictionary};

    #[test]
    fn a_scrub_beats_at_each_row_it_checks_and_at_each_dictionary() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("topic.sqlite");
        let mut log = SqliteLog::create(&path, TopicId([1; 16])).unwrap();
        push(
            &mut log,
            &stream(1, "a"),
            "claude-code-cli",
            &["one\n", "two\n", "three\n"],
        );
        drop(log);
        for trained in 1..=4 {
            add_dictionary(&path, trained, &RECORD.repeat(2));
        }
        drop(SqliteLog::open(&path).unwrap());
        let mut db = LogDb::new(schema::LOG.open_read_only(&path).unwrap()).unwrap();
        let counting = Arc::new(Counting::default());
        db.beat = counting.clone();

        let report = db.scrub().unwrap();

        assert_eq!((report.entries, report.topic_problems), (3, Vec::new()));
        assert_eq!(counting.beats(), 2 * 3 + 4);
    }
}
