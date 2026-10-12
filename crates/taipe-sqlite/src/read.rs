use std::cell::RefCell;
use std::ffi::OsString;
use std::ops::Range;
use std::os::unix::ffi::{OsStrExt, OsStringExt};

use rusqlite::types::Type;
use rusqlite::{Connection, OptionalExtension, Row, named_params};
use taipe_core::log::backend::{GenerationCheck, TopicCheck, missing_generations};
use taipe_core::log::{
    Digest, Entry, Harness, Head, IdentityId, Leaf, LogRead, Lsn, Problem, ReadLimit, Report,
    Scrub, StorageError, StreamId, TopicProblem,
};

use crate::codec::Decoder;
use crate::error::Result;
use crate::schema;

// The columns `entry` reads, in the order it reads them.
macro_rules! entry_columns {
    () => {
        "e.lsn, s.identity, s.path, h.name, e.generation, e.seq, e.offset,
         e.digest, e.codec, e.bytes, e.len, coalesce(e.stored_digest, e.digest),
         e.topic_chain"
    };
}

pub const TOPIC_BATCH: i64 = 10_000;

/// A connection to a topic's log database, with the topic's seed and a
/// decoder for the entries it reads.
pub struct LogDb {
    conn: Connection,
    seed: Digest,
    decoder: RefCell<Decoder>,
}

impl LogDb {
    pub fn new(conn: Connection) -> Result<Self> {
        Ok(Self {
            seed: schema::topic_id(&conn)?.seed(),
            decoder: RefCell::new(Decoder::new()?),
            conn,
        })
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

    fn entries(&self, from: Lsn, limit: ReadLimit) -> Result<Vec<Entry>> {
        let Ok(from) = i64::try_from(from.0) else {
            return Ok(Vec::new());
        };
        let entries = i64::try_from(limit.entries).unwrap_or(i64::MAX);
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
        let rows = stmt.query_map(named_params! { ":from": from, ":limit": entries }, |row| {
            entry(row, &mut decoder)
        })?;
        Ok(limit.take(rows)?)
    }

    fn stream_entries(
        &self,
        stream: &StreamId,
        generation: u32,
        seqs: Range<u64>,
    ) -> Result<Vec<Entry>> {
        let clamp = |seq: u64| i64::try_from(seq).unwrap_or(i64::MAX);
        let mut decoder = self.decoder.borrow_mut();
        let mut stmt = self.conn.prepare_cached(concat!(
            "SELECT ",
            entry_columns!(),
            " FROM streams s
              JOIN entries e ON e.stream = s.id
              JOIN harnesses h ON h.id = e.harness
              WHERE s.identity = :identity AND s.path = :path
                AND e.generation = :generation
                AND e.seq >= :start AND e.seq < :end
              ORDER BY e.seq",
        ))?;
        let rows = stmt.query_map(
            named_params! {
                ":identity": stream.identity.0,
                ":path": stream.path.as_os_str().as_bytes(),
                ":generation": generation,
                ":start": clamp(seqs.start),
                ":end": clamp(seqs.end),
            },
            |row| entry(row, &mut decoder),
        )?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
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
                Ok(Digest::from_bytes(row.get(0)?))
            })
            .optional()?)
    }

    /// Checks every generation, then walks the topic chain in bounded
    /// batches.
    fn check(&self) -> Result<Report> {
        let mut report = Report::default();
        for (stream_row, stream) in self.streams()? {
            report.streams += 1;
            let generations = self.generations(stream_row)?;
            report
                .problems
                .extend(missing_generations(&stream, &generations));
            for generation in generations {
                let (entries, problems) = self.check_generation(stream_row, &stream, generation)?;
                report.generations += 1;
                report.entries += entries;
                report.problems.extend(problems);
            }
        }
        report.topic_problems = self.check_topic()?;
        Ok(report)
    }

    fn streams(&self) -> rusqlite::Result<Vec<(i64, StreamId)>> {
        self.conn
            .prepare_cached("SELECT id, identity, path FROM streams ORDER BY id")?
            .query_map([], |row| {
                Ok((
                    row.get(0)?,
                    StreamId::new(IdentityId(row.get(1)?), OsString::from_vec(row.get(2)?)),
                ))
            })?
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
            .query_map(named_params! { ":stream": stream }, |row| row.get(0))?
            .collect()
    }

    /// Checks one generation in its own read transaction, so its head and
    /// entries come from one snapshot and no snapshot is held long enough to
    /// stall checkpoints.
    fn check_generation(
        &self,
        stream_row: i64,
        stream: &StreamId,
        generation: u32,
    ) -> rusqlite::Result<(u64, Vec<Problem>)> {
        let tx = self.conn.unchecked_transaction()?;
        let stored = tx
            .prepare_cached(
                "SELECT generation, end, seq, chain FROM heads
                 WHERE stream = :stream AND generation = :generation",
            )?
            .query_row(
                named_params! { ":stream": stream_row, ":generation": generation },
                |row| {
                    Ok(Head {
                        generation: row.get(0)?,
                        end: row.get(1)?,
                        seq: row.get(2)?,
                        chain: Digest::from_bytes(row.get(3)?),
                    })
                },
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
            match entry(row, &mut decoder) {
                Ok(entry) => check.entry(&entry),
                Err(error) => check.unreadable(
                    row.get(5)?,
                    row.get(6)?,
                    row.get(10)?,
                    Digest::from_bytes(row.get(7)?),
                    error.to_string(),
                ),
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
                        e.digest, coalesce(e.stored_digest, e.digest), e.topic_chain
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
                let lsn: u64 = row.get(0)?;
                let stream =
                    StreamId::new(IdentityId(row.get(1)?), OsString::from_vec(row.get(2)?));
                let harness = Harness(row.get::<_, Option<String>>(3)?.unwrap_or_default());
                let leaf = Leaf {
                    stream: &stream,
                    harness: &harness,
                    generation: row.get(4)?,
                    seq: row.get(5)?,
                    offset: row.get(6)?,
                    len: row.get(7)?,
                    digest: Digest::from_bytes(row.get(8)?),
                    stored_digest: Digest::from_bytes(row.get(9)?),
                };
                check.entry(Lsn(lsn), leaf.digest(), Digest::from_bytes(row.get(10)?));
                after = lsn;
                rows_in_batch += 1;
            }
            if rows_in_batch < TOPIC_BATCH {
                return Ok(check.finish());
            }
        }
    }
}

impl LogRead for LogDb {
    fn read(&self, from: Lsn, limit: ReadLimit) -> Result<Vec<Entry>, StorageError> {
        Ok(self.entries(from, limit)?)
    }

    fn read_stream(
        &self,
        stream: &StreamId,
        generation: u32,
        seqs: Range<u64>,
    ) -> Result<Vec<Entry>, StorageError> {
        Ok(self.stream_entries(stream, generation, seqs)?)
    }

    fn topic_chain(&self, lsn: Lsn) -> Result<Option<Digest>, StorageError> {
        Ok(self.chain_at(lsn)?)
    }
}

impl Scrub for LogDb {
    fn scrub(&self) -> Result<Report, StorageError> {
        Ok(self.check()?)
    }
}

fn entry(row: &Row<'_>, decoder: &mut Decoder) -> rusqlite::Result<Entry> {
    let bytes = decoder
        .decode(row.get(8)?, row.get_ref(9)?.as_blob()?, row.get(10)?)
        .map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(9, Type::Blob, Box::new(error))
        })?;
    Ok(Entry {
        lsn: Lsn(row.get(0)?),
        stream: StreamId::new(IdentityId(row.get(1)?), OsString::from_vec(row.get(2)?)),
        harness: Harness(row.get(3)?),
        generation: row.get(4)?,
        seq: row.get(5)?,
        offset: row.get(6)?,
        len: row.get(10)?,
        digest: Digest::from_bytes(row.get(7)?),
        bytes,
        stored_digest: Digest::from_bytes(row.get(11)?),
        topic_chain: Digest::from_bytes(row.get(12)?),
    })
}
