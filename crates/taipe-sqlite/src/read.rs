use std::cell::RefCell;
use std::ffi::OsString;
use std::ops::Range;
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::path::PathBuf;

use rusqlite::types::Type;
use rusqlite::{Connection, OptionalExtension, Row, named_params};
use taipe_core::log::{
    Digest, Entry, GenerationCheck, Harness, Head, IdentityId, Leaf, Lsn, Problem, ReadLimit, Report,
    StorageError, StreamId, TopicCheck, TopicProblem, missing_generations,
};

use crate::codec::{Codec, Decoder};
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

/// The [`LogRead`](taipe_core::log::LogRead) and
/// [`Scrub`](taipe_core::log::Scrub) queries, shared by every connection that
/// reads a topic's log.
pub struct Reads {
    seed: Digest,
    decoder: RefCell<Decoder>,
}

impl Reads {
    /// Reads the topic's id from `conn` to seed its topic chain.
    pub fn new(conn: &Connection) -> Result<Self, StorageError> {
        Ok(Self {
            seed: schema::topic_id(conn)?.seed(),
            decoder: RefCell::new(Decoder::new().map_err(StorageError::new)?),
        })
    }

    pub fn read(
        &self,
        conn: &Connection,
        from: Lsn,
        limit: ReadLimit,
    ) -> Result<Vec<Entry>, StorageError> {
        let Ok(from) = i64::try_from(from.0) else {
            return Ok(Vec::new());
        };
        let entries = i64::try_from(limit.entries).unwrap_or(i64::MAX);
        let mut decoder = self.decoder.borrow_mut();
        conn.prepare_cached(concat!(
            "SELECT ",
            entry_columns!(),
            " FROM entries e
              JOIN streams s ON s.id = e.stream
              JOIN harnesses h ON h.id = e.harness
              WHERE e.lsn >= :from
              ORDER BY e.lsn
              LIMIT :limit",
        ))
        .and_then(|mut stmt| {
            limit.take(
                stmt.query_map(named_params! { ":from": from, ":limit": entries }, |row| {
                    entry(row, &mut decoder)
                })?,
            )
        })
        .map_err(StorageError::new)
    }

    pub fn read_stream(
        &self,
        conn: &Connection,
        stream: &StreamId,
        generation: u32,
        seqs: Range<u64>,
    ) -> Result<Vec<Entry>, StorageError> {
        let clamp = |seq: u64| i64::try_from(seq).unwrap_or(i64::MAX);
        let mut decoder = self.decoder.borrow_mut();
        conn.prepare_cached(concat!(
            "SELECT ",
            entry_columns!(),
            " FROM streams s
              JOIN entries e ON e.stream = s.id
              JOIN harnesses h ON h.id = e.harness
              WHERE s.identity = :identity AND s.path = :path
                AND e.generation = :generation
                AND e.seq >= :start AND e.seq < :end
              ORDER BY e.seq",
        ))
        .and_then(|mut stmt| {
            stmt.query_map(
                named_params! {
                    ":identity": stream.identity.0,
                    ":path": stream.path.as_os_str().as_bytes(),
                    ":generation": generation,
                    ":start": clamp(seqs.start),
                    ":end": clamp(seqs.end),
                },
                |row| entry(row, &mut decoder),
            )?
            .collect()
        })
        .map_err(StorageError::new)
    }

    pub fn topic_chain(&self, conn: &Connection, lsn: Lsn) -> Result<Option<Digest>, StorageError> {
        if lsn == Lsn(0) {
            return Ok(Some(self.seed));
        }
        let Ok(lsn) = i64::try_from(lsn.0) else {
            return Ok(None);
        };
        conn.prepare_cached("SELECT topic_chain FROM entries WHERE lsn = :lsn")
            .and_then(|mut stmt| {
                stmt.query_row(named_params! { ":lsn": lsn }, |row| {
                    Ok(Digest::from_bytes(row.get(0)?))
                })
                .optional()
            })
            .map_err(StorageError::new)
    }

    /// Checks each generation in its own read transaction, so its head and
    /// entries come from one snapshot and no snapshot is held long enough to
    /// stall checkpoints, then walks the topic chain in bounded batches.
    pub fn scrub(&self, conn: &Connection) -> Result<Report, StorageError> {
        let mut decoder = self.decoder.borrow_mut();
        let mut report = Report::default();
        for (id, stream) in streams(conn).map_err(StorageError::new)? {
            report.streams += 1;
            let generations = generations(conn, id).map_err(StorageError::new)?;
            report
                .problems
                .extend(missing_generations(&stream, &generations));
            for generation in generations {
                let tx = conn.unchecked_transaction().map_err(StorageError::new)?;
                let (entries, problems) =
                    scrub_generation(&tx, &mut decoder, id, &stream, generation)
                        .map_err(StorageError::new)?;
                drop(tx);
                report.generations += 1;
                report.entries += entries;
                report.problems.extend(problems);
            }
        }
        report.topic_problems = scrub_topic(conn, self.seed).map_err(StorageError::new)?;
        Ok(report)
    }
}

/// Walks the topic chain in batches of [`TOPIC_BATCH`] LSNs, each one
/// statement and so one short read transaction. Entry bytes are not read.
fn scrub_topic(conn: &Connection, seed: Digest) -> rusqlite::Result<Vec<TopicProblem>> {
    let mut check = TopicCheck::new(seed);
    let mut after = 0;
    loop {
        let mut statement = conn.prepare_cached(
            "SELECT e.lsn, s.identity, s.path, h.name, e.generation, e.seq, e.offset, e.len,
                    e.digest, coalesce(e.stored_digest, e.digest), e.topic_chain
             FROM entries e
             JOIN streams s ON s.id = e.stream
             LEFT JOIN harnesses h ON h.id = e.harness
             WHERE e.lsn > :after
             ORDER BY e.lsn
             LIMIT :limit",
        )?;
        let mut rows = statement.query(named_params! { ":after": after, ":limit": TOPIC_BATCH })?;
        let mut rows_in_batch = 0;
        while let Some(row) = rows.next()? {
            let lsn: u64 = row.get(0)?;
            let stream = StreamId {
                identity: IdentityId(row.get(1)?),
                path: PathBuf::from(OsString::from_vec(row.get(2)?)),
            };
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

fn streams(conn: &Connection) -> rusqlite::Result<Vec<(i64, StreamId)>> {
    conn.prepare_cached("SELECT id, identity, path FROM streams ORDER BY id")?
        .query_map([], |row| {
            Ok((
                row.get(0)?,
                StreamId {
                    identity: IdentityId(row.get(1)?),
                    path: PathBuf::from(OsString::from_vec(row.get(2)?)),
                },
            ))
        })?
        .collect()
}

fn generations(conn: &Connection, stream: i64) -> rusqlite::Result<Vec<u32>> {
    conn.prepare_cached(
        "SELECT generation FROM heads WHERE stream = :stream
         UNION
         SELECT generation FROM entries WHERE stream = :stream
         ORDER BY generation",
    )?
    .query_map(named_params! { ":stream": stream }, |row| row.get(0))?
    .collect()
}

fn scrub_generation(
    conn: &Connection,
    decoder: &mut Decoder,
    id: i64,
    stream: &StreamId,
    generation: u32,
) -> rusqlite::Result<(u64, Vec<Problem>)> {
    let stored = conn
        .prepare_cached(
            "SELECT generation, end, seq, chain FROM heads
             WHERE stream = :stream AND generation = :generation",
        )?
        .query_row(
            named_params! { ":stream": id, ":generation": generation },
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

    let mut check = GenerationCheck::new(stream.clone(), generation);
    let mut statement = conn.prepare_cached(concat!(
        "SELECT ",
        entry_columns!(),
        " FROM entries e
          JOIN streams s ON s.id = e.stream
          LEFT JOIN harnesses h ON h.id = e.harness
          WHERE e.stream = :stream AND e.generation = :generation
          ORDER BY e.seq",
    ))?;
    let mut rows = statement.query(named_params! { ":stream": id, ":generation": generation })?;
    while let Some(row) = rows.next()? {
        match entry(row, decoder) {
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

fn entry(row: &Row<'_>, decoder: &mut Decoder) -> rusqlite::Result<Entry> {
    let id: i64 = row.get(8)?;
    let codec = Codec::from_id(id).ok_or(rusqlite::Error::IntegralValueOutOfRange(8, id))?;
    let bytes = decoder
        .decode(codec, row.get_ref(9)?.as_blob()?)
        .map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(9, Type::Blob, Box::new(error))
        })?;
    Ok(Entry {
        lsn: Lsn(row.get(0)?),
        stream: StreamId {
            identity: IdentityId(row.get(1)?),
            path: PathBuf::from(OsString::from_vec(row.get(2)?)),
        },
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
