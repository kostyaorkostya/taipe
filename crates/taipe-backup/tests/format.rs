use std::collections::BTreeMap;

use bytes::Bytes;
use proptest::prelude::*;
use taipe_backup::{
    ChunkError, Codec, Convert, Event, Header, Kind, OrderError, ReadError, Reader, WriteError,
    Writer,
};
use taipe_core::index::Timestamp;
use taipe_core::log::section::{self, Section};
use taipe_core::log::{Digest, End, Harness, IdentityId, Kept, Lsn, StreamId, TopicId};
use taipe_core::registry::{Audited, Capabilities, Change, PublicKey};
use taipe_proto::backup::v1::{Record, entry, record};

// Computed with Python's `blake3` package from docs/spec/backup.md, not with
// this code: the keys, and the first chunk of a backup, which holds its
// header.
const HEADER_KEY: &str = "36b726048004e48c5f01c4905de3003efb32d8637f1a3b5a4409f9f0b7b1d623";
const DATA_KEY: &str = "e6f635d27cf5f3ae9599cb601b2f7d2bb4882f398721eaf26f429131241d7e7a";
const FIRST_CHUNK: &str = "8a74616970650d0a21cf3096dc3acdd25aef68850d24e96448a8df313ac601aa8bed1e\
                           9245fafe9700000000010000000700000000000000070000000000000044dfd99c\
                           63802338efd0e46ba4b5b3eb934611e1968010bb20c4c54a414236d6060a0408011001";

fn entry(n: usize, len: usize) -> section::Entry {
    let line: Vec<u8> = (0..len).map(|i| b"abcdefgh\n"[(i + n) % 9]).collect();
    let redacted = n.is_multiple_of(3);
    let kept = if n % 5 == 4 && len > 4 {
        Kept::Stub {
            prefix: Bytes::copy_from_slice(&line[..2]),
            suffix: Bytes::copy_from_slice(&line[len - 2..]),
            chaining_values: if redacted {
                Bytes::new()
            } else {
                Bytes::from(vec![u8::try_from(n % 256).unwrap(); 64])
            },
        }
    } else {
        Kept::Whole(Bytes::from(line.clone()))
    };
    section::Entry {
        stream: StreamId::new(
            IdentityId([u8::try_from(n % 256).unwrap(); 16]),
            format!("/s/{n}"),
        ),
        harness: Harness::from("claude-code-cli"),
        generation: 0,
        len: len as u64,
        digest: Digest::of(&line),
        kept,
        redacted,
        stored: Timestamp(0),
    }
}

fn section(topic: u8) -> Section {
    Section {
        topic: TopicId([topic; 16]),
        end: End {
            lsn: Lsn(u64::from(topic)),
            topic_chain: Digest::of(&[topic]),
        },
    }
}

fn audited(seq: u64) -> Audited {
    Audited {
        seq,
        at: Timestamp(1),
        uid: None,
        change: Change::CreateTopic {
            id: TopicId([u8::try_from(seq).unwrap(); 16]),
            name: format!("t{seq}"),
        },
    }
}

/// The records of a backup of `audits` audit records and a section for each
/// of `sections`, each holding entries of the lengths given, a dictionary
/// before the second.
fn records(audits: u64, sections: &[Vec<usize>]) -> Vec<Record> {
    let mut records: Vec<Record> = (1..=audits)
        .map(|seq| Record::from(record::Body::AuditRecord(audited(seq).into_record())))
        .collect();
    for (topic, lens) in (1..).zip(sections) {
        let section = section(topic).into_record();
        records.push(Record::from(record::Body::SectionStart(section.clone())));
        for (n, &len) in lens.iter().enumerate() {
            records.push(Record::from(record::Body::Entry(
                entry(n, len).into_record(),
            )));
        }
        records.push(Record::from(record::Body::SectionEnd(section)));
    }
    records
}

/// Writes `records` as a backup, draining the writer after every record if
/// `drain`, and returns its bytes with every record it holds.
fn write(records: &[Record], drain: bool) -> (Vec<u8>, Vec<Record>) {
    let mut writer = Writer::new(Kind::Backup).unwrap();
    let mut bytes = Vec::new();
    for record in records {
        writer.push(record).unwrap();
        if drain {
            writer.drain_output(&mut bytes);
        }
    }
    writer.finish().unwrap();
    writer.drain_output(&mut bytes);
    let mut written = vec![Kind::Backup.header()];
    written.extend_from_slice(records);
    written.push(Record::from(record::Body::Trailer(
        taipe_proto::backup::v1::Trailer {
            records: written.len() as u64,
        },
    )));
    (bytes, written)
}

/// Reads `bytes` handed over in the pieces between `cuts`.
fn read(reader: &mut Reader, bytes: &[u8], cuts: &[usize]) -> Result<Vec<Event>, ReadError> {
    let mut cuts = cuts.to_vec();
    cuts.extend([0, bytes.len()]);
    cuts.sort_unstable();
    let mut events = Vec::new();
    for pair in cuts.windows(2) {
        reader.push(&bytes[pair[0]..pair[1]]);
        while let Some(event) = reader.next_event()? {
            events.push(event);
        }
    }
    reader.finish()?;
    Ok(events)
}

fn read_records(bytes: &[u8]) -> Result<Vec<Record>, ReadError> {
    Ok(read(&mut Reader::new(), bytes, &[])?
        .into_iter()
        .map(|event| match event {
            Event::Record(record) => *record,
            damaged @ Event::Damaged { .. } => panic!("a strict reader yielded {damaged:?}"),
        })
        .collect())
}

/// Returns where each chunk of `bytes` starts and ends, with its header.
fn chunks(bytes: &[u8]) -> Vec<(usize, usize, Header)> {
    let mut chunks = Vec::new();
    let mut at = 0;
    while at < bytes.len() {
        let header = Header::decode(bytes[at..at + Header::LEN].try_into().unwrap()).unwrap();
        let end = at + Header::LEN + usize::try_from(header.data_len).unwrap();
        chunks.push((at, end, header));
        at = end;
    }
    chunks
}

#[test]
fn the_first_chunk_and_the_keys_match_known_answers() {
    assert_eq!(
        hex(&blake3::derive_key("taipe backup chunk header v1", b"")),
        HEADER_KEY
    );
    assert_eq!(
        hex(&blake3::derive_key("taipe backup chunk data v1", b"")),
        DATA_KEY
    );
    let (bytes, _) = write(&[], false);
    let first = FIRST_CHUNK.replace(char::is_whitespace, "");
    assert_eq!(hex(&bytes[..first.len() / 2]), first);
    assert_eq!(Header::MAGIC, bytes[..8]);
}

fn hex(bytes: &[u8]) -> String {
    hex::encode(bytes)
}

#[test]
fn each_part_is_a_chunk_of_its_own_and_a_section_is_cut_past_a_mebibyte() {
    let big = 300 << 10;
    let (bytes, written) = write(&records(2, &[vec![big; 9], vec![10, 20]]), false);
    let counts: Vec<u32> = chunks(&bytes)
        .iter()
        .map(|(.., header)| header.records)
        .collect();
    assert_eq!(counts, [1, 2, 5, 5, 1, 4, 1]);
    for (.., header) in chunks(&bytes) {
        assert!(header.decoded_len < (Writer::CHUNK_BYTES + big + 1024) as u64);
    }
    assert_eq!(read_records(&bytes).unwrap(), written);
}

#[test]
fn a_chunk_zstd_does_not_shorten_is_stored_uncompressed() {
    let (bytes, written) = write(&records(0, &[vec![4096; 3]]), false);
    let chunks = chunks(&bytes);
    let stored: Vec<(Codec, bool)> = chunks
        .iter()
        .map(|(.., header)| (header.codec, header.data_len < header.decoded_len))
        .collect();
    assert_eq!(
        stored,
        [
            (Codec::None, false),
            (Codec::Zstd, true),
            (Codec::None, false)
        ]
    );
    assert_eq!(read_records(&bytes).unwrap(), written);
}

#[test]
fn the_same_records_are_the_same_bytes_however_the_output_is_taken() {
    let records = records(3, &[vec![100, 2000, 5], vec![], vec![70_000; 20]]);
    let (once, _) = write(&records, false);
    let (drained, _) = write(&records, true);
    assert_eq!(once, drained);
    assert_eq!(write(&records, false).0, once);
}

#[test]
fn flipping_any_byte_fails_the_strict_reader_and_loses_only_its_chunk_to_salvage() {
    let (bytes, written) = write(&records(2, &[vec![10, 20, 30], vec![5]]), false);
    let chunks = chunks(&bytes);
    let mut per_chunk = Vec::new();
    let mut next = written.iter();
    for (.., header) in &chunks {
        per_chunk.push(
            next.by_ref()
                .take(header.records as usize)
                .cloned()
                .collect::<Vec<_>>(),
        );
    }
    for at in 0..bytes.len() {
        let mut flipped = bytes.clone();
        flipped[at] ^= 0x10;
        assert!(read_records(&flipped).is_err(), "byte {at}");

        let damaged = chunks
            .iter()
            .position(|&(start, end, _)| (start..end).contains(&at))
            .unwrap();
        let events = read(&mut Reader::salvaging(), &flipped, &[]).unwrap();
        let mut expected: Vec<Event> = Vec::new();
        for (index, records) in per_chunk.iter().enumerate() {
            if index == damaged {
                expected.push(Event::Damaged {
                    offset: chunks[index].0 as u64,
                    error: ChunkError::Magic,
                });
            } else {
                expected.extend(records.iter().cloned().map(Box::new).map(Event::Record));
            }
        }
        let events: Vec<Event> = events
            .into_iter()
            .map(|event| match event {
                Event::Damaged { offset, .. } => Event::Damaged {
                    offset,
                    error: ChunkError::Magic,
                },
                record @ Event::Record(_) => record,
            })
            .collect();
        assert_eq!(events, expected, "byte {at}");
    }
}

#[test]
fn a_file_cut_anywhere_is_reported_as_cut_short() {
    let (bytes, _) = write(&records(1, &[vec![10, 20], vec![5]]), false);
    for cut in 0..bytes.len() {
        let read = read(&mut Reader::new(), &bytes[..cut], &[]);
        assert!(
            matches!(
                read,
                Err(ReadError::Truncated | ReadError::Order(OrderError::NoTrailer))
            ),
            "cut at {cut}: {read:?}"
        );
    }
}

#[test]
fn a_record_longer_than_the_format_admits_is_refused_and_nothing_written() {
    let mut writer = Writer::new(Kind::ArchiveFile).unwrap();
    writer
        .push(&Record {
            body: Some(record::Body::SectionStart(section(1).into_record())),
        })
        .unwrap();
    let len = usize::try_from(Writer::MAX_RECORD).unwrap();
    let mut long = entry(0, len);
    long.kept = Kept::Whole(Bytes::from(vec![b'x'; len]));
    let long = Record {
        body: Some(record::Body::Entry(long.into_record())),
    };
    let mut before = Vec::new();
    writer.drain_output(&mut before);
    assert!(matches!(
        writer.push(&long),
        Err(WriteError::RecordTooLong { .. })
    ));
    let mut after = Vec::new();
    writer.drain_output(&mut after);
    assert_eq!(after, []);
    assert_eq!(
        Header::MAX_LEN,
        Writer::CHUNK_BYTES as u64 + Writer::MAX_RECORD
    );
}

#[test]
fn a_chunk_claiming_more_than_its_largest_record_and_a_chunk_of_records_is_refused_before_its_data()
{
    let header = Header {
        codec: Codec::None,
        records: 1,
        data_len: Header::MAX_LEN + 1,
        decoded_len: 1,
        data_digest: [0; 32],
    };
    let mut reader = Reader::new();
    reader.push(&header.encode());
    assert!(matches!(
        reader.next_event(),
        Err(ReadError::Chunk {
            offset: 0,
            error: ChunkError::TooLarge(_)
        })
    ));
}

/// Returns the bytes of a chunk holding `records`, uncompressed.
fn chunk(records: &[Record], declared: u32, extra: &[u8]) -> Vec<u8> {
    let mut data = Vec::new();
    for record in records {
        prost::Message::encode_length_delimited(record, &mut data).unwrap();
    }
    data.extend_from_slice(extra);
    let header = Header::of(Codec::None, declared, &data, data.len() as u64);
    [header.encode().as_slice(), &data].concat()
}

#[test]
fn a_chunk_whose_records_do_not_fill_it_exactly_does_not_decode() {
    let header = Kind::Backup.header();
    for bytes in [
        chunk(std::slice::from_ref(&header), 1, b"\x00"),
        chunk(std::slice::from_ref(&header), 2, b""),
        chunk(std::slice::from_ref(&header), 1, b"\x05"),
    ] {
        let mut reader = Reader::new();
        reader.push(&bytes);
        assert!(
            matches!(
                reader.next_event(),
                Err(ReadError::Chunk {
                    error: ChunkError::Decode(_),
                    ..
                })
            ),
            "{bytes:?}"
        );
    }
}

#[test]
fn records_out_of_order_are_refused_by_the_writer_and_the_strict_reader() {
    let entry = Record::from(record::Body::Entry(entry(0, 5).into_record()));
    let mut writer = Writer::new(Kind::Backup).unwrap();
    assert!(matches!(
        writer.push(&entry),
        Err(WriteError::Order(OrderError::OutOfPlace("entry")))
    ));
    let bytes = [
        chunk(&[Kind::Backup.header()], 1, b""),
        chunk(std::slice::from_ref(&entry), 1, b""),
    ]
    .concat();
    assert!(matches!(
        read_records(&bytes),
        Err(ReadError::Order(OrderError::OutOfPlace("entry")))
    ));
    let salvaged = read(&mut Reader::salvaging(), &bytes, &[]).unwrap();
    assert_eq!(salvaged.len(), 2);
}

#[test]
fn an_archive_file_holds_one_section_and_no_audit_record() {
    let start = Record::from(record::Body::SectionStart(section(1).into_record()));
    let end = Record::from(record::Body::SectionEnd(section(1).into_record()));
    let audit = Record::from(record::Body::AuditRecord(audited(1).into_record()));
    let mut writer = Writer::new(Kind::ArchiveFile).unwrap();
    assert!(matches!(
        writer.push(&audit),
        Err(WriteError::Order(OrderError::OutOfPlace("audit record")))
    ));
    assert!(matches!(
        writer.finish(),
        Err(WriteError::Order(OrderError::OutOfPlace("trailer")))
    ));
    writer.push(&start).unwrap();
    writer.push(&end).unwrap();
    assert!(matches!(
        writer.push(&start),
        Err(WriteError::Order(OrderError::OutOfPlace("section start")))
    ));
    writer.finish().unwrap();
    let mut bytes = Vec::new();
    writer.drain_output(&mut bytes);
    assert_eq!(read_records(&bytes).unwrap().len(), 4);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn any_split_of_a_file_reads_back_the_records_written(
        audits in 0..5u64,
        sections in prop::collection::vec(prop::collection::vec(0..3000usize, 0..6), 0..4),
        cuts in prop::collection::vec(any::<prop::sample::Index>(), 0..12),
    ) {
        let (bytes, written) = write(&records(audits, &sections), false);
        let cuts: Vec<usize> = cuts.iter().map(|cut| cut.index(bytes.len() + 1)).collect();
        let events = read(&mut Reader::new(), &bytes, &cuts).unwrap();
        let read: Vec<Record> = events
            .into_iter()
            .map(|event| match event {
                Event::Record(record) => *record,
                damaged @ Event::Damaged { .. } => panic!("{damaged:?}"),
            })
            .collect();
        prop_assert_eq!(read, written);
    }
}

#[test]
fn records_convert_to_the_core_types_and_back() {
    let mut odd = entry(4, 40);
    odd.stream = StreamId::new(IdentityId([7; 16]), vec![0xff, b'/', 0x80]);
    assert!(matches!(&odd.kept, Kept::Stub { chaining_values, .. } if chaining_values.len() == 64));
    let mut lost = entry(1, 10);
    lost.kept = Kept::Lost {
        stored_digest: Digest::from_bytes([9; 32]),
    };
    for entry in [entry(0, 10), odd, lost.clone()] {
        assert_eq!(
            section::Entry::from_record(entry.clone().into_record()).unwrap(),
            entry
        );
    }
    assert_eq!(
        Section::from_record(section(3).into_record()).unwrap(),
        section(3)
    );
    assert_eq!(
        Audited::from_record(audited(2).into_record()).unwrap(),
        audited(2)
    );

    let mut keptless = entry(0, 10).into_record();
    keptless.kept = None;
    assert!(section::Entry::from_record(keptless).is_err());
    let mut short = entry(0, 10).into_record();
    short.digest = Bytes::from_static(&[1; 31]);
    assert!(section::Entry::from_record(short).is_err());
    let mut lost_short = lost.into_record();
    lost_short.kept = Some(entry::Kept::Lost(Bytes::from_static(&[1; 31])));
    assert!(section::Entry::from_record(lost_short).is_err());
    let mut endless = section(1).into_record();
    endless.end = None;
    assert!(Section::from_record(endless).is_err());
    let mut nameless = section(1).into_record();
    nameless.topic = Bytes::from_static(&[1; 15]);
    assert!(Section::from_record(nameless).is_err());
    let mut anonymous = entry(0, 10).into_record();
    anonymous.identity = Bytes::from_static(&[1; 17]);
    assert!(section::Entry::from_record(anonymous).is_err());
}

#[test]
fn a_zstd_chunk_decoding_to_another_length_than_declared_is_refused() {
    let mut data = Vec::new();
    prost::Message::encode_length_delimited(&Kind::Backup.header(), &mut data).unwrap();
    let frame = zstd::bulk::compress(&data, 3).unwrap();
    for declared in [data.len() as u64 - 1, data.len() as u64 + 1] {
        let header = Header::of(Codec::Zstd, 1, &frame, declared);
        let mut reader = Reader::default();
        reader.push(&[header.encode().as_slice(), &frame].concat());
        assert!(
            matches!(
                reader.next_event(),
                Err(ReadError::Chunk {
                    error: ChunkError::Decode(_),
                    ..
                })
            ),
            "declared {declared}"
        );
    }
}

#[test]
fn no_chunk_is_empty_when_a_part_ends_as_its_chunk_fills() {
    let start = prost::Message::encoded_len(&records(0, &[vec![]])[0]);
    let below = Writer::CHUNK_BYTES - start;
    for len in below - 200..below {
        let (bytes, written) = write(&records(0, &[vec![len], vec![3]]), false);
        assert!(
            chunks(&bytes).iter().all(|(.., header)| header.records > 0),
            "{len}"
        );
        assert_eq!(read_records(&bytes).unwrap(), written);
    }
}

fn v1_backup_audits(topic: TopicId, writer_id: IdentityId, reader_id: IdentityId) -> Vec<Audited> {
    vec![
        Audited {
            seq: 1,
            at: Timestamp(1_700_000_000_000),
            uid: Some(1000),
            change: Change::CreateTopic {
                id: topic,
                name: "v1-topic".to_owned(),
            },
        },
        Audited {
            seq: 2,
            at: Timestamp(1_700_000_001_000),
            uid: Some(1000),
            change: Change::AddIdentity {
                id: writer_id,
                name: "collector-1".to_owned(),
                key: PublicKey([0x31; 32]),
                write_topic: Some(topic),
                allowances: BTreeMap::new(),
                list: false,
            },
        },
        Audited {
            seq: 3,
            at: Timestamp(1_700_000_002_000),
            uid: None,
            change: Change::AddIdentity {
                id: reader_id,
                name: "agent-1".to_owned(),
                key: PublicKey([0x32; 32]),
                write_topic: None,
                allowances: BTreeMap::from([(
                    topic,
                    Capabilities {
                        read: true,
                        search: true,
                    },
                )]),
                list: true,
            },
        },
    ]
}

fn v1_backup_entries(writer_id: IdentityId) -> Vec<section::Entry> {
    let compressible = b"taipe v1 backup compressible line\n".repeat(128);
    let stub_orig = b"prefix-of-a-long-line-and-then-the-suffix\n";
    vec![
        section::Entry {
            stream: StreamId::new(writer_id, "claude/session-1.jsonl"),
            harness: Harness::from("claude-code-cli"),
            generation: 0,
            len: 20,
            digest: Digest::of(b"{\"type\":\"user\"}\n1234"),
            kept: Kept::Whole(Bytes::from_static(b"{\"type\":\"user\"}\n1234")),
            redacted: false,
            stored: Timestamp(1_700_000_010_000),
        },
        section::Entry {
            stream: StreamId::new(writer_id, "claude/session-1.jsonl"),
            harness: Harness::from("claude-code-cli"),
            generation: 0,
            len: compressible.len() as u64,
            digest: Digest::of(&compressible),
            kept: Kept::Whole(Bytes::from(compressible)),
            redacted: false,
            stored: Timestamp(1_700_000_011_000),
        },
        section::Entry {
            stream: StreamId::new(writer_id, "claude/session-1.jsonl"),
            harness: Harness::from("claude-code-cli"),
            generation: 0,
            len: 24,
            digest: Digest::of(b"secret-line-before-redac"),
            kept: Kept::Whole(Bytes::from_static(b"[REDACTED]")),
            redacted: true,
            stored: Timestamp(1_700_000_012_000),
        },
        section::Entry {
            stream: StreamId::new(writer_id, "claude/session-2.jsonl"),
            harness: Harness::from("claude-code-cli"),
            generation: 1,
            len: stub_orig.len() as u64,
            digest: Digest::of(stub_orig),
            kept: Kept::Stub {
                prefix: Bytes::from_static(b"prefix"),
                suffix: Bytes::from_static(b"suffix\n"),
                chaining_values: Bytes::from(vec![0x5a; 64]),
            },
            redacted: false,
            stored: Timestamp(1_700_000_013_000),
        },
        section::Entry {
            stream: StreamId::new(writer_id, "claude/session-2.jsonl"),
            harness: Harness::from("claude-code-cli"),
            generation: 1,
            len: 50,
            digest: Digest::of(b"lost-entry-original-line"),
            kept: Kept::Lost {
                stored_digest: Digest::of(b"lost-entry-stored-bytes"),
            },
            redacted: false,
            stored: Timestamp(1_700_000_014_000),
        },
    ]
}

fn v1_backup_expected() -> (Vec<Audited>, Section, Vec<section::Entry>) {
    let topic = TopicId([0x10; 16]);
    let writer_id = IdentityId([0x21; 16]);
    let reader_id = IdentityId([0x22; 16]);
    let sec = Section {
        topic,
        end: End {
            lsn: Lsn(5),
            topic_chain: Digest::of(b"v1-backup-end"),
        },
    };
    (
        v1_backup_audits(topic, writer_id, reader_id),
        sec,
        v1_backup_entries(writer_id),
    )
}

const FROZEN_V1_BACKUP: &[u8] = include_bytes!("fixtures/v1/backup.taipe");

#[test]
fn a_frozen_v1_backup_decodes_its_audit_records_section_and_entries() {
    let (expected_audits, expected_section, expected_entries) = v1_backup_expected();
    let codecs: Vec<Codec> = chunks(FROZEN_V1_BACKUP)
        .into_iter()
        .map(|(.., header)| header.codec)
        .collect();
    assert_eq!(codecs, [Codec::None, Codec::Zstd, Codec::Zstd, Codec::None]);

    let cuts: Vec<usize> = (0..FROZEN_V1_BACKUP.len()).step_by(17).collect();
    for split in [&[][..], &cuts[..]] {
        let events = read(&mut Reader::new(), FROZEN_V1_BACKUP, split).unwrap();
        let decoded: Vec<Record> = events
            .into_iter()
            .map(|event| match event {
                Event::Record(record) => *record,
                damaged @ Event::Damaged { .. } => panic!("unexpected damaged chunk: {damaged:?}"),
            })
            .collect();

        let mut iter = decoded.into_iter();
        assert_eq!(iter.next(), Some(Kind::Backup.header()));

        let mut audits = Vec::new();
        for _ in 0..expected_audits.len() {
            let Some(Record {
                body: Some(record::Body::AuditRecord(audit)),
            }) = iter.next()
            else {
                panic!("expected audit record");
            };
            audits.push(Audited::from_record(audit).unwrap());
        }
        assert_eq!(audits, expected_audits);

        let Some(Record {
            body: Some(record::Body::SectionStart(start)),
        }) = iter.next()
        else {
            panic!("expected section start");
        };
        assert_eq!(Section::from_record(start).unwrap(), expected_section);

        let mut entries = Vec::new();
        for _ in 0..expected_entries.len() {
            let Some(Record {
                body: Some(record::Body::Entry(entry)),
            }) = iter.next()
            else {
                panic!("expected entry");
            };
            entries.push(section::Entry::from_record(entry).unwrap());
        }
        assert_eq!(entries, expected_entries);

        let Some(Record {
            body: Some(record::Body::SectionEnd(end)),
        }) = iter.next()
        else {
            panic!("expected section end");
        };
        assert_eq!(Section::from_record(end).unwrap(), expected_section);

        let expected_count = (1 + expected_audits.len() + 1 + expected_entries.len() + 1) as u64;
        assert_eq!(
            iter.next(),
            Some(Record::from(record::Body::Trailer(
                taipe_proto::backup::v1::Trailer {
                    records: expected_count,
                },
            )))
        );
        assert_eq!(iter.next(), None);
    }
}
