//! `taipe-server print` over files the backup writer made.

use std::path::Path;
use std::process::{Command, Output};

use bytes::Bytes;
use serde_json::Value;
use taipe_backup::{Convert, Kind, Writer};
use taipe_core::index::Timestamp;
use taipe_core::log::section::{self, Section};
use taipe_core::log::{Digest, End, Harness, IdentityId, Kept, Lsn, StreamId, TopicId};
use taipe_core::registry::{Audited, Change};
use taipe_proto::backup::v1::{Record, record};
use tempfile::TempDir;

const BIN: &str = env!("CARGO_BIN_EXE_taipe-server");

/// Returns a backup of one audit record and one section, holding a whole
/// entry, a redacted stub whose path and kept bytes are not UTF-8, a stub
/// with its chaining values, and a lost entry stored at a time no date
/// names.
fn backup() -> Vec<u8> {
    let section = Section {
        topic: TopicId([1; 16]),
        end: End {
            lsn: Lsn(2),
            topic_chain: Digest::from_bytes([2; 32]),
        },
    }
    .into_record();
    let whole = section::Entry {
        stream: StreamId::new(IdentityId([3; 16]), "/a.jsonl"),
        harness: Harness::from("claude-code-cli"),
        generation: 0,
        len: 4,
        digest: Digest::of(b"one\n"),
        kept: Kept::Whole(Bytes::from_static(b"one\n")),
        redacted: false,
        stored: Timestamp(1_765_000_000_000),
    };
    let stub = section::Entry {
        stream: StreamId::new(IdentityId([3; 16]), vec![0xff]),
        harness: Harness::from("claude-code-cli"),
        generation: 1,
        len: 100,
        digest: Digest::of(b"long"),
        kept: Kept::Stub {
            prefix: Bytes::from_static(b"ab"),
            suffix: Bytes::from_static(&[0xc3]),
            chaining_values: Bytes::new(),
        },
        redacted: true,
        stored: Timestamp(0),
    };
    let proven = section::Entry {
        stream: StreamId::new(IdentityId([3; 16]), "/b.jsonl"),
        harness: Harness::from("claude-code-cli"),
        generation: 0,
        len: 4000,
        digest: Digest::of(b"proven"),
        kept: Kept::Stub {
            prefix: Bytes::from_static(b"cd"),
            suffix: Bytes::from_static(b"ef"),
            chaining_values: Bytes::from_static(&[0xab; 64]),
        },
        redacted: false,
        stored: Timestamp(0),
    };
    let lost = section::Entry {
        stream: StreamId::new(IdentityId([3; 16]), "/a.jsonl"),
        harness: Harness::from("claude-code-cli"),
        generation: 0,
        len: 4,
        digest: Digest::of(b"two\n"),
        kept: Kept::Lost {
            stored_digest: Digest::from_bytes([0xcd; 32]),
        },
        redacted: false,
        stored: Timestamp(i64::MIN),
    };
    let audited = Audited {
        seq: 1,
        at: Timestamp(0),
        uid: Some(1000),
        change: Change::CreateTopic {
            id: TopicId([1; 16]),
            name: "work".into(),
        },
    };
    let mut writer = Writer::new(Kind::Backup).unwrap();
    for record in [
        record::Body::AuditRecord(audited.into_record()),
        record::Body::SectionStart(section.clone()),
        record::Body::Entry(whole.into_record()),
        record::Body::Entry(stub.into_record()),
        record::Body::Entry(proven.into_record()),
        record::Body::Entry(lost.into_record()),
        record::Body::SectionEnd(section),
    ] {
        writer.push(&Record::from(record)).unwrap();
    }
    writer.finish().unwrap();
    let mut bytes = Vec::new();
    writer.drain_output(&mut bytes);
    bytes
}

fn print(file: &Path, salvage: bool) -> Output {
    let mut command = Command::new(BIN);
    command.arg("print").arg(file);
    if salvage {
        command.arg("--salvage");
    }
    command.output().unwrap()
}

fn lines(output: &Output) -> Vec<Value> {
    String::from_utf8(output.stdout.clone())
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

#[test]
fn every_record_is_printed_on_a_line_of_its_own() {
    let dir = TempDir::new().unwrap();
    let file = dir.path().join("backup");
    std::fs::write(&file, backup()).unwrap();
    let output = print(&file, false);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let lines = lines(&output);
    assert_eq!(lines.len(), 9);
    assert_eq!(lines[0]["header"]["kind"], "backup");
    assert_eq!(lines[1]["audit_record"]["change"]["kind"], "create_topic");
    assert_eq!(lines[2]["section_start"]["end"]["lsn"], 2);
    assert_eq!(lines[3]["entry"]["path"], "/a.jsonl");
    assert_eq!(lines[3]["entry"]["whole"], "one\n");
    assert_eq!(lines[3]["entry"]["stored"], "2025-12-06T05:46:40Z");
    assert_eq!(lines[3]["entry"]["stored_ms"], 1_765_000_000_000_i64);
    let stub = &lines[4]["entry"];
    assert_eq!(stub["path_base64"], "/w==");
    assert_eq!(stub["stub"]["prefix"], "ab");
    assert_eq!(stub["stub"]["suffix_base64"], "ww==");
    assert_eq!(stub["redacted"], true);
    assert_eq!(lines[5]["entry"]["path"], "/b.jsonl");
    let lost = &lines[6]["entry"];
    assert_eq!(lost["lost"], "cd".repeat(32));
    assert!(lost.get("whole").is_none() && lost.get("stub").is_none());
    assert!(lost["stored"].is_null());
    assert_eq!(lost["stored_ms"], i64::MIN);
    assert_eq!(lines[7]["section_end"]["topic"], "01".repeat(16));
    assert_eq!(lines[8]["trailer"]["records"], 8);
}

#[test]
fn a_stub_s_chaining_values_are_printed_in_hex_only_when_it_has_some() {
    let dir = TempDir::new().unwrap();
    let file = dir.path().join("backup");
    std::fs::write(&file, backup()).unwrap();
    let lines = lines(&print(&file, false));
    let redacted = &lines[4]["entry"]["stub"];
    assert_eq!(redacted["prefix"], "ab");
    assert!(redacted.get("chaining_values").is_none());
    let proven = &lines[5]["entry"]["stub"];
    assert_eq!(proven["prefix"], "cd");
    assert_eq!(proven["chaining_values"], "ab".repeat(64));
}

#[test]
fn a_damaged_chunk_fails_the_print_unless_salvaging() {
    let dir = TempDir::new().unwrap();
    let file = dir.path().join("backup");
    let mut bytes = backup();
    let last_chunk_data = bytes.len() - 3;
    bytes[last_chunk_data] ^= 1;
    std::fs::write(&file, &bytes).unwrap();

    let strict = print(&file, false);
    assert_eq!(strict.status.code(), Some(1));
    let said = String::from_utf8(strict.stderr).unwrap();
    assert!(said.contains("does not match its digest"), "{said}");

    let salvaged = print(&file, true);
    assert!(
        salvaged.status.success(),
        "{}",
        String::from_utf8_lossy(&salvaged.stderr)
    );
    let lines = lines(&salvaged);
    assert_eq!(lines.len(), 9);
    assert!(lines[8]["damaged"]["offset"].is_u64());
}

#[test]
fn a_file_cut_short_fails_the_print_after_what_it_holds() {
    let dir = TempDir::new().unwrap();
    let file = dir.path().join("backup");
    let bytes = backup();
    std::fs::write(&file, &bytes[..bytes.len() - 1]).unwrap();
    let output = print(&file, false);
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(lines(&output).len(), 8);
    let said = String::from_utf8(output.stderr).unwrap();
    assert!(said.contains("cut short"), "{said}");
}

#[test]
fn a_missing_file_fails_the_print() {
    let dir = TempDir::new().unwrap();
    let output = print(&dir.path().join("absent"), false);
    assert_eq!(output.status.code(), Some(1));
    let said = String::from_utf8(output.stderr).unwrap();
    assert!(said.contains("absent"), "{said}");
}

#[test]
fn an_archive_file_is_printed_as_one() {
    let dir = TempDir::new().unwrap();
    let file = dir.path().join("archive");
    let section = Section {
        topic: TopicId([1; 16]),
        end: End {
            lsn: Lsn(0),
            topic_chain: TopicId([1; 16]).seed(),
        },
    }
    .into_record();
    let mut writer = Writer::new(Kind::ArchiveFile).unwrap();
    writer
        .push(&Record::from(record::Body::SectionStart(section.clone())))
        .unwrap();
    writer
        .push(&Record::from(record::Body::SectionEnd(section)))
        .unwrap();
    writer.finish().unwrap();
    let mut bytes = Vec::new();
    writer.drain_output(&mut bytes);
    std::fs::write(&file, bytes).unwrap();
    let output = print(&file, false);
    assert!(output.status.success());
    assert_eq!(lines(&output)[0]["header"]["kind"], "archive_file");
}

#[test]
fn a_record_that_does_not_convert_fails_the_print() {
    let dir = TempDir::new().unwrap();
    let file = dir.path().join("backup");
    let mut data = Vec::new();
    for record in [
        Kind::Backup.header(),
        Record::from(record::Body::AuditRecord(
            taipe_proto::admin::v1::AuditRecord {
                seq: 1,
                ..Default::default()
            },
        )),
    ] {
        prost::Message::encode_length_delimited(&record, &mut data).unwrap();
    }
    let header = taipe_backup::Header::of(taipe_backup::Codec::None, 2, &data, data.len() as u64);
    std::fs::write(&file, [header.encode().as_slice(), &data].concat()).unwrap();
    let output = print(&file, false);
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(lines(&output).len(), 1);
    let said = String::from_utf8(output.stderr).unwrap();
    assert!(said.contains("missing"), "{said}");
}
