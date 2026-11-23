//! `taipe-server print`: a backup or an archive file as JSON lines.

use std::fs::File;
use std::io::{self, BufWriter, Read, Write};
use std::path::PathBuf;
use std::process::ExitCode;

use argh::FromArgs;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde_json::{Map, Value, json};
use taipe_backup::{Convert, Event, Reader};
use taipe_core::log::section::{self, Section};
use taipe_core::log::{Kept, StreamId};
use taipe_core::registry::Audited;
use taipe_proto::backup::v1::{Record, header, record};
use taipe_wire::admin::Violation;

use crate::admin_cli::{audited_json, end_json};

/// Prints a backup or an archive file as JSON lines, one per record.
#[derive(FromArgs)]
#[argh(subcommand, name = "print")]
pub struct PrintArgs {
    /// the backup or archive file
    #[argh(positional)]
    file: PathBuf,
    /// go on past chunks that do not check, printing a line for each
    #[argh(switch)]
    salvage: bool,
}

impl PrintArgs {
    /// Bytes read from the file at a time.
    const PIECE: usize = 64 << 10;

    pub fn run(self) -> ExitCode {
        match self.print(&mut BufWriter::new(io::stdout().lock())) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("taipe-server print: {}: {error}", self.file.display());
                ExitCode::FAILURE
            }
        }
    }

    fn print(&self, out: &mut impl Write) -> Result<(), Box<dyn std::error::Error>> {
        let mut file = File::open(&self.file)?;
        let mut reader = if self.salvage {
            Reader::salvaging()
        } else {
            Reader::new()
        };
        let mut piece = vec![0; Self::PIECE];
        loop {
            let read = file.read(&mut piece)?;
            if read == 0 {
                break;
            }
            reader.push(&piece[..read]);
            while let Some(event) = reader.next_event()? {
                let line = match event {
                    Event::Record(record) => Self::record_json(record)?,
                    Event::Damaged { offset, error } => {
                        json!({ "damaged": { "offset": offset, "error": error.to_string() } })
                    }
                };
                writeln!(out, "{line}")?;
            }
        }
        out.flush()?;
        reader.finish()?;
        Ok(())
    }

    fn record_json(record: Record) -> Result<Value, Violation> {
        Ok(match record.body.ok_or(Violation::UnknownBody)? {
            record::Body::Header(header) => {
                let kind = match header::Kind::try_from(header.kind) {
                    Ok(header::Kind::Backup) => "backup",
                    Ok(header::Kind::ArchiveFile) => "archive_file",
                    _ => "unknown",
                };
                json!({ "header": { "kind": kind, "version": header.version } })
            }
            record::Body::AuditRecord(audited) => {
                json!({ "audit_record": audited_json(&Audited::from_record(audited)?) })
            }
            record::Body::SectionStart(start) => {
                json!({ "section_start": Self::section_json(Section::from_record(start)?) })
            }
            record::Body::Entry(entry) => {
                json!({ "entry": Self::entry_json(section::Entry::from_record(entry)?) })
            }
            record::Body::Dictionary(dictionary) => json!({
                "dictionary": {
                    "trained": dictionary.trained,
                    "bytes_base64": STANDARD.encode(&dictionary.bytes),
                }
            }),
            record::Body::SectionEnd(end) => {
                json!({ "section_end": Self::section_json(Section::from_record(end)?) })
            }
            record::Body::Trailer(trailer) => json!({ "trailer": { "records": trailer.records } }),
        })
    }

    fn section_json(section: Section) -> Value {
        json!({ "topic": hex::encode(section.topic.0), "end": end_json(section.end) })
    }

    fn entry_json(entry: section::Entry) -> Value {
        let section::Entry {
            stream: StreamId { identity, path },
            harness,
            generation,
            len,
            digest,
            kept,
            redacted,
        } = entry;
        let mut json = Map::new();
        json.insert("identity".into(), hex::encode(identity.0).into());
        Self::insert_bytes(
            &mut json,
            "path",
            std::os::unix::ffi::OsStrExt::as_bytes(path.as_os_str()),
        );
        json.insert("harness".into(), harness.0.into());
        json.insert("generation".into(), generation.into());
        json.insert("len".into(), len.into());
        json.insert("digest".into(), hex::encode(digest.as_bytes()).into());
        match kept {
            Kept::Whole(bytes) => Self::insert_bytes(&mut json, "whole", &bytes),
            Kept::Stub { prefix, suffix } => {
                let mut stub = Map::new();
                Self::insert_bytes(&mut stub, "prefix", &prefix);
                Self::insert_bytes(&mut stub, "suffix", &suffix);
                json.insert("stub".into(), stub.into());
            }
        }
        json.insert("redacted".into(), redacted.into());
        json.into()
    }

    /// Inserts `bytes` under `key` as a string if they are UTF-8, and
    /// otherwise in base64 under `key` with the suffix `_base64`.
    fn insert_bytes(json: &mut Map<String, Value>, key: &str, bytes: &[u8]) {
        match std::str::from_utf8(bytes) {
            Ok(text) => json.insert(key.into(), text.into()),
            Err(_) => json.insert(format!("{key}_base64"), STANDARD.encode(bytes).into()),
        };
    }
}
