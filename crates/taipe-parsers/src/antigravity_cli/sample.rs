#![allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::string_slice
)]

use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use bytes::Bytes;
use taipe_collector::{FileKind, FilePatterns};
use taipe_core::index::{Batch, Bump, Header, IndexRead, IndexWrite, MemoryIndex, Yielded};
use taipe_core::log::{Digest, Entry, Kept, Lsn};

use super::tests::{TOPIC, entry_at, session};

fn sample_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../harness-samples/antigravity-cli")
}

/// The root docs/harnesses/antigravity-cli.md tells an operator to configure,
/// read from its TOML block: the root's name and its patterns.
fn documented_root() -> (String, FilePatterns) {
    let note = std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/harnesses/antigravity-cli.md"),
    )
    .unwrap();
    let block = note.split("```toml\n").nth(1).unwrap();
    let block = block.split("```").next().unwrap();
    let values = |key: &str| -> Vec<String> {
        let at = block.find(&format!("\n{key} = ")).unwrap() + key.len() + 4;
        let rest = &block[at..];
        let end = if rest.starts_with('[') {
            rest.find(']').unwrap()
        } else {
            rest.find('\n').unwrap()
        };
        rest[..end]
            .split('"')
            .skip(1)
            .step_by(2)
            .map(str::to_owned)
            .collect()
    };
    assert_eq!(values("harness"), [crate::ANTIGRAVITY_CLI]);
    let patterns = FilePatterns::new(&values("transcripts"), &values("write_once")).unwrap();
    (values("name").remove(0), patterns)
}

fn files_under(root: &Path, relative: &Path, out: &mut Vec<PathBuf>) {
    for item in std::fs::read_dir(root.join(relative)).unwrap() {
        let item = item.unwrap();
        let path = relative.join(item.file_name());
        if item.file_type().unwrap().is_dir() {
            files_under(root, &path, out);
        } else {
            out.push(path);
        }
    }
}

/// Where an entry came from: its file under the root and its line number.
struct Origin {
    file: String,
    line: usize,
}

/// Folds the files of the sample's `root/` that the root block collects,
/// in the order of their paths, and returns `docs.txt` as it should read.
fn fold_sample() -> String {
    let root = sample_dir().join("root");
    let mut files = Vec::new();
    files_under(&root, Path::new(""), &mut files);
    files.sort();
    let (root_name, patterns) = documented_root();
    let mut entries = Vec::new();
    let mut origins = Vec::new();
    for relative in files {
        let Some(kind) = patterns.kind(&relative) else {
            continue;
        };
        let name = relative.to_str().unwrap().to_owned();
        let bytes = std::fs::read(root.join(&relative)).unwrap();
        let lines: Vec<&[u8]> = match kind {
            FileKind::Lines => bytes
                .split_inclusive(|&byte| byte == b'\n')
                .filter(|line| line.ends_with(b"\n"))
                .collect(),
            FileKind::WriteOnce => vec![&bytes[..]],
        };
        for (number, line) in lines.into_iter().enumerate() {
            let lsn = Lsn(u64::try_from(entries.len()).unwrap() + 1);
            let path = format!("{root_name}/{name}");
            entries.push(Entry {
                lsn,
                digest: Digest::of(format!("{path}:{number}").as_bytes()),
                ..entry_at(path.as_bytes(), Kept::Whole(Bytes::copy_from_slice(line)))
            });
            origins.push(Origin {
                file: name.clone(),
                line: number + 1,
            });
        }
    }
    let arena = Bump::new();
    let mut out = Yielded::default();
    let parsers = crate::parsers(1 << 20);
    for entry in &entries {
        parsers.parse(entry, &arena, &mut out);
    }
    let mut index = MemoryIndex::new();
    index
        .reset(Header {
            topic: TOPIC,
            parsers: crate::VERSION,
            line_ceiling: 1 << 20,
        })
        .unwrap();
    let docs = out.docs.clone();
    let links = out.links.clone();
    index
        .apply(Batch {
            docs: out.docs,
            links: out.links,
            chains: entries.iter().map(|_| Digest::EMPTY_CHAIN).collect(),
        })
        .unwrap();
    let stored = index.scan(None, Lsn::MAX, usize::MAX).unwrap();
    let mut text = String::new();
    for (entry, origin) in entries.iter().zip(&origins) {
        let at = format!("{}:{}", origin.file, origin.line);
        for doc in docs.iter().filter(|doc| doc.id.lsn == entry.lsn) {
            let Some(kept) = stored.iter().find(|kept| kept.id == doc.id) else {
                continue;
            };
            let summary: String = doc
                .text
                .chars()
                .take(60)
                .map(|c| match c {
                    '\n' => "\\n".to_owned(),
                    '\r' => "\\r".to_owned(),
                    '\t' => "\\t".to_owned(),
                    c => c.to_string(),
                })
                .collect();
            writeln!(
                text,
                "{at}\t{}\t{}\t{}\t{}\t{summary}",
                doc.kind.name(),
                doc.session.unwrap_or("-"),
                kept.tool.as_deref().unwrap_or("-"),
                doc.call.unwrap_or("-"),
            )
            .unwrap();
        }
        let kept = index.links_at(entry.lsn).unwrap();
        for link in links.iter().filter(|link| link.lsn == entry.lsn) {
            if kept.iter().any(|kept| kept.child == session(link.child)) {
                writeln!(text, "{at}\tlink\t{}\t{}", link.child, link.parent).unwrap();
            }
        }
    }
    text
}

#[test]
fn folding_the_sample_gives_its_docs_txt() {
    let path = sample_dir().join("docs.txt");
    let folded = fold_sample();
    assert_eq!(fold_sample(), folded, "the fold is deterministic");
    if std::env::var_os("TAIPE_BLESS").is_some() {
        std::fs::write(&path, &folded).unwrap();
    }
    let expected = std::fs::read_to_string(&path).unwrap_or_default();
    assert!(
        expected == folded,
        "{} differs from the fold; run with TAIPE_BLESS=1 to rewrite it:\n{folded}",
        path.display()
    );
}

#[test]
fn the_sample_s_long_output_is_cut_in_its_record_and_whole_in_its_file() {
    let (root_name, _) = documented_root();
    let session = "6b20551e-ec7e-4027-beb4-0b17af87a12e";
    let dir = sample_dir()
        .join("root")
        .join(session)
        .join(".system_generated");
    let transcript = std::fs::read(dir.join("logs/transcript_full.jsonl")).unwrap();
    let record = transcript
        .split_inclusive(|&byte| byte == b'\n')
        .nth(2)
        .unwrap();
    let file = std::fs::read(dir.join("steps/2/output.txt")).unwrap();
    let parse = |path: &str, bytes: &[u8]| {
        let entry = entry_at(
            format!("{root_name}/{session}/.system_generated/{path}").as_bytes(),
            Kept::Whole(Bytes::copy_from_slice(bytes)),
        );
        let arena = Bump::new();
        let mut out = Yielded::default();
        crate::parsers(1 << 20).parse(&entry, &arena, &mut out);
        assert_eq!(out.docs.len(), 1);
        let doc = &out.docs[0];
        (doc.call.map(str::to_owned), doc.text.to_owned())
    };
    let (call, cut) = parse("logs/transcript_full.jsonl", record);
    assert_eq!(call.as_deref(), Some("2"));
    assert!(cut.contains("<truncated 19046 of 28938 bytes from the middle of the output>"));
    assert!(!cut.contains("\n2500\r\n"));
    let (call, whole) = parse("steps/2/output.txt", &file);
    assert_eq!(call.as_deref(), Some("2"));
    assert_eq!(whole.len(), 28938);
    assert!(whole.contains("\n2500\r\n"));
}
