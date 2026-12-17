//! Parses every line of real transcripts. The transcripts live outside the
//! repository, so the test runs only when `TAIPE_CORPUS` names directories,
//! separated by `:`.

#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

use std::collections::BTreeMap;
use std::fs;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::path::{Path, PathBuf};

use bytes::Bytes;
use taipe_core::index::{Bump, DocKey, Kind, Timestamp, Yielded};
use taipe_core::log::{Digest, Entry, IdentityId, Kept, Lsn, StreamId, TopicId};

const CEILING: usize = 1 << 20;

fn jsonl_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            jsonl_files(&path, out);
        } else if path.extension().is_some_and(|ext| ext == "jsonl") {
            out.push(path);
        }
    }
}

fn kept(line: &[u8]) -> Kept {
    if line.len() <= CEILING {
        return Kept::Whole(Bytes::copy_from_slice(line));
    }
    let half = CEILING / 2;
    Kept::Stub {
        prefix: Bytes::copy_from_slice(&line[..half]),
        suffix: Bytes::copy_from_slice(&line[line.len() - half..]),
        chaining_values: Bytes::new(),
    }
}

fn record_type(line: &[u8]) -> String {
    serde_json::from_slice::<serde_json::Map<String, serde_json::Value>>(line).map_or_else(
        |_| "<not an object>".to_owned(),
        |map| {
            map.get("type")
                .and_then(|t| t.as_str())
                .unwrap_or("<no type>")
                .to_owned()
        },
    )
}

#[test]
fn every_line_parses_within_limits() {
    let Ok(dirs) = std::env::var("TAIPE_CORPUS") else {
        eprintln!("TAIPE_CORPUS not set; skipping");
        return;
    };
    let parsers = taipe_parsers::parsers(1 << 20);
    let mut files = Vec::new();
    for dir in dirs.split(':') {
        jsonl_files(Path::new(dir), &mut files);
    }
    let (mut lines, mut with_docs, mut docs_total, mut stubs) = (0u64, 0u64, 0u64, 0u64);
    let mut kinds: BTreeMap<String, u64> = BTreeMap::new();
    let mut empty_by_type: BTreeMap<String, u64> = BTreeMap::new();
    let mut raw_valid_json = Vec::new();
    let mut digest = DefaultHasher::new();
    for file in &files {
        let content = fs::read(file).unwrap();
        for line in content.split(|&b| b == b'\n').filter(|l| !l.is_empty()) {
            lines += 1;
            let entry = Entry {
                lsn: Lsn(lines),
                stream: StreamId::new(IdentityId([1; 16]), file.to_string_lossy().into_owned()),
                harness: taipe_parsers::CLAUDE_CODE.into(),
                generation: 0,
                seq: 0,
                offset: 0,
                len: line.len() as u64,
                digest: Digest::of(line),
                kept: kept(line),
                redacted: false,
                stored_digest: Digest::EMPTY_CHAIN,
                topic_chain: Digest::EMPTY_CHAIN,
                stored: Timestamp(0),
            };
            stubs += u64::from(entry.kept.is_stub());
            let arena = Bump::new();
            let mut parsed = Yielded::default();
            parsers.parse(&entry, &arena, &mut parsed);
            let docs: Vec<_> = parsed
                .docs
                .iter()
                .map(|doc| doc.to_doc(TopicId([0; 16])))
                .collect();
            assert!(docs.len() <= 256, "{}: {} docs", file.display(), docs.len());
            assert!(docs.windows(2).all(|w| w[0].id < w[1].id));
            for doc in &docs {
                assert!(!doc.text.contains('\0'));
                assert_eq!(doc.id.lsn, entry.lsn);
                assert!(!matches!(doc.key, DocKey::Placeholder { .. }));
                *kinds.entry(format!("{:?}", doc.kind)).or_default() += 1;
            }
            let raw = docs.len() == 1
                && docs[0].kind == Kind::Other
                && matches!(docs[0].key, DocKey::Line { .. })
                && docs[0].text.as_bytes() == line;
            if raw
                && !entry.kept.is_stub()
                && serde_json::from_slice::<serde_json::Map<String, serde_json::Value>>(line)
                    .is_ok()
            {
                raw_valid_json.push(format!(
                    "{}: {}",
                    file.display(),
                    String::from_utf8_lossy(&line[..line.len().min(200)])
                ));
            }
            if docs.is_empty() {
                *empty_by_type.entry(record_type(line)).or_default() += 1;
            } else {
                with_docs += 1;
            }
            docs_total += docs.len() as u64;
            format!("{docs:?}").hash(&mut digest);
        }
    }
    eprintln!(
        "{} files, {lines} lines ({stubs} stubs), {with_docs} with docs, {docs_total} docs",
        files.len()
    );
    eprintln!("docs by kind: {kinds:?}");
    eprintln!("digest of every doc: {:016x}", digest.finish());
    eprintln!("lines without docs, by record type: {empty_by_type:?}");
    assert!(
        raw_valid_json.is_empty(),
        "valid JSON indexed raw:\n{}",
        raw_valid_json.join("\n")
    );
}
