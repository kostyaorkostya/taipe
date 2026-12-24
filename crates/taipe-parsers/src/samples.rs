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
use taipe_core::index::{
    Batch, Bump, Header, IndexRead, IndexWrite, MemoryIndex, SessionHandle, Timestamp, Yielded,
};
use taipe_core::log::{Digest, Entry, Harness, IdentityId, Kept, Lsn, StreamId, TopicId};

const TOPIC: TopicId = TopicId([3; 16]);

/// A directory of `harness-samples/` and the document whose TOML block gives
/// the root a collector reads it through.
pub struct Sample {
    pub dir: &'static str,
    pub harness: &'static str,
    pub note: &'static str,
}

/// One entry of a fold: its file under the root, its line number from 1, its
/// bytes, and whether it yielded a doc.
pub struct Line {
    pub file: String,
    pub number: usize,
    pub bytes: Bytes,
    pub yielded: bool,
}

/// What folding a sample's `root/` gives: `docs.txt` as it should read, and
/// every entry folded.
pub struct Folded {
    pub docs_txt: String,
    pub lines: Vec<Line>,
}

impl Sample {
    pub fn dir(&self) -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../harness-samples")
            .join(self.dir)
    }

    /// The root the note tells an operator to configure, read from its TOML
    /// block that names the harness: the root's name and its patterns.
    pub fn documented_root(&self) -> (String, FilePatterns) {
        let note =
            std::fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join(self.note)).unwrap();
        let harness = format!("\nharness = \"{}\"\n", self.harness);
        let block = note
            .split("```toml\n")
            .skip(1)
            .map(|block| {
                let block = block.split("```").next().unwrap();
                block
                    .lines()
                    .map(str::trim_start)
                    .fold(String::from("\n"), |mut out, line| {
                        out.push_str(line);
                        out.push('\n');
                        out
                    })
            })
            .find(|block| block.contains(&harness))
            .unwrap();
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
        let patterns = FilePatterns::new(&values("transcripts"), &values("write_once")).unwrap();
        (values("name").remove(0), patterns)
    }

    /// The entries of the files of the sample's `root/` that the documented
    /// root collects, in the order of their paths, not yet folded.
    fn lines(&self) -> Vec<Line> {
        let root = self.dir().join("root");
        let mut files = Vec::new();
        files_under(&root, Path::new(""), &mut files);
        files.sort();
        let (_, patterns) = self.documented_root();
        let mut lines = Vec::new();
        for relative in files {
            let Some(kind) = patterns.kind(&relative) else {
                continue;
            };
            let name = relative.to_str().unwrap().to_owned();
            let bytes = Bytes::from(std::fs::read(root.join(&relative)).unwrap());
            let parts: Vec<Bytes> = match kind {
                FileKind::Lines => bytes
                    .split_inclusive(|&byte| byte == b'\n')
                    .filter(|line| line.ends_with(b"\n"))
                    .map(|line| bytes.slice_ref(line))
                    .collect(),
                FileKind::WriteOnce => vec![bytes],
            };
            for (number, part) in parts.into_iter().enumerate() {
                lines.push(Line {
                    file: name.clone(),
                    number: number + 1,
                    bytes: part,
                    yielded: false,
                });
            }
        }
        lines
    }

    /// The entry at `lsn` of `line`, under the root named `root_name`.
    fn entry(&self, lsn: Lsn, root_name: &str, line: &Line) -> Entry {
        let path = format!("{root_name}/{}", line.file);
        let kept = Kept::Whole(line.bytes.clone());
        Entry {
            lsn,
            stream: StreamId::new(IdentityId([1; 16]), path.clone().into_bytes()),
            harness: self.harness.into(),
            generation: 0,
            seq: 0,
            offset: 0,
            len: kept.len(),
            digest: Digest::of(format!("{path}:{}", line.number - 1).as_bytes()),
            kept,
            redacted: false,
            stored_digest: Digest::EMPTY_CHAIN,
            topic_chain: Digest::EMPTY_CHAIN,
            stored: Timestamp(1_800_000_000_000),
        }
    }

    /// Folds the files of the sample's `root/` that the documented root
    /// collects, in the order of their paths.
    pub fn fold(&self) -> Folded {
        let (root_name, _) = self.documented_root();
        let mut lines = self.lines();
        let entries: Vec<Entry> = (1..)
            .zip(&lines)
            .map(|(lsn, line)| self.entry(Lsn(lsn), &root_name, line))
            .collect();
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
        let stated = out.links.clone();
        index
            .apply(Batch {
                docs: out.docs,
                links: out.links,
                chains: entries.iter().map(|_| Digest::EMPTY_CHAIN).collect(),
            })
            .unwrap();
        let stored = index.scan(None, Lsn::MAX, usize::MAX).unwrap();
        let harness = Harness::from(self.harness);
        let mut text = String::new();
        for (entry, line) in entries.iter().zip(&mut lines) {
            let at = format!("{}:{}", line.file, line.number);
            for doc in docs.iter().filter(|doc| doc.id.lsn == entry.lsn) {
                line.yielded = true;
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
            for link in stated.iter().filter(|link| link.lsn == entry.lsn) {
                let child = SessionHandle::derive(TOPIC, &harness, link.child);
                if kept.iter().any(|kept| kept.child == child) {
                    writeln!(text, "{at}\tlink\t{}\t{}", link.child, link.parent).unwrap();
                }
            }
        }
        Folded {
            docs_txt: text,
            lines,
        }
    }

    /// Checks the fold against `docs.txt`, which it rewrites when
    /// `TAIPE_BLESS` is set.
    pub fn check_docs_txt(&self) {
        let path = self.dir().join("docs.txt");
        let folded = self.fold();
        assert_eq!(
            self.fold().docs_txt,
            folded.docs_txt,
            "the fold is deterministic"
        );
        if std::env::var_os("TAIPE_BLESS").is_some() {
            std::fs::write(&path, &folded.docs_txt).unwrap();
        }
        let expected = std::fs::read_to_string(&path).unwrap_or_default();
        assert!(
            expected == folded.docs_txt,
            "{} differs from the fold; run with TAIPE_BLESS=1 to rewrite it:\n{}",
            path.display(),
            folded.docs_txt
        );
    }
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
