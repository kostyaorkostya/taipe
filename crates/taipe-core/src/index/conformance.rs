//! Conformance suite for [`IndexWrite`] and
//! [`IndexRead`](super::IndexRead) implementations.
//!
//! Instantiate it with [`index_conformance!`](crate::index_conformance),
//! passing an expression that returns an empty index.

#![allow(clippy::missing_panics_doc, reason = "test cases assert")]

use super::{
    Batch, Bump, Checkpoint, Doc, DocId, DocKey, DocRef, Header, IndexRead, IndexWrite, Indexer,
    KeyRef, Kind, MemoryIndex, Parser, Parsers, Recovery, SessionId, Skips, Step, Timestamp, Watch,
};
use crate::log::conformance::{push, stream};
use crate::log::{
    Digest, Entry, Harness, IdentityId, Kept, LogRead, Lsn, MemoryLog, ReadLimit, StorageError,
    StreamId, TopicId,
};

#[macro_export]
macro_rules! index_conformance {
    ($new:expr) => {
        $crate::index_conformance!(@tests $new;
            fresh_index_has_no_header,
            reset_starts_at_the_seed,
            apply_stores_docs_and_advances,
            apply_without_docs_advances,
            every_entry_is_a_checkpoint,
            rewind_inside_a_batch_keeps_its_earlier_entries,
            scan_respects_after_upto_and_limit,
            docs_of_gives_the_docs_of_each_entry_held_as_named,
            texts_of_gives_the_texts_of_an_entry_held_as_named,
            docs_keep_every_field,
            first_copy_of_a_record_wins,
            copies_differ_by_n,
            line_keys_are_per_stream,
            stub_keys_span_streams,
            tool_output_takes_the_tool_of_its_call,
            tool_output_keeps_its_own_tool,
            tool_output_without_its_call_has_no_tool,
            first_call_gives_the_tool,
            copy_of_finds_the_first_copy_stored,
            first_call_finds_the_first_tool_call,
            rewind_drops_docs_and_checkpoints_past_it,
            rewind_frees_the_keys_it_drops,
            rewind_to_position_changes_nothing,
            reset_empties_the_index,
        );
        $crate::index_conformance!(@panics $new;
            apply_before_reset_panics => "apply before reset",
            apply_at_the_position_panics => "batch does not advance the index",
            apply_with_docs_out_of_order_panics => "docs out of order",
            apply_with_doc_at_the_position_panics => "docs out of order",
            apply_with_doc_past_the_batch_panics => "doc past the batch",
            rewind_to_a_non_checkpoint_panics => "rewind to a non-checkpoint",
        );
    };
    (@tests $new:expr; $($name:ident),* $(,)?) => {
        $(
            #[test]
            fn $name() {
                $crate::index::conformance::$name(&mut $new());
            }
        )*
    };
    (@panics $new:expr; $($name:ident => $expected:literal),* $(,)?) => {
        $(
            #[test]
            #[should_panic(expected = $expected)]
            fn $name() {
                $crate::index::conformance::$name(&mut $new());
            }
        )*
    };
}

pub const HEADER: Header = Header {
    seed: Digest::from_bytes([7; 32]),
    parsers: 1,
};

fn chain(lsn: u64) -> Digest {
    Digest::of(&lsn.to_le_bytes())
}

/// Returns a checkpoint at `lsn` with a topic chain made up from it.
#[must_use]
pub fn checkpoint(lsn: u64) -> Checkpoint {
    Checkpoint {
        lsn: Lsn(lsn),
        topic_chain: chain(lsn),
    }
}

fn id(lsn: u64, n: u32) -> DocId {
    DocId { lsn: Lsn(lsn), n }
}

/// Returns an [`Kind::Other`] doc with record key `key` and nothing but
/// `text`.
#[must_use]
pub fn doc(lsn: u64, n: u32, key: &str, text: &str) -> Doc {
    Doc {
        id: id(lsn, n),
        key: DocKey::Record(key.to_owned()),
        ts: None,
        session: None,
        agent: None,
        kind: Kind::Other,
        tool: None,
        call: None,
        text: text.to_owned(),
        truncated: false,
    }
}

fn call(lsn: u64, key: &str, call: &str, tool: &str) -> Doc {
    Doc {
        kind: Kind::ToolCall,
        call: Some(call.to_owned()),
        tool: Some(tool.to_owned()),
        ..doc(lsn, 0, key, "call")
    }
}

fn output(lsn: u64, key: &str, call: &str) -> Doc {
    Doc {
        kind: Kind::ToolOutput,
        call: Some(call.to_owned()),
        ..doc(lsn, 0, key, "output")
    }
}

/// Applies `docs` with a [`checkpoint`] at every LSN past the position up to
/// `upto`.
///
/// # Panics
///
/// Panics if the index fails.
pub fn apply(index: &mut dyn IndexWrite, upto: u64, docs: impl AsRef<[Doc]>) {
    let position = index.position().expect("position").lsn;
    index
        .apply(Batch {
            docs: docs.as_ref().iter().map(Doc::view).collect(),
            chains: (position.0 + 1..=upto)
                .map(|lsn| checkpoint(lsn).topic_chain)
                .collect(),
        })
        .expect("apply");
}

fn reset(index: &mut dyn IndexWrite) {
    index.reset(HEADER).expect("reset");
}

fn position(index: &dyn IndexWrite) -> Checkpoint {
    index.position().expect("position")
}

fn all(index: &dyn IndexWrite) -> Vec<Doc> {
    index.scan(None, Lsn::MAX, usize::MAX).expect("scan")
}

fn texts(index: &dyn IndexWrite) -> Vec<String> {
    all(index).into_iter().map(|doc| doc.text).collect()
}

fn tools(index: &dyn IndexWrite) -> Vec<Option<String>> {
    all(index).into_iter().map(|doc| doc.tool).collect()
}

pub fn fresh_index_has_no_header(index: &mut dyn IndexWrite) {
    assert_eq!(index.header().unwrap(), None);
    assert_eq!(
        position(index),
        Checkpoint {
            lsn: Lsn(0),
            topic_chain: Digest::EMPTY_CHAIN
        }
    );
    assert_eq!(all(index), []);
}

pub fn reset_starts_at_the_seed(index: &mut dyn IndexWrite) {
    reset(index);
    assert_eq!(index.header().unwrap(), Some(HEADER));
    let start = Checkpoint {
        lsn: Lsn(0),
        topic_chain: HEADER.seed,
    };
    assert_eq!(position(index), start);
    assert_eq!(index.checkpoint_at_or_before(Lsn(0)).unwrap(), start);
}

pub fn apply_stores_docs_and_advances(index: &mut dyn IndexWrite) {
    reset(index);
    apply(index, 2, vec![doc(1, 0, "a", "one"), doc(2, 0, "b", "two")]);
    apply(
        index,
        3,
        vec![doc(3, 0, "c", "three"), doc(3, 1, "c", "four")],
    );
    assert_eq!(position(index), checkpoint(3));
    assert_eq!(texts(index), ["one", "two", "three", "four"]);
}

pub fn apply_without_docs_advances(index: &mut dyn IndexWrite) {
    reset(index);
    apply(index, 5, Vec::new());
    assert_eq!(position(index), checkpoint(5));
    assert_eq!(all(index), []);
}

pub fn every_entry_is_a_checkpoint(index: &mut dyn IndexWrite) {
    reset(index);
    apply(index, 2, Vec::new());
    apply(index, 5, vec![doc(4, 0, "a", "four")]);
    let at = |lsn| index.checkpoint_at_or_before(Lsn(lsn)).unwrap();
    assert_eq!(at(0).topic_chain, HEADER.seed);
    for lsn in 1..=5 {
        assert_eq!(at(lsn), checkpoint(lsn));
    }
    assert_eq!(at(u64::MAX), checkpoint(5));
}

pub fn rewind_inside_a_batch_keeps_its_earlier_entries(index: &mut dyn IndexWrite) {
    reset(index);
    apply(
        index,
        3,
        vec![
            doc(1, 0, "a", "one"),
            call(2, "c", "x", "Bash"),
            doc(3, 0, "d", "three"),
        ],
    );
    index.rewind(Lsn(2)).unwrap();
    assert_eq!(position(index), checkpoint(2));
    assert_eq!(texts(index), ["one", "call"]);
    apply(index, 3, vec![output(3, "o", "x")]);
    assert_eq!(tools(index)[2], Some("Bash".to_owned()));
}

pub fn scan_respects_after_upto_and_limit(index: &mut dyn IndexWrite) {
    reset(index);
    apply(
        index,
        3,
        vec![
            doc(1, 0, "a", "a0"),
            doc(1, 1, "a", "a1"),
            doc(2, 0, "b", "b0"),
            doc(3, 0, "c", "c0"),
        ],
    );
    let scan = |after, upto, limit| -> Vec<String> {
        index
            .scan(after, Lsn(upto), limit)
            .unwrap()
            .into_iter()
            .map(|doc| doc.text)
            .collect()
    };
    assert_eq!(scan(None, 3, usize::MAX), ["a0", "a1", "b0", "c0"]);
    assert_eq!(scan(Some(id(1, 0)), 3, usize::MAX), ["a1", "b0", "c0"]);
    assert_eq!(scan(Some(id(1, 1)), 3, usize::MAX), ["b0", "c0"]);
    assert_eq!(scan(None, 2, usize::MAX), ["a0", "a1", "b0"]);
    assert_eq!(scan(None, 0, usize::MAX), Vec::<String>::new());
    assert_eq!(scan(None, 3, 2), ["a0", "a1"]);
    assert_eq!(scan(Some(id(1, 0)), 2, 1), ["a1"]);
    assert_eq!(scan(None, 3, 0), Vec::<String>::new());
    assert_eq!(scan(Some(id(3, 0)), 3, usize::MAX), Vec::<String>::new());
}

/// A stale checkpoint at LSN 3, for [`held_docs`].
const STALE: Checkpoint = Checkpoint {
    lsn: Lsn(3),
    topic_chain: Digest::EMPTY_CHAIN,
};

/// Applies docs to entries 1 and 3 of `index`, and returns them.
fn held_docs(index: &mut dyn IndexWrite) -> [Doc; 3] {
    reset(index);
    let docs = [
        Doc {
            session: Some(SessionId::from("s")),
            tool: Some("t".to_owned()),
            ..doc(1, 0, "a", "naïve a0")
        },
        doc(1, 1, "a", "a1"),
        doc(3, 0, "c", "c0"),
    ];
    apply(index, 3, &docs);
    docs
}

pub fn docs_of_gives_the_docs_of_each_entry_held_as_named(index: &mut dyn IndexWrite) {
    let [a0, a1, c0] = held_docs(index);
    let named = [
        checkpoint(1),
        checkpoint(2),
        STALE,
        checkpoint(3),
        checkpoint(4),
        checkpoint(0),
    ];
    assert_eq!(a0.meta().len, "naïve a0".len());
    assert_eq!(
        index.docs_of(&named).unwrap(),
        [
            Some(vec![a0.meta(), a1.meta()]),
            Some(Vec::new()),
            None,
            Some(vec![c0.meta()]),
            None,
            None
        ]
    );
}

pub fn texts_of_gives_the_texts_of_an_entry_held_as_named(index: &mut dyn IndexWrite) {
    held_docs(index);
    let texts = |entry, docs| index.texts_of(entry, docs).unwrap();
    let held = |texts: &[&str]| Some(texts.iter().map(|&text| text.to_owned()).collect());
    assert_eq!(texts(checkpoint(1), 0..2), held(&["naïve a0", "a1"]));
    assert_eq!(texts(checkpoint(1), 1..u32::MAX), held(&["a1"]));
    assert_eq!(texts(checkpoint(1), 2..5), held(&[]));
    assert_eq!(texts(checkpoint(2), 0..1), held(&[]));
    assert_eq!(texts(checkpoint(3), 0..1), held(&["c0"]));
    assert_eq!(texts(STALE, 0..1), None);
    assert_eq!(texts(checkpoint(4), 0..1), None);
    assert_eq!(texts(checkpoint(0), 0..1), None);
}

pub fn docs_keep_every_field(index: &mut dyn IndexWrite) {
    reset(index);
    let stream = StreamId::new(IdentityId([u8::MAX; 16]), "/home/ü/s.jsonl");
    let full = Doc {
        id: id(1, 0),
        key: DocKey::Line {
            stream,
            digest: Digest::of(b"line"),
        },
        ts: Some(Timestamp(-1_700_000_000_123)),
        session: Some(SessionId::from("5f0e-session")),
        agent: Some("a1b2".to_owned()),
        kind: Kind::ToolCall,
        tool: Some("mcp__srv__tool".to_owned()),
        call: Some("toolu_01".to_owned()),
        text: "naïve \"quoted\" text\nwith lines".to_owned(),
        truncated: true,
    };
    let kinds = [
        Kind::Prompt,
        Kind::Response,
        Kind::ToolOutput,
        Kind::Thinking,
        Kind::Other,
    ];
    let mut docs = vec![full];
    docs.extend(kinds.iter().zip(1..).map(|(&kind, n)| Doc {
        kind,
        ..doc(1, n, "plain", "")
    }));
    docs.push(Doc {
        key: DocKey::Stub(Digest::of(b"long line")),
        ..doc(1, 6, "", "stub")
    });
    apply(index, 1, docs.clone());
    assert_eq!(all(index), docs);
}

pub fn first_copy_of_a_record_wins(index: &mut dyn IndexWrite) {
    reset(index);
    apply(
        index,
        2,
        vec![doc(1, 0, "a", "first"), doc(2, 0, "a", "same batch")],
    );
    apply(index, 3, vec![doc(3, 0, "a", "later batch")]);
    assert_eq!(texts(index), ["first"]);
}

pub fn copies_differ_by_n(index: &mut dyn IndexWrite) {
    reset(index);
    apply(index, 1, vec![doc(1, 0, "a", "a0")]);
    apply(index, 2, vec![doc(2, 0, "a", "copy"), doc(2, 1, "a", "a1")]);
    assert_eq!(texts(index), ["a0", "a1"]);
}

pub fn line_keys_are_per_stream(index: &mut dyn IndexWrite) {
    reset(index);
    let line = |lsn, path: &str, text: &str| Doc {
        key: DocKey::Line {
            stream: StreamId::new(IdentityId([1; 16]), path),
            digest: Digest::of(b"same line"),
        },
        ..doc(lsn, 0, "", text)
    };
    apply(
        index,
        3,
        vec![line(1, "a", "a"), line(2, "b", "b"), line(3, "a", "copy")],
    );
    assert_eq!(texts(index), ["a", "b"]);
}

pub fn stub_keys_span_streams(index: &mut dyn IndexWrite) {
    reset(index);
    let stub = |lsn, digest: &[u8], text: &str| Doc {
        key: DocKey::Stub(Digest::of(digest)),
        ..doc(lsn, 0, "", text)
    };
    apply(
        index,
        3,
        vec![
            stub(1, b"long", "first"),
            stub(2, b"long", "copy in another stream"),
            stub(3, b"other", "other"),
        ],
    );
    assert_eq!(texts(index), ["first", "other"]);
}

pub fn tool_output_takes_the_tool_of_its_call(index: &mut dyn IndexWrite) {
    reset(index);
    apply(
        index,
        2,
        vec![call(1, "c1", "x", "Bash"), output(2, "o1", "x")],
    );
    apply(index, 3, vec![output(3, "o2", "x")]);
    assert_eq!(
        tools(index),
        [
            Some("Bash".to_owned()),
            Some("Bash".to_owned()),
            Some("Bash".to_owned())
        ]
    );
}

pub fn tool_output_keeps_its_own_tool(index: &mut dyn IndexWrite) {
    reset(index);
    let named = Doc {
        tool: Some("Read".to_owned()),
        ..output(2, "o1", "x")
    };
    apply(index, 2, vec![call(1, "c1", "x", "Bash"), named]);
    assert_eq!(tools(index)[1], Some("Read".to_owned()));
}

pub fn tool_output_without_its_call_has_no_tool(index: &mut dyn IndexWrite) {
    reset(index);
    let no_call = Doc {
        call: None,
        ..output(2, "o2", "")
    };
    apply(index, 2, vec![output(1, "o1", "x"), no_call]);
    apply(index, 3, vec![call(3, "c1", "x", "Bash")]);
    assert_eq!(tools(index), [None, None, Some("Bash".to_owned())]);
}

pub fn first_call_gives_the_tool(index: &mut dyn IndexWrite) {
    reset(index);
    apply(
        index,
        3,
        vec![
            call(1, "c1", "x", "Bash"),
            call(2, "c2", "x", "Read"),
            output(3, "o1", "x"),
        ],
    );
    assert_eq!(tools(index)[2], Some("Bash".to_owned()));
}

pub fn rewind_drops_docs_and_checkpoints_past_it(index: &mut dyn IndexWrite) {
    reset(index);
    apply(index, 2, vec![doc(1, 0, "a", "one"), doc(2, 0, "b", "two")]);
    apply(
        index,
        4,
        vec![doc(3, 0, "c", "three"), doc(4, 0, "d", "four")],
    );
    apply(index, 5, vec![doc(5, 0, "e", "five")]);
    index.rewind(Lsn(2)).unwrap();
    assert_eq!(position(index), checkpoint(2));
    assert_eq!(
        index.checkpoint_at_or_before(Lsn(4)).unwrap(),
        checkpoint(2)
    );
    assert_eq!(texts(index), ["one", "two"]);
    apply(index, 3, vec![doc(3, 0, "f", "new")]);
    assert_eq!(texts(index), ["one", "two", "new"]);
}

pub fn rewind_frees_the_keys_it_drops(index: &mut dyn IndexWrite) {
    reset(index);
    apply(index, 1, vec![doc(1, 0, "a", "one")]);
    apply(
        index,
        3,
        vec![doc(2, 0, "b", "two"), call(3, "c", "x", "Bash")],
    );
    index.rewind(Lsn(1)).unwrap();
    apply(index, 3, vec![doc(2, 0, "b", "again"), output(3, "o", "x")]);
    assert_eq!(texts(index), ["one", "again", "output"]);
    assert_eq!(tools(index)[2], None);
}

pub fn rewind_to_position_changes_nothing(index: &mut dyn IndexWrite) {
    reset(index);
    apply(index, 1, vec![doc(1, 0, "a", "one")]);
    index.rewind(Lsn(1)).unwrap();
    assert_eq!(position(index), checkpoint(1));
    assert_eq!(texts(index), ["one"]);
}

pub fn reset_empties_the_index(index: &mut dyn IndexWrite) {
    reset(index);
    apply(index, 1, vec![doc(1, 0, "a", "one")]);
    let header = Header {
        seed: Digest::from_bytes([8; 32]),
        parsers: 2,
    };
    index.reset(header).unwrap();
    assert_eq!(index.header().unwrap(), Some(header));
    assert_eq!(position(index).lsn, Lsn(0));
    assert_eq!(all(index), []);
    apply(index, 1, vec![doc(1, 0, "a", "again")]);
    assert_eq!(texts(index), ["again"]);
}

pub fn apply_before_reset_panics(index: &mut dyn IndexWrite) {
    apply(index, 1, Vec::new());
}

pub fn apply_at_the_position_panics(index: &mut dyn IndexWrite) {
    reset(index);
    apply(index, 1, Vec::new());
    apply(index, 1, Vec::new());
}

pub fn apply_with_docs_out_of_order_panics(index: &mut dyn IndexWrite) {
    reset(index);
    apply(index, 2, vec![doc(2, 0, "a", ""), doc(1, 0, "b", "")]);
}

pub fn apply_with_doc_at_the_position_panics(index: &mut dyn IndexWrite) {
    reset(index);
    apply(index, 1, Vec::new());
    apply(index, 2, vec![doc(1, 0, "a", "")]);
}

pub fn apply_with_doc_past_the_batch_panics(index: &mut dyn IndexWrite) {
    reset(index);
    apply(index, 1, vec![doc(2, 0, "a", "")]);
}

pub fn rewind_to_a_non_checkpoint_panics(index: &mut dyn IndexWrite) {
    reset(index);
    apply(index, 2, Vec::new());
    index.rewind(Lsn(3)).unwrap();
}

/// Parses each whole line as one [`Kind::Other`] doc of its text, without
/// the newline.
/// Parses `key kind call tool text`, with `-` for no call or tool; the
/// kind is `call`, `output` or anything else for `Other`.
pub struct Words;

impl Parser for Words {
    fn parse<'b>(&self, entry: &'b Entry, _: &'b Bump, out: &mut Vec<DocRef<'b>>) {
        let Kept::Whole(bytes) = &entry.kept else {
            panic!("test lines are whole");
        };
        let line = std::str::from_utf8(bytes).unwrap().trim_end();
        let [key, kind, call, tool, text] = line.splitn(5, ' ').collect::<Vec<_>>()[..] else {
            panic!("malformed test line {line:?}");
        };
        let some = |word: &'b str| (word != "-").then_some(word);
        out.push(DocRef {
            id: DocId {
                lsn: entry.lsn,
                n: 0,
            },
            key: KeyRef::Record(key),
            ts: None,
            session: None,
            agent: None,
            kind: match kind {
                "call" => Kind::ToolCall,
                "output" => Kind::ToolOutput,
                _ => Kind::Other,
            },
            tool: some(tool),
            call: some(call),
            text,
            truncated: false,
        });
    }
}

pub struct Lines;

impl Parser for Lines {
    fn parse<'b>(&self, entry: &'b Entry, _: &'b Bump, out: &mut Vec<DocRef<'b>>) {
        let Kept::Whole(bytes) = &entry.kept else {
            panic!("test lines are whole");
        };
        out.push(DocRef {
            id: DocId {
                lsn: entry.lsn,
                n: 0,
            },
            key: KeyRef::Line {
                stream: &entry.stream,
                digest: entry.digest,
            },
            ts: None,
            session: None,
            agent: None,
            kind: Kind::Other,
            tool: None,
            call: None,
            text: std::str::from_utf8(bytes).unwrap().trim_end(),
            truncated: false,
        });
    }
}

pub fn copy_of_finds_the_first_copy_stored(index: &mut dyn IndexWrite) {
    reset(index);
    let line = DocKey::Line {
        stream: StreamId::new(IdentityId([1; 16]), "a"),
        digest: Digest::of(b"line"),
    };
    let stub = DocKey::Stub(Digest::of(b"long"));
    apply(
        index,
        3,
        vec![
            doc(1, 0, "a", "first"),
            doc(1, 1, "a", "second"),
            doc(2, 0, "a", "copy"),
            Doc {
                key: line.clone(),
                ..doc(2, 1, "", "line")
            },
            Doc {
                key: stub.clone(),
                ..doc(3, 0, "", "stub")
            },
        ],
    );
    let record = DocKey::Record("a".to_owned());
    assert_eq!(index.copy_of(record.view(), 0).unwrap(), Some(id(1, 0)));
    assert_eq!(index.copy_of(record.view(), 1).unwrap(), Some(id(1, 1)));
    assert_eq!(index.copy_of(record.view(), 2).unwrap(), None);
    assert_eq!(index.copy_of(line.view(), 1).unwrap(), Some(id(2, 1)));
    assert_eq!(index.copy_of(line.view(), 0).unwrap(), None);
    assert_eq!(index.copy_of(stub.view(), 0).unwrap(), Some(id(3, 0)));
    let other = DocKey::Record("b".to_owned());
    assert_eq!(index.copy_of(other.view(), 0).unwrap(), None);
}

pub fn first_call_finds_the_first_tool_call(index: &mut dyn IndexWrite) {
    reset(index);
    let untooled = Doc {
        tool: None,
        ..call(3, "c3", "y", "")
    };
    apply(
        index,
        3,
        vec![
            output(1, "o1", "x"),
            call(2, "c1", "x", "Bash"),
            Doc {
                id: id(2, 1),
                ..call(2, "c2", "x", "Read")
            },
            untooled,
        ],
    );
    assert_eq!(
        index.first_call("x").unwrap(),
        Some((id(2, 0), Some("Bash".to_owned())))
    );
    assert_eq!(index.first_call("y").unwrap(), Some((id(3, 0), None)));
    assert_eq!(index.first_call("z").unwrap(), None);
}

/// An index that fails its `fail`th read, and whose scan finds nothing
/// when it `hides`.
pub struct FlakyIndex<'a> {
    index: &'a dyn IndexRead,
    calls: std::cell::Cell<usize>,
    fail: usize,
    hides: bool,
}

impl<'a> FlakyIndex<'a> {
    #[must_use]
    pub fn new(index: &'a dyn IndexRead, fail: usize, hides: bool) -> Self {
        Self {
            index,
            calls: std::cell::Cell::new(0),
            fail,
            hides,
        }
    }

    fn call(&self) -> Result<(), StorageError> {
        let call = self.calls.get();
        self.calls.set(call + 1);
        if call == self.fail {
            return Err(StorageError::new("flaky"));
        }
        Ok(())
    }
}

impl IndexRead for FlakyIndex<'_> {
    fn header(&self) -> Result<Option<Header>, StorageError> {
        self.call()?;
        self.index.header()
    }

    fn position(&self) -> Result<Checkpoint, StorageError> {
        self.call()?;
        self.index.position()
    }

    fn checkpoint_at_or_before(&self, lsn: Lsn) -> Result<Checkpoint, StorageError> {
        self.call()?;
        self.index.checkpoint_at_or_before(lsn)
    }

    fn scan(
        &self,
        after: Option<DocId>,
        upto: Lsn,
        limit: usize,
    ) -> Result<Vec<Doc>, StorageError> {
        self.call()?;
        if self.hides {
            return Ok(Vec::new());
        }
        self.index.scan(after, upto, limit)
    }

    fn copy_of(&self, key: KeyRef<'_>, n: u32) -> Result<Option<DocId>, StorageError> {
        self.call()?;
        self.index.copy_of(key, n)
    }

    fn first_call(&self, call: &str) -> Result<Option<(DocId, Option<String>)>, StorageError> {
        self.call()?;
        self.index.first_call(call)
    }
}

pub const WORDS_TOPIC: TopicId = TopicId([1; 16]);

#[must_use]
pub fn words() -> Parsers {
    Parsers::new(1).with(Harness::from("words"), Box::new(Words))
}

/// Returns the log of [`WORDS_TOPIC`] with each of `lines` as a generation
/// of the same stream.
#[must_use]
pub fn words_log(lines: &[&str]) -> MemoryLog {
    let mut log = MemoryLog::new(WORDS_TOPIC);
    for line in lines {
        push(&mut log, &stream(1, "a"), "words", &[format!("{line}\n")]);
    }
    log
}

#[must_use]
pub fn words_index(log: &MemoryLog, skips: &Skips) -> MemoryIndex {
    let indexer = Indexer::new(words(), ReadLimit::entries(2));
    let mut index = MemoryIndex::new();
    assert_eq!(indexer.recover(log, &mut index).unwrap(), Recovery::Reset);
    let watch = Watch {
        heartbeat: &(),
        skips,
    };
    while let Step::Indexed(_) = indexer.step(log, &mut index, watch).unwrap() {}
    index
}

/// Returns an index of `log`, a log of [`WORDS_TOPIC`], with its checkpoints
/// and `docs` in place of what the parsers give.
#[must_use]
pub fn holding(log: &MemoryLog, docs: &[Doc]) -> MemoryIndex {
    let mut index = MemoryIndex::new();
    index
        .reset(Header {
            seed: WORDS_TOPIC.seed(),
            parsers: 1,
        })
        .unwrap();
    let entries = log.read(Lsn(1), ReadLimit::UNLIMITED).unwrap();
    index
        .apply(Batch {
            docs: docs.iter().map(Doc::view).collect(),
            chains: entries.iter().map(|entry| entry.topic_chain).collect(),
        })
        .unwrap();
    index
}
