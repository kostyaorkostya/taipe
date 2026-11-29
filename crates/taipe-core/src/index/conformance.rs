//! Conformance suite for [`IndexWrite`] and
//! [`IndexRead`](super::IndexRead) implementations.
//!
//! Instantiate it with [`index_conformance!`](crate::index_conformance),
//! passing an expression that returns an empty index.

#![allow(clippy::missing_panics_doc, reason = "test cases assert")]

use super::{
    Batch, Bump, Checkpoint, Doc, DocId, DocKey, DocRef, Header, IndexRead, IndexWrite, Indexer,
    KeyRef, Kind, MemoryIndex, Parser, Parsers, Printed, Recovery, SessionHandle, SessionRow,
    Skips, Step, SubagentHandle, SubagentRow, Timestamp, Unnamed, Watch,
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
            handles_differ_by_topic_and_harness_and_survive_a_rebuild,
            a_doc_without_a_session_names_no_subagent,
            docs_make_the_rows_they_name_and_copies_make_none,
            a_rewind_drops_exactly_the_rows_no_doc_left_names,
            a_reset_empties_the_rows,
            sessions_starting_a_prefix_come_in_handle_order,
            a_handle_prints_one_digit_past_what_it_shares,
            the_newest_doc_of_a_session_is_last_in_time_order,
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
    topic: TopicId([7; 16]),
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

/// A doc as a parser makes it, owning its fields, to build batches from.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Parsed {
    pub id: DocId,
    pub key: DocKey,
    pub ts: Option<Timestamp>,
    pub harness: Harness,
    pub session: Option<String>,
    pub agent: Option<String>,
    pub kind: Kind,
    pub tool: Option<String>,
    pub call: Option<String>,
    pub text: String,
    pub truncated: bool,
}

impl Parsed {
    #[must_use]
    pub fn view(&self) -> DocRef<'_> {
        DocRef {
            id: self.id,
            key: self.key.view(),
            ts: self.ts,
            harness: &self.harness,
            session: self.session.as_deref(),
            agent: self.agent.as_deref(),
            kind: self.kind,
            tool: self.tool.as_deref(),
            call: self.call.as_deref(),
            text: &self.text,
            truncated: self.truncated,
        }
    }

    /// Returns the doc as the index of `topic` holds it.
    #[must_use]
    pub fn doc(&self, topic: TopicId) -> Doc {
        self.view().to_doc(topic)
    }

    /// Returns the doc of `session`, written by `agent` if it is `Some`.
    #[must_use]
    pub fn of(self, session: &str, agent: Option<&str>) -> Self {
        Self {
            session: Some(session.to_owned()),
            agent: agent.map(str::to_owned),
            ..self
        }
    }
}

/// Returns each of `docs` as the index of [`HEADER`]'s topic holds it.
#[must_use]
pub fn held(docs: &[Parsed]) -> Vec<Doc> {
    docs.iter().map(|doc| doc.doc(HEADER.topic)).collect()
}

/// The harness of the docs [`doc`] makes.
#[must_use]
pub fn harness() -> Harness {
    Harness::from("words")
}

/// Returns an [`Kind::Other`] doc with record key `key` and nothing but
/// `text`.
#[must_use]
pub fn doc(lsn: u64, n: u32, key: &str, text: &str) -> Parsed {
    Parsed {
        id: id(lsn, n),
        key: DocKey::Record(key.to_owned()),
        ts: None,
        harness: harness(),
        session: None,
        agent: None,
        kind: Kind::Other,
        tool: None,
        call: None,
        text: text.to_owned(),
        truncated: false,
    }
}

fn call(lsn: u64, key: &str, call: &str, tool: &str) -> Parsed {
    Parsed {
        kind: Kind::ToolCall,
        call: Some(call.to_owned()),
        tool: Some(tool.to_owned()),
        ..doc(lsn, 0, key, "call")
    }
}

fn output(lsn: u64, key: &str, call: &str) -> Parsed {
    Parsed {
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
pub fn apply(index: &mut dyn IndexWrite, upto: u64, docs: impl AsRef<[Parsed]>) {
    let position = index.position().expect("position").lsn;
    index
        .apply(Batch {
            docs: docs.as_ref().iter().map(Parsed::view).collect(),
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
        topic_chain: HEADER.topic.seed(),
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
    assert_eq!(at(0).topic_chain, HEADER.topic.seed());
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
fn held_docs(index: &mut dyn IndexWrite) -> [Parsed; 3] {
    reset(index);
    let docs = [
        Parsed {
            session: Some("s".to_owned()),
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
    let mut reference = MemoryIndex::new();
    reset(&mut reference);
    apply(&mut reference, 3, [&a0, &a1, &c0].map(Parsed::clone));
    let meta = |parsed: &Parsed| parsed.doc(HEADER.topic).meta(&reference).unwrap();
    assert_eq!(meta(&a0).len, "naïve a0".len());
    let session = SessionHandle::derive(HEADER.topic, &harness(), "s");
    assert_eq!(
        meta(&a0).session,
        Some(Printed(hex::encode(session.0)[..8].to_owned()))
    );
    assert_eq!(
        index.docs_of(&named).unwrap(),
        [
            Some(vec![meta(&a0), meta(&a1)]),
            Some(Vec::new()),
            None,
            Some(vec![meta(&c0)]),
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
    let full = Parsed {
        id: id(1, 0),
        key: DocKey::Line {
            stream,
            digest: Digest::of(b"line"),
        },
        ts: Some(Timestamp(-1_700_000_000_123)),
        harness: harness(),
        session: Some("5f0e-session".to_owned()),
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
    docs.extend(kinds.iter().zip(1..).map(|(&kind, n)| Parsed {
        kind,
        ..doc(1, n, "plain", "")
    }));
    docs.push(Parsed {
        key: DocKey::Stub(Digest::of(b"long line")),
        ..doc(1, 6, "", "stub")
    });
    apply(index, 1, docs.clone());
    let stored = all(index);
    assert_eq!(stored, held(&docs));
    assert_eq!(
        stored[0].session,
        Some(SessionHandle::derive(
            HEADER.topic,
            &harness(),
            "5f0e-session"
        ))
    );
    assert_eq!(
        stored[0].subagent,
        Some(SubagentHandle::derive(
            HEADER.topic,
            &harness(),
            "5f0e-session",
            "a1b2"
        ))
    );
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
    let line = |lsn, path: &str, text: &str| Parsed {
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
    let stub = |lsn, digest: &[u8], text: &str| Parsed {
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
    let named = Parsed {
        tool: Some("Read".to_owned()),
        ..output(2, "o1", "x")
    };
    apply(index, 2, vec![call(1, "c1", "x", "Bash"), named]);
    assert_eq!(tools(index)[1], Some("Read".to_owned()));
}

pub fn tool_output_without_its_call_has_no_tool(index: &mut dyn IndexWrite) {
    reset(index);
    let no_call = Parsed {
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
        topic: TopicId([8; 16]),
        parsers: 2,
    };
    index.reset(header).unwrap();
    assert_eq!(index.header().unwrap(), Some(header));
    assert_eq!(position(index).lsn, Lsn(0));
    assert_eq!(all(index), []);
    apply(index, 1, vec![doc(1, 0, "a", "again")]);
    assert_eq!(texts(index), ["again"]);
}

fn sessions(index: &dyn IndexWrite) -> Vec<Option<SessionHandle>> {
    all(index).into_iter().map(|doc| doc.session).collect()
}

fn session_handle(session: &str) -> SessionHandle {
    SessionHandle::derive(HEADER.topic, &harness(), session)
}

fn subagent_handle(session: &str, agent: &str) -> SubagentHandle {
    SubagentHandle::derive(HEADER.topic, &harness(), session, agent)
}

fn assert_all_named(index: &dyn IndexWrite) {
    assert_eq!(index.unnamed().unwrap(), Unnamed::default());
}

pub fn handles_differ_by_topic_and_harness_and_survive_a_rebuild(index: &mut dyn IndexWrite) {
    let other = Harness::from("other");
    let docs = [
        doc(1, 0, "a", "words").of("s", Some("a")),
        Parsed {
            harness: other.clone(),
            ..doc(2, 0, "b", "other").of("s", Some("a"))
        },
    ];
    reset(index);
    apply(index, 2, &docs);
    let built = all(index);
    assert_eq!(built, held(&docs));
    assert_eq!(built[0].session, Some(session_handle("s")));
    assert_eq!(
        built[1].session,
        Some(SessionHandle::derive(HEADER.topic, &other, "s"))
    );
    assert_ne!(built[0].session, built[1].session);
    assert_ne!(built[0].subagent, built[1].subagent);
    reset(index);
    apply(index, 2, &docs);
    assert_eq!(all(index), built);
    let elsewhere = Header {
        topic: TopicId([9; 16]),
        ..HEADER
    };
    index.reset(elsewhere).unwrap();
    apply(index, 2, &docs);
    let moved = all(index);
    assert_eq!(
        moved[0].session,
        Some(SessionHandle::derive(elsewhere.topic, &harness(), "s"))
    );
    assert_ne!(moved[0].session, built[0].session);
    assert_ne!(moved[0].subagent, built[0].subagent);
    assert_all_named(index);
}

pub fn a_doc_without_a_session_names_no_subagent(index: &mut dyn IndexWrite) {
    reset(index);
    let orphan = Parsed {
        agent: Some("a".to_owned()),
        ..doc(1, 0, "a", "no session")
    };
    apply(index, 1, [orphan]);
    let [stored] = &all(index)[..] else {
        panic!("one doc");
    };
    assert_eq!((stored.session, stored.subagent), (None, None));
    assert_all_named(index);
}

pub fn docs_make_the_rows_they_name_and_copies_make_none(index: &mut dyn IndexWrite) {
    reset(index);
    apply(
        index,
        2,
        [
            doc(1, 0, "a", "first").of("s", Some("a")),
            doc(2, 0, "a", "copy").of("t", Some("b")),
        ],
    );
    assert_eq!(
        index.session(session_handle("s")).unwrap(),
        Some(SessionRow {
            harness: harness(),
            session: "s".to_owned()
        })
    );
    assert_eq!(
        index.subagent(subagent_handle("s", "a")).unwrap(),
        Some(SubagentRow {
            session: session_handle("s"),
            agent: "a".to_owned()
        })
    );
    assert_eq!(index.session(session_handle("t")).unwrap(), None);
    assert_eq!(index.subagent(subagent_handle("t", "b")).unwrap(), None);
    assert_eq!(index.subagent(subagent_handle("s", "b")).unwrap(), None);
    assert_all_named(index);
}

pub fn a_rewind_drops_exactly_the_rows_no_doc_left_names(index: &mut dyn IndexWrite) {
    reset(index);
    apply(index, 1, [doc(1, 0, "a", "one").of("s", Some("a"))]);
    apply(
        index,
        3,
        [
            doc(2, 0, "b", "two").of("s", Some("b")),
            doc(2, 1, "b", "three").of("s", Some("a")),
            doc(3, 0, "c", "four").of("t", None),
        ],
    );
    index.rewind(Lsn(1)).unwrap();
    assert!(index.session(session_handle("s")).unwrap().is_some());
    assert!(index.subagent(subagent_handle("s", "a")).unwrap().is_some());
    assert_eq!(index.subagent(subagent_handle("s", "b")).unwrap(), None);
    assert_eq!(index.session(session_handle("t")).unwrap(), None);
    assert_all_named(index);
    index.rewind(Lsn(0)).unwrap();
    assert_eq!(index.session(session_handle("s")).unwrap(), None);
    assert_eq!(index.subagent(subagent_handle("s", "a")).unwrap(), None);
    assert_all_named(index);
    apply(index, 1, [doc(1, 0, "c", "again").of("t", None)]);
    assert!(index.session(session_handle("t")).unwrap().is_some());
    assert_eq!(sessions(index), [Some(session_handle("t"))]);
    assert_all_named(index);
}

pub fn a_reset_empties_the_rows(index: &mut dyn IndexWrite) {
    reset(index);
    apply(index, 1, [doc(1, 0, "a", "one").of("s", Some("a"))]);
    reset(index);
    assert_eq!(index.session(session_handle("s")).unwrap(), None);
    assert_eq!(index.subagent(subagent_handle("s", "a")).unwrap(), None);
    assert_all_named(index);
}

/// Two sessions whose handles share their first 8 digits, `08af2042`, under
/// [`HEADER`] and [`harness`]: found by search outside this code.
pub const CROWDED: [&str; 2] = ["s42794", "s57407"];

/// Two subagents of session `s` whose handles share their first 8 digits,
/// `c67efd92`.
pub const CROWDED_AGENTS: [&str; 2] = ["s22160", "s46722"];

pub fn sessions_starting_a_prefix_come_in_handle_order(index: &mut dyn IndexWrite) {
    reset(index);
    let names = ["s1", "s2", "s3", "s4", CROWDED[0], CROWDED[1]];
    let docs: Vec<Parsed> = (1..)
        .zip(names)
        .map(|(lsn, session)| doc(lsn, 0, session, "text").of(session, None))
        .collect();
    apply(index, 6, &docs);
    let mut handles: Vec<SessionHandle> = names.iter().map(|name| session_handle(name)).collect();
    handles.sort_unstable();
    let starting = |prefix: &str, limit| {
        index
            .sessions_starting(&prefix.parse().unwrap(), limit)
            .unwrap()
    };
    let expected = |prefix: &str, limit| -> Vec<SessionHandle> {
        let prefix = prefix.to_ascii_lowercase();
        handles
            .iter()
            .filter(|handle| hex::encode(handle.0).starts_with(&prefix))
            .take(limit)
            .copied()
            .collect()
    };
    let crowded = hex::encode(session_handle(CROWDED[1]).0);
    let mut prefixes = vec![
        "08af2042".to_owned(),
        "08AF2042".to_owned(),
        crowded[..9].to_owned(),
        crowded.clone(),
        crowded.to_ascii_uppercase(),
        "f".repeat(32),
    ];
    for handle in &handles {
        let digits = hex::encode(handle.0);
        prefixes.extend((1..=5).map(|len| digits[..len].to_owned()));
    }
    for prefix in &prefixes {
        for limit in [0, 1, 2, 6] {
            assert_eq!(
                starting(prefix, limit),
                expected(prefix, limit),
                "{prefix} {limit}"
            );
        }
    }
    assert_eq!(starting("08af2042", 6).len(), 2);
    assert_eq!(starting(&crowded, 6), [session_handle(CROWDED[1])]);
    for digit in "0123456789abcdef".chars() {
        let prefix = digit.to_string();
        assert_eq!(starting(&prefix, 6), expected(&prefix, 6), "{prefix}");
    }
}

pub fn a_handle_prints_one_digit_past_what_it_shares(index: &mut dyn IndexWrite) {
    reset(index);
    apply(
        index,
        3,
        [
            doc(1, 0, "a", "one").of("alone", Some(CROWDED_AGENTS[0])),
            doc(2, 0, "b", "two").of(CROWDED[0], None),
            doc(3, 0, "c", "three").of("s", Some(CROWDED_AGENTS[1])),
        ],
    );
    let printed = |handle: [u8; 16], len: usize| Printed(hex::encode(handle)[..len].to_owned());
    let alone = session_handle("alone");
    assert_eq!(index.printed_session(alone).unwrap(), printed(alone.0, 8));
    let crowded = session_handle(CROWDED[0]);
    assert_eq!(
        index.printed_session(crowded).unwrap(),
        printed(crowded.0, 8)
    );
    let agent = subagent_handle("alone", CROWDED_AGENTS[0]);
    assert_eq!(index.printed_subagent(agent).unwrap(), printed(agent.0, 8));
    let other_agent = subagent_handle("s", CROWDED_AGENTS[1]);
    assert_eq!(
        index.printed_subagent(other_agent).unwrap(),
        printed(other_agent.0, 8)
    );
    apply(
        index,
        5,
        [
            doc(4, 0, "d", "four").of(CROWDED[1], None),
            doc(5, 0, "e", "five").of("s", Some(CROWDED_AGENTS[0])),
        ],
    );
    assert_eq!(
        index.printed_session(crowded).unwrap(),
        printed(crowded.0, 9)
    );
    assert_eq!(
        index.printed_session(session_handle(CROWDED[1])).unwrap(),
        printed(session_handle(CROWDED[1]).0, 9)
    );
    assert_eq!(index.printed_session(alone).unwrap(), printed(alone.0, 8));
    assert_eq!(
        index.printed_subagent(other_agent).unwrap(),
        printed(other_agent.0, 9)
    );
    assert_eq!(
        index
            .printed_subagent(subagent_handle("s", CROWDED_AGENTS[0]))
            .unwrap(),
        printed(subagent_handle("s", CROWDED_AGENTS[0]).0, 9)
    );
    index.rewind(Lsn(3)).unwrap();
    assert_eq!(
        index.printed_session(crowded).unwrap(),
        printed(crowded.0, 8)
    );
}

pub fn the_newest_doc_of_a_session_is_last_in_time_order(index: &mut dyn IndexWrite) {
    reset(index);
    let dated = |lsn, ts: Option<i64>, session| Parsed {
        ts: ts.map(Timestamp),
        ..doc(lsn, 0, &format!("r{lsn}"), &format!("doc {lsn}")).of(session, None)
    };
    let docs = [
        dated(1, Some(50), "s"),
        dated(2, None, "s"),
        dated(3, Some(50), "s"),
        dated(4, Some(10), "s"),
        dated(5, Some(90), "t"),
    ];
    apply(index, 5, &docs);
    let newest =
        |index: &dyn IndexWrite, session| index.newest_of(session_handle(session)).unwrap();
    assert_eq!(newest(index, "s"), docs[2].doc(HEADER.topic));
    assert_eq!(newest(index, "t"), docs[4].doc(HEADER.topic));
    apply(index, 6, [dated(6, None, "u")]);
    assert_eq!(newest(index, "u").id, id(6, 0));
    assert!(index.newest_of(session_handle("v")).is_err());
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
/// kind is `call`, `output` or anything else for `Other`. A key of
/// `key@session` or `key@session/agent` names the doc's session and agent.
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
        let (key, ids) = key
            .split_once('@')
            .map_or((key, None), |(key, ids)| (key, Some(ids)));
        let (session, agent) = match ids.map(|ids| ids.split_once('/')) {
            None => (None, None),
            Some(None) => (ids, None),
            Some(Some((session, agent))) => (Some(session), Some(agent)),
        };
        out.push(DocRef {
            id: DocId {
                lsn: entry.lsn,
                n: 0,
            },
            key: KeyRef::Record(key),
            ts: None,
            harness: &entry.harness,
            session,
            agent,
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
            harness: &entry.harness,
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
            Parsed {
                key: line.clone(),
                ..doc(2, 1, "", "line")
            },
            Parsed {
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
    let untooled = Parsed {
        tool: None,
        ..call(3, "c3", "y", "")
    };
    apply(
        index,
        3,
        vec![
            output(1, "o1", "x"),
            call(2, "c1", "x", "Bash"),
            Parsed {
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

    fn session(&self, handle: SessionHandle) -> Result<Option<SessionRow>, StorageError> {
        self.call()?;
        self.index.session(handle)
    }

    fn subagent(&self, handle: SubagentHandle) -> Result<Option<SubagentRow>, StorageError> {
        self.call()?;
        self.index.subagent(handle)
    }

    fn unnamed(&self) -> Result<Unnamed, StorageError> {
        self.call()?;
        self.index.unnamed()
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
pub fn holding(log: &MemoryLog, docs: &[Parsed]) -> MemoryIndex {
    let mut index = MemoryIndex::new();
    index
        .reset(Header {
            topic: WORDS_TOPIC,
            parsers: 1,
        })
        .unwrap();
    let entries = log.read(Lsn(1), ReadLimit::UNLIMITED).unwrap();
    index
        .apply(Batch {
            docs: docs.iter().map(Parsed::view).collect(),
            chains: entries.iter().map(|entry| entry.topic_chain).collect(),
        })
        .unwrap();
    index
}
