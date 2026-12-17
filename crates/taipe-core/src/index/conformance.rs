//! Conformance suite for [`IndexWrite`] and
//! [`IndexRead`](super::IndexRead) implementations.
//!
//! Instantiate it with [`index_conformance!`](crate::index_conformance),
//! passing an expression that returns an empty index.

#![allow(clippy::missing_panics_doc, reason = "test cases assert")]

use super::{
    Batch, Bump, Checkpoint, Doc, DocId, DocKey, DocMeta, DocRef, EntryDocs, EntryResolution,
    Header, IndexRead, IndexWrite, Indexer, KeyRef, Kind, Link, LinkRef, MemoryIndex, Parser,
    Parsers, Printed, Recovery, RefPrefix, SessionHandle, SessionRow, Skips, Step, Timestamp,
    Watch, Yielded,
};
use crate::log::conformance::{MIB, push, stream};
use crate::log::{
    Digest, Entry, Harness, IdentityId, Kept, LogRead, Lsn, MemoryLog, ReadLimit, StorageError,
    StreamId, TopicId, TrainError, Trainable,
};
use crate::search::{Candidate, MAX_CANDIDATES};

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
            docs_of_reports_each_doc_s_length_and_whether_it_is_truncated,
            texts_of_gives_the_texts_of_an_entry_held_as_named,
            docs_keep_every_field,
            first_copy_of_a_record_wins,
            copies_differ_by_n,
            line_keys_are_per_stream,
            stub_keys_span_streams,
            tool_output_takes_the_tool_of_its_call,
            tool_output_keeps_its_own_tool,
            tool_output_without_its_call_has_no_tool,
            outputs_take_the_tool_of_their_own_session_s_call,
            an_output_without_a_session_takes_no_tool_from_a_call,
            an_output_before_its_call_prints_its_tool_once_the_call_is_stored,
            a_tool_stored_from_a_call_is_the_one_printed_after_a_rewind_and_a_rebuild,
            an_offered_entry_prints_the_tool_of_its_output_s_call,
            first_call_gives_the_tool,
            copy_of_finds_the_first_copy_stored,
            first_call_finds_the_first_tool_call_of_its_session,
            rewind_drops_docs_and_checkpoints_past_it,
            rewind_frees_the_keys_it_drops,
            rewind_to_position_changes_nothing,
            reset_empties_the_index,
            handles_differ_by_topic_and_harness_and_survive_a_rebuild,
            a_doc_without_a_session_has_no_stored_main_session,
            a_doc_stores_the_main_session_its_entry_states_or_else_its_own,
            docs_make_the_rows_they_name_and_copies_make_none,
            a_rewind_drops_exactly_the_rows_no_doc_left_names,
            a_reset_empties_the_rows,
            sessions_starting_a_prefix_come_in_handle_order,
            a_handle_prints_one_digit_past_what_it_shares,
            the_newest_doc_of_a_session_is_last_in_time_order,
            the_newest_doc_of_a_session_may_be_one_it_is_the_main_session_of,
            the_first_link_stated_for_a_child_is_kept_with_its_lsn,
            a_link_from_a_session_to_itself_is_not_stored_nor_counts_as_first,
            a_link_stated_by_an_entry_without_docs_is_stored_and_makes_no_row,
            a_link_after_its_childs_docs_changes_no_doc,
            a_rewind_drops_the_links_past_it_and_a_later_statement_is_stored,
            a_reset_drops_every_link,
            children_lists_the_links_naming_a_parent,
            docs_of_session_gives_its_own_docs_up_to_a_position,
            entries_starting_a_prefix_come_in_the_order_of_their_keys,
            an_entry_reference_prints_one_letter_past_what_it_shares,
            an_entry_prefix_resolves_to_one_none_or_candidates,
            a_prefix_of_six_entries_has_more_and_of_five_has_not,
            a_rolled_back_entry_s_prefix_names_only_an_entry_stored_since,
            resolving_reads_one_matching_entry_more_than_it_offers,
            a_new_index_has_nothing_trainable,
            each_doc_stored_adds_its_text_up_to_the_cap,
            training_on_too_small_a_sample_is_refused,
            training_records_the_trainable_bytes_it_was_trained_at,
            a_sample_takes_the_newest_docs_that_add_to_the_total,
            a_training_with_nothing_applied_since_trains_nothing,
            docs_applied_before_and_after_trainings_read_back,
            a_rewind_subtracts_its_docs_and_drops_the_trainings_past_them,
            a_reset_drops_every_training,
            a_skipped_training_is_kept_until_a_training,
            a_rewind_and_a_reset_clear_the_skipped_training,
            an_index_without_a_header_keeps_no_skipped_training,
        );
        $crate::index_conformance!(@panics $new;
            apply_before_reset_panics => "apply before reset",
            apply_at_the_position_panics => "batch does not advance the index",
            apply_with_docs_out_of_order_panics => "docs out of order",
            apply_with_doc_at_the_position_panics => "docs out of order",
            apply_with_doc_past_the_batch_panics => "doc past the batch",
            apply_with_links_out_of_order_panics => "links out of order",
            apply_with_a_link_at_the_position_panics => "links out of order",
            apply_with_a_link_past_the_batch_panics => "link past the batch",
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

pub const LINE_CEILING: u64 = 1 << 20;

pub const HEADER: Header = Header {
    topic: TopicId([7; 16]),
    parsers: 1,
    line_ceiling: LINE_CEILING,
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
    pub main: Option<String>,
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
            main: self.main.as_deref(),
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

    /// Returns the doc of `session`, whose entry states `main` as its main
    /// session if it is `Some`.
    #[must_use]
    pub fn of(self, session: &str, main: Option<&str>) -> Self {
        Self {
            session: Some(session.to_owned()),
            main: main.map(str::to_owned),
            ..self
        }
    }
}

/// A parent link as a parser states it, owning its fields, to build batches
/// from.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct ParsedLink {
    pub lsn: Lsn,
    pub harness: Harness,
    pub child: String,
    pub parent: String,
}

impl ParsedLink {
    #[must_use]
    pub fn view(&self) -> LinkRef<'_> {
        LinkRef {
            lsn: self.lsn,
            harness: &self.harness,
            child: &self.child,
            parent: &self.parent,
        }
    }
}

/// Returns the link the entry at `lsn` states from `child` to `parent`,
/// under [`harness`].
#[must_use]
pub fn link(lsn: u64, child: &str, parent: &str) -> ParsedLink {
    ParsedLink {
        lsn: Lsn(lsn),
        harness: harness(),
        child: child.to_owned(),
        parent: parent.to_owned(),
    }
}

/// Returns the link from `child` to `parent` as the index of [`HEADER`]'s
/// topic holds it, stated at `lsn`.
#[must_use]
pub fn held_link(lsn: u64, child: &str, parent: &str) -> Link {
    link(lsn, child, parent)
        .view()
        .to_link(HEADER.topic)
        .expect("a link between two sessions")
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
        main: None,
        kind: Kind::Other,
        tool: None,
        call: None,
        text: text.to_owned(),
        truncated: false,
    }
}

/// Returns a [`Kind::ToolCall`] doc of session `s`.
#[must_use]
pub fn call(lsn: u64, key: &str, call: &str, tool: &str) -> Parsed {
    Parsed {
        kind: Kind::ToolCall,
        call: Some(call.to_owned()),
        tool: Some(tool.to_owned()),
        ..doc(lsn, 0, key, "call").of("s", None)
    }
}

/// Returns a [`Kind::ToolOutput`] doc of session `s` that names no tool.
#[must_use]
pub fn output(lsn: u64, key: &str, call: &str) -> Parsed {
    Parsed {
        kind: Kind::ToolOutput,
        call: Some(call.to_owned()),
        ..doc(lsn, 0, key, "output").of("s", None)
    }
}

/// Applies `docs` with a [`checkpoint`] at every LSN past the position up to
/// `upto`.
///
/// # Panics
///
/// Panics if the index fails.
pub fn apply(index: &mut dyn IndexWrite, upto: u64, docs: impl AsRef<[Parsed]>) {
    apply_links(index, upto, docs, []);
}

/// Applies `docs` and `links` with a [`checkpoint`] at every LSN past the
/// position up to `upto`.
///
/// # Panics
///
/// Panics if the index fails.
pub fn apply_links(
    index: &mut dyn IndexWrite,
    upto: u64,
    docs: impl AsRef<[Parsed]>,
    links: impl AsRef<[ParsedLink]>,
) {
    let position = index.position().expect("position").lsn;
    index
        .apply(Batch {
            docs: docs.as_ref().iter().map(Parsed::view).collect(),
            links: links.as_ref().iter().map(ParsedLink::view).collect(),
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
    let held = |lsn: u64, docs| {
        Some(EntryDocs {
            reference: Printed(letters(&checkpoint(lsn).topic_chain)[..8].to_owned()),
            docs,
        })
    };
    assert_eq!(meta(&a0).len, "naïve a0".len());
    let session = SessionHandle::derive(HEADER.topic, &harness(), "s");
    assert_eq!(
        meta(&a0).session,
        Some(Printed(hex::encode(session.0)[..8].to_owned()))
    );
    assert_eq!(
        index.docs_of(&named).unwrap(),
        [
            held(1, vec![meta(&a0), meta(&a1)]),
            held(2, Vec::new()),
            None,
            held(3, vec![meta(&c0)]),
            None,
            None
        ]
    );
}

pub fn docs_of_reports_each_doc_s_length_and_whether_it_is_truncated(index: &mut dyn IndexWrite) {
    reset(index);
    let docs = [
        Parsed {
            truncated: true,
            ..doc(1, 0, "a", "the start\nthe end")
        },
        doc(1, 1, "a", "whole"),
    ];
    apply(index, 1, &docs);
    let mut reference = MemoryIndex::new();
    reset(&mut reference);
    apply(&mut reference, 1, &docs);
    let metas: Vec<DocMeta> = docs
        .iter()
        .map(|parsed| parsed.doc(HEADER.topic).meta(&reference).unwrap())
        .collect();
    assert_eq!(
        metas
            .iter()
            .map(|meta| (meta.len, meta.truncated))
            .collect::<Vec<_>>(),
        [(17, true), (5, false)]
    );
    let held = index.docs_of(&[checkpoint(1)]).unwrap();
    assert_eq!(held[0].as_ref().map(|entry| &entry.docs), Some(&metas));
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
        main: Some("5f0e-main".to_owned()),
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
        stored[0].main,
        Some(SessionHandle::derive(HEADER.topic, &harness(), "5f0e-main"))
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
            stream: StreamId::new(IdentityId([1; 16]), path.to_owned()),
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

pub fn outputs_take_the_tool_of_their_own_session_s_call(index: &mut dyn IndexWrite) {
    reset(index);
    apply(
        index,
        5,
        vec![
            call(1, "c1", "x", "Bash"),
            call(2, "c2", "x", "Read").of("t", None),
            output(3, "o1", "x").of("t", None),
            output(4, "o2", "x"),
            output(5, "o3", "x").of("u", None),
        ],
    );
    assert_eq!(
        tools(index)[2..],
        [Some("Read".to_owned()), Some("Bash".to_owned()), None]
    );
}

pub fn an_output_without_a_session_takes_no_tool_from_a_call(index: &mut dyn IndexWrite) {
    reset(index);
    let sessionless = |parsed: Parsed| Parsed {
        session: None,
        ..parsed
    };
    let named = Parsed {
        tool: Some("Read".to_owned()),
        ..sessionless(output(3, "o2", "x"))
    };
    apply(
        index,
        3,
        vec![
            sessionless(call(1, "c1", "x", "Bash")),
            sessionless(output(2, "o1", "x")),
            named,
        ],
    );
    assert_eq!(
        tools(index),
        [Some("Bash".to_owned()), None, Some("Read".to_owned())]
    );
}

pub fn an_output_before_its_call_prints_its_tool_once_the_call_is_stored(
    index: &mut dyn IndexWrite,
) {
    reset(index);
    apply(index, 1, vec![output(1, "o1", "x")]);
    let printed = |index: &dyn IndexWrite| {
        index.docs_of(&[checkpoint(1)]).unwrap()[0]
            .as_ref()
            .unwrap()
            .docs[0]
            .tool
            .clone()
    };
    assert_eq!(printed(index), None);
    apply(index, 2, vec![call(2, "c1", "x", "Bash")]);
    let stored = all(index).remove(0);
    assert_eq!(stored.tool, None);
    assert_eq!(printed(index), Some("Bash".to_owned()));
    assert_eq!(stored.printed_tool(index, Lsn(1)).unwrap(), None);
    assert_eq!(
        stored.printed_tool(index, Lsn(2)).unwrap(),
        Some("Bash".to_owned())
    );
}

pub fn a_tool_stored_from_a_call_is_the_one_printed_after_a_rewind_and_a_rebuild(
    index: &mut dyn IndexWrite,
) {
    let batches = [
        vec![
            call(1, "c1", "x", "Bash"),
            call(2, "c2", "x", "Read").of("t", None),
        ],
        vec![output(3, "o1", "x"), output(4, "o2", "x").of("t", None)],
        vec![
            call(5, "c3", "x", "Edit"),
            call(6, "c4", "y", "Grep"),
            output(7, "o3", "y"),
        ],
    ];
    let joined = |index: &dyn IndexWrite| {
        let outputs: Vec<Doc> = all(index)
            .into_iter()
            .filter(|doc| doc.kind == Kind::ToolOutput)
            .collect();
        for doc in &outputs {
            let call = index
                .first_call(doc.session.unwrap(), doc.call.as_deref().unwrap(), Lsn::MAX)
                .unwrap();
            assert_eq!(call.and_then(|(_, tool)| tool), doc.tool, "{doc:?}");
        }
        outputs.into_iter().map(|doc| doc.tool).collect::<Vec<_>>()
    };
    reset(index);
    for (upto, batch) in [2, 4, 7].into_iter().zip(&batches) {
        apply(index, upto, batch);
    }
    let built = all(index);
    let entries = [checkpoint(3), checkpoint(4), checkpoint(7)];
    let printed = index.docs_of(&entries).unwrap();
    let printed_tools: Vec<_> = (printed.iter())
        .map(|held| held.as_ref().unwrap().docs.last().unwrap().tool.as_deref())
        .collect();
    assert_eq!(printed_tools, [Some("Bash"), Some("Read"), Some("Grep")]);
    assert_eq!(
        joined(index),
        [
            Some("Bash".to_owned()),
            Some("Read".to_owned()),
            Some("Grep".to_owned())
        ]
    );
    index.rewind(Lsn(5)).unwrap();
    assert_eq!(
        joined(index),
        [Some("Bash".to_owned()), Some("Read".to_owned())]
    );
    apply(
        index,
        7,
        vec![call(6, "c5", "y", "Find"), output(7, "o4", "y")],
    );
    assert_eq!(
        joined(index),
        [
            Some("Bash".to_owned()),
            Some("Read".to_owned()),
            Some("Find".to_owned())
        ]
    );
    reset(index);
    for (upto, batch) in [2, 4, 7].into_iter().zip(&batches) {
        apply(index, upto, batch);
    }
    assert_eq!(all(index), built);
    assert_eq!(index.docs_of(&entries).unwrap(), printed);
}

pub fn an_offered_entry_prints_the_tool_of_its_output_s_call(index: &mut dyn IndexWrite) {
    reset(index);
    let chains = crafted();
    apply_chains(index, &chains[..1], [output(1, "o1", "x")]);
    apply_chains(index, &chains[1..2], [call(2, "c1", "x", "Bash")]);
    let EntryResolution::Many { candidates, .. } = index
        .resolve_entry(&letters(&chains[0])[..9].parse().unwrap())
        .unwrap()
    else {
        panic!("two entries share the prefix");
    };
    let tools: Vec<_> = candidates.into_iter().map(|c| (c.kind, c.tool)).collect();
    assert_eq!(
        tools,
        [
            (Kind::ToolOutput, Some("Bash".to_owned())),
            (Kind::ToolCall, Some("Bash".to_owned()))
        ]
    );
    assert_eq!(all(index)[0].tool, None);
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
        line_ceiling: LINE_CEILING,
    };
    index.reset(header).unwrap();
    assert_eq!(index.header().unwrap(), Some(header));
    assert_eq!(position(index).lsn, Lsn(0));
    assert_eq!(all(index), []);
    apply(index, 1, vec![doc(1, 0, "a", "again")]);
    assert_eq!(texts(index), ["again"]);
}

fn prose(first: u64, count: u64) -> Vec<Parsed> {
    (first..first + count)
        .map(|lsn| {
            let text = format!(
                "step {lsn}: ran `cargo test` in /home/a/{} and {}",
                lsn % 13,
                "lorem ipsum dolor ".repeat(usize::try_from(lsn % 17).unwrap() + 12),
            );
            doc(lsn, 0, &format!("p{lsn}"), &text)
        })
        .collect()
}

fn added(docs: &[Parsed]) -> u64 {
    docs.iter()
        .map(|doc| Doc::trainable(doc.text.len() as u64, doc.truncated))
        .sum()
}

/// Applies `docs`, each an entry of its own, and returns what they add to
/// the trainable bytes.
fn apply_prose(index: &mut dyn IndexWrite, docs: &[Parsed]) -> u64 {
    let upto = docs.last().expect("docs").id.lsn.0;
    apply(index, upto, docs);
    added(docs)
}

fn trainable(index: &dyn IndexWrite) -> Trainable {
    index.trainable().expect("trainable")
}

pub fn a_new_index_has_nothing_trainable(index: &mut dyn IndexWrite) {
    assert_eq!(trainable(index), Trainable::default());
    reset(index);
    assert_eq!(trainable(index), Trainable::default());
}

pub fn each_doc_stored_adds_its_text_up_to_the_cap(index: &mut dyn IndexWrite) {
    reset(index);
    let wide = "x".repeat(40 << 10);
    apply(
        index,
        4,
        vec![
            doc(1, 0, "a", "one"),
            doc(2, 0, "b", &wide),
            Parsed {
                truncated: true,
                ..doc(3, 0, "c", &wide)
            },
            doc(4, 0, "a", "a copy, not stored"),
            doc(4, 1, "d", "é"),
        ],
    );
    assert_eq!(
        trainable(index),
        Trainable {
            bytes: 3 + Kept::TRAINABLE_PREFIX + 2,
            trained: 0
        }
    );
}

pub fn training_on_too_small_a_sample_is_refused(index: &mut dyn IndexWrite) {
    reset(index);
    apply_prose(index, &prose(1, 10));
    assert!(matches!(
        index.train(2 * MIB),
        Err(TrainError::TooSmall { items: 10, .. })
    ));
    let wide = "x".repeat(20 << 10);
    let docs: Vec<Parsed> = (11..17)
        .map(|lsn| doc(lsn, 0, &format!("w{lsn}"), &wide))
        .collect();
    apply_prose(index, &docs);
    assert!(matches!(
        index.train(Kept::TRAINABLE_PREFIX * 6),
        Err(TrainError::TooSmall { items: 6, .. })
    ));
    assert_eq!(trainable(index).trained, 0);
}

pub fn training_records_the_trainable_bytes_it_was_trained_at(index: &mut dyn IndexWrite) {
    reset(index);
    let bytes = apply_prose(index, &prose(1, 400));
    let trained = index.train(2 * MIB).expect("train").expect("trained");
    assert_eq!(trained.trained, bytes);
    assert_eq!(trained.items, 400);
    assert_eq!(trained.sample, bytes);
    assert_eq!(
        trainable(index),
        Trainable {
            bytes,
            trained: bytes
        }
    );
}

pub fn a_sample_takes_the_newest_docs_that_add_to_the_total(index: &mut dyn IndexWrite) {
    reset(index);
    let docs: Vec<Parsed> = prose(1, 400)
        .into_iter()
        .map(|doc| Parsed {
            truncated: doc.id.lsn.0 % 3 == 0,
            ..doc
        })
        .collect();
    apply_prose(index, &docs);
    let budget = 80 << 10;
    let trained = index.train(budget).expect("train").expect("trained");
    let mut left = budget;
    let newest = docs
        .iter()
        .rev()
        .filter(|doc| !doc.truncated)
        .take_while(|doc| {
            let taken = left > 0;
            left = left.saturating_sub(doc.text.len() as u64);
            taken
        })
        .count();
    assert_eq!(trained.sample, budget);
    assert_eq!(trained.items, newest as u64);
}

pub fn a_training_with_nothing_applied_since_trains_nothing(index: &mut dyn IndexWrite) {
    reset(index);
    apply_prose(index, &prose(1, 400));
    index.train(2 * MIB).unwrap().expect("trained");
    assert_eq!(index.train(2 * MIB).unwrap(), None);
    apply(
        index,
        401,
        vec![Parsed {
            truncated: true,
            ..doc(401, 0, "t", "adds nothing")
        }],
    );
    assert_eq!(index.train(2 * MIB).unwrap(), None);
}

pub fn docs_applied_before_and_after_trainings_read_back(index: &mut dyn IndexWrite) {
    reset(index);
    let mut docs = prose(1, 400);
    apply_prose(index, &docs);
    index.train(2 * MIB).unwrap().expect("trained");
    let later = prose(401, 400);
    apply_prose(index, &later);
    index.train(2 * MIB).unwrap().expect("trained");
    let last = prose(801, 10);
    apply_prose(index, &last);
    docs.extend(later);
    docs.extend(last);
    assert_eq!(all(index), held(&docs));
}

pub fn a_rewind_subtracts_its_docs_and_drops_the_trainings_past_them(index: &mut dyn IndexWrite) {
    reset(index);
    let first = prose(1, 400);
    let at_first = apply_prose(index, &first);
    index.train(2 * MIB).unwrap().expect("trained");
    let second = prose(401, 400);
    let at_second = at_first + apply_prose(index, &second);
    index.train(2 * MIB).unwrap().expect("trained");
    apply_prose(index, &prose(801, 10));

    index.rewind(Lsn(800)).unwrap();
    assert_eq!(
        trainable(index),
        Trainable {
            bytes: at_second,
            trained: at_second
        }
    );
    index.rewind(Lsn(600)).unwrap();
    let left = at_first + added(&second[..200]);
    assert_eq!(
        trainable(index),
        Trainable {
            bytes: left,
            trained: at_first
        }
    );
    let again = index.train(2 * MIB).unwrap().expect("trained");
    assert_eq!(again.trained, left);
    index.rewind(Lsn(400)).unwrap();
    assert_eq!(
        trainable(index),
        Trainable {
            bytes: at_first,
            trained: at_first
        }
    );
    assert_eq!(index.train(2 * MIB).unwrap(), None);
    let after = prose(401, 10);
    apply_prose(index, &after);
    let mut docs = first;
    docs.extend(after);
    assert_eq!(all(index), held(&docs));
}

fn skipped_training(index: &dyn IndexWrite) -> Option<u64> {
    index.skipped_training().expect("skipped training")
}

pub fn a_skipped_training_is_kept_until_a_training(index: &mut dyn IndexWrite) {
    reset(index);
    assert_eq!(skipped_training(index), None);
    let bytes = apply_prose(index, &prose(1, 400));
    index.skip_training(bytes).expect("skip");
    assert_eq!(skipped_training(index), Some(bytes));
    index.skip_training(bytes - 1).expect("skip");
    assert_eq!(skipped_training(index), Some(bytes - 1), "replaced");
    apply_prose(index, &prose(401, 10));
    assert_eq!(skipped_training(index), Some(bytes - 1));
    index.train(2 * MIB).unwrap().expect("trained");
    assert_eq!(skipped_training(index), None);
}

pub fn a_rewind_and_a_reset_clear_the_skipped_training(index: &mut dyn IndexWrite) {
    reset(index);
    apply_prose(index, &prose(1, 10));
    index.skip_training(7).expect("skip");
    index.rewind(Lsn(10)).unwrap();
    assert_eq!(skipped_training(index), None, "a rewind to the position");
    index.skip_training(7).expect("skip");
    reset(index);
    assert_eq!(skipped_training(index), None);
}

pub fn an_index_without_a_header_keeps_no_skipped_training(index: &mut dyn IndexWrite) {
    index.skip_training(7).expect("skip");
    assert_eq!(skipped_training(index), None);
    assert_eq!(index.header().expect("header"), None);
}

pub fn a_reset_drops_every_training(index: &mut dyn IndexWrite) {
    reset(index);
    apply_prose(index, &prose(1, 400));
    index.train(2 * MIB).unwrap().expect("trained");
    reset(index);
    assert_eq!(trainable(index), Trainable::default());
    let docs = prose(1, 10);
    let bytes = apply_prose(index, &docs);
    assert_eq!(trainable(index).bytes, bytes);
    assert_eq!(all(index), held(&docs));
}

fn sessions(index: &dyn IndexWrite) -> Vec<Option<SessionHandle>> {
    all(index).into_iter().map(|doc| doc.session).collect()
}

fn session_handle(session: &str) -> SessionHandle {
    SessionHandle::derive(HEADER.topic, &harness(), session)
}

fn assert_all_named(index: &dyn IndexWrite) {
    assert_eq!(index.unnamed().unwrap(), []);
}

pub fn handles_differ_by_topic_and_harness_and_survive_a_rebuild(index: &mut dyn IndexWrite) {
    let other = Harness::from("other");
    let docs = [
        doc(1, 0, "a", "words").of("s", Some("m")),
        Parsed {
            harness: other.clone(),
            ..doc(2, 0, "b", "other").of("s", Some("m"))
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
    assert_ne!(built[0].main, built[1].main);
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
    assert_ne!(moved[0].main, built[0].main);
    assert_all_named(index);
}

pub fn a_doc_without_a_session_has_no_stored_main_session(index: &mut dyn IndexWrite) {
    reset(index);
    let orphan = Parsed {
        main: Some("m".to_owned()),
        ..doc(1, 0, "a", "no session")
    };
    apply(index, 1, [orphan]);
    let [stored] = &all(index)[..] else {
        panic!("one doc");
    };
    assert_eq!((stored.session, stored.main), (None, None));
    assert_eq!(index.session(session_handle("m")).unwrap(), None);
    assert_all_named(index);
}

pub fn a_doc_stores_the_main_session_its_entry_states_or_else_its_own(index: &mut dyn IndexWrite) {
    reset(index);
    let docs = [
        doc(1, 0, "a", "subagent").of("s/a", Some("s")),
        doc(2, 0, "b", "main").of("s", None),
        doc(3, 0, "c", "stated as its own").of("t", Some("t")),
    ];
    apply(index, 3, &docs);
    let mains: Vec<_> = all(index).into_iter().map(|doc| doc.main).collect();
    assert_eq!(
        mains,
        [
            Some(session_handle("s")),
            Some(session_handle("s")),
            Some(session_handle("t"))
        ]
    );
    assert_eq!(
        sessions(index),
        [
            Some(session_handle("s/a")),
            Some(session_handle("s")),
            Some(session_handle("t"))
        ]
    );
    assert_eq!(all(index), held(&docs));
}

pub fn docs_make_the_rows_they_name_and_copies_make_none(index: &mut dyn IndexWrite) {
    reset(index);
    apply(
        index,
        2,
        [
            doc(1, 0, "a", "first").of("s", Some("m")),
            doc(2, 0, "a", "copy").of("t", Some("u")),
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
        index.session(session_handle("m")).unwrap(),
        Some(SessionRow {
            harness: harness(),
            session: "m".to_owned()
        })
    );
    assert_eq!(index.session(session_handle("t")).unwrap(), None);
    assert_eq!(index.session(session_handle("u")).unwrap(), None);
    assert_all_named(index);
}

pub fn a_rewind_drops_exactly_the_rows_no_doc_left_names(index: &mut dyn IndexWrite) {
    reset(index);
    apply(index, 1, [doc(1, 0, "a", "one").of("s", Some("m"))]);
    apply(
        index,
        3,
        [
            doc(2, 0, "b", "two").of("s", Some("n")),
            doc(2, 1, "b", "three").of("m", None),
            doc(3, 0, "c", "four").of("t", None),
        ],
    );
    index.rewind(Lsn(1)).unwrap();
    assert!(index.session(session_handle("s")).unwrap().is_some());
    assert!(index.session(session_handle("m")).unwrap().is_some());
    assert_eq!(index.session(session_handle("n")).unwrap(), None);
    assert_eq!(index.session(session_handle("t")).unwrap(), None);
    assert_all_named(index);
    index.rewind(Lsn(0)).unwrap();
    assert_eq!(index.session(session_handle("s")).unwrap(), None);
    assert_eq!(index.session(session_handle("m")).unwrap(), None);
    assert_all_named(index);
    apply(index, 1, [doc(1, 0, "c", "again").of("t", None)]);
    assert!(index.session(session_handle("t")).unwrap().is_some());
    assert_eq!(sessions(index), [Some(session_handle("t"))]);
    assert_all_named(index);
}

pub fn a_reset_empties_the_rows(index: &mut dyn IndexWrite) {
    reset(index);
    apply(index, 1, [doc(1, 0, "a", "one").of("s", Some("m"))]);
    reset(index);
    assert_eq!(index.session(session_handle("s")).unwrap(), None);
    assert_eq!(index.session(session_handle("m")).unwrap(), None);
    assert_all_named(index);
}

/// Two sessions whose handles share their first 8 digits, `08af2042`, under
/// [`HEADER`] and [`harness`]: found by search outside this code.
pub const CROWDED: [&str; 2] = ["s42794", "s57407"];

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
            doc(1, 0, "a", "one").of("alone", None),
            doc(2, 0, "b", "two").of(CROWDED[0], None),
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
    apply(
        index,
        5,
        [doc(4, 0, "d", "four").of("s/a", Some(CROWDED[1]))],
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

pub fn the_newest_doc_of_a_session_may_be_one_it_is_the_main_session_of(
    index: &mut dyn IndexWrite,
) {
    reset(index);
    let dated = |lsn, ts: i64, session, main| Parsed {
        ts: Some(Timestamp(ts)),
        ..doc(lsn, 0, &format!("r{lsn}"), &format!("doc {lsn}")).of(session, main)
    };
    let docs = [
        dated(1, 50, "s", None),
        dated(2, 90, "s/a", Some("s")),
        dated(3, 70, "s/b", Some("s")),
        dated(4, 20, "m/a", Some("m")),
    ];
    apply(index, 4, &docs);
    let newest =
        |index: &dyn IndexWrite, session| index.newest_of(session_handle(session)).unwrap();
    assert_eq!(newest(index, "s"), docs[1].doc(HEADER.topic));
    assert_eq!(newest(index, "s/b"), docs[2].doc(HEADER.topic));
    assert_eq!(newest(index, "m"), docs[3].doc(HEADER.topic));
    assert_eq!(newest(index, "m/a"), docs[3].doc(HEADER.topic));
}

fn links_of(index: &dyn IndexWrite, children: &[&str]) -> Vec<Option<Link>> {
    children
        .iter()
        .map(|child| index.link(session_handle(child)).unwrap())
        .collect()
}

pub fn the_first_link_stated_for_a_child_is_kept_with_its_lsn(index: &mut dyn IndexWrite) {
    reset(index);
    apply_links(
        index,
        2,
        [],
        [
            link(1, "c", "p"),
            link(1, "d", "p"),
            link(1, "d", "q"),
            link(2, "c", "q"),
            link(2, "e", "c"),
        ],
    );
    apply_links(index, 3, [], [link(3, "e", "p"), link(3, "f", "e")]);
    assert_eq!(
        links_of(index, &["c", "d", "e", "f", "p"]),
        [
            Some(held_link(1, "c", "p")),
            Some(held_link(1, "d", "p")),
            Some(held_link(2, "e", "c")),
            Some(held_link(3, "f", "e")),
            None,
        ]
    );
    let mut first = vec![held_link(1, "c", "p"), held_link(1, "d", "p")];
    first.sort_by_key(|link| link.child);
    assert_eq!(index.links_at(Lsn(1)).unwrap(), first);
    assert_eq!(index.links_at(Lsn(2)).unwrap(), [held_link(2, "e", "c")]);
    assert_eq!(index.links_at(Lsn(3)).unwrap(), [held_link(3, "f", "e")]);
    let other = Harness::from("other");
    apply_links(
        index,
        4,
        [],
        [ParsedLink {
            harness: other.clone(),
            ..link(4, "c", "p")
        }],
    );
    assert_eq!(
        index
            .link(SessionHandle::derive(HEADER.topic, &other, "c"))
            .unwrap(),
        Some(Link {
            child: SessionHandle::derive(HEADER.topic, &other, "c"),
            parent: SessionHandle::derive(HEADER.topic, &other, "p"),
            lsn: Lsn(4),
        })
    );
}

pub fn a_link_from_a_session_to_itself_is_not_stored_nor_counts_as_first(
    index: &mut dyn IndexWrite,
) {
    reset(index);
    apply_links(
        index,
        2,
        [],
        [
            link(1, "c", "c"),
            link(2, "d", "d"),
            link(2, "d", "p"),
            link(2, "c", "q"),
        ],
    );
    assert_eq!(index.links_at(Lsn(1)).unwrap(), []);
    assert_eq!(
        links_of(index, &["c", "d"]),
        [Some(held_link(2, "c", "q")), Some(held_link(2, "d", "p"))]
    );
}

pub fn a_link_stated_by_an_entry_without_docs_is_stored_and_makes_no_row(
    index: &mut dyn IndexWrite,
) {
    reset(index);
    apply_links(index, 2, [doc(1, 0, "a", "elsewhere")], [link(2, "c", "p")]);
    assert_eq!(links_of(index, &["c"]), [Some(held_link(2, "c", "p"))]);
    assert_eq!(index.session(session_handle("c")).unwrap(), None);
    assert_eq!(index.session(session_handle("p")).unwrap(), None);
    assert_all_named(index);
}

pub fn a_link_after_its_childs_docs_changes_no_doc(index: &mut dyn IndexWrite) {
    reset(index);
    let docs = [
        doc(1, 0, "a", "child").of("c", None),
        doc(2, 0, "b", "parent").of("p", None),
    ];
    apply(index, 2, &docs);
    let before = all(index);
    apply_links(index, 3, [], [link(3, "c", "p")]);
    assert_eq!(all(index), before);
    assert_eq!(all(index), held(&docs));
    assert_eq!(before[0].main, Some(session_handle("c")));
    assert_eq!(links_of(index, &["c"]), [Some(held_link(3, "c", "p"))]);
}

pub fn a_rewind_drops_the_links_past_it_and_a_later_statement_is_stored(
    index: &mut dyn IndexWrite,
) {
    reset(index);
    apply_links(index, 1, [], [link(1, "c", "p")]);
    apply_links(index, 3, [], [link(2, "d", "p"), link(3, "e", "d")]);
    index.rewind(Lsn(1)).unwrap();
    assert_eq!(
        links_of(index, &["c", "d", "e"]),
        [Some(held_link(1, "c", "p")), None, None]
    );
    assert_eq!(index.links_at(Lsn(2)).unwrap(), []);
    apply_links(index, 2, [], [link(2, "d", "q")]);
    assert_eq!(links_of(index, &["d"]), [Some(held_link(2, "d", "q"))]);
    index.rewind(Lsn(0)).unwrap();
    assert_eq!(links_of(index, &["c", "d"]), [None, None]);
    apply_links(index, 1, [], [link(1, "c", "q")]);
    assert_eq!(links_of(index, &["c"]), [Some(held_link(1, "c", "q"))]);
}

pub fn a_reset_drops_every_link(index: &mut dyn IndexWrite) {
    reset(index);
    apply_links(index, 1, [], [link(1, "c", "p")]);
    reset(index);
    assert_eq!(links_of(index, &["c"]), [None]);
    assert_eq!(index.links_at(Lsn(1)).unwrap(), []);
}

pub fn children_lists_the_links_naming_a_parent(index: &mut dyn IndexWrite) {
    reset(index);
    let docs = [
        doc(1, 0, "a", "child").of("c", Some("p")),
        doc(2, 0, "b", "other child").of("d", None),
    ];
    apply_links(
        index,
        3,
        &docs,
        [link(1, "c", "p"), link(3, "d", "p"), link(3, "e", "d")],
    );
    apply_links(index, 4, [], [link(4, "f", "p"), link(4, "c", "q")]);
    let children =
        |index: &dyn IndexWrite, parent: &str| index.children(session_handle(parent)).unwrap();
    let mut expected = vec![
        held_link(1, "c", "p"),
        held_link(3, "d", "p"),
        held_link(4, "f", "p"),
    ];
    expected.sort_by_key(|link| link.child);
    assert_eq!(children(index, "p"), expected);
    assert_eq!(children(index, "d"), [held_link(3, "e", "d")]);
    assert_eq!(children(index, "q"), []);
    assert_eq!(children(index, "e"), []);
    assert_eq!(index.session(session_handle("e")).unwrap(), None);
    index.rewind(Lsn(2)).unwrap();
    assert_eq!(children(index, "p"), [held_link(1, "c", "p")]);
    assert_eq!(children(index, "d"), []);
    apply_links(index, 3, [], [link(3, "d", "q")]);
    assert_eq!(children(index, "p"), [held_link(1, "c", "p")]);
    assert_eq!(children(index, "q"), [held_link(3, "d", "q")]);
}

pub fn docs_of_session_gives_its_own_docs_up_to_a_position(index: &mut dyn IndexWrite) {
    reset(index);
    let docs = [
        doc(1, 0, "a", "s one").of("s", None),
        doc(1, 1, "a", "child").of("c", Some("s")),
        doc(2, 0, "b", "none"),
        doc(3, 0, "c", "s three").of("s", Some("m")),
    ];
    apply(index, 3, &docs);
    let of = |session: &str, upto: u64| {
        index
            .docs_of_session(session_handle(session), Lsn(upto))
            .unwrap()
    };
    assert_eq!(of("s", 3), held(&[docs[0].clone(), docs[3].clone()]));
    assert_eq!(of("s", 2), held(&docs[..1]));
    assert_eq!(of("c", 3), held(&docs[1..2]));
    assert_eq!(of("m", 3), []);
}

/// Applies `docs` with a checkpoint at each of `chains`, one for each LSN
/// past the position.
///
/// # Panics
///
/// Panics if the index fails.
pub fn apply_chains(index: &mut dyn IndexWrite, chains: &[Digest], docs: impl AsRef<[Parsed]>) {
    index
        .apply(Batch {
            docs: docs.as_ref().iter().map(Parsed::view).collect(),
            links: Vec::new(),
            chains: chains.to_vec(),
        })
        .expect("apply");
}

/// Returns a topic chain whose hex digits are `start`, then `fill` to the
/// end.
#[must_use]
pub fn chain_of(start: &str, fill: char) -> Digest {
    let digits: String = start
        .chars()
        .chain(std::iter::repeat(fill))
        .take(64)
        .collect();
    let mut bytes = [0; 32];
    hex::decode_to_slice(digits, &mut bytes).expect("hex digits");
    Digest::from_bytes(bytes)
}

/// Returns `chain` in the letters of an entry reference.
#[must_use]
pub fn letters(chain: &Digest) -> String {
    hex::encode(chain.as_bytes())
        .chars()
        .map(|digit| {
            let at = digit.to_digit(16).expect("hex") as usize;
            char::from(b"zyxwvutsrqponmlk"[at])
        })
        .collect()
}

/// Topic chains crafted to share starts, at LSNs 1 to 10. The entry at
/// LSN 4 gets no docs.
fn crafted() -> [Digest; 10] {
    [
        chain_of("0d54d8fca1", '3'),
        chain_of("0d54d8fca2", '3'),
        chain_of("0d54d8fd", '3'),
        chain_of("0d54d8fca1", '4'),
        chain_of("", 'f'),
        chain_of("", '0'),
        chain_of(&"ab".repeat(31), 'c'),
        chain_of(&format!("{}c", "ab".repeat(31)), 'd'),
        chain_of("7700", '1'),
        chain_of("7710", '1'),
    ]
}

/// Applies [`crafted`] chains, each entry but the fourth with one doc, the
/// first with two.
fn apply_crafted(index: &mut dyn IndexWrite) -> [Digest; 10] {
    reset(index);
    let chains = crafted();
    let mut docs = vec![
        Parsed {
            tool: Some("Bash".to_owned()),
            ..doc(1, 0, "a0", &format!("a{}", "é".repeat(150))).of("s", None)
        },
        doc(1, 1, "a1", "second"),
    ];
    for lsn in (2..=10).filter(|&lsn| lsn != 4) {
        docs.push(doc(lsn, 0, &format!("r{lsn}"), &format!("text {lsn}")));
    }
    apply_chains(index, &chains, docs);
    chains
}

pub fn entries_starting_a_prefix_come_in_the_order_of_their_keys(index: &mut dyn IndexWrite) {
    let chains = apply_crafted(index);
    let with_docs: Vec<Checkpoint> = (1..)
        .zip(chains)
        .filter(|&(lsn, _)| lsn != 4)
        .map(|(lsn, topic_chain)| Checkpoint {
            lsn: Lsn(lsn),
            topic_chain,
        })
        .collect();
    let expected = |prefix: &str, limit| -> Vec<Checkpoint> {
        let prefix = prefix.to_ascii_lowercase();
        let mut entries: Vec<Checkpoint> = with_docs
            .iter()
            .filter(|entry| letters(&entry.topic_chain).starts_with(&prefix))
            .copied()
            .collect();
        entries.sort_by_key(|entry| (entry.topic_chain.as_bytes()[..4].to_vec(), entry.lsn));
        entries.truncate(limit);
        entries
    };
    let seed = letters(&HEADER.topic.seed());
    let mut prefixes = vec![seed[..8].to_owned(), seed.clone(), "s".to_owned()];
    for chain in chains {
        let spelled = letters(&chain);
        for len in [1, 2, 3, 7, 8, 9, 10, 63, 64] {
            prefixes.push(spelled[..len].to_owned());
        }
        prefixes.push(spelled[..9].to_ascii_uppercase());
    }
    for prefix in &prefixes {
        for limit in [0, 1, 2, 6] {
            assert_eq!(
                index
                    .entries_starting(&prefix.parse().unwrap(), limit)
                    .unwrap(),
                expected(prefix, limit),
                "{prefix} {limit}"
            );
        }
    }
    for letter in "zyxwvutsrqponmlk".chars() {
        let prefix = letter.to_string();
        assert_eq!(
            index.entries_starting(&prefix.parse().unwrap(), 9).unwrap(),
            expected(&prefix, 9),
            "{prefix}"
        );
    }
    assert_eq!(
        index.entries_starting(&seed.parse().unwrap(), 6).unwrap(),
        Vec::new()
    );
    assert_eq!(
        index
            .entries_starting(&letters(&chains[3]).parse().unwrap(), 6)
            .unwrap(),
        Vec::new()
    );
}

pub fn an_entry_reference_prints_one_letter_past_what_it_shares(index: &mut dyn IndexWrite) {
    let chains = apply_crafted(index);
    let printed = |lsn: usize| {
        index
            .printed_entry(Checkpoint {
                lsn: Lsn(lsn as u64),
                topic_chain: chains[lsn - 1],
            })
            .unwrap()
            .0
    };
    let spelled = |lsn: usize, len: usize| letters(&chains[lsn - 1])[..len].to_owned();
    assert_eq!(printed(1), spelled(1, 10));
    assert_eq!(printed(2), spelled(2, 10));
    assert_eq!(printed(3), spelled(3, 8));
    assert_eq!(printed(4), spelled(4, 11));
    for lsn in [5, 6, 9, 10] {
        assert_eq!(printed(lsn), spelled(lsn, 8), "{lsn}");
    }
    assert_eq!(printed(7), spelled(7, 64));
    assert_eq!(printed(8), spelled(8, 64));
}

pub fn an_entry_prefix_resolves_to_one_none_or_candidates(index: &mut dyn IndexWrite) {
    let chains = apply_crafted(index);
    let resolve = |prefix: &str| index.resolve_entry(&prefix.parse().unwrap()).unwrap();
    let at = |lsn: usize| Checkpoint {
        lsn: Lsn(lsn as u64),
        topic_chain: chains[lsn - 1],
    };
    let spelled = |lsn: usize| letters(&chains[lsn - 1]);
    assert_eq!(resolve("kkk"), EntryResolution::One(at(5)));
    assert_eq!(resolve(&spelled(3)[..8]), EntryResolution::One(at(3)));
    assert_eq!(
        resolve(&spelled(1)[..10].to_ascii_uppercase()),
        EntryResolution::One(at(1))
    );
    let none = EntryResolution::None {
        position: checkpoint_at(index, 10),
    };
    assert_eq!(resolve(&spelled(4)), none);
    assert_eq!(resolve("ywwwwwwww"), none);
    assert_eq!(resolve(&letters(&HEADER.topic.seed())), none);
    let session = SessionHandle::derive(HEADER.topic, &harness(), "s");
    let first = Candidate {
        handle: Printed(spelled(1)[..10].to_owned()),
        ts: None,
        kind: Kind::Other,
        text: format!("a{}", "é".repeat(119)),
        len: 301,
        tool: Some("Bash".to_owned()),
        session: Some(Printed(hex::encode(session.0)[..8].to_owned())),
        opens_cursor: false,
    };
    let second = Candidate {
        handle: Printed(spelled(2)[..10].to_owned()),
        ts: None,
        kind: Kind::Other,
        text: "text 2".to_owned(),
        len: 6,
        tool: None,
        session: None,
        opens_cursor: false,
    };
    assert_eq!(
        resolve(&spelled(1)[..9]),
        EntryResolution::Many {
            candidates: vec![first, second],
            more: false,
        }
    );
    match resolve("z") {
        EntryResolution::Many { candidates, more } => {
            let handles: Vec<String> = candidates.into_iter().map(|c| c.handle.0).collect();
            assert_eq!(
                handles,
                [6, 1, 2, 3].map(
                    |lsn| spelled(lsn)[..if lsn == 6 || lsn == 3 { 8 } else { 10 }].to_owned()
                )
            );
            assert!(!more);
        }
        other => panic!("{other:?}"),
    }
}

pub fn a_prefix_of_six_entries_has_more_and_of_five_has_not(index: &mut dyn IndexWrite) {
    reset(index);
    let chains: Vec<Digest> = (0..6).map(|i| chain_of(&format!("770{i}"), '1')).collect();
    let docs: Vec<Parsed> = (1..=6)
        .map(|lsn| doc(lsn, 0, &format!("r{lsn}"), "text"))
        .collect();
    apply_chains(index, &chains, docs);
    let EntryResolution::Many { candidates, more } = resolved(index, "ss") else {
        panic!("six entries start with ss");
    };
    assert_eq!(candidates.len(), MAX_CANDIDATES);
    assert!(more);
    let EntryResolution::Many { candidates, more } = resolved(index, &letters(&chains[0])[..3])
    else {
        panic!("six entries start with ssz");
    };
    assert_eq!(candidates.len(), MAX_CANDIDATES);
    assert!(more);
    apply_chains(index, &[chain_of("7800", '1')], []);
    index.rewind(Lsn(5)).unwrap();
    let EntryResolution::Many { candidates, more } = resolved(index, "ss") else {
        panic!("five entries start with ss");
    };
    assert_eq!(candidates.len(), 5);
    assert!(!more);
}

pub fn a_rolled_back_entry_s_prefix_names_only_an_entry_stored_since(index: &mut dyn IndexWrite) {
    reset(index);
    let old = chain_of("0d54d8fc01", '3');
    let new = chain_of("0d54d8fc02", '3');
    apply_chains(index, &[old], [doc(1, 0, "a", "old")]);
    let short = letters(&old)[..8].to_owned();
    let at = |topic_chain| Checkpoint {
        lsn: Lsn(1),
        topic_chain,
    };
    assert_eq!(
        index.resolve_entry(&short.parse().unwrap()).unwrap(),
        EntryResolution::One(at(old))
    );
    index.rewind(Lsn(0)).unwrap();
    let none = EntryResolution::None {
        position: checkpoint_at(index, 0),
    };
    assert_eq!(index.resolve_entry(&short.parse().unwrap()).unwrap(), none);
    apply_chains(index, &[new], [doc(1, 0, "b", "new")]);
    assert_eq!(
        index.resolve_entry(&short.parse().unwrap()).unwrap(),
        EntryResolution::One(at(new))
    );
    assert_eq!(
        index
            .resolve_entry(&letters(&old)[..10].parse().unwrap())
            .unwrap(),
        none_at(index, 1)
    );
}

/// An index that records the count each read of entries by prefix asks for.
struct Asking<'a> {
    index: &'a dyn IndexRead,
    asked: std::cell::RefCell<Vec<usize>>,
}

impl IndexRead for Asking<'_> {
    fn header(&self) -> Result<Option<Header>, StorageError> {
        self.index.header()
    }

    fn position(&self) -> Result<Checkpoint, StorageError> {
        self.index.position()
    }

    fn checkpoint_at_or_before(&self, lsn: Lsn) -> Result<Checkpoint, StorageError> {
        self.index.checkpoint_at_or_before(lsn)
    }

    fn scan(
        &self,
        after: Option<DocId>,
        upto: Lsn,
        limit: usize,
    ) -> Result<Vec<Doc>, StorageError> {
        self.index.scan(after, upto, limit)
    }

    fn session(&self, handle: SessionHandle) -> Result<Option<SessionRow>, StorageError> {
        self.index.session(handle)
    }

    fn unnamed(&self) -> Result<Vec<SessionHandle>, StorageError> {
        self.index.unnamed()
    }

    fn link(&self, child: SessionHandle) -> Result<Option<Link>, StorageError> {
        self.index.link(child)
    }

    fn links_at(&self, lsn: Lsn) -> Result<Vec<Link>, StorageError> {
        self.index.links_at(lsn)
    }

    fn children(&self, parent: SessionHandle) -> Result<Vec<Link>, StorageError> {
        self.index.children(parent)
    }

    fn entries_starting(
        &self,
        prefix: &RefPrefix,
        limit: usize,
    ) -> Result<Vec<Checkpoint>, StorageError> {
        self.asked.borrow_mut().push(limit);
        self.index.entries_starting(prefix, limit)
    }
}

/// Pins the row bound of [`super::resolve_entry`], the function every
/// implementation's [`IndexRead::resolve_entry`] goes through, not each
/// implementation's method.
pub fn resolving_reads_one_matching_entry_more_than_it_offers(index: &mut dyn IndexWrite) {
    reset(index);
    let chains: Vec<Digest> = (0..9).map(|i| chain_of(&format!("770{i}"), '1')).collect();
    let docs: Vec<Parsed> = (1..=9)
        .map(|lsn| doc(lsn, 0, &format!("r{lsn}"), "text"))
        .collect();
    apply_chains(index, &chains, docs);
    let asking = Asking {
        index,
        asked: std::cell::RefCell::new(Vec::new()),
    };
    let EntryResolution::Many { candidates, more } =
        super::resolve_entry(&asking, &"ss".parse().unwrap()).unwrap()
    else {
        panic!("nine entries start with ss");
    };
    assert_eq!((candidates.len(), more), (MAX_CANDIDATES, true));
    assert_eq!(asking.asked.into_inner(), [MAX_CANDIDATES + 1]);
}

fn resolved(index: &dyn IndexWrite, prefix: &str) -> EntryResolution {
    index
        .resolve_entry(&prefix.parse().expect("a prefix"))
        .expect("resolve")
}

fn checkpoint_at(index: &dyn IndexWrite, lsn: u64) -> Checkpoint {
    index.checkpoint_at_or_before(Lsn(lsn)).expect("checkpoint")
}

fn none_at(index: &dyn IndexWrite, lsn: u64) -> EntryResolution {
    EntryResolution::None {
        position: checkpoint_at(index, lsn),
    }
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

pub fn apply_with_links_out_of_order_panics(index: &mut dyn IndexWrite) {
    reset(index);
    apply_links(index, 2, [], [link(2, "c", "p"), link(1, "d", "p")]);
}

pub fn apply_with_a_link_at_the_position_panics(index: &mut dyn IndexWrite) {
    reset(index);
    apply(index, 1, Vec::new());
    apply_links(index, 2, [], [link(1, "c", "p")]);
}

pub fn apply_with_a_link_past_the_batch_panics(index: &mut dyn IndexWrite) {
    reset(index);
    apply_links(index, 1, [], [link(2, "c", "p")]);
}

pub fn rewind_to_a_non_checkpoint_panics(index: &mut dyn IndexWrite) {
    reset(index);
    apply(index, 2, Vec::new());
    index.rewind(Lsn(3)).unwrap();
}

/// Parses `key kind call tool text`, with `-` for no call or tool; the
/// kind is `call`, `output` or anything else for `Other`. A key of
/// `key@session` names the doc's session; one of `key@main/agent` names the
/// session `main/agent`, states `main` as the doc's main session and states
/// the link from `main/agent` to `main`, as Claude Code's subagent lines do.
/// A line `link child>parent ...` states each of its links and yields no
/// doc.
pub struct Words;

impl Parser for Words {
    fn parse<'b>(&self, entry: &'b Entry, _: &'b Bump, out: &mut Yielded<'b>) {
        let Kept::Whole(bytes) = &entry.kept else {
            panic!("test lines are whole");
        };
        let line = std::str::from_utf8(bytes).unwrap().trim_end();
        let stated = |child, parent| LinkRef {
            lsn: entry.lsn,
            harness: &entry.harness,
            child,
            parent,
        };
        if let Some(links) = line.strip_prefix("link ") {
            out.links.extend(links.split(' ').map(|pair| {
                let (child, parent) = pair.split_once('>').expect("child>parent");
                stated(child, parent)
            }));
            return;
        }
        let [key, kind, call, tool, text] = line.splitn(5, ' ').collect::<Vec<_>>()[..] else {
            panic!("malformed test line {line:?}");
        };
        let some = |word: &'b str| (word != "-").then_some(word);
        let (key, session) = key
            .split_once('@')
            .map_or((key, None), |(key, ids)| (key, Some(ids)));
        let main = session.and_then(|session| session.split_once('/').map(|(main, _)| main));
        if let (Some(session), Some(main)) = (session, main) {
            out.links.push(stated(session, main));
        }
        out.docs.push(DocRef {
            id: DocId {
                lsn: entry.lsn,
                n: 0,
            },
            key: KeyRef::Record(key),
            ts: None,
            harness: &entry.harness,
            session,
            main,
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
    fn parse<'b>(&self, entry: &'b Entry, _: &'b Bump, out: &mut Yielded<'b>) {
        line_doc(entry, None, out);
    }
}

/// Makes one doc of each line, as [`Lines`] does, dated by its entry's
/// stored time.
pub struct DatedLines;

impl Parser for DatedLines {
    fn parse<'b>(&self, entry: &'b Entry, _: &'b Bump, out: &mut Yielded<'b>) {
        line_doc(entry, Some(entry.stored), out);
    }
}

fn line_doc<'b>(entry: &'b Entry, ts: Option<Timestamp>, out: &mut Yielded<'b>) {
    let Kept::Whole(bytes) = &entry.kept else {
        panic!("test lines are whole");
    };
    out.docs.push(DocRef {
        id: DocId {
            lsn: entry.lsn,
            n: 0,
        },
        key: KeyRef::Line {
            stream: &entry.stream,
            digest: entry.digest,
        },
        ts,
        harness: &entry.harness,
        session: None,
        main: None,
        kind: Kind::Other,
        tool: None,
        call: None,
        text: std::str::from_utf8(bytes).unwrap().trim_end(),
        truncated: false,
    });
}

pub fn copy_of_finds_the_first_copy_stored(index: &mut dyn IndexWrite) {
    reset(index);
    let line = DocKey::Line {
        stream: StreamId::new(IdentityId([1; 16]), "a"),
        digest: Digest::of(b"line"),
    };
    let stub = DocKey::Stub(Digest::of(b"long"));
    let placeholder = DocKey::Placeholder {
        stream: StreamId::new(IdentityId([1; 16]), "a"),
        digest: Digest::of(b"line"),
    };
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
            Parsed {
                key: placeholder.clone(),
                ..doc(3, 1, "", "placeholder")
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
    assert_eq!(
        index.copy_of(placeholder.view(), 1).unwrap(),
        Some(id(3, 1))
    );
    assert_eq!(index.copy_of(placeholder.view(), 0).unwrap(), None);
    let held = index.scan(Some(id(3, 0)), Lsn(3), 1).unwrap();
    assert_eq!(held[0].key, placeholder);
    let other = DocKey::Record("b".to_owned());
    assert_eq!(index.copy_of(other.view(), 0).unwrap(), None);
}

pub fn first_call_finds_the_first_tool_call_of_its_session(index: &mut dyn IndexWrite) {
    reset(index);
    let untooled = Parsed {
        tool: None,
        ..call(3, "c3", "y", "")
    };
    apply(
        index,
        4,
        vec![
            output(1, "o1", "x"),
            call(2, "c1", "x", "Bash").of("t", None),
            Parsed {
                id: id(2, 1),
                ..call(2, "c2", "x", "Read")
            },
            untooled,
            call(4, "c4", "x", "Edit"),
        ],
    );
    let s = session_handle("s");
    let read = Some((id(2, 1), Some("Read".to_owned())));
    assert_eq!(index.first_call(s, "x", Lsn::MAX).unwrap(), read);
    assert_eq!(index.first_call(s, "x", Lsn(2)).unwrap(), read);
    assert_eq!(index.first_call(s, "x", Lsn(1)).unwrap(), None);
    assert_eq!(
        index
            .first_call(session_handle("t"), "x", Lsn::MAX)
            .unwrap(),
        Some((id(2, 0), Some("Bash".to_owned())))
    );
    assert_eq!(
        index.first_call(s, "y", Lsn::MAX).unwrap(),
        Some((id(3, 0), None))
    );
    assert_eq!(index.first_call(s, "z", Lsn::MAX).unwrap(), None);
    assert_eq!(
        index
            .first_call(session_handle("u"), "x", Lsn::MAX)
            .unwrap(),
        None
    );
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

    fn first_call(
        &self,
        session: SessionHandle,
        call: &str,
        upto: Lsn,
    ) -> Result<Option<(DocId, Option<String>)>, StorageError> {
        self.call()?;
        self.index.first_call(session, call, upto)
    }

    fn session(&self, handle: SessionHandle) -> Result<Option<SessionRow>, StorageError> {
        self.call()?;
        self.index.session(handle)
    }

    fn unnamed(&self) -> Result<Vec<SessionHandle>, StorageError> {
        self.call()?;
        self.index.unnamed()
    }

    fn link(&self, child: SessionHandle) -> Result<Option<Link>, StorageError> {
        self.call()?;
        self.index.link(child)
    }

    fn links_at(&self, lsn: Lsn) -> Result<Vec<Link>, StorageError> {
        self.call()?;
        self.index.links_at(lsn)
    }

    fn children(&self, parent: SessionHandle) -> Result<Vec<Link>, StorageError> {
        self.call()?;
        self.index.children(parent)
    }
}

pub const WORDS_TOPIC: TopicId = TopicId([1; 16]);

#[must_use]
pub fn words() -> Parsers {
    Parsers::new(1, LINE_CEILING).with(Harness::from("words"), Box::new(Words))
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
/// and `docs` in place of what the parsers give, and no link.
#[must_use]
pub fn holding(log: &MemoryLog, docs: &[Parsed]) -> MemoryIndex {
    holding_links(log, docs, &[])
}

/// Returns an index of `log`, a log of [`WORDS_TOPIC`], with its checkpoints
/// and `docs` and `links` in place of what the parsers give.
#[must_use]
pub fn holding_links(log: &MemoryLog, docs: &[Parsed], links: &[ParsedLink]) -> MemoryIndex {
    let mut index = MemoryIndex::new();
    index
        .reset(Header {
            topic: WORDS_TOPIC,
            parsers: 1,
            line_ceiling: LINE_CEILING,
        })
        .unwrap();
    let entries = log.read(Lsn(1), ReadLimit::UNLIMITED).unwrap();
    index
        .apply(Batch {
            docs: docs.iter().map(Parsed::view).collect(),
            links: links.iter().map(ParsedLink::view).collect(),
            chains: entries.iter().map(|entry| entry.topic_chain).collect(),
        })
        .unwrap();
    index
}
