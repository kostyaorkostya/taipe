//! Conformance suites for [`LogWrite`] and [`LogRead`] implementations, and
//! for [`Logs`] ones.
//!
//! Instantiate them with [`log_conformance!`](crate::log_conformance),
//! passing an expression that returns an empty log, and
//! [`logs_conformance!`](crate::logs_conformance), passing one that returns
//! logs holding no topic.

#![allow(clippy::missing_panics_doc, reason = "test cases assert")]

use std::collections::{BTreeMap, HashSet};
use std::ops::Range;

use bytes::Bytes;

use super::backend::{Commit, Verified};
use super::section;
use super::stub::{Cuts, ProofError, Stub};
use super::{
    Added, Append, AppendError, Appended, Corrupt, Digest, End, Entry, EntryMeta, Harness, Head,
    IdentityId, IdentityStreams, Kept, Line, LogRead, LogWrite, Logs, Lsn, MemoryLog, PLACEHOLDER,
    ProblemKind, ReadLimit, Redact, Report, Scrub, Stopped, StorageError, Stored, StreamId,
    TopicId, TrainError, Trainable,
};
use crate::index::Timestamp;
use crate::registry::OperationId;

#[macro_export]
macro_rules! log_conformance {
    ($new:expr) => {
        $crate::log_conformance!(@tests $new;
            unknown_stream_has_no_head,
            first_append_creates_stream,
            append_at_head_commits,
            empty_append_at_head_commits_nothing,
            an_append_reports_its_entries_and_line_bytes_and_a_resend_none,
            resend_is_duplicate,
            resend_of_middle_is_duplicate,
            changed_resend_conflicts,
            misaligned_resend_conflicts,
            gap_conflicts,
            overlap_past_end_conflicts,
            wrong_before_conflicts,
            next_generation_restarts_offsets,
            resend_in_a_later_generation_is_duplicate,
            next_generation_with_nonempty_before_conflicts,
            skipped_generation_conflicts,
            earlier_generation_conflicts,
            unknown_stream_conflicts_as_empty_generation_zero,
            corrupt_append_stores_nothing,
            lines_that_would_end_their_generation_past_its_most_bytes_conflict,
            a_line_that_ends_its_generation_at_its_most_bytes_commits,
            entries_carry_their_appends_harness,
            resend_in_another_harness_is_duplicate,
            lsns_follow_commit_order_across_streams,
            first_lsn_is_one,
            read_respects_from_and_limit,
            chains_after_gives_the_chains_read_gives_past_an_lsn,
            read_stops_at_the_entry_that_reaches_the_byte_limit,
            read_counts_a_stub_s_chaining_values_toward_the_byte_limit,
            read_stream_selects_generation_and_seqs,
            identities_never_share_a_stream,
            an_append_sets_its_stream_s_append_time,
            an_appended_entry_reads_back_with_the_time_its_store_was_given,
            an_entry_stored_at_another_time_has_the_same_topic_chain,
            a_next_generation_sets_the_append_time_once_it_stores_a_line,
            an_append_that_stores_nothing_leaves_the_append_time,
            the_newest_of_an_identity_s_streams_is_its_last_append,
            streams_are_paged_in_byte_order_of_identity_then_path,
            stub_covers_the_whole_line,
            an_unredacted_stub_keeps_its_chaining_values,
            stub_resent_whole_is_duplicate,
            a_stub_whose_bytes_are_not_its_line_s_is_corrupt,
            scrub_finds_nothing_in_a_healthy_log,
            redaction_keeps_what_the_collector_sent,
            redacted_line_resent_is_duplicate,
            stub_is_redacted_at_both_ends_and_keeps_no_chaining_values,
            scrub_accepts_redacted_entries,
            topic_chain_starts_at_its_topics_seed,
            topic_chain_links_entries_in_lsn_order,
            identical_lines_in_two_streams_chain_differently,
            rejected_appends_leave_the_topic_chain_alone,
            empty_append_starting_a_generation_stores_no_head,
            end_follows_the_last_entry,
            store_after_another_end_stores_nothing,
            store_after_a_moved_head_stores_nothing,
            a_commit_of_several_streams_stores_as_their_appends,
            a_stopped_log_stores_and_trains_nothing_and_still_reads,
            a_resumed_log_stores_again,
            a_second_stop_names_the_later_operation,
            a_section_restored_into_an_empty_log_reads_back_entry_for_entry,
            a_restore_in_several_batches_equals_one_in_one,
            a_restore_sets_the_append_time_of_the_streams_it_stores,
            a_restored_entry_keeps_the_stored_time_its_record_holds,
            a_restored_lost_entry_keeps_its_place_and_both_chains,
            a_lost_entry_that_skips_a_generation_is_not_restored,
            a_generation_that_skips_is_not_restored,
            a_stub_that_keeps_too_much_is_not_restored,
            a_redacted_stub_that_keeps_more_than_its_line_is_restored,
            an_unredacted_stub_without_chaining_values_is_not_restored,
            a_stub_with_another_count_of_chaining_values_is_not_restored,
            a_stub_whose_chaining_values_give_another_digest_is_not_restored,
            a_redacted_stub_with_chaining_values_is_not_restored,
            a_batch_that_does_not_continue_the_end_is_not_restored,
            a_stopped_log_restores_nothing,
            a_new_log_has_nothing_trainable,
            the_start_of_each_whole_kept_line_is_trainable,
            training_on_too_small_a_sample_is_refused,
            training_records_the_trainable_bytes_it_was_trained_at,
            a_sample_takes_the_newest_entries_up_to_its_size,
            a_training_on_stale_numbers_trains_nothing,
            a_training_with_nothing_appended_since_trains_nothing,
            training_again_moves_trained_on,
        );
    };
    (@tests $new:expr; $($name:ident),* $(,)?) => {
        $(
            #[test]
            fn $name() {
                $crate::log::conformance::$name(&mut $new());
            }
        )*
    };
}

#[macro_export]
macro_rules! logs_conformance {
    ($new:expr) => {
        $crate::logs_conformance!(@tests $new;
            new_logs_hold_no_topic,
            created_log_is_listed_and_found_empty,
            creating_a_log_twice_is_refused,
            topics_logs_are_apart,
            removed_log_is_gone_with_its_entries,
            removing_a_topic_without_a_log_changes_nothing,
            a_closed_log_is_found_again_with_its_entries,
            a_staged_log_moved_into_place_is_the_topics_log,
            a_staged_log_removed_leaves_nothing,
            moving_a_topic_without_a_staged_log_is_refused,
        );
    };
    (@tests $new:expr; $($name:ident),* $(,)?) => {
        $(
            #[test]
            fn $name() {
                $crate::log::conformance::$name(&mut $new());
            }
        )*
    };
}

pub trait Log: LogWrite + LogRead + Scrub {}

/// The time the suites' appends and restores store at, unless a case gives
/// its own.
pub const APPENDED: Timestamp = Timestamp(1_700_000_000_000);

/// Appends `lines` whole to `stream` in `harness`, redacted with
/// [`RedactSecret`], continuing its current generation, at [`APPENDED`],
/// and returns the head they leave behind.
///
/// # Panics
///
/// Panics unless the append commits.
pub fn push(
    log: &mut dyn LogWrite,
    stream: &StreamId,
    harness: &str,
    lines: &[impl AsRef<[u8]>],
) -> Head {
    push_at(log, stream, harness, lines, APPENDED)
}

/// Appends `lines` as [`push`] does, at `at`.
///
/// # Panics
///
/// Panics unless the append commits.
pub fn push_at(
    log: &mut dyn LogWrite,
    stream: &StreamId,
    harness: &str,
    lines: &[impl AsRef<[u8]>],
    at: Timestamp,
) -> Head {
    let head = log.head(stream).expect("head").unwrap_or(Head::empty(0));
    push_after(log, stream, harness, head, lines, at)
}

/// Appends `lines` whole to `stream` in `harness`, redacted with
/// [`RedactSecret`], as its next generation, and returns the head they leave
/// behind.
///
/// # Panics
///
/// Panics unless the append commits.
pub fn restart(
    log: &mut dyn LogWrite,
    stream: &StreamId,
    harness: &str,
    lines: &[impl AsRef<[u8]>],
) -> Head {
    let generation = log
        .head(stream)
        .expect("head")
        .map_or(0, |head| head.generation + 1);
    push_after(
        log,
        stream,
        harness,
        Head::empty(generation),
        lines,
        APPENDED,
    )
}

fn push_after(
    log: &mut dyn LogWrite,
    stream: &StreamId,
    harness: &str,
    head: Head,
    lines: &[impl AsRef<[u8]>],
    at: Timestamp,
) -> Head {
    let lines = lines
        .iter()
        .map(|line| Line::Whole(Bytes::copy_from_slice(line.as_ref())))
        .collect();
    match log
        .append(
            stream,
            Append::continuing(head, Harness::from(harness), lines),
            &RedactSecret,
            at,
        )
        .expect("append")
        .0
    {
        Appended::Committed(head) => head,
        other => panic!("expected Committed, got {other:?}"),
    }
}

impl<L: LogWrite + LogRead + Scrub> Log for L {}

const A: &[&str] = &["one\n", "two\n", "three\n"];
const B: &[&str] = &["four\n", "five\n"];

/// Returns the stream of `path` under the identity whose id repeats the
/// byte `identity`.
#[must_use]
pub fn stream(identity: u8, path: &str) -> StreamId {
    StreamId::new(IdentityId([identity; 16]), path.to_owned())
}

fn harness(name: &str) -> Harness {
    Harness::from(name)
}

fn bytes_of(text: &[&str]) -> Vec<Bytes> {
    text.iter()
        .map(|line| Bytes::copy_from_slice(line.as_bytes()))
        .collect()
}

fn lines(text: &[&str]) -> Vec<Line> {
    bytes_of(text).into_iter().map(Line::Whole).collect()
}

fn chain(before: Digest, lines: &[&str]) -> Digest {
    before.link_lines(lines.iter().map(|line| Digest::of(line.as_bytes())))
}

fn len(text: &[&str]) -> u64 {
    text.iter().map(|line| line.len() as u64).sum()
}

fn append(generation: u32, start: u64, before: Digest, text: &[&str]) -> Append {
    Append {
        harness: harness("test"),
        generation,
        start,
        before,
        after: chain(before, text),
        lines: lines(text),
    }
}

fn after(head: Head, text: &[&str]) -> Append {
    Append::continuing(head, harness("test"), lines(text))
}

fn head_of(log: &dyn Log, stream: &StreamId) -> Option<Head> {
    log.head(stream).expect("head")
}

fn read(log: &dyn Log, from: Lsn, limit: ReadLimit) -> Vec<Entry> {
    log.read(from, limit).expect("read")
}

fn all(log: &dyn Log) -> Vec<Entry> {
    read(log, Lsn(0), ReadLimit::UNLIMITED)
}

fn entries_of(
    log: &dyn Log,
    stream: &StreamId,
    generation: u32,
    seqs: Range<u64>,
) -> Vec<EntryMeta> {
    log.read_stream(stream, generation, seqs)
        .expect("read_stream")
}

fn apply(log: &mut dyn Log, stream: &StreamId, append: Append) -> Appended {
    log.append(stream, append, &RedactSecret, APPENDED)
        .expect("append")
        .0
}

fn commit(log: &mut dyn Log, stream: &StreamId, append: Append) -> Head {
    match apply(log, stream, append) {
        Appended::Committed(head) => head,
        other => panic!("expected Committed, got {other:?}"),
    }
}

fn seed(log: &mut dyn Log, stream: &StreamId, text: &[&str]) -> Head {
    commit(log, stream, append(0, 0, Digest::EMPTY_CHAIN, text))
}

pub fn unknown_stream_has_no_head(log: &mut dyn Log) {
    assert_eq!(head_of(log, &stream(1, "a")), None);
    assert_eq!(all(log), Vec::new());
}

pub fn first_append_creates_stream(log: &mut dyn Log) {
    let s = stream(1, "a");
    let head = seed(log, &s, A);
    let expected = Head {
        generation: 0,
        end: len(A),
        seq: 3,
        chain: chain(Digest::EMPTY_CHAIN, A),
    };
    assert_eq!(head, expected);
    assert_eq!(head_of(log, &s), Some(expected));

    let entries = all(log);
    let mut offset = 0;
    for (seq, (entry, line)) in entries.iter().zip(A).enumerate() {
        assert_eq!(
            *entry,
            Entry {
                lsn: entry.lsn,
                stream: s.clone(),
                harness: harness("test"),
                generation: 0,
                seq: seq as u64,
                offset,
                len: line.len() as u64,
                digest: Digest::of(line.as_bytes()),
                kept: Kept::Whole(Bytes::copy_from_slice(line.as_bytes())),
                redacted: false,
                stored_digest: Digest::of(line.as_bytes()),
                topic_chain: entry.topic_chain,
                stored: APPENDED,
            }
        );
        offset += line.len() as u64;
    }
    assert_eq!(entries.len(), A.len());
}

pub fn append_at_head_commits(log: &mut dyn Log) {
    let s = stream(1, "a");
    let head = seed(log, &s, A);
    let head = commit(log, &s, after(head, B));
    assert_eq!(
        head,
        Head {
            generation: 0,
            end: len(A) + len(B),
            seq: 5,
            chain: chain(Digest::EMPTY_CHAIN, &[A, B].concat()),
        }
    );
    let entries = entries_of(log, &s, 0, 0..u64::MAX);
    let seqs: Vec<u64> = entries.iter().map(|entry| entry.seq).collect();
    assert_eq!(seqs, [0, 1, 2, 3, 4]);
    assert_eq!(entries[3].offset, len(A));
}

pub fn empty_append_at_head_commits_nothing(log: &mut dyn Log) {
    let s = stream(1, "a");
    let head = seed(log, &s, A);
    assert_eq!(commit(log, &s, after(head, &[])), head);
    assert_eq!(all(log).len(), A.len());
}

pub fn an_append_reports_its_entries_and_line_bytes_and_a_resend_none(log: &mut dyn Log) {
    let s = stream(1, "a");
    let (appended, added) = log
        .append(
            &s,
            append(0, 0, Digest::EMPTY_CHAIN, A),
            &RedactSecret,
            APPENDED,
        )
        .expect("append");
    let Appended::Committed(head) = appended else {
        panic!("expected Committed, got {appended:?}");
    };
    assert_eq!((added.entries, added.line_bytes), (3, len(A)));
    assert!(added.stored_bytes > 0);

    let (_, added) = log
        .append(&s, after(head, B), &RedactSecret, APPENDED)
        .expect("append");
    assert_eq!((added.entries, added.line_bytes), (2, len(B)));
    for again in [
        append(0, 0, Digest::EMPTY_CHAIN, A),
        after(Head::empty(0), B),
    ] {
        let (appended, added) = log
            .append(&s, again, &RedactSecret, APPENDED)
            .expect("append");
        assert!(!matches!(appended, Appended::Committed(_)), "{appended:?}");
        assert_eq!(added, Added::default());
    }
}

pub fn resend_is_duplicate(log: &mut dyn Log) {
    let s = stream(1, "a");
    let head = seed(log, &s, A);
    let resend = append(0, 0, Digest::EMPTY_CHAIN, A);
    assert_eq!(apply(log, &s, resend), Appended::Duplicate(head));
    assert_eq!(all(log).len(), A.len());
}

pub fn resend_of_middle_is_duplicate(log: &mut dyn Log) {
    let s = stream(1, "a");
    let head = seed(log, &s, A);
    let before = chain(Digest::EMPTY_CHAIN, &A[..1]);
    let resend = append(0, len(&A[..1]), before, &A[1..2]);
    assert_eq!(apply(log, &s, resend), Appended::Duplicate(head));
}

pub fn changed_resend_conflicts(log: &mut dyn Log) {
    let s = stream(1, "a");
    let head = seed(log, &s, A);
    let changed = append(0, 0, Digest::EMPTY_CHAIN, &["ONE\n", "TWO\n"]);
    assert_eq!(apply(log, &s, changed), Appended::Conflict(head));
}

pub fn misaligned_resend_conflicts(log: &mut dyn Log) {
    let s = stream(1, "a");
    let head = seed(log, &s, &["onetwo\n", "three\n"]);
    let misaligned = append(0, 3, Digest::EMPTY_CHAIN, &["two\n"]);
    assert_eq!(apply(log, &s, misaligned), Appended::Conflict(head));
}

pub fn gap_conflicts(log: &mut dyn Log) {
    let s = stream(1, "a");
    let head = seed(log, &s, A);
    let gap = append(0, head.end + 1, head.chain, B);
    assert_eq!(apply(log, &s, gap), Appended::Conflict(head));
    assert_eq!(head_of(log, &s), Some(head));
}

pub fn overlap_past_end_conflicts(log: &mut dyn Log) {
    let s = stream(1, "a");
    let head = seed(log, &s, A);
    let before = chain(Digest::EMPTY_CHAIN, &A[..2]);
    let overlap = append(0, len(&A[..2]), before, &[A[2], B[0]]);
    assert_eq!(apply(log, &s, overlap), Appended::Conflict(head));
    assert_eq!(all(log).len(), A.len());
}

pub fn wrong_before_conflicts(log: &mut dyn Log) {
    let s = stream(1, "a");
    let head = seed(log, &s, A);
    let wrong = append(0, head.end, Digest::of(b"elsewhere"), B);
    assert_eq!(apply(log, &s, wrong), Appended::Conflict(head));
}

pub fn next_generation_restarts_offsets(log: &mut dyn Log) {
    let s = stream(1, "a");
    seed(log, &s, A);
    let head = commit(log, &s, append(1, 0, Digest::EMPTY_CHAIN, B));
    assert_eq!(
        head,
        Head {
            generation: 1,
            end: len(B),
            seq: 2,
            chain: chain(Digest::EMPTY_CHAIN, B),
        }
    );
    assert_eq!(head_of(log, &s), Some(head));

    assert_eq!(entries_of(log, &s, 0, 0..u64::MAX).len(), A.len());
    let second = entries_of(log, &s, 1, 0..u64::MAX);
    let positions: Vec<(u64, u64)> = second.iter().map(|e| (e.seq, e.offset)).collect();
    assert_eq!(positions, [(0, 0), (1, len(&B[..1]))]);
}

pub fn resend_in_a_later_generation_is_duplicate(log: &mut dyn Log) {
    let s = stream(1, "a");
    seed(log, &s, B);
    let head = commit(log, &s, append(1, 0, Digest::EMPTY_CHAIN, A));
    let resend = append(1, 0, Digest::EMPTY_CHAIN, &A[..2]);
    assert_eq!(apply(log, &s, resend), Appended::Duplicate(head));
}

pub fn next_generation_with_nonempty_before_conflicts(log: &mut dyn Log) {
    let s = stream(1, "a");
    let head = seed(log, &s, A);
    let wrong = append(1, 0, head.chain, B);
    assert_eq!(apply(log, &s, wrong), Appended::Conflict(head));
}

pub fn skipped_generation_conflicts(log: &mut dyn Log) {
    let s = stream(1, "a");
    let head = seed(log, &s, A);
    let skipped = append(2, 0, Digest::EMPTY_CHAIN, B);
    assert_eq!(apply(log, &s, skipped), Appended::Conflict(head));
}

pub fn earlier_generation_conflicts(log: &mut dyn Log) {
    let s = stream(1, "a");
    let first = seed(log, &s, A);
    let head = commit(log, &s, append(1, 0, Digest::EMPTY_CHAIN, B));
    assert_eq!(apply(log, &s, after(first, B)), Appended::Conflict(head));
    let resend = append(0, 0, Digest::EMPTY_CHAIN, A);
    assert_eq!(apply(log, &s, resend), Appended::Conflict(head));
}

pub fn unknown_stream_conflicts_as_empty_generation_zero(log: &mut dyn Log) {
    let s = stream(1, "a");
    let later = append(1, 0, Digest::EMPTY_CHAIN, A);
    assert_eq!(apply(log, &s, later), Appended::Conflict(Head::empty(0)));
    assert_eq!(head_of(log, &s), None);
    assert_eq!(all(log), Vec::new());
}

pub fn corrupt_append_stores_nothing(log: &mut dyn Log) {
    let s = stream(1, "a");
    let head = seed(log, &s, A);
    let mut corrupt = after(head, B);
    let claimed = Digest::of(b"not the chain");
    corrupt.after = claimed;
    match log.append(&s, corrupt, &RedactSecret, APPENDED) {
        Err(AppendError::Corrupt(error)) => assert_eq!(
            error,
            Corrupt {
                claimed,
                computed: chain(head.chain, B),
            }
        ),
        other => panic!("expected Corrupt, got {other:?}"),
    }
    assert_eq!(head_of(log, &s), Some(head));
    assert_eq!(all(log).len(), A.len());
}

pub fn lines_that_would_end_their_generation_past_its_most_bytes_conflict(log: &mut dyn Log) {
    let s = stream(1, "a");
    let head = seed(log, &s, A);
    let cuts = Cuts::new(Head::MAX_END + 1, 1024, 1024).expect("cut on chunks");
    let values = vec![7; cuts.chaining_value_count() * 32];
    let longest = Stub::new(
        cuts,
        Bytes::from(vec![b'a'; 1024]),
        Bytes::from(vec![b'b'; 1024]),
        values.into(),
    )
    .expect("as long as the cuts say");
    let past = append_lines(head, vec![Line::Stub(longest)]);
    assert_eq!(apply(log, &s, past), Appended::Conflict(head));
    assert_eq!(head_of(log, &s), Some(head));
    assert_eq!(all(log).len(), A.len());
}

pub fn a_line_that_ends_its_generation_at_its_most_bytes_commits(log: &mut dyn Log) {
    let s = stream(1, "a");
    let cuts = Cuts::new(Head::MAX_END, 1024, 1023).expect("cut on chunks");
    let values = vec![7; cuts.chaining_value_count() * 32];
    let longest = Stub::new(
        cuts,
        Bytes::from(vec![b'a'; 1024]),
        Bytes::from(vec![b'b'; 1023]),
        values.into(),
    )
    .expect("as long as the cuts say");
    let head = commit(
        log,
        &s,
        append_lines(Head::empty(0), vec![Line::Stub(longest)]),
    );
    assert_eq!(head.end, Head::MAX_END);
    assert_eq!(head_of(log, &s), Some(head));
}

pub fn entries_carry_their_appends_harness(log: &mut dyn Log) {
    let s = stream(1, "a");
    let head = seed(log, &s, A);
    let mut next = after(head, B);
    next.harness = harness("other");
    commit(log, &s, next);

    let harnesses: Vec<Harness> = all(log).into_iter().map(|e| e.harness).collect();
    let mut expected = vec![harness("test"); A.len()];
    expected.extend(vec![harness("other"); B.len()]);
    assert_eq!(harnesses, expected);
}

pub fn resend_in_another_harness_is_duplicate(log: &mut dyn Log) {
    let s = stream(1, "a");
    let head = seed(log, &s, A);
    let mut resend = append(0, 0, Digest::EMPTY_CHAIN, A);
    resend.harness = harness("other");
    assert_eq!(apply(log, &s, resend), Appended::Duplicate(head));
    assert!(all(log).iter().all(|e| e.harness == harness("test")));
}

pub fn lsns_follow_commit_order_across_streams(log: &mut dyn Log) {
    let a = stream(1, "a");
    let b = stream(1, "b");
    let head_a = seed(log, &a, &A[..1]);
    let head_b = seed(log, &b, &B[..1]);
    commit(log, &a, after(head_a, &A[1..2]));
    commit(log, &b, after(head_b, &B[1..2]));

    let entries = all(log);
    let order: Vec<(&StreamId, u64)> = entries.iter().map(|e| (&e.stream, e.seq)).collect();
    assert_eq!(order, [(&a, 0), (&b, 0), (&a, 1), (&b, 1)]);
    assert!(entries.windows(2).all(|pair| pair[0].lsn < pair[1].lsn));
}

pub fn first_lsn_is_one(log: &mut dyn Log) {
    seed(log, &stream(1, "a"), A);
    assert_eq!(all(log)[0].lsn, Lsn(1));
    assert_eq!(read(log, Lsn(1), ReadLimit::UNLIMITED), all(log));
}

pub fn read_respects_from_and_limit(log: &mut dyn Log) {
    let s = stream(1, "a");
    seed(log, &s, A);
    let entries = all(log);
    assert_eq!(
        read(log, entries[1].lsn, ReadLimit::entries(1)),
        entries[1..2]
    );
    assert_eq!(
        read(log, entries[1].lsn, ReadLimit::UNLIMITED),
        entries[1..]
    );
    assert_eq!(read(log, Lsn(0), ReadLimit::entries(0)), Vec::new());
    assert_eq!(
        read(log, entries[2].lsn.next(), ReadLimit::UNLIMITED),
        Vec::new()
    );
}

pub fn chains_after_gives_the_chains_read_gives_past_an_lsn(log: &mut dyn Log) {
    seed(log, &stream(1, "a"), A);
    seed(log, &stream(2, "b"), B);
    let chains: Vec<Digest> = all(log).iter().map(|entry| entry.topic_chain).collect();
    let after = |lsn, limit| log.chains_after(Lsn(lsn), limit).expect("chains after");
    assert_eq!(after(0, usize::MAX), chains);
    assert_eq!(after(1, 2), chains[1..3]);
    assert_eq!(after(4, 9), chains[4..]);
    assert_eq!(after(2, 0), Vec::<Digest>::new());
    assert_eq!(after(5, 9), Vec::<Digest>::new());
}

pub fn read_stops_at_the_entry_that_reaches_the_byte_limit(log: &mut dyn Log) {
    let s = stream(1, "a");
    seed(log, &s, A);
    let entries = all(log);
    let limit = |entries: usize, bytes: usize| ReadLimit {
        entries,
        bytes: bytes as u64,
    };
    let one = "one\n".len();
    let two = "two\n".len();
    assert_eq!(read(log, Lsn(0), limit(usize::MAX, 0)), entries[..1]);
    assert_eq!(read(log, Lsn(0), limit(usize::MAX, 1)), entries[..1]);
    assert_eq!(read(log, Lsn(0), limit(usize::MAX, one)), entries[..1]);
    assert_eq!(read(log, Lsn(0), limit(usize::MAX, one + 1)), entries[..2]);
    assert_eq!(
        read(log, Lsn(0), limit(usize::MAX, one + two)),
        entries[..2]
    );
    assert_eq!(read(log, Lsn(0), limit(1, usize::MAX)), entries[..1]);
    assert_eq!(read(log, Lsn(0), limit(0, usize::MAX)), Vec::new());
    assert_eq!(
        read(log, entries[1].lsn, limit(usize::MAX, 0)),
        entries[1..2]
    );
}

pub fn read_counts_a_stub_s_chaining_values_toward_the_byte_limit(log: &mut dyn Log) {
    let s = stream(1, "a");
    let sent = stub(&long_line());
    let kept = sent.cuts().prefix() + sent.cuts().suffix();
    let stored = kept + sent.chaining_values().len() as u64;
    let lines = vec![Line::Stub(sent.clone()), Line::Stub(sent)];
    commit(log, &s, append_lines(Head::empty(0), lines));
    let entries = all(log);
    let bytes = |bytes: u64| ReadLimit {
        entries: usize::MAX,
        bytes,
    };
    assert_eq!(read(log, Lsn(0), bytes(kept + 1)), entries[..1]);
    assert_eq!(read(log, Lsn(0), bytes(stored)), entries[..1]);
    assert_eq!(read(log, Lsn(0), bytes(stored + 1)), entries[..2]);
}

pub fn read_stream_selects_generation_and_seqs(log: &mut dyn Log) {
    let s = stream(1, "a");
    let other = stream(1, "b");
    seed(log, &s, A);
    seed(log, &other, B);
    commit(log, &s, append(1, 0, Digest::EMPTY_CHAIN, B));

    let entries = all(log);
    let metas = |generation: u32, bytes: &[&str]| -> Vec<EntryMeta> {
        let bytes = bytes_of(bytes);
        entries
            .iter()
            .filter(|entry| entry.stream == s && entry.generation == generation)
            .filter(|entry| bytes.contains(&whole(entry)))
            .map(Entry::meta)
            .collect()
    };
    assert_eq!(entries_of(log, &s, 0, 1..3), metas(0, &A[1..3]));
    assert_eq!(entries_of(log, &s, 0, 2..10), metas(0, &A[2..]));
    assert_eq!(entries_of(log, &s, 1, 0..1), metas(1, &B[..1]));
    assert_eq!(entries_of(log, &s, 0, 3..5), Vec::new());
    assert_eq!(entries_of(log, &s, 2, 0..u64::MAX), Vec::new());
    assert_eq!(entries_of(log, &stream(2, "a"), 0, 0..u64::MAX), Vec::new());
}

pub fn identities_never_share_a_stream(log: &mut dyn Log) {
    let mine = stream(1, "a");
    let theirs = stream(2, "a");
    let head = seed(log, &mine, A);
    assert_eq!(head_of(log, &theirs), None);
    assert_eq!(seed(log, &theirs, A), head);
    assert_eq!(entries_of(log, &mine, 0, 0..u64::MAX).len(), A.len());
    assert_eq!(entries_of(log, &theirs, 0, 0..u64::MAX).len(), A.len());
}

fn streams_of(log: &dyn Log) -> Vec<(StreamId, Timestamp)> {
    log.streams(None, usize::MAX).expect("streams")
}

fn append_at(log: &mut dyn Log, stream: &StreamId, append: Append, at: Timestamp) -> Appended {
    log.append(stream, append, &RedactSecret, at)
        .expect("append")
        .0
}

pub fn an_append_sets_its_stream_s_append_time(log: &mut dyn Log) {
    let (a, b) = (stream(1, "a"), stream(1, "b"));
    assert_eq!(streams_of(log), []);
    let head = push_at(log, &a, "test", A, Timestamp(10));
    push_at(log, &b, "test", B, Timestamp(20));
    assert_eq!(
        streams_of(log),
        [(a.clone(), Timestamp(10)), (b.clone(), Timestamp(20))]
    );

    let appended = append_at(log, &a, after(head, B), Timestamp(5));
    assert!(matches!(appended, Appended::Committed(_)), "{appended:?}");
    assert_eq!(streams_of(log), [(a, Timestamp(5)), (b, Timestamp(20))]);
}

pub fn an_appended_entry_reads_back_with_the_time_its_store_was_given(log: &mut dyn Log) {
    let (a, b) = (stream(1, "a"), stream(1, "b"));
    let head = push_at(log, &a, "test", A, Timestamp(10));
    push_at(log, &b, "test", B, Timestamp(-20));
    let appended = append_at(log, &a, after(head, B), Timestamp(5));
    assert!(matches!(appended, Appended::Committed(_)), "{appended:?}");

    let stored: Vec<(StreamId, Timestamp)> = all(log)
        .into_iter()
        .map(|entry| (entry.stream, entry.stored))
        .collect();
    let expected: Vec<(StreamId, Timestamp)> = [(&a, A, 10), (&b, B, -20), (&a, B, 5)]
        .into_iter()
        .flat_map(|(stream, lines, at)| lines.iter().map(move |_| (stream.clone(), Timestamp(at))))
        .collect();
    assert_eq!(stored, expected);
}

pub fn an_entry_stored_at_another_time_has_the_same_topic_chain(log: &mut dyn Log) {
    let s = stream(1, "a");
    let mut other = MemoryLog::new(log.topic());
    let head = push_at(log, &s, "test", A, Timestamp(10));
    assert_eq!(push_at(&mut other, &s, "test", A, Timestamp(10)), head);
    let ours = push_at(log, &s, "test", B, Timestamp(20));
    let theirs = push_at(&mut other, &s, "test", B, Timestamp(30));
    assert_eq!(ours, theirs);
    assert_eq!(end_of(log), end_of(&other));

    let (ours, theirs) = (all(log), all(&other));
    assert_eq!(ours.len(), A.len() + B.len());
    for (n, (ours, theirs)) in ours.iter().zip(&theirs).enumerate() {
        assert_eq!(ours.topic_chain, theirs.topic_chain, "at {:?}", ours.lsn);
        let times = if n < A.len() { (10, 10) } else { (20, 30) };
        assert_eq!(
            (ours.stored, theirs.stored),
            (Timestamp(times.0), Timestamp(times.1))
        );
    }
}

pub fn a_next_generation_sets_the_append_time_once_it_stores_a_line(log: &mut dyn Log) {
    let s = stream(1, "a");
    push_at(log, &s, "test", A, Timestamp(10));

    let empty = append_at(
        log,
        &s,
        append(1, 0, Digest::EMPTY_CHAIN, &[]),
        Timestamp(20),
    );
    assert_eq!(empty, Appended::Committed(Head::empty(1)));
    assert_eq!(streams_of(log), [(s.clone(), Timestamp(10))]);

    let started = append_at(log, &s, append(1, 0, Digest::EMPTY_CHAIN, B), Timestamp(30));
    assert!(matches!(started, Appended::Committed(_)), "{started:?}");
    assert_eq!(streams_of(log), [(s, Timestamp(30))]);
}

pub fn an_append_that_stores_nothing_leaves_the_append_time(log: &mut dyn Log) {
    let s = stream(1, "a");
    let head = push_at(log, &s, "test", A, Timestamp(10));
    let later = Timestamp(20);
    let stored = [(s.clone(), Timestamp(10))];

    let resent = append_at(log, &s, append(0, 0, Digest::EMPTY_CHAIN, A), later);
    assert_eq!(resent, Appended::Duplicate(head));
    let gap = append_at(log, &s, append(0, head.end + 1, head.chain, B), later);
    assert_eq!(gap, Appended::Conflict(head));
    let empty = append_at(log, &s, after(head, &[]), later);
    assert_eq!(empty, Appended::Committed(head));
    assert_eq!(streams_of(log), stored);

    let mut corrupt = after(head, B);
    corrupt.after = Digest::of(b"another chain");
    assert!(matches!(
        log.append(&s, corrupt, &RedactSecret, later),
        Err(AppendError::Corrupt(_))
    ));
    let stale = verified(after(head, B)).commit(&s, Some(head), End::start(log.topic()), later);
    assert_eq!(
        log.store(&stale, later).expect("store"),
        Stored::Moved(end_of(log))
    );
    let first = Head::empty(0).extended(&lines(&A[..1]));
    let behind = verified(after(first, B)).commit(&s, Some(first), end_of(log), later);
    assert_eq!(log.store(&behind, later).expect("store"), Stored::HeadMoved);
    assert_eq!(streams_of(log), stored);

    log.stop(OPERATION).expect("stop");
    assert!(matches!(
        log.append(&s, after(head, B), &RedactSecret, later),
        Err(AppendError::Stopped(_))
    ));
    assert_eq!(streams_of(log), stored);
}

pub fn the_newest_of_an_identity_s_streams_is_its_last_append(log: &mut dyn Log) {
    assert_eq!(log.identities().expect("identities"), []);
    push_at(log, &stream(2, "a"), "test", A, Timestamp(30));
    push_at(log, &stream(1, "b"), "test", A, Timestamp(40));
    push_at(log, &stream(1, "a"), "test", A, Timestamp(50));
    push_at(log, &stream(1, "a"), "test", B, Timestamp(20));
    let restarted = append(1, 0, Digest::EMPTY_CHAIN, B);
    append_at(log, &stream(2, "a"), restarted, Timestamp(25));

    let identities = log.identities().expect("identities");
    assert_eq!(
        identities,
        [
            IdentityStreams {
                identity: IdentityId([1; 16]),
                streams: 2,
                last_append: Timestamp(40),
            },
            IdentityStreams {
                identity: IdentityId([2; 16]),
                streams: 1,
                last_append: Timestamp(25),
            },
        ]
    );
    for identity in identities {
        let times = streams_of(log)
            .into_iter()
            .filter(|(stream, _)| stream.identity == identity.identity)
            .map(|(_, at)| at);
        assert_eq!(times.max(), Some(identity.last_append));
    }
}

pub fn streams_are_paged_in_byte_order_of_identity_then_path(log: &mut dyn Log) {
    let mut expected = Vec::new();
    for (at, s) in [
        stream(2, "a"),
        stream(1, "b"),
        stream(1, "a/z"),
        stream(1, "B"),
        stream(1, "a"),
    ]
    .into_iter()
    .enumerate()
    {
        let at = Timestamp(i64::try_from(at).expect("small"));
        push_at(log, &s, "test", &["x\n"], at);
        expected.push((s, at));
    }
    expected.sort();
    assert_eq!(expected[0].0, stream(1, "B"));
    assert_eq!(expected[2].0, stream(1, "a/z"));

    let page = |after: Option<&StreamId>, limit| log.streams(after, limit).expect("streams");
    assert_eq!(page(None, 2), expected[..2]);
    assert_eq!(page(Some(&expected[1].0), 2), expected[2..4]);
    assert_eq!(page(Some(&expected[3].0), 2), expected[4..]);
    assert_eq!(page(Some(&expected[4].0), 2), []);
    assert_eq!(page(Some(&stream(1, "a/")), 1), expected[2..3]);
    assert_eq!(page(None, 0), []);
}

/// Returns a line long enough to stub: its first chunk, a chunk between, and
/// part of a third.
fn long_line() -> String {
    let text = "too long to store whole ".repeat(100);
    format!("{{\"type\":\"user\",\"text\":\"{text}\"}}\n")
}

/// Returns the lengths of the prefix and the suffix a stub of `line` keeps:
/// its first chunk, and its last chunk.
fn cut(line: &str) -> (usize, usize) {
    (1024, line.len() - (line.len() - 1) / 1024 * 1024)
}

/// Returns a stub of `line` that keeps its first `prefix` and last `suffix`
/// bytes and no chaining values.
fn kept(line: &str, prefix: usize, suffix: usize) -> Kept {
    let bytes = line.as_bytes();
    Kept::Stub {
        prefix: Bytes::copy_from_slice(&bytes[..prefix]),
        suffix: Bytes::copy_from_slice(&bytes[bytes.len() - suffix..]),
        chaining_values: Bytes::new(),
    }
}

/// Returns a whole entry's bytes.
fn whole(entry: &Entry) -> Bytes {
    match &entry.kept {
        Kept::Whole(bytes) => bytes.clone(),
        kept => panic!("expected a whole line, got {kept:?}"),
    }
}

/// Returns what the stub of `line` keeps, as [`cut`] cuts it.
fn stub_kept(line: &str) -> Kept {
    stub(line).into_kept()
}

/// Returns the stub of `line`, as [`cut`] cuts it.
fn stub(line: &str) -> Stub {
    let (prefix, suffix) = cut(line);
    Stub::of(line.as_bytes(), prefix as u64, suffix as u64).expect("a line of three chunks")
}

fn append_lines(head: Head, lines: Vec<Line>) -> Append {
    Append::continuing(head, harness("test"), lines)
}

pub fn stub_covers_the_whole_line(log: &mut dyn Log) {
    let s = stream(1, "a");
    let head = seed(log, &s, A);
    let line = long_line();
    let text = [B[0], &line, B[1]];
    let lines = vec![
        Line::Whole(Bytes::from_static(B[0].as_bytes())),
        Line::Stub(stub(&line)),
        Line::Whole(Bytes::from_static(B[1].as_bytes())),
    ];
    let next = commit(log, &s, append_lines(head, lines));
    assert_eq!(
        next,
        Head {
            generation: 0,
            end: head.end + len(&text),
            seq: head.seq + 3,
            chain: chain(head.chain, &text),
        }
    );

    let entries = all(log);
    let entries = &entries[A.len()..];
    let stubbed = &entries[1];
    assert!(stubbed.is_stub());
    assert_eq!(stubbed.kept, stub_kept(&line));
    assert_eq!(stubbed.len, line.len() as u64);
    assert_eq!(stubbed.digest, Digest::of(line.as_bytes()));
    assert_eq!(stubbed.stored_digest, stub_kept(&line).digest());
    assert_eq!(entries[0].stored_digest, entries[0].digest);
    assert_eq!(entries[2].offset, stubbed.offset + line.len() as u64);
    assert!(!entries[0].is_stub() && !entries[2].is_stub());
}

pub fn an_unredacted_stub_keeps_its_chaining_values(log: &mut dyn Log) {
    let s = stream(1, "a");
    let head = seed(log, &s, A);
    let sent = stub(&long_line());
    commit(log, &s, append_lines(head, vec![Line::Stub(sent.clone())]));
    let stored = all(log).pop().expect("entries");
    assert!(!stored.redacted);
    assert!(!sent.chaining_values().is_empty());
    assert_eq!(stored.kept, sent.into_kept());
}

pub fn stub_resent_whole_is_duplicate(log: &mut dyn Log) {
    let s = stream(1, "a");
    let head = seed(log, &s, A);
    let line = long_line();
    let next = commit(log, &s, append_lines(head, vec![Line::Stub(stub(&line))]));
    let whole = append_lines(head, lines(&[&line]));
    assert_eq!(apply(log, &s, whole), Appended::Duplicate(next));
    assert!(all(log).last().expect("entries").is_stub());
}

pub fn a_stub_whose_bytes_are_not_its_line_s_is_corrupt(log: &mut dyn Log) {
    let s = stream(1, "a");
    let head = seed(log, &s, A);
    let line = long_line();
    let honest = stub(&line);
    let claimed = append_lines(head, vec![Line::Stub(honest.clone())]).after;
    let altered = |bytes: &Bytes, at: usize| {
        let mut bytes = bytes.to_vec();
        bytes[at] ^= 1;
        Bytes::from(bytes)
    };
    let (prefix, suffix, values) = (honest.prefix(), honest.suffix(), honest.chaining_values());
    for (prefix, suffix, values) in [
        (altered(prefix, 0), suffix.clone(), values.clone()),
        (
            prefix.clone(),
            altered(suffix, suffix.len() - 1),
            values.clone(),
        ),
        (prefix.clone(), suffix.clone(), altered(values, 31)),
    ] {
        let forged = Stub::new(honest.cuts(), prefix, suffix, values).expect("same lengths");
        let mut append = append_lines(head, vec![Line::Stub(forged)]);
        append.after = claimed;
        match log.append(&s, append, &RedactSecret, APPENDED) {
            Err(AppendError::Corrupt(Corrupt { claimed: got, .. })) => assert_eq!(got, claimed),
            other => panic!("expected Corrupt, got {other:?}"),
        }
    }
    assert_eq!(head_of(log, &s), Some(head));
    assert_eq!(all(log).len(), A.len());
}

pub fn scrub_finds_nothing_in_a_healthy_log(log: &mut dyn Log) {
    assert_eq!(log.scrub().expect("scrub"), Report::default());

    let a = stream(1, "a");
    let b = stream(1, "b");
    let head = seed(log, &a, A);
    commit(
        log,
        &a,
        append_lines(head, vec![Line::Stub(stub(&long_line()))]),
    );
    commit(log, &a, append(1, 0, Digest::EMPTY_CHAIN, B));
    seed(log, &b, B);

    assert_eq!(
        log.scrub().expect("scrub"),
        Report {
            streams: 2,
            generations: 3,
            entries: (A.len() + 1 + B.len() + B.len()) as u64,
            problems: Vec::new(),
            topic_problems: Vec::new(),
        }
    );
}

/// What [`RedactSecret`] redacts.
pub const SECRET: &str = "s3cr3t";

/// Redacts every occurrence of [`SECRET`], so the suite can check what
/// redaction does to entries. Logs under test are built with it. It hands a
/// stub's chaining values back as they were, so the suite checks that a log
/// drops them.
#[derive(Clone, Copy, Default, Debug)]
pub struct RedactSecret;

/// Redacts every occurrence of [`SECRET`] with the placeholder twice, which
/// is longer than the secret, so that a redacted stub keeps more than its
/// line, which otherwise only a stub a restore or an unarchive stores can.
#[derive(Clone, Copy, Default, Debug)]
pub struct RedactSecretTwice;

fn replace_secret(bytes: &Bytes, placeholder: &[u8]) -> Option<Bytes> {
    let secret = SECRET.as_bytes();
    if !bytes.windows(secret.len()).any(|window| window == secret) {
        return None;
    }
    let mut redacted = Vec::with_capacity(bytes.len());
    let mut rest = bytes.as_ref();
    while let Some(&byte) = rest.first() {
        if let Some(after) = rest.strip_prefix(secret) {
            redacted.extend_from_slice(placeholder);
            rest = after;
        } else {
            redacted.push(byte);
            rest = &rest[1..];
        }
    }
    Some(Bytes::from(redacted))
}

fn redact_secret(kept: &Kept, placeholder: &[u8]) -> Option<Kept> {
    match kept {
        Kept::Whole(bytes) => replace_secret(bytes, placeholder).map(Kept::Whole),
        Kept::Stub {
            prefix,
            suffix,
            chaining_values,
        } => {
            let (new_prefix, new_suffix) = (
                replace_secret(prefix, placeholder),
                replace_secret(suffix, placeholder),
            );
            (new_prefix.is_some() || new_suffix.is_some()).then(|| Kept::Stub {
                prefix: new_prefix.unwrap_or_else(|| prefix.clone()),
                suffix: new_suffix.unwrap_or_else(|| suffix.clone()),
                chaining_values: chaining_values.clone(),
            })
        }
        Kept::Lost { .. } => None,
    }
}

impl Redact for RedactSecret {
    fn redact(&self, kept: &Kept) -> Option<Kept> {
        redact_secret(kept, PLACEHOLDER)
    }
}

impl Redact for RedactSecretTwice {
    fn redact(&self, kept: &Kept) -> Option<Kept> {
        redact_secret(kept, &PLACEHOLDER.repeat(2))
    }
}

const SECRET_LINE: &str = "token s3cr3t and s3cr3t\n";
const REDACTED_LINE: &str = "token [RDCTD] and [RDCTD]\n";

pub fn redaction_keeps_what_the_collector_sent(log: &mut dyn Log) {
    let s = stream(1, "a");
    let head = seed(log, &s, A);
    let next = commit(log, &s, after(head, &[SECRET_LINE]));
    assert_eq!(
        next,
        Head {
            generation: 0,
            end: head.end + len(&[SECRET_LINE]),
            seq: head.seq + 1,
            chain: chain(head.chain, &[SECRET_LINE]),
        }
    );

    let entries = all(log);
    let redacted = entries.last().expect("entries");
    assert!(redacted.redacted);
    assert_eq!(
        redacted.kept,
        Kept::Whole(Bytes::from_static(REDACTED_LINE.as_bytes()))
    );
    assert_eq!(redacted.len, SECRET_LINE.len() as u64);
    assert_eq!(redacted.digest, Digest::of(SECRET_LINE.as_bytes()));
    assert_eq!(redacted.stored_digest, redacted.kept.digest());
    assert!(entries[..A.len()].iter().all(|entry| !entry.redacted));
}

pub fn redacted_line_resent_is_duplicate(log: &mut dyn Log) {
    let s = stream(1, "a");
    let head = seed(log, &s, A);
    let next = commit(log, &s, after(head, &[SECRET_LINE]));
    assert_eq!(
        apply(log, &s, after(head, &[SECRET_LINE])),
        Appended::Duplicate(next)
    );
    assert_eq!(all(log).len(), A.len() + 1);
}

/// Returns a line long enough to stub, with [`SECRET`] at both ends.
fn secret_at_both_ends() -> String {
    let middle = "a long middle that is cut out ".repeat(80);
    format!("{SECRET}, then {middle}, then {SECRET}\n")
}

pub fn stub_is_redacted_at_both_ends_and_keeps_no_chaining_values(log: &mut dyn Log) {
    let s = stream(1, "a");
    let head = seed(log, &s, A);
    let line = secret_at_both_ends();
    commit(log, &s, append_lines(head, vec![Line::Stub(stub(&line))]));
    let entries = all(log);
    let redacted = &entries[A.len()];
    assert!(redacted.redacted && redacted.is_stub());
    let (prefix, suffix) = cut(&line);
    let placeholder = str::from_utf8(PLACEHOLDER).expect("ASCII");
    assert_eq!(
        redacted.kept,
        kept(
            &line.replace(SECRET, placeholder),
            prefix + placeholder.len() - SECRET.len(),
            suffix + placeholder.len() - SECRET.len()
        )
    );
    assert_eq!(redacted.len, line.len() as u64);
    assert_eq!(redacted.digest, Digest::of(line.as_bytes()));
}

pub fn scrub_accepts_redacted_entries(log: &mut dyn Log) {
    let s = stream(1, "a");
    let head = seed(log, &s, A);
    let head = commit(log, &s, after(head, &[SECRET_LINE]));
    let line = secret_at_both_ends();
    commit(log, &s, append_lines(head, vec![Line::Stub(stub(&line))]));
    let report = log.scrub().expect("scrub");
    assert_eq!(report.problems, Vec::new());
    assert_eq!(report.topic_problems, Vec::new());
}

fn topic_chain_at(log: &dyn Log, lsn: Lsn) -> Option<Digest> {
    log.topic_chain(lsn).expect("topic_chain")
}

pub fn topic_chain_starts_at_its_topics_seed(log: &mut dyn Log) {
    let seed = topic_chain_at(log, Lsn(0)).expect("seed");
    assert_eq!(seed, log.topic().seed());
    assert_eq!(topic_chain_at(log, Lsn(1)), None);
    seed_stream(log);
    assert_eq!(topic_chain_at(log, Lsn(0)), Some(seed));
}

fn seed_stream(log: &mut dyn Log) {
    seed(log, &stream(1, "a"), A);
}

pub fn topic_chain_links_entries_in_lsn_order(log: &mut dyn Log) {
    let a = stream(1, "a");
    let b = stream(2, "b");
    let head_a = seed(log, &a, &A[..1]);
    let head_b = seed(log, &b, &B[..1]);
    let head_a = commit(log, &a, after(head_a, &A[1..]));
    commit(log, &b, after(head_b, &B[1..]));
    commit(
        log,
        &a,
        append_lines(head_a, vec![Line::Stub(stub(&long_line()))]),
    );

    let entries = all(log);
    let mut chain = topic_chain_at(log, Lsn(0)).expect("seed");
    for entry in &entries {
        chain = chain.link_leaf(entry.leaf().digest());
        assert_eq!(entry.topic_chain, chain, "at {:?}", entry.lsn);
        assert_eq!(topic_chain_at(log, entry.lsn), Some(chain));
    }
    let last = entries.last().expect("entries").lsn;
    assert_eq!(topic_chain_at(log, last.next()), None);
}

pub fn identical_lines_in_two_streams_chain_differently(log: &mut dyn Log) {
    let a = stream(1, "a");
    let b = stream(1, "b");
    seed(log, &a, &A[..1]);
    seed(log, &b, &A[..1]);
    let entries = all(log);
    assert_eq!(entries[0].kept, entries[1].kept);
    assert_ne!(entries[0].leaf().digest(), entries[1].leaf().digest());
}

pub fn rejected_appends_leave_the_topic_chain_alone(log: &mut dyn Log) {
    let s = stream(1, "a");
    let head = seed(log, &s, A);
    let last = all(log).last().expect("entries").lsn;
    let chain = topic_chain_at(log, last);

    let resend = append(0, 0, Digest::EMPTY_CHAIN, A);
    assert_eq!(apply(log, &s, resend), Appended::Duplicate(head));
    let gap = append(0, head.end + 1, head.chain, B);
    assert_eq!(apply(log, &s, gap), Appended::Conflict(head));
    let mut corrupt = after(head, B);
    corrupt.after = Digest::of(b"not the chain");
    assert!(matches!(
        log.append(&s, corrupt, &RedactSecret, APPENDED),
        Err(AppendError::Corrupt(_))
    ));

    assert_eq!(topic_chain_at(log, last), chain);
    assert_eq!(topic_chain_at(log, last.next()), None);
}

pub fn empty_append_starting_a_generation_stores_no_head(log: &mut dyn Log) {
    let s = stream(1, "a");
    let head = seed(log, &s, A);
    let entries = all(log);
    let empty = append(1, 0, Digest::EMPTY_CHAIN, &[]);
    assert_eq!(commit(log, &s, empty), Head::empty(1));
    assert_eq!(head_of(log, &s), Some(head));

    let unknown = stream(1, "b");
    let empty = append(0, 0, Digest::EMPTY_CHAIN, &[]);
    assert_eq!(commit(log, &unknown, empty), Head::empty(0));
    assert_eq!(head_of(log, &unknown), None);
    assert_eq!(all(log), entries);
}

/// Returns where `log` ends, which both of its traits must agree on.
fn end_of(log: &dyn Log) -> End {
    let end = LogRead::end(log).expect("end");
    assert_eq!(LogWrite::end(log).expect("end"), end);
    end
}

pub fn end_follows_the_last_entry(log: &mut dyn Log) {
    let seed = topic_chain_at(log, Lsn(0)).expect("seed");
    assert_eq!(
        end_of(log),
        End {
            lsn: Lsn(0),
            topic_chain: seed
        }
    );
    seed_stream(log);
    let last = all(log).pop().expect("entries");
    assert_eq!(
        end_of(log),
        End {
            lsn: last.lsn,
            topic_chain: last.topic_chain
        }
    );
}

fn verified(append: Append) -> Verified {
    append.verify(&RedactSecret).expect("verify")
}

fn store(log: &mut dyn Log, commit: &Commit) -> Stored {
    log.store(commit, APPENDED).expect("store")
}

/// Returns `entry` without its topic chain, to compare it with an entry of
/// another topic.
fn unchained(mut entry: Entry) -> Entry {
    entry.topic_chain = Digest::EMPTY_CHAIN;
    entry
}

pub fn store_after_another_end_stores_nothing(log: &mut dyn Log) {
    let a = stream(1, "a");
    let b = stream(1, "b");
    let stale = verified(after(Head::empty(0), B)).commit(&b, None, end_of(log), APPENDED);
    seed(log, &a, A);
    let end = end_of(log);
    let entries = all(log);

    assert_eq!(store(log, &stale), Stored::Moved(end));
    assert_eq!(all(log), entries);
    assert_eq!(head_of(log, &b), None);
    assert_eq!(end_of(log), end);
}

pub fn store_after_a_moved_head_stores_nothing(log: &mut dyn Log) {
    let s = stream(1, "a");
    let head = seed(log, &s, A);
    let end = end_of(log);
    let entries = all(log);

    let unknown = verified(after(Head::empty(0), B)).commit(&s, None, end, APPENDED);
    assert_eq!(store(log, &unknown), Stored::HeadMoved);
    let first = Head::empty(0).extended(&lines(&A[..1]));
    let behind = verified(after(first, B)).commit(&s, Some(first), end, APPENDED);
    assert_eq!(store(log, &behind), Stored::HeadMoved);

    assert_eq!(all(log), entries);
    assert_eq!(head_of(log, &s), Some(head));
    assert_eq!(end_of(log), end);
}

pub fn a_commit_of_several_streams_stores_as_their_appends(log: &mut dyn Log) {
    let a = stream(1, "a");
    let b = stream(2, "b");
    let appends = [
        (&a, append(0, 0, Digest::EMPTY_CHAIN, &A[..1])),
        (&a, after(Head::empty(0).extended(&lines(&A[..1])), &A[1..])),
        (
            &b,
            Append {
                harness: harness("other"),
                ..append(0, 0, Digest::EMPTY_CHAIN, B)
            },
        ),
        (&a, append(1, 0, Digest::EMPTY_CHAIN, &A[..2])),
        (&b, after(Head::empty(0).extended(&lines(B)), &A[2..])),
    ];
    let mut reference = MemoryLog::new(TopicId([0; 16]));
    for (stream, append) in &appends {
        commit(&mut reference, stream, append.clone());
    }

    let (first, rest) = appends.split_first().expect("appends");
    let head_a = commit(log, first.0, first.1.clone());
    let end = end_of(log);
    let mut laid = Commit::new(end);
    for (stream, append) in rest {
        let at = (*stream == &a).then_some(head_a);
        laid.extend(stream, at, &verified(append.clone()), APPENDED);
    }
    let stored = store(log, &laid);

    assert!(matches!(stored, Stored::Committed { end, .. } if end == laid.end()));
    assert_eq!(end_of(log), laid.end());
    let expected: Vec<Entry> = all(&reference).into_iter().map(unchained).collect();
    let entries: Vec<Entry> = all(log).into_iter().map(unchained).collect();
    assert_eq!(entries, expected);
    for stream in [&a, &b] {
        assert_eq!(head_of(log, stream), head_of(&reference, stream));
        for generation in 0..2 {
            let stored = entries_of(log, stream, generation, 0..u64::MAX);
            let wanted = entries_of(&reference, stream, generation, 0..u64::MAX);
            assert_eq!(stored.len(), wanted.len(), "{stream:?} {generation}");
        }
    }
    assert_eq!(trainable(log), trainable(&reference));
    let report = log.scrub().expect("scrub");
    assert_eq!(report.problems, Vec::new());
    assert_eq!(report.topic_problems, Vec::new());
}

const OPERATION: OperationId = OperationId([0x0e; 16]);

fn stopped(log: &dyn Log) -> Option<Stopped> {
    let stopped = LogRead::stopped(log).expect("stopped");
    assert_eq!(LogWrite::stopped(log).expect("stopped"), stopped);
    stopped
}

pub fn a_stopped_log_stores_and_trains_nothing_and_still_reads(log: &mut dyn Log) {
    let s = stream(1, "a");
    push_records(log, &records(0, 400));
    let end = end_of(log);
    let before = (all(log), trainable(log));
    assert_eq!(stopped(log), None);

    let stop = log.stop(OPERATION).expect("stop");
    assert_eq!(
        stop,
        Stopped {
            end,
            operation: OPERATION
        }
    );
    assert_eq!(stopped(log), Some(stop));
    let next = Append::continuing(head_of(log, &s).expect("head"), harness("test"), lines(B));
    assert!(matches!(
        log.append(&s, next.clone(), &RedactSecret, APPENDED),
        Err(AppendError::Stopped(found)) if found == stop
    ));
    let laid = verified(next).commit(&s, head_of(log, &s), end, APPENDED);
    assert_eq!(store(log, &laid), Stored::Stopped(stop));
    assert!(matches!(log.train(0, MIB), Ok(None)));

    assert_eq!((all(log), trainable(log)), before);
    assert_eq!(end_of(log), end);
    log.resume().expect("resume");
    assert!(matches!(log.train(0, MIB), Ok(Some(_))));
}

pub fn a_resumed_log_stores_again(log: &mut dyn Log) {
    let s = stream(1, "a");
    let head = seed(log, &s, A);
    log.stop(OPERATION).expect("stop");
    log.resume().expect("resume");
    assert_eq!(stopped(log), None);
    commit(log, &s, after(head, B));
    assert_eq!(all(log).len(), A.len() + B.len());
    log.resume().expect("resume");
    assert_eq!(stopped(log), None);
}

pub fn a_second_stop_names_the_later_operation(log: &mut dyn Log) {
    seed_stream(log);
    let end = end_of(log);
    log.stop(OPERATION).expect("stop");
    let later = OperationId([0x0f; 16]);
    let stop = log.stop(later).expect("stop");
    assert_eq!(
        stop,
        Stopped {
            end,
            operation: later
        }
    );
    assert_eq!(stopped(log), Some(stop));
}

/// Returns a log of two identities' streams in two harnesses, with a
/// stream's second generation, a stub and a redacted line.
#[must_use]
pub fn source() -> MemoryLog {
    let mut log = MemoryLog::new(TopicId([0x5; 16]));
    let (a, b) = (stream(1, "a"), stream(2, "b"));
    let head = push(&mut log, &a, "claude-code-cli", &["one\n", "two\n"]);
    push(&mut log, &b, "other", &[format!("key {SECRET} here\n")]);
    commit(
        &mut log,
        &a,
        append_lines(head, vec![Line::Stub(stub(&long_line()))]),
    );
    restart(&mut log, &a, "claude-code-cli", &["three\n"]);
    push(&mut log, &b, "other", &["four\n"]);
    log
}

/// Returns the entries of `log` as a section of a backup holds them.
#[must_use]
pub fn section_of(log: &dyn LogRead) -> Vec<section::Entry> {
    log.read(Lsn(0), ReadLimit::UNLIMITED)
        .expect("read")
        .into_iter()
        .map(section::Entry::from)
        .collect()
}

/// Returns `log` restored into a log of its topic with its entries at
/// `lost` lost.
#[must_use]
pub fn losing(log: &MemoryLog, lost: &[Lsn]) -> MemoryLog {
    let mut losing = MemoryLog::new(log.topic());
    let section = section_of(log)
        .into_iter()
        .zip(1..)
        .map(|(mut entry, lsn)| {
            if lost.contains(&Lsn(lsn)) {
                entry.kept = Kept::Lost {
                    stored_digest: entry.kept.digest(),
                };
            }
            entry
        })
        .collect();
    losing
        .restore(End::start(log.topic()), section, APPENDED)
        .expect("restore");
    losing
}

/// Returns `entries` with their topic chain linked again from `seed`.
fn rechained(entries: Vec<Entry>, seed: Digest) -> Vec<Entry> {
    let mut chain = seed;
    entries
        .into_iter()
        .map(|mut entry| {
            chain = chain.link_leaf(entry.leaf().digest());
            entry.topic_chain = chain;
            entry
        })
        .collect()
}

fn restore(log: &mut dyn Log, after: End, entries: Vec<section::Entry>) -> End {
    log.restore(after, entries, APPENDED).expect("restore")
}

fn assert_restored_from(log: &dyn Log, source: &MemoryLog) {
    let seed = topic_chain_at(log, Lsn(0)).expect("seed");
    let expected = rechained(all(source), seed);
    assert_eq!(all(log), expected);
    let last = expected.last().expect("entries");
    assert_eq!(
        end_of(log),
        End {
            lsn: last.lsn,
            topic_chain: last.topic_chain
        }
    );
    for entry in &expected {
        assert_eq!(head_of(log, &entry.stream), head_of(source, &entry.stream));
    }
    assert_eq!(trainable(log).bytes, trainable(source).bytes);
    let report = log.scrub().expect("scrub");
    assert_eq!(report.problems, Vec::new());
    assert_eq!(report.topic_problems, Vec::new());
}

pub fn a_section_restored_into_an_empty_log_reads_back_entry_for_entry(log: &mut dyn Log) {
    let source = source();
    let end = end_of(log);
    let restored = restore(log, end, section_of(&source));
    assert_eq!(restored, end_of(log));
    assert_restored_from(log, &source);
    assert!(all(log).iter().any(|entry| entry.redacted));
    assert!(all(log).iter().any(Entry::is_stub));
}

pub fn a_restore_in_several_batches_equals_one_in_one(log: &mut dyn Log) {
    let source = source();
    let mut end = end_of(log);
    for batch in section_of(&source).chunks(2) {
        end = restore(log, end, batch.to_vec());
    }
    assert_restored_from(log, &source);
}

pub fn a_restore_sets_the_append_time_of_the_streams_it_stores(log: &mut dyn Log) {
    let section = section_of(&source());
    let (first, second) = section.split_at(5);
    let mut expected = BTreeMap::new();
    let mut end = end_of(log);
    for (batch, at) in [(first, Timestamp(10)), (second, Timestamp(20))] {
        end = log.restore(end, batch.to_vec(), at).expect("restore");
        for entry in batch {
            expected.insert(entry.stream.clone(), at);
        }
    }
    let expected: Vec<_> = expected.into_iter().collect();
    assert_eq!(expected.len(), 2);
    assert_ne!(expected[0].1, expected[1].1);
    assert_eq!(streams_of(log), expected);

    let refused = log.restore(End::start(log.topic()), section, Timestamp(30));
    assert!(
        matches!(refused, Err(section::RestoreError::Moved { .. })),
        "{refused:?}"
    );
    assert_eq!(streams_of(log), expected);
}

pub fn a_restored_entry_keeps_the_stored_time_its_record_holds(log: &mut dyn Log) {
    let mut section = section_of(&source());
    for (entry, at) in section.iter_mut().zip(1..) {
        entry.stored = Timestamp(-at);
    }
    let restored = Timestamp(APPENDED.0 + 1);
    let end = end_of(log);
    log.restore(end, section.clone(), restored)
        .expect("restore");

    let stored: Vec<Timestamp> = all(log).iter().map(|entry| entry.stored).collect();
    let held: Vec<Timestamp> = section.iter().map(|entry| entry.stored).collect();
    assert_eq!(stored, held);
    assert!(!stored.contains(&restored));
    let streams = streams_of(log);
    assert_eq!(streams.len(), 2);
    assert!(streams.iter().all(|(_, at)| *at == restored), "{streams:?}");
}

/// Returns `entry` as lost, keeping only the digest of what it kept.
fn lost(kept: &Kept) -> Kept {
    Kept::Lost {
        stored_digest: kept.digest(),
    }
}

pub fn a_restored_lost_entry_keeps_its_place_and_both_chains(log: &mut dyn Log) {
    let source = source();
    let mut section = section_of(&source);
    let losing = [1, 2, 3];
    assert!(section[1].kept.trainable() > 0);
    assert!(section[2].redacted && section[3].kept.is_stub());
    for &at in &losing {
        section[at].kept = lost(&section[at].kept);
    }
    let end = end_of(log);
    restore(log, end, section);

    let seed = topic_chain_at(log, Lsn(0)).expect("seed");
    let mut expected = rechained(all(&source), seed);
    for &at in &losing {
        expected[at].kept = lost(&expected[at].kept);
    }
    let restored = all(log);
    assert_eq!(restored, expected);
    assert_eq!(rechained(restored.clone(), seed), restored);
    for entry in &expected {
        assert_eq!(head_of(log, &entry.stream), head_of(&source, &entry.stream));
    }
    let lost_trainable: u64 = losing
        .iter()
        .map(|&at| all(&source)[at].kept.trainable())
        .sum();
    assert_eq!(
        trainable(log).bytes,
        trainable(&source).bytes - lost_trainable
    );
    let report = log.scrub().expect("scrub");
    let reported: Vec<(StreamId, u64)> = report
        .problems
        .into_iter()
        .map(|problem| match problem.kind {
            ProblemKind::Lost { seq } => (problem.stream, seq),
            kind => panic!("expected only lost entries, got {kind:?}"),
        })
        .collect();
    let expected_lost: Vec<(StreamId, u64)> = losing
        .iter()
        .map(|&at| (expected[at].stream.clone(), expected[at].seq))
        .collect();
    assert_eq!(
        reported.iter().collect::<HashSet<_>>(),
        expected_lost.iter().collect::<HashSet<_>>()
    );
    assert_eq!(reported.len(), losing.len());
    assert_eq!(report.topic_problems, Vec::new());
}

pub fn a_lost_entry_that_skips_a_generation_is_not_restored(log: &mut dyn Log) {
    let s = stream(1, "a");
    let mut skipping = kept_whole(&s, 2, "two\n");
    skipping.kept = lost(&skipping.kept);
    assert!(matches!(
        assert_not_restored(log, vec![kept_whole(&s, 0, "one\n"), skipping]),
        section::RestoreError::Generation { generation: 2, .. }
    ));
}

/// Returns a whole, unredacted entry of `stream` in `generation`.
fn kept_whole(stream: &StreamId, generation: u32, text: &str) -> section::Entry {
    section::Entry {
        stream: stream.clone(),
        harness: harness("test"),
        generation,
        len: text.len() as u64,
        digest: Digest::of(text.as_bytes()),
        kept: Kept::Whole(Bytes::copy_from_slice(text.as_bytes())),
        redacted: false,
        stored: APPENDED,
    }
}

fn assert_not_restored(log: &mut dyn Log, entries: Vec<section::Entry>) -> section::RestoreError {
    let end = end_of(log);
    let before = all(log);
    let refused = log.restore(end, entries, APPENDED).expect_err("refused");
    assert_eq!(all(log), before);
    assert_eq!(end_of(log), end);
    refused
}

pub fn a_generation_that_skips_is_not_restored(log: &mut dyn Log) {
    let s = stream(1, "a");
    let skipped = vec![kept_whole(&s, 0, "one\n"), kept_whole(&s, 2, "two\n")];
    assert!(matches!(
        assert_not_restored(log, skipped),
        section::RestoreError::Generation { generation: 2, .. }
    ));
    let late = vec![kept_whole(&s, 1, "one\n")];
    assert!(matches!(
        assert_not_restored(log, late),
        section::RestoreError::Generation { generation: 1, .. }
    ));
    seed(log, &s, A);
    let behind = vec![kept_whole(&s, 2, "two\n")];
    assert!(matches!(
        assert_not_restored(log, behind),
        section::RestoreError::Generation { generation: 2, .. }
    ));
}

pub fn a_stub_that_keeps_too_much_is_not_restored(log: &mut dyn Log) {
    let s = stream(1, "a");
    let line = long_line();
    let mut whole = kept_whole(&s, 0, &line);
    whole.kept = kept(&line, line.len() - 3, 3);
    let entries = vec![kept_whole(&s, 0, "one\n"), whole];
    assert!(matches!(
        assert_not_restored(log, entries),
        section::RestoreError::Unproven {
            error: ProofError::NoMiddle { .. },
            ..
        }
    ));
}

pub fn a_redacted_stub_that_keeps_more_than_its_line_is_restored(log: &mut dyn Log) {
    let mut source = MemoryLog::new(TopicId([0x5; 16]));
    let s = stream(1, "a");
    let line = SECRET.repeat(512);
    let stub = Stub::of(line.as_bytes(), 1024, 1024).expect("a line of three chunks");
    let appended = source
        .append(
            &s,
            append_lines(Head::empty(0), vec![Line::Stub(stub)]),
            &RedactSecretTwice,
            APPENDED,
        )
        .expect("append");
    assert!(matches!(appended.0, Appended::Committed(_)));
    let section = section_of(&source);
    assert!(section[0].redacted && section[0].kept.len() > section[0].len);
    let end = end_of(log);
    restore(log, end, section);
    assert_restored_from(log, &source);
}

/// Returns the redacted mark and the chaining values of the stub in
/// `section`, to change them.
fn stub_in(section: &mut [section::Entry]) -> (&mut bool, &mut Bytes) {
    section
        .iter_mut()
        .find_map(|entry| match &mut entry.kept {
            Kept::Stub {
                chaining_values, ..
            } => Some((&mut entry.redacted, chaining_values)),
            Kept::Whole(_) | Kept::Lost { .. } => None,
        })
        .expect("the section holds a stub")
}

/// Returns the section of [`source`] with its stub's chaining values as
/// `change` makes them.
fn section_with_chaining_values(change: impl FnOnce(&Bytes) -> Bytes) -> Vec<section::Entry> {
    let mut section = section_of(&source());
    let (_, chaining_values) = stub_in(&mut section);
    *chaining_values = change(chaining_values);
    section
}

pub fn an_unredacted_stub_without_chaining_values_is_not_restored(log: &mut dyn Log) {
    let section = section_with_chaining_values(|_| Bytes::new());
    assert!(matches!(
        assert_not_restored(log, section),
        section::RestoreError::Unproven {
            error: ProofError::Lengths,
            ..
        }
    ));
}

pub fn a_stub_with_another_count_of_chaining_values_is_not_restored(log: &mut dyn Log) {
    let section =
        section_with_chaining_values(|values| [values.as_ref(), &[0; 32]].concat().into());
    assert!(matches!(
        assert_not_restored(log, section),
        section::RestoreError::Unproven {
            error: ProofError::Lengths,
            ..
        }
    ));
}

pub fn a_stub_whose_chaining_values_give_another_digest_is_not_restored(log: &mut dyn Log) {
    let section = section_with_chaining_values(|values| {
        let mut altered = values.to_vec();
        altered[0] ^= 1;
        altered.into()
    });
    assert!(matches!(
        assert_not_restored(log, section),
        section::RestoreError::Altered { .. }
    ));
}

pub fn a_redacted_stub_with_chaining_values_is_not_restored(log: &mut dyn Log) {
    let mut section = section_of(&source());
    *stub_in(&mut section).0 = true;
    assert!(matches!(
        assert_not_restored(log, section),
        section::RestoreError::RedactedChainingValues { .. }
    ));
}

pub fn a_batch_that_does_not_continue_the_end_is_not_restored(log: &mut dyn Log) {
    let source = source();
    let section = section_of(&source);
    let start = end_of(log);
    let end = restore(log, start, section[..2].to_vec());
    let before = all(log);

    let refused = log.restore(start, section[2..].to_vec(), APPENDED);
    assert!(matches!(
        refused,
        Err(section::RestoreError::Moved { after, end: found }) if after == start && found == end
    ));
    assert_eq!(all(log), before);
    assert_eq!(end_of(log), end);
}

pub fn a_stopped_log_restores_nothing(log: &mut dyn Log) {
    let stop = log.stop(OPERATION).expect("stop");
    let refused = assert_not_restored(log, section_of(&source()));
    assert!(matches!(refused, section::RestoreError::Stopped(found) if found == stop));
}

const TOPIC_A: TopicId = TopicId([0xa; 16]);
const TOPIC_B: TopicId = TopicId([0xb; 16]);

fn has_log(logs: &mut dyn Logs, topic: TopicId) -> bool {
    logs.log(topic).expect("log").is_some()
}

pub fn new_logs_hold_no_topic(logs: &mut dyn Logs) {
    assert_eq!(logs.topics().unwrap(), []);
    assert!(!has_log(logs, TOPIC_A));
}

pub fn created_log_is_listed_and_found_empty(logs: &mut dyn Logs) {
    let created = logs.create(TOPIC_A).expect("create");
    assert_eq!(created.head(&stream(1, "a")).unwrap(), None);
    assert_eq!(logs.topics().unwrap(), [TOPIC_A]);
    assert!(has_log(logs, TOPIC_A));
    assert!(!has_log(logs, TOPIC_B));
}

pub fn creating_a_log_twice_is_refused(logs: &mut dyn Logs) {
    let head = push(
        logs.create(TOPIC_A).expect("create"),
        &stream(1, "a"),
        "h",
        A,
    );
    assert!(logs.create(TOPIC_A).is_err());
    let log = logs.log(TOPIC_A).unwrap().expect("log");
    assert_eq!(log.head(&stream(1, "a")).unwrap(), Some(head));
}

pub fn topics_logs_are_apart(logs: &mut dyn Logs) {
    push(
        logs.create(TOPIC_B).expect("create"),
        &stream(1, "a"),
        "h",
        A,
    );
    logs.create(TOPIC_A).expect("create");
    assert_eq!(logs.topics().unwrap(), [TOPIC_A, TOPIC_B]);
    let log = logs.log(TOPIC_A).unwrap().expect("log");
    assert_eq!(log.head(&stream(1, "a")).unwrap(), None);
}

pub fn removed_log_is_gone_with_its_entries(logs: &mut dyn Logs) {
    push(
        logs.create(TOPIC_A).expect("create"),
        &stream(1, "a"),
        "h",
        A,
    );
    logs.create(TOPIC_B).expect("create");
    logs.remove(TOPIC_A).expect("remove");
    assert_eq!(logs.topics().unwrap(), [TOPIC_B]);
    assert!(!has_log(logs, TOPIC_A));
    assert!(has_log(logs, TOPIC_B));
}

pub fn removing_a_topic_without_a_log_changes_nothing(logs: &mut dyn Logs) {
    logs.create(TOPIC_B).expect("create");
    logs.remove(TOPIC_A).expect("remove");
    assert_eq!(logs.topics().unwrap(), [TOPIC_B]);
}

pub fn a_closed_log_is_found_again_with_its_entries(logs: &mut dyn Logs) {
    let head = push(
        logs.create(TOPIC_A).expect("create"),
        &stream(1, "a"),
        "h",
        A,
    );
    logs.close(TOPIC_A);
    logs.close(TOPIC_B);
    let log = logs.log(TOPIC_A).unwrap().expect("log");
    assert_eq!(log.head(&stream(1, "a")).unwrap(), Some(head));
    assert_eq!(logs.topics().unwrap(), [TOPIC_A]);
}

fn entries_in(log: &mut dyn LogWrite, stream: &StreamId) -> Option<Head> {
    log.head(stream).expect("head")
}

pub fn a_staged_log_moved_into_place_is_the_topics_log(logs: &mut dyn Logs) {
    let s = stream(1, "a");
    let old = push(logs.create(TOPIC_A).expect("create"), &s, "h", &["old\n"]);
    let staged = logs.staged(TOPIC_A).expect("staged");
    assert_eq!(entries_in(staged, &s), None);
    let new = push(staged, &s, "h", &["new\n", "newer\n"]);
    assert_eq!(logs.staged_topics().unwrap(), [TOPIC_A]);
    assert_eq!(logs.topics().unwrap(), [TOPIC_A]);
    let log = logs.log(TOPIC_A).expect("log").expect("a log");
    assert_eq!(entries_in(log, &s), Some(old));

    logs.move_staged(TOPIC_A).expect("move_staged");
    assert_eq!(logs.staged_topics().unwrap(), []);
    assert_eq!(logs.topics().unwrap(), [TOPIC_A]);
    let log = logs.log(TOPIC_A).expect("log").expect("a log");
    assert_eq!(entries_in(log, &s), Some(new));

    let staged = logs.staged(TOPIC_B).expect("staged");
    let moved = push(staged, &s, "h", &["b\n"]);
    logs.move_staged(TOPIC_B).expect("move_staged");
    assert_eq!(logs.topics().unwrap(), [TOPIC_A, TOPIC_B]);
    let log = logs.log(TOPIC_B).expect("log").expect("a log");
    assert_eq!(entries_in(log, &s), Some(moved));
}

pub fn a_staged_log_removed_leaves_nothing(logs: &mut dyn Logs) {
    let s = stream(1, "a");
    push(logs.staged(TOPIC_A).expect("staged"), &s, "h", &["one\n"]);
    logs.remove_staged(TOPIC_A).expect("remove_staged");
    assert_eq!(logs.staged_topics().unwrap(), []);
    assert_eq!(logs.topics().unwrap(), []);
    assert!(!has_log(logs, TOPIC_A));
    let staged = logs.staged(TOPIC_A).expect("staged");
    assert_eq!(entries_in(staged, &s), None);
    logs.remove_staged(TOPIC_A).expect("remove_staged");
    logs.remove_staged(TOPIC_A).expect("remove_staged");
}

pub fn moving_a_topic_without_a_staged_log_is_refused(logs: &mut dyn Logs) {
    let s = stream(1, "a");
    let head = push(logs.create(TOPIC_A).expect("create"), &s, "h", &["one\n"]);
    assert!(logs.move_staged(TOPIC_A).is_err());
    let log = logs.log(TOPIC_A).expect("log").expect("a log");
    assert_eq!(entries_in(log, &s), Some(head));
}

/// Logs holding one topic's log, which create and remove none.
pub struct OneTopic<L>(pub TopicId, pub L);

impl<L: LogWrite> Logs for OneTopic<L> {
    fn log(&mut self, topic: TopicId) -> Result<Option<&mut dyn LogWrite>, StorageError> {
        Ok((topic == self.0).then_some(&mut self.1 as &mut dyn LogWrite))
    }

    fn create(&mut self, _: TopicId) -> Result<&mut dyn LogWrite, StorageError> {
        Err(StorageError::new("these logs hold one topic only"))
    }

    fn close(&mut self, _: TopicId) {}

    fn remove(&mut self, _: TopicId) -> Result<(), StorageError> {
        Err(StorageError::new("these logs hold one topic only"))
    }

    fn topics(&self) -> Result<Vec<TopicId>, StorageError> {
        Ok(vec![self.0])
    }

    fn staged(&mut self, _: TopicId) -> Result<&mut dyn LogWrite, StorageError> {
        Err(StorageError::new("these logs hold one topic only"))
    }

    fn move_staged(&mut self, _: TopicId) -> Result<(), StorageError> {
        Err(StorageError::new("these logs hold one topic only"))
    }

    fn remove_staged(&mut self, _: TopicId) -> Result<(), StorageError> {
        Err(StorageError::new("these logs hold one topic only"))
    }

    fn staged_topics(&self) -> Result<Vec<TopicId>, StorageError> {
        Ok(Vec::new())
    }
}

pub const MIB: u64 = 1 << 20;

/// Returns `count` distinct transcript-shaped lines of about 500 bytes,
/// numbered from `first`.
#[must_use]
pub fn records(first: usize, count: usize) -> Vec<Vec<u8>> {
    (first..first + count)
        .map(|i| {
            format!(
                "{{\"type\":\"assistant\",\"uuid\":\"{i:08x}-{:04x}\",\"cwd\":\"/home/a/{}\",\
                 \"message\":{{\"role\":\"assistant\",\"content\":\"step {i}: {}\"}}}}\n",
                i * 7919 % 65_521,
                i % 13,
                "lorem ipsum dolor ".repeat(i % 17 + 12),
            )
            .into_bytes()
        })
        .collect()
}

fn push_records(log: &mut dyn Log, records: &[Vec<u8>]) -> u64 {
    push(log, &stream(1, "a"), "h", records);
    records.iter().map(|record| record.len() as u64).sum()
}

fn trainable(log: &dyn Log) -> Trainable {
    log.trainable().expect("trainable")
}

pub fn a_new_log_has_nothing_trainable(log: &mut dyn Log) {
    assert_eq!(trainable(log), Trainable::default());
}

pub fn the_start_of_each_whole_kept_line_is_trainable(log: &mut dyn Log) {
    let s = stream(1, "a");
    let wide = "x".repeat(40 << 10);
    let head = seed(log, &s, &["one\n", &wide]);
    let head = commit(log, &s, after(head, &[SECRET_LINE]));
    let append = Append::continuing(head, harness("test"), vec![Line::Stub(stub(&long_line()))]);
    commit(log, &s, append.clone());
    assert!(matches!(apply(log, &s, append), Appended::Duplicate(_)));
    assert_eq!(
        trainable(log),
        Trainable {
            bytes: 4 + Kept::TRAINABLE_PREFIX + REDACTED_LINE.len() as u64,
            trained: 0
        }
    );
}

pub fn training_on_too_small_a_sample_is_refused(log: &mut dyn Log) {
    push_records(log, &records(0, 10));
    assert!(matches!(
        log.train(0, 2 * MIB),
        Err(TrainError::TooSmall { items: 10, .. })
    ));
    let wide = "x".repeat(20 << 10);
    push(log, &stream(1, "b"), "h", &[&wide; 6]);
    assert!(matches!(
        log.train(0, Kept::TRAINABLE_PREFIX * 6),
        Err(TrainError::TooSmall { items: 6, .. })
    ));
    assert_eq!(trainable(log).trained, 0);
}

pub fn training_records_the_trainable_bytes_it_was_trained_at(log: &mut dyn Log) {
    let bytes = push_records(log, &records(0, 400));
    let trained = log.train(0, 2 * MIB).expect("train").expect("trained");
    assert_eq!(trained.trained, bytes);
    assert_eq!(trained.items, 400);
    assert_eq!(trained.sample, bytes);
    assert_eq!(
        trainable(log),
        Trainable {
            bytes,
            trained: bytes
        }
    );
}

pub fn a_sample_takes_the_newest_entries_up_to_its_size(log: &mut dyn Log) {
    let records = records(0, 400);
    push_records(log, &records);
    let budget = 100 << 10;
    let trained = log.train(0, budget).expect("train").expect("trained");
    let mut left = budget;
    let newest = records
        .iter()
        .rev()
        .take_while(|record| {
            let taken = left > 0;
            left = left.saturating_sub(record.len() as u64);
            taken
        })
        .count();
    assert_eq!(trained.sample, budget);
    assert_eq!(trained.items, newest as u64);
}

pub fn a_training_on_stale_numbers_trains_nothing(log: &mut dyn Log) {
    push_records(log, &records(0, 400));
    assert_eq!(log.train(5, 2 * MIB).unwrap(), None);
    let trained = log.train(0, 2 * MIB).unwrap().expect("trained");
    assert_eq!(log.train(0, 2 * MIB).unwrap(), None);
    assert_eq!(trainable(log).trained, trained.trained);
}

pub fn a_training_with_nothing_appended_since_trains_nothing(log: &mut dyn Log) {
    push_records(log, &records(0, 400));
    let trained = log.train(0, 2 * MIB).unwrap().expect("trained");
    assert_eq!(log.train(trained.trained, 2 * MIB).unwrap(), None);
}

pub fn training_again_moves_trained_on(log: &mut dyn Log) {
    let first = push_records(log, &records(0, 400));
    log.train(0, 2 * MIB).unwrap().expect("trained");
    let more = push_records(log, &records(400, 400));
    assert_eq!(
        trainable(log),
        Trainable {
            bytes: first + more,
            trained: first
        }
    );
    let again = log.train(first, 2 * MIB).unwrap().expect("trained");
    assert_eq!(again.trained, first + more);
}
