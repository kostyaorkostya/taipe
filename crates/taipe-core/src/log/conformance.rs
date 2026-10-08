//! Conformance suite for [`LogWrite`] and [`LogRead`] implementations.
//!
//! Instantiate it with [`log_conformance!`](crate::log_conformance), passing
//! an expression that returns an empty log.

#![allow(
    clippy::missing_panics_doc,
    clippy::needless_pass_by_value,
    reason = "test cases assert, and all take the log under test by value"
)]

use std::path::PathBuf;

use bytes::Bytes;

use super::{
    Append, Appended, Corrupt, Digest, Entry, Head, IdentityId, LogRead, LogWrite, Lsn, StreamId,
};

#[macro_export]
macro_rules! log_conformance {
    ($new:expr) => {
        $crate::log_conformance!(@tests $new;
            unknown_stream_has_no_head,
            first_append_creates_stream,
            append_at_head_commits,
            empty_append_at_head_commits_nothing,
            resend_is_duplicate,
            resend_of_middle_is_duplicate,
            changed_resend_conflicts,
            misaligned_resend_conflicts,
            gap_conflicts,
            overlap_past_end_conflicts,
            wrong_before_conflicts,
            next_generation_restarts_offsets,
            next_generation_with_nonempty_before_conflicts,
            skipped_generation_conflicts,
            earlier_generation_conflicts,
            unknown_stream_conflicts_as_empty_generation_zero,
            corrupt_append_stores_nothing,
            lsns_follow_commit_order_across_streams,
            read_respects_from_and_limit,
            read_stream_selects_generation_and_seqs,
            identities_never_share_a_stream,
        );
    };
    (@tests $new:expr; $($name:ident),* $(,)?) => {
        $(
            #[test]
            fn $name() {
                $crate::log::conformance::$name($new());
            }
        )*
    };
}

fn stream(identity: u64, path: &str) -> StreamId {
    StreamId {
        identity: IdentityId(identity),
        path: PathBuf::from(path),
    }
}

fn lines(lines: &[&str]) -> Vec<Bytes> {
    lines
        .iter()
        .map(|line| Bytes::copy_from_slice(line.as_bytes()))
        .collect()
}

fn chain(before: Digest, lines: &[&str]) -> Digest {
    lines.iter().fold(before, |chain, line| {
        chain.link(Digest::of(line.as_bytes()))
    })
}

fn append(generation: u32, start: u64, before: Digest, text: &[&str]) -> Append {
    Append {
        generation,
        start,
        before,
        after: chain(before, text),
        lines: lines(text),
    }
}

fn after(head: Head, text: &[&str]) -> Append {
    append(head.generation, head.end, head.chain, text)
}

fn committed(appended: Result<Appended, Corrupt>) -> Head {
    match appended {
        Ok(Appended::Committed(head)) => head,
        other => panic!("expected Committed, got {other:?}"),
    }
}

fn seed<L: LogWrite>(log: &mut L, stream: &StreamId, text: &[&str]) -> Head {
    committed(log.append(stream, append(0, 0, Digest::EMPTY_CHAIN, text)))
}

fn len(text: &[&str]) -> u64 {
    text.iter().map(|line| line.len() as u64).sum()
}

const A: &[&str] = &["one\n", "two\n", "three\n"];
const B: &[&str] = &["four\n", "five\n"];

pub fn unknown_stream_has_no_head<L: LogWrite + LogRead>(log: L) {
    assert_eq!(log.head(&stream(1, "a")), None);
    assert_eq!(log.read(Lsn(0), usize::MAX), Vec::new());
}

pub fn first_append_creates_stream<L: LogWrite + LogRead>(mut log: L) {
    let s = stream(1, "a");
    let head = seed(&mut log, &s, A);
    let expected = Head {
        generation: 0,
        end: len(A),
        seq: 3,
        chain: chain(Digest::EMPTY_CHAIN, A),
    };
    assert_eq!(head, expected);
    assert_eq!(log.head(&s), Some(expected));

    let entries = log.read(Lsn(0), usize::MAX);
    let mut offset = 0;
    for (seq, (entry, line)) in entries.iter().zip(A).enumerate() {
        assert_eq!(
            *entry,
            Entry {
                lsn: Lsn(entry.lsn.0),
                stream: s.clone(),
                generation: 0,
                seq: seq as u64,
                offset,
                digest: Digest::of(line.as_bytes()),
                bytes: Bytes::copy_from_slice(line.as_bytes()),
            }
        );
        offset += line.len() as u64;
    }
    assert_eq!(entries.len(), A.len());
}

pub fn append_at_head_commits<L: LogWrite + LogRead>(mut log: L) {
    let s = stream(1, "a");
    let head = seed(&mut log, &s, A);
    let head = committed(log.append(&s, after(head, B)));
    assert_eq!(
        head,
        Head {
            generation: 0,
            end: len(A) + len(B),
            seq: 5,
            chain: chain(Digest::EMPTY_CHAIN, &[A, B].concat()),
        }
    );
    let entries = log.read_stream(&s, 0, 0..u64::MAX);
    let seqs: Vec<u64> = entries.iter().map(|entry| entry.seq).collect();
    assert_eq!(seqs, [0, 1, 2, 3, 4]);
    assert_eq!(entries[3].offset, len(A));
}

pub fn empty_append_at_head_commits_nothing<L: LogWrite + LogRead>(mut log: L) {
    let s = stream(1, "a");
    let head = seed(&mut log, &s, A);
    assert_eq!(committed(log.append(&s, after(head, &[]))), head);
    assert_eq!(log.read(Lsn(0), usize::MAX).len(), A.len());
}

pub fn resend_is_duplicate<L: LogWrite + LogRead>(mut log: L) {
    let s = stream(1, "a");
    let head = seed(&mut log, &s, A);
    let resend = append(0, 0, Digest::EMPTY_CHAIN, A);
    assert_eq!(log.append(&s, resend), Ok(Appended::Duplicate(head)));
    assert_eq!(log.read(Lsn(0), usize::MAX).len(), A.len());
}

pub fn resend_of_middle_is_duplicate<L: LogWrite + LogRead>(mut log: L) {
    let s = stream(1, "a");
    let head = seed(&mut log, &s, A);
    let before = chain(Digest::EMPTY_CHAIN, &A[..1]);
    let resend = append(0, len(&A[..1]), before, &A[1..2]);
    assert_eq!(log.append(&s, resend), Ok(Appended::Duplicate(head)));
}

pub fn changed_resend_conflicts<L: LogWrite + LogRead>(mut log: L) {
    let s = stream(1, "a");
    let head = seed(&mut log, &s, A);
    let changed = append(0, 0, Digest::EMPTY_CHAIN, &["ONE\n", "TWO\n"]);
    assert_eq!(log.append(&s, changed), Ok(Appended::Conflict(head)));
}

pub fn misaligned_resend_conflicts<L: LogWrite + LogRead>(mut log: L) {
    let s = stream(1, "a");
    let head = seed(&mut log, &s, &["onetwo\n", "three\n"]);
    let misaligned = append(0, 3, Digest::EMPTY_CHAIN, &["two\n"]);
    assert_eq!(log.append(&s, misaligned), Ok(Appended::Conflict(head)));
}

pub fn gap_conflicts<L: LogWrite + LogRead>(mut log: L) {
    let s = stream(1, "a");
    let head = seed(&mut log, &s, A);
    let gap = append(0, head.end + 1, head.chain, B);
    assert_eq!(log.append(&s, gap), Ok(Appended::Conflict(head)));
    assert_eq!(log.head(&s), Some(head));
}

pub fn overlap_past_end_conflicts<L: LogWrite + LogRead>(mut log: L) {
    let s = stream(1, "a");
    let head = seed(&mut log, &s, A);
    let before = chain(Digest::EMPTY_CHAIN, &A[..2]);
    let overlap = append(0, len(&A[..2]), before, &[A[2], B[0]]);
    assert_eq!(log.append(&s, overlap), Ok(Appended::Conflict(head)));
    assert_eq!(log.read(Lsn(0), usize::MAX).len(), A.len());
}

pub fn wrong_before_conflicts<L: LogWrite + LogRead>(mut log: L) {
    let s = stream(1, "a");
    let head = seed(&mut log, &s, A);
    let wrong = append(0, head.end, Digest::of(b"elsewhere"), B);
    assert_eq!(log.append(&s, wrong), Ok(Appended::Conflict(head)));
}

pub fn next_generation_restarts_offsets<L: LogWrite + LogRead>(mut log: L) {
    let s = stream(1, "a");
    seed(&mut log, &s, A);
    let head = committed(log.append(&s, append(1, 0, Digest::EMPTY_CHAIN, B)));
    assert_eq!(
        head,
        Head {
            generation: 1,
            end: len(B),
            seq: 2,
            chain: chain(Digest::EMPTY_CHAIN, B),
        }
    );
    assert_eq!(log.head(&s), Some(head));

    let first = log.read_stream(&s, 0, 0..u64::MAX);
    assert_eq!(first.len(), A.len());
    let second = log.read_stream(&s, 1, 0..u64::MAX);
    let positions: Vec<(u64, u64)> = second.iter().map(|e| (e.seq, e.offset)).collect();
    assert_eq!(positions, [(0, 0), (1, len(&B[..1]))]);
}

pub fn next_generation_with_nonempty_before_conflicts<L: LogWrite + LogRead>(mut log: L) {
    let s = stream(1, "a");
    let head = seed(&mut log, &s, A);
    let wrong = append(1, 0, head.chain, B);
    assert_eq!(log.append(&s, wrong), Ok(Appended::Conflict(head)));
}

pub fn skipped_generation_conflicts<L: LogWrite + LogRead>(mut log: L) {
    let s = stream(1, "a");
    let head = seed(&mut log, &s, A);
    let skipped = append(2, 0, Digest::EMPTY_CHAIN, B);
    assert_eq!(log.append(&s, skipped), Ok(Appended::Conflict(head)));
}

pub fn earlier_generation_conflicts<L: LogWrite + LogRead>(mut log: L) {
    let s = stream(1, "a");
    let first = seed(&mut log, &s, A);
    let head = committed(log.append(&s, append(1, 0, Digest::EMPTY_CHAIN, B)));
    assert_eq!(
        log.append(&s, after(first, B)),
        Ok(Appended::Conflict(head))
    );
    let resend = append(0, 0, Digest::EMPTY_CHAIN, A);
    assert_eq!(log.append(&s, resend), Ok(Appended::Conflict(head)));
}

pub fn unknown_stream_conflicts_as_empty_generation_zero<L: LogWrite + LogRead>(mut log: L) {
    let s = stream(1, "a");
    let later = append(1, 0, Digest::EMPTY_CHAIN, A);
    assert_eq!(
        log.append(&s, later),
        Ok(Appended::Conflict(Head::empty(0)))
    );
    assert_eq!(log.head(&s), None);
    assert_eq!(log.read(Lsn(0), usize::MAX), Vec::new());
}

pub fn corrupt_append_stores_nothing<L: LogWrite + LogRead>(mut log: L) {
    let s = stream(1, "a");
    let head = seed(&mut log, &s, A);
    let mut corrupt = after(head, B);
    let claimed = Digest::of(b"not the chain");
    corrupt.after = claimed;
    assert_eq!(
        log.append(&s, corrupt),
        Err(Corrupt {
            claimed,
            computed: chain(head.chain, B),
        })
    );
    assert_eq!(log.head(&s), Some(head));
    assert_eq!(log.read(Lsn(0), usize::MAX).len(), A.len());
}

pub fn lsns_follow_commit_order_across_streams<L: LogWrite + LogRead>(mut log: L) {
    let a = stream(1, "a");
    let b = stream(1, "b");
    let head_a = seed(&mut log, &a, &A[..1]);
    let head_b = seed(&mut log, &b, &B[..1]);
    committed(log.append(&a, after(head_a, &A[1..2])));
    committed(log.append(&b, after(head_b, &B[1..2])));

    let entries = log.read(Lsn(0), usize::MAX);
    let order: Vec<(&StreamId, u64)> = entries.iter().map(|e| (&e.stream, e.seq)).collect();
    assert_eq!(order, [(&a, 0), (&b, 0), (&a, 1), (&b, 1)]);
    assert!(entries.windows(2).all(|pair| pair[0].lsn < pair[1].lsn));
}

pub fn read_respects_from_and_limit<L: LogWrite + LogRead>(mut log: L) {
    let s = stream(1, "a");
    seed(&mut log, &s, A);
    let all = log.read(Lsn(0), usize::MAX);
    assert_eq!(log.read(all[1].lsn, 1), all[1..2]);
    assert_eq!(log.read(all[1].lsn, usize::MAX), all[1..]);
    assert_eq!(log.read(Lsn(0), 0), Vec::new());
    assert_eq!(log.read(Lsn(all[2].lsn.0 + 1), usize::MAX), Vec::new());
}

pub fn read_stream_selects_generation_and_seqs<L: LogWrite + LogRead>(mut log: L) {
    let s = stream(1, "a");
    let other = stream(1, "b");
    seed(&mut log, &s, A);
    seed(&mut log, &other, B);
    committed(log.append(&s, append(1, 0, Digest::EMPTY_CHAIN, B)));

    let bytes =
        |entries: Vec<Entry>| -> Vec<Bytes> { entries.into_iter().map(|e| e.bytes).collect() };
    assert_eq!(bytes(log.read_stream(&s, 0, 1..3)), lines(&A[1..3]));
    assert_eq!(bytes(log.read_stream(&s, 0, 2..10)), lines(&A[2..]));
    assert_eq!(bytes(log.read_stream(&s, 1, 0..1)), lines(&B[..1]));
    assert_eq!(log.read_stream(&s, 0, 3..5), Vec::new());
    assert_eq!(log.read_stream(&s, 2, 0..u64::MAX), Vec::new());
    assert_eq!(log.read_stream(&stream(2, "a"), 0, 0..u64::MAX), Vec::new());
}

pub fn identities_never_share_a_stream<L: LogWrite + LogRead>(mut log: L) {
    let mine = stream(1, "a");
    let theirs = stream(2, "a");
    let head = seed(&mut log, &mine, A);
    assert_eq!(log.head(&theirs), None);
    assert_eq!(seed(&mut log, &theirs, A), head);
    assert_eq!(log.read_stream(&mine, 0, 0..u64::MAX).len(), A.len());
    assert_eq!(log.read_stream(&theirs, 0, 0..u64::MAX).len(), A.len());
}
