use std::ffi::OsString;
use std::os::unix::ffi::OsStringExt;

use bytes::Bytes;
use proptest::collection::vec;
use proptest::prelude::*;
use serde::Serialize;
use serde::de::DeserializeOwned;

use taipe_core::index::{Checkpoint, DocId, Kind, SessionId, Timestamp};
use taipe_core::log::{
    Append, Appended, Digest, Entry, Harness, Head, IdentityId, Kept, Line, Lsn, StreamId,
};
use taipe_core::search::{
    After, Collapse, Cursor, EntryRef, Filter, Hit, Order, Page, Query, Snippet, TimeKey,
};

fn round_trip<T: Serialize + DeserializeOwned>(value: &T) -> T {
    postcard::from_bytes(&postcard::to_stdvec(value).unwrap()).unwrap()
}

fn digest() -> impl Strategy<Value = Digest> {
    any::<[u8; 32]>().prop_map(Digest::from_bytes)
}

fn line() -> impl Strategy<Value = Line> {
    prop_oneof![
        vec(any::<u8>(), 0..64).prop_map(|bytes| Line::Whole(Bytes::from(bytes))),
        (
            vec(any::<u8>(), 0..16),
            vec(any::<u8>(), 0..16),
            any::<u64>(),
            digest()
        )
            .prop_map(|(prefix, suffix, len, digest)| Line::Stub {
                prefix: Bytes::from(prefix),
                suffix: Bytes::from(suffix),
                len,
                digest,
            }),
    ]
}

fn head() -> impl Strategy<Value = Head> {
    (any::<u32>(), any::<u64>(), any::<u64>(), digest()).prop_map(
        |(generation, end, seq, chain)| Head {
            generation,
            end,
            seq,
            chain,
        },
    )
}

proptest! {
    #[test]
    fn streams_keep_paths_that_are_not_utf8(identity: [u8; 16], path in vec(any::<u8>(), 0..64)) {
        let stream = StreamId::new(IdentityId(identity), OsString::from_vec(path));
        prop_assert_eq!(round_trip(&stream), stream);
    }

    #[test]
    fn appends_survive_a_round_trip(
        harness in ".*",
        generation: u32,
        start: u64,
        before in digest(),
        after in digest(),
        lines in vec(line(), 0..8),
    ) {
        let append = Append {
            harness: Harness(harness),
            generation,
            start,
            before,
            after,
            lines,
        };
        prop_assert_eq!(round_trip(&append), append);
    }

    #[test]
    fn outcomes_survive_a_round_trip(head in head(), outcome in 0..3_u8) {
        let appended = match outcome {
            0 => Appended::Committed(head),
            1 => Appended::Duplicate(head),
            _ => Appended::Conflict(head),
        };
        prop_assert_eq!(round_trip(&appended), appended);
    }
}

fn time_key(ts: i64, lsn: u64) -> TimeKey {
    TimeKey {
        ts: Timestamp(ts),
        doc: DocId {
            lsn: Lsn(lsn),
            n: 1,
        },
    }
}

fn cursor(after: After) -> Cursor {
    Cursor {
        at: Checkpoint {
            lsn: Lsn(9),
            topic_chain: Digest::of(b"chain"),
        },
        after,
    }
}

#[test]
fn queries_survive_a_round_trip() {
    for (order, after) in [
        (Order::Relevance, After::Rank(40)),
        (Order::Newest, After::Newest(time_key(5, 3))),
        (Order::Oldest, After::Oldest(time_key(i64::MIN, 4))),
    ] {
        let query = Query {
            terms: vec!["connection refused".to_owned()],
            exclude: vec!["panic".to_owned()],
            filter: Filter {
                time: Some(Timestamp(1)..Timestamp(2)),
                sessions: vec![SessionId::from("s-1")],
                exclude_sessions: vec![SessionId::from("s-2")],
                kinds: vec![Kind::Prompt, Kind::ToolOutput, Kind::Other],
                tools: vec!["Bash".to_owned()],
            },
            order,
            collapse: Some(Collapse::Session),
            limit: 50,
            after: Some(cursor(after)),
            exclude_entries: vec![EntryRef {
                lsn: Lsn(7),
                topic_chain: Digest::of(b"seven"),
            }],
            exclude_texts: vec![Digest::of(b"text")],
        };
        assert_eq!(round_trip(&query), query);
    }
    let query: Query = Query::default();
    assert_eq!(round_trip(&query), query);
}

#[test]
fn pages_survive_a_round_trip() {
    let entry = EntryRef {
        lsn: Lsn(3),
        topic_chain: Digest::of(b"three"),
    };
    let page = Page {
        hits: vec![Hit {
            doc: DocId { lsn: Lsn(3), n: 0 },
            entry,
            text: Digest::of(b"text"),
            len: 4,
            truncated: true,
            ts: Some(Timestamp(-5)),
            session: Some(SessionId::from("s-1")),
            agent: Some("a-1".to_owned()),
            kind: Kind::ToolCall,
            tool: Some("mcp__server__tool".to_owned()),
            call: Some("toolu_01".to_owned()),
            score: Some(0.75),
            snippet: Snippet {
                text: "a connection refused".to_owned(),
                start: 60,
                matches: vec![2..12, 13..20],
            },
        }],
        at: Lsn(12),
        next: Some(cursor(After::Rank(1))),
        ignored: vec![2],
    };
    assert_eq!(round_trip(&page), page);
}

#[test]
fn entries_survive_a_round_trip() {
    for kept in [
        Kept::Whole(Bytes::from_static(b"one\n")),
        Kept::Stub {
            prefix: Bytes::from_static(b"{\"a\""),
            suffix: Bytes::from_static(b"}\n"),
        },
    ] {
        let entry = Entry {
            lsn: Lsn(1),
            stream: StreamId::new(IdentityId([2; 16]), OsString::from_vec(b"a-\xff".to_vec())),
            harness: Harness::from("claude-code"),
            generation: 3,
            seq: 4,
            offset: 5,
            len: 600,
            digest: Digest::of(b"line"),
            kept,
            redacted: true,
            stored_digest: Digest::of(b"kept"),
            topic_chain: Digest::of(b"chain"),
        };
        assert_eq!(round_trip(&entry), entry);
    }
}
