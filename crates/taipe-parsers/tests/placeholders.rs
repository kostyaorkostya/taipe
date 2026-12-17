//! No parser keys a doc as a skipped or a lost entry's placeholder.

use bytes::Bytes;
use proptest::prelude::*;
use taipe_core::index::{Bump, KeyRef, Timestamp, Yielded};
use taipe_core::log::{Digest, Entry, IdentityId, Kept, Lsn, StreamId};

const STREAMS: [(&str, &[u8]); 4] = [
    (taipe_parsers::CLAUDE_CODE, b"claude/p/s.jsonl"),
    (
        taipe_parsers::CLAUDE_CODE,
        b"claude/p/s/tool-results/b1.txt",
    ),
    (
        taipe_parsers::ANTIGRAVITY_CLI,
        b"agy/c/.system_generated/logs/transcript_full.jsonl",
    ),
    (
        taipe_parsers::ANTIGRAVITY_CLI,
        b"agy/c/.system_generated/steps/2/output.txt",
    ),
];

/// Returns whether the parsers yield any doc of `kept` on any of
/// [`STREAMS`], asserting that none is keyed as a placeholder.
fn docs_keyed_as_parsed(kept: &Kept) -> bool {
    let parsers = taipe_parsers::parsers(1 << 20);
    let mut any = false;
    for (harness, path) in STREAMS {
        let entry = Entry {
            lsn: Lsn(1),
            stream: StreamId::new(IdentityId([1; 16]), path.to_vec()),
            harness: harness.into(),
            generation: 0,
            seq: 0,
            offset: 0,
            len: kept.len(),
            digest: Digest::of(b"line"),
            kept: kept.clone(),
            redacted: false,
            stored_digest: Digest::EMPTY_CHAIN,
            topic_chain: Digest::EMPTY_CHAIN,
            stored: Timestamp(0),
        };
        let arena = Bump::new();
        let mut out = Yielded::default();
        parsers.parse(&entry, &arena, &mut out);
        assert!(
            out.docs
                .iter()
                .all(|doc| !matches!(doc.key, KeyRef::Placeholder { .. }))
        );
        any |= !out.docs.is_empty();
    }
    any
}

#[test]
fn no_parser_keys_a_doc_of_a_record_as_a_placeholder() {
    for line in [
        r#"{"type":"user","sessionId":"s","message":{"role":"user","content":"no uuid"}}"#,
        r#"{"type":"user","uuid":"u","sessionId":"s","message":{"role":"user","content":"hi"}}"#,
        r#"{"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","created_at":"2026-12-16T12:49:11Z","content":"hello"}"#,
        "not a record",
    ] {
        assert!(docs_keyed_as_parsed(&Kept::Whole(Bytes::from(line))));
    }
}

proptest! {
    #[test]
    fn no_parser_keys_a_doc_of_any_line_as_a_placeholder(
        line: Vec<u8>,
        prefix: Vec<u8>,
        suffix: Vec<u8>,
    ) {
        docs_keyed_as_parsed(&Kept::Whole(Bytes::from(line)));
        docs_keyed_as_parsed(&Kept::Stub {
            prefix: Bytes::from(prefix),
            suffix: Bytes::from(suffix),
            chaining_values: Bytes::new(),
        });
    }
}
