#![no_main]

use bytes::Bytes;
use libfuzzer_sys::fuzz_target;
use taipe_core::index::{Bump, KeyRef, Parsers, Timestamp, Yielded};
use taipe_core::log::{Digest, Entry, IdentityId, Kept, Lsn, StreamId};

const PATHS: [&[u8]; 3] = [
    b"agy/c/.system_generated/logs/transcript_full.jsonl",
    b"agy/c/.system_generated/steps/2/output.txt",
    b"agy/c/.system_generated/subagents/d.json",
];

fn check(parsers: &Parsers, path: &[u8], kept: Kept, limit: usize) {
    let entry = Entry {
        lsn: Lsn(1),
        stream: StreamId::new(IdentityId([1; 16]), path.to_vec()),
        harness: taipe_parsers::ANTIGRAVITY_CLI.into(),
        generation: 0,
        seq: 0,
        offset: 0,
        len: kept.len(),
        digest: Digest::EMPTY_CHAIN,
        kept,
        redacted: false,
        stored_digest: Digest::EMPTY_CHAIN,
        topic_chain: Digest::EMPTY_CHAIN,
        stored: Timestamp(0),
    };
    let arena = Bump::new();
    let mut out = Yielded::default();
    parsers.parse(&entry, &arena, &mut out);
    for link in &out.links {
        assert_eq!(link.lsn, entry.lsn);
        assert!(
            link.child.len() <= Parsers::MAX_SESSION_ID_BYTES
                && link.parent.len() <= Parsers::MAX_SESSION_ID_BYTES
        );
    }
    let docs = out.docs;
    assert!(docs.len() <= 256);
    assert!(docs.windows(2).all(|pair| pair[0].id < pair[1].id));
    for doc in &docs {
        assert_eq!(doc.id.lsn, entry.lsn);
        assert!(!doc.text.contains('\0'));
        assert!(doc.text.len() <= limit, "{} bytes of text", doc.text.len());
        assert!(doc.ts.is_some());
        assert!(!matches!(doc.key, KeyRef::Placeholder { .. }));
        for id in [doc.session, doc.main].into_iter().flatten() {
            assert!(id.len() <= Parsers::MAX_SESSION_ID_BYTES);
        }
        for id in [doc.tool, doc.call].into_iter().flatten() {
            assert!(id.len() <= Parsers::MAX_TOOL_AND_CALL_BYTES);
        }
    }
}

fuzz_target!(|data: &[u8]| {
    let split = data.first().map_or(0, |&b| usize::from(b)).min(data.len());
    let (prefix, suffix) = data.split_at(split);
    for line_ceiling in [1 << 20, 64] {
        let parsers = taipe_parsers::parsers(line_ceiling);
        let ceiling = usize::try_from(line_ceiling).unwrap();
        for path in PATHS.into_iter().chain([prefix]) {
            check(
                &parsers,
                path,
                Kept::Whole(Bytes::copy_from_slice(data)),
                data.len().min(ceiling),
            );
            check(
                &parsers,
                path,
                Kept::Stub {
                    prefix: Bytes::copy_from_slice(prefix),
                    suffix: Bytes::copy_from_slice(suffix),
                    chaining_values: Bytes::new(),
                },
                (data.len() + 1).min(ceiling),
            );
        }
    }
});
