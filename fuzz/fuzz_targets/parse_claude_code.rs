#![no_main]

use bytes::Bytes;
use libfuzzer_sys::fuzz_target;
use taipe_core::index::{Bump, Parsers};
use taipe_core::log::{Digest, Entry, IdentityId, Kept, Lsn, StreamId};

fn check(parsers: &Parsers, kept: Kept, input: usize) {
    let entry = Entry {
        lsn: Lsn(1),
        stream: StreamId::new(IdentityId([1; 16]), "s.jsonl"),
        harness: taipe_parsers::CLAUDE_CODE.into(),
        generation: 0,
        seq: 0,
        offset: 0,
        len: kept.len(),
        digest: Digest::EMPTY_CHAIN,
        kept,
        redacted: false,
        stored_digest: Digest::EMPTY_CHAIN,
        topic_chain: Digest::EMPTY_CHAIN,
    };
    let arena = Bump::new();
    let mut docs = Vec::new();
    parsers.parse(&entry, &arena, &mut docs);
    assert!(docs.len() <= 256);
    assert!(docs.windows(2).all(|pair| pair[0].id < pair[1].id));
    let mut text = 0;
    for doc in &docs {
        assert_eq!(doc.id.lsn, entry.lsn);
        assert!(!doc.text.contains('\0'));
        text += doc.text.len();
    }
    assert!(text <= 3 * input + 2, "{text} bytes of text from {input}");
}

fuzz_target!(|data: &[u8]| {
    let parsers = taipe_parsers::parsers();
    check(
        &parsers,
        Kept::Whole(Bytes::copy_from_slice(data)),
        data.len(),
    );
    let split = data.first().map_or(0, |&b| usize::from(b)).min(data.len());
    let (prefix, suffix) = data.split_at(split);
    check(
        &parsers,
        Kept::Stub {
            prefix: Bytes::copy_from_slice(prefix),
            suffix: Bytes::copy_from_slice(suffix),
            chaining_values: Bytes::new(),
        },
        data.len(),
    );
});
