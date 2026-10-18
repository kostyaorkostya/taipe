use std::ffi::OsString;
use std::os::unix::ffi::OsStringExt;

use bytes::Bytes;
use proptest::collection::vec;
use proptest::prelude::*;
use serde::Serialize;
use serde::de::DeserializeOwned;

use taipe_core::log::{Append, Appended, Digest, Harness, Head, IdentityId, Line, StreamId};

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
    fn streams_keep_paths_that_are_not_utf8(identity: u64, path in vec(any::<u8>(), 0..64)) {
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
