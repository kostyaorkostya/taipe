#![allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::string_slice
)]

use bytes::Bytes;
use taipe_core::index::{Bump, Yielded};
use taipe_core::log::Kept;

use super::tests::entry_at;
use crate::samples::Sample;

const SAMPLE: Sample = Sample {
    dir: "antigravity-cli",
    harness: crate::ANTIGRAVITY_CLI,
    note: "../../docs/harnesses/antigravity-cli.md",
};

#[test]
fn folding_the_sample_gives_its_docs_txt() {
    SAMPLE.check_docs_txt();
}

#[test]
fn the_sample_s_long_output_is_cut_in_its_record_and_whole_in_its_file() {
    let (root_name, _) = SAMPLE.documented_root();
    let session = "6b20551e-ec7e-4027-beb4-0b17af87a12e";
    let dir = SAMPLE
        .dir()
        .join("root")
        .join(session)
        .join(".system_generated");
    let transcript = std::fs::read(dir.join("logs/transcript_full.jsonl")).unwrap();
    let record = transcript
        .split_inclusive(|&byte| byte == b'\n')
        .nth(2)
        .unwrap();
    let file = std::fs::read(dir.join("steps/2/output.txt")).unwrap();
    let parse = |path: &str, bytes: &[u8]| {
        let entry = entry_at(
            format!("{root_name}/{session}/.system_generated/{path}").as_bytes(),
            Kept::Whole(Bytes::copy_from_slice(bytes)),
        );
        let arena = Bump::new();
        let mut out = Yielded::default();
        crate::parsers(1 << 20).parse(&entry, &arena, &mut out);
        assert_eq!(out.docs.len(), 1);
        let doc = &out.docs[0];
        (doc.call.map(str::to_owned), doc.text.to_owned())
    };
    let (call, cut) = parse("logs/transcript_full.jsonl", record);
    assert_eq!(call.as_deref(), Some("2"));
    assert!(cut.contains("<truncated 19046 of 28938 bytes from the middle of the output>"));
    assert!(!cut.contains("\n2500\r\n"));
    let (call, whole) = parse("steps/2/output.txt", &file);
    assert_eq!(call.as_deref(), Some("2"));
    assert_eq!(whole.len(), 28938);
    assert!(whole.contains("\n2500\r\n"));
}
