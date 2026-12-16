//! Prints what makes a corpus cost what it does to index: how much of each
//! line becomes doc text, and how many distinct trigrams a KB of that text
//! holds. Compare the synthetic corpus with real transcripts named by
//! `TAIPE_CORPUS` when changing the generator: `cargo test -p taipe-bench
//! --release --test calibrate -- --nocapture`.

#![allow(
    clippy::unwrap_used,
    clippy::cast_precision_loss,
    reason = "a report, not a check"
)]

use std::collections::HashSet;
use std::num::NonZeroU64;

use taipe_bench::Corpus;
use taipe_core::index::{Bump, Yielded, trigrams};

fn report(name: &str, corpus: &Corpus) {
    let parsers = taipe_parsers::parsers(1 << 20);
    let entries = corpus.entries();
    let (mut docs, mut text, mut distinct) = (0usize, 0usize, 0usize);
    for entry in &entries {
        let arena = Bump::new();
        let mut parsed = Yielded::default();
        parsers.parse(entry, &arena, &mut parsed);
        for doc in &parsed.docs {
            docs += 1;
            text += doc.text.len();
            let lower = doc.text.to_lowercase();
            distinct += trigrams(&lower).collect::<HashSet<_>>().len();
        }
    }
    eprintln!(
        "{name}: {} lines, {:.1} MB, {docs} docs; doc text {:.1} MB ({:.0}% of the lines), \
         {:.0} distinct trigrams per KB of text",
        corpus.lines(),
        corpus.bytes() as f64 / 1e6,
        text as f64 / 1e6,
        text as f64 / corpus.bytes() as f64 * 100.0,
        distinct as f64 / (text as f64 / 1024.0),
    );
}

#[test]
fn compare_corpora() {
    report("synthetic", &Corpus::synthetic(6000, NonZeroU64::MIN));
    if let Ok(dirs) = std::env::var("TAIPE_CORPUS") {
        report("TAIPE_CORPUS", &Corpus::from_dirs(&dirs));
    }
}
