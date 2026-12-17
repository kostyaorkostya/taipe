use std::collections::BTreeSet;

use super::{DocId, DocRef, KeyRef, Kind};
use crate::log::{Entry, Lsn};

/// Told what the indexer is doing: the LSN it is about to parse, or `None`
/// between batches and while it waits for the log to grow.
pub trait Heartbeat {
    fn beat(&self, parsing: Option<Lsn>);
}

impl Heartbeat for () {
    fn beat(&self, _: Option<Lsn>) {}
}

/// Entries of one topic that are not to be parsed.
#[derive(Clone, Default, Debug)]
pub struct Skips(BTreeSet<Lsn>);

impl Skips {
    pub const NONE: Self = Self(BTreeSet::new());

    pub fn insert(&mut self, lsn: Lsn) {
        self.0.insert(lsn);
    }

    #[must_use]
    pub fn contains(&self, lsn: Lsn) -> bool {
        self.0.contains(&lsn)
    }
}

/// What a step reports to its watchdog, and what the watchdog decided.
#[derive(Clone, Copy)]
pub struct Watch<'a> {
    pub heartbeat: &'a dyn Heartbeat,
    pub skips: &'a Skips,
}

impl Watch<'static> {
    pub const NONE: Self = Self {
        heartbeat: &(),
        skips: &Skips::NONE,
    };
}

/// Returns the doc that stands in for `entry`'s docs once it is skipped: one
/// [`Kind::Other`] doc keyed as a placeholder of its line, saying so. A change
/// to this doc bumps the parsers' version (`VERSION` in taipe-parsers).
pub(crate) fn skipped(entry: &Entry) -> DocRef<'_> {
    DocRef {
        id: DocId {
            lsn: entry.lsn,
            n: 0,
        },
        key: KeyRef::Placeholder {
            stream: &entry.stream,
            digest: entry.digest,
        },
        ts: None,
        harness: &entry.harness,
        session: None,
        main: None,
        kind: Kind::Other,
        tool: None,
        call: None,
        text: "[SKPPD]",
        truncated: false,
    }
}
