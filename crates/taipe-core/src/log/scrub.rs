use super::{Digest, Entry, Head, Kept, Lsn, StorageError, StreamId, stub};

pub trait Scrub {
    /// Checks every stored entry and head against each other, and the topic
    /// chain across all entries, and reports what is wrong, without stopping
    /// at the first problem.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the store fails while being read. A stored
    /// entry that cannot be decoded is a [`ProblemKind::Unreadable`], not an
    /// error.
    fn scrub(&self) -> Result<Report, StorageError>;
}

#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct Report {
    pub streams: u64,
    pub generations: u64,
    pub entries: u64,
    pub problems: Vec<Problem>,
    pub topic_problems: Vec<TopicProblem>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum TopicProblem {
    /// The stored topic chain at `lsn` is not its predecessor's linked with
    /// the entry's leaf.
    Chain {
        lsn: Lsn,
    },
    Gap {
        expected: Lsn,
        found: Lsn,
    },
    /// A stored dictionary does not match its digest. The entries
    /// compressed with it are not decoded.
    Dictionary {
        id: u64,
    },
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Problem {
    pub stream: StreamId,
    pub generation: u32,
    pub kind: ProblemKind,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum ProblemKind {
    /// A lost entry a restore stored, which keeps no bytes to check.
    Lost {
        seq: u64,
    },
    /// The stored bytes could not be decoded.
    Unreadable {
        seq: u64,
        error: String,
    },
    /// The stored bytes do not hash to `stored_digest`.
    StoredDigest {
        seq: u64,
    },
    /// An entry contradicts its `digest`: an unredacted one's kept bytes, with
    /// a stub's chaining values (missing ones included), do not give it, or a
    /// redacted stub keeps chaining values.
    Digest {
        seq: u64,
    },
    /// The kept bytes contradict the line's length: a whole line of another
    /// length, or a stub that keeps no fewer bytes than its line.
    Length {
        seq: u64,
    },
    Seq {
        expected: u64,
        found: u64,
    },
    Offset {
        seq: u64,
        expected: u64,
        found: u64,
    },
    /// The stored head does not match the one the entries produce.
    Head {
        stored: Option<Head>,
        computed: Head,
    },
    /// The stream has later generations but not this one.
    MissingGeneration,
}

/// Checks one generation of one stream, fed its entries in seq order.
pub struct GenerationCheck {
    stream: StreamId,
    computed: Head,
    entries: u64,
    problems: Vec<Problem>,
}

impl GenerationCheck {
    #[must_use]
    pub fn new(stream: StreamId, generation: u32) -> Self {
        Self {
            stream,
            computed: Head::empty(generation),
            entries: 0,
            problems: Vec::new(),
        }
    }

    pub fn entry(&mut self, entry: &Entry) {
        let seq = entry.seq;
        if entry.kept.digest() != entry.stored_digest {
            self.problem(ProblemKind::StoredDigest { seq });
        }
        match &entry.kept {
            Kept::Lost { .. } => self.problem(ProblemKind::Lost { seq }),
            Kept::Stub {
                chaining_values, ..
            } if entry.redacted && !chaining_values.is_empty() => {
                self.problem(ProblemKind::Digest { seq });
            }
            _ if entry.redacted => {}
            Kept::Whole(bytes) if bytes.len() as u64 != entry.len => {
                self.problem(ProblemKind::Length { seq });
            }
            Kept::Whole(_) if entry.stored_digest != entry.digest => {
                self.problem(ProblemKind::Digest { seq });
            }
            Kept::Stub { .. } if entry.kept.len() >= entry.len => {
                self.problem(ProblemKind::Length { seq });
            }
            Kept::Stub {
                prefix,
                suffix,
                chaining_values,
            } if stub::digest(entry.len, prefix, suffix, chaining_values) != Ok(entry.digest) => {
                self.problem(ProblemKind::Digest { seq });
            }
            _ => {}
        }
        self.advance(seq, entry.offset, entry.len, entry.digest);
    }

    /// Records an entry whose bytes could not be decoded. Its position and
    /// digest still advance the chain, so one bad row is reported once.
    pub fn unreadable(&mut self, seq: u64, offset: u64, len: u64, digest: Digest, error: String) {
        self.problem(ProblemKind::Unreadable { seq, error });
        self.advance(seq, offset, len, digest);
    }

    /// Records an entry not decoded because its dictionary is already
    /// reported.
    pub fn undecoded(&mut self, seq: u64, offset: u64, len: u64, digest: Digest) {
        self.advance(seq, offset, len, digest);
    }

    /// Returns the entries checked and the problems found, comparing the head
    /// the entries produce with `stored`.
    #[must_use]
    pub fn finish(mut self, stored: Option<Head>) -> (u64, Vec<Problem>) {
        if stored != Some(self.computed) {
            self.problem(ProblemKind::Head {
                stored,
                computed: self.computed,
            });
        }
        (self.entries, self.problems)
    }

    fn advance(&mut self, seq: u64, offset: u64, len: u64, digest: Digest) {
        if seq != self.computed.seq {
            self.problem(ProblemKind::Seq {
                expected: self.computed.seq,
                found: seq,
            });
            self.computed.seq = seq;
        }
        if offset != self.computed.end {
            self.problem(ProblemKind::Offset {
                seq,
                expected: self.computed.end,
                found: offset,
            });
            self.computed.end = offset;
        }
        self.computed.push(len, digest);
        self.entries += 1;
    }

    fn problem(&mut self, kind: ProblemKind) {
        self.problems.push(Problem {
            stream: self.stream.clone(),
            generation: self.computed.generation,
            kind,
        });
    }
}

/// Checks the topic chain, fed every entry in LSN order.
pub struct TopicCheck {
    next: Lsn,
    chain: Digest,
    problems: Vec<TopicProblem>,
}

impl TopicCheck {
    /// Starts at `seed`, the topic chain at `Lsn(0)`.
    #[must_use]
    pub fn new(seed: Digest) -> Self {
        Self {
            next: Lsn(1),
            chain: seed,
            problems: Vec::new(),
        }
    }

    /// Feeds the entry at `lsn` by its leaf digest and stored topic chain.
    /// After a mismatch it continues from the stored value, so one bad row is
    /// reported where it is rather than at every later LSN.
    pub fn entry(&mut self, lsn: Lsn, leaf: Digest, stored: Digest) {
        if lsn != self.next {
            self.problems.push(TopicProblem::Gap {
                expected: self.next,
                found: lsn,
            });
        }
        if self.chain.link_leaf(leaf) != stored {
            self.problems.push(TopicProblem::Chain { lsn });
        }
        self.chain = stored;
        self.next = lsn.next();
    }

    #[must_use]
    pub fn finish(self) -> Vec<TopicProblem> {
        self.problems
    }
}

/// Reports every generation missing below the highest of `generations`,
/// which must be sorted.
#[must_use]
pub fn missing_generations(stream: &StreamId, generations: &[u32]) -> Vec<Problem> {
    let mut expected = 0;
    let mut problems = Vec::new();
    for &generation in generations {
        problems.extend((expected..generation).map(|missing| Problem {
            stream: stream.clone(),
            generation: missing,
            kind: ProblemKind::MissingGeneration,
        }));
        expected = generation.saturating_add(1);
    }
    problems
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;
    use crate::index::Timestamp;
    use crate::log::stub::Stub;
    use crate::log::{Harness, IdentityId, Lsn, TopicId};

    fn stream() -> StreamId {
        StreamId::new(IdentityId([1; 16]), "a")
    }

    fn entries(lines: &[&str]) -> (Vec<Entry>, Head) {
        let mut head = Head::empty(0);
        let mut topic_chain = TOPIC.seed();
        let entries = lines
            .iter()
            .enumerate()
            .map(|(i, line)| {
                let bytes = Bytes::copy_from_slice(line.as_bytes());
                let digest = Digest::of(&bytes);
                let mut entry = Entry {
                    lsn: Lsn(i as u64 + 1),
                    stream: stream(),
                    harness: Harness::from("test"),
                    generation: 0,
                    seq: head.seq,
                    offset: head.end,
                    len: bytes.len() as u64,
                    digest,
                    kept: Kept::Whole(bytes),
                    redacted: false,
                    stored_digest: digest,
                    topic_chain: Digest::EMPTY_CHAIN,
                    stored: Timestamp(0),
                };
                topic_chain = topic_chain.link_leaf(entry.leaf().digest());
                entry.topic_chain = topic_chain;
                head.push(entry.len, digest);
                entry
            })
            .collect();
        (entries, head)
    }

    const TOPIC: TopicId = TopicId([3; 16]);

    fn topic_from(seed: Digest, entries: &[Entry]) -> Vec<TopicProblem> {
        let mut check = TopicCheck::new(seed);
        for entry in entries {
            check.entry(entry.lsn, entry.leaf().digest(), entry.topic_chain);
        }
        check.finish()
    }

    fn topic(entries: &[Entry]) -> Vec<TopicProblem> {
        topic_from(TOPIC.seed(), entries)
    }

    #[test]
    fn healthy_topic_chain_has_no_problems() {
        assert_eq!(topic(&entries(LINES).0), []);
    }

    #[test]
    fn entries_of_another_topic_disagree_from_the_first() {
        let (entries, _) = entries(LINES);
        assert_eq!(
            topic_from(TopicId([4; 16]).seed(), &entries),
            [TopicProblem::Chain { lsn: Lsn(1) }]
        );
    }

    #[test]
    fn changed_entry_breaks_the_topic_chain_once() {
        let (mut entries, _) = entries(LINES);
        entries[1].offset += 1;
        assert_eq!(topic(&entries), [TopicProblem::Chain { lsn: Lsn(2) }]);
    }

    #[test]
    fn missing_lsn_is_a_gap_and_a_break() {
        let (mut entries, _) = entries(LINES);
        entries.remove(1);
        assert_eq!(
            topic(&entries),
            [
                TopicProblem::Gap {
                    expected: Lsn(2),
                    found: Lsn(3)
                },
                TopicProblem::Chain { lsn: Lsn(3) },
            ]
        );
    }

    fn check(entries: &[Entry], head: Option<Head>) -> Vec<ProblemKind> {
        let mut check = GenerationCheck::new(stream(), 0);
        for entry in entries {
            check.entry(entry);
        }
        check.finish(head).1.into_iter().map(|p| p.kind).collect()
    }

    const LINES: &[&str] = &["one\n", "two\n", "three\n"];

    #[test]
    fn healthy_generation_has_no_problems() {
        let (entries, head) = entries(LINES);
        assert_eq!(check(&entries, Some(head)), []);
    }

    #[test]
    fn rotted_bytes_are_reported_once() {
        let (mut entries, head) = entries(LINES);
        entries[1].kept = Kept::Whole(Bytes::from_static(b"twO\n"));
        assert_eq!(
            check(&entries, Some(head)),
            [ProblemKind::StoredDigest { seq: 1 }]
        );
    }

    #[test]
    fn rewritten_whole_line_contradicts_its_chain_digest() {
        let (mut entries, head) = entries(LINES);
        entries[1].kept = Kept::Whole(Bytes::from_static(b"twO\n"));
        entries[1].stored_digest = Digest::of(b"twO\n");
        assert_eq!(
            check(&entries, Some(head)),
            [ProblemKind::Digest { seq: 1 }]
        );
    }

    #[test]
    fn bytes_longer_than_the_line_are_reported() {
        let (mut entries, head) = entries(LINES);
        entries[1].kept = Kept::Whole(Bytes::from_static(b"two, and more\n"));
        entries[1].stored_digest = Digest::of(b"two, and more\n");
        assert_eq!(
            check(&entries, Some(head)),
            [ProblemKind::Length { seq: 1 }]
        );
    }

    #[test]
    fn stub_keeping_its_whole_line_is_reported() {
        let (mut entries, head) = entries(&["one\n", "three\n"]);
        entries[1].kept = Kept::Stub {
            prefix: Bytes::from_static(b"thr"),
            suffix: Bytes::from_static(b"ee\n"),
            chaining_values: Bytes::new(),
        };
        entries[1].stored_digest = entries[1].kept.digest();
        assert_eq!(
            check(&entries, Some(head)),
            [ProblemKind::Length { seq: 1 }]
        );
    }

    /// Returns a generation whose second entry is the stub of a line of
    /// three chunks and a byte, keeping its first and last chunks, and that
    /// stub.
    fn stubbed() -> (Vec<Entry>, Head, Stub) {
        let line = "a line of three chunks and one byte ".repeat(86)[..3073].to_owned();
        let (mut entries, head) = entries(&["one\n", &line]);
        let stub = Stub::of(line.as_bytes(), 1024, 1).expect("a line of more than three chunks");
        assert_eq!(stub.cuts().chaining_value_count(), 2);
        entries[1].kept = stub.clone().into_kept();
        entries[1].stored_digest = entries[1].kept.digest();
        (entries, head, stub)
    }

    /// Makes `entry` keep `prefix`, `suffix` and `chaining_values` as a stub.
    fn keep(entry: &mut Entry, prefix: &[u8], suffix: &[u8], chaining_values: &[u8]) {
        entry.kept = Kept::Stub {
            prefix: Bytes::copy_from_slice(prefix),
            suffix: Bytes::copy_from_slice(suffix),
            chaining_values: Bytes::copy_from_slice(chaining_values),
        };
    }

    #[test]
    fn stub_whose_chaining_values_give_its_digest_has_no_problems() {
        let (entries, head, _) = stubbed();
        assert_eq!(check(&entries, Some(head)), []);
    }

    #[test]
    fn stub_with_its_split_moved_is_reported() {
        let (mut entries, head, stub) = stubbed();
        let (prefix, suffix) = (stub.prefix(), stub.suffix());
        let moved = [&prefix[prefix.len() - 1..], suffix.as_ref()].concat();
        keep(
            &mut entries[1],
            &prefix[..prefix.len() - 1],
            &moved,
            stub.chaining_values(),
        );
        assert_eq!(
            check(&entries, Some(head)),
            [
                ProblemKind::StoredDigest { seq: 1 },
                ProblemKind::Digest { seq: 1 }
            ]
        );
    }

    #[test]
    fn stub_with_an_altered_chaining_value_is_reported() {
        let (mut entries, head, stub) = stubbed();
        let mut altered = stub.chaining_values().to_vec();
        altered[40] ^= 1;
        keep(&mut entries[1], stub.prefix(), stub.suffix(), &altered);
        assert_eq!(
            check(&entries, Some(head)),
            [ProblemKind::Digest { seq: 1 }]
        );
    }

    #[test]
    fn unredacted_stub_without_chaining_values_is_reported() {
        let (mut entries, head, stub) = stubbed();
        keep(&mut entries[1], stub.prefix(), stub.suffix(), &[]);
        assert_eq!(
            check(&entries, Some(head)),
            [ProblemKind::Digest { seq: 1 }]
        );
    }

    #[test]
    fn redacted_stub_without_chaining_values_has_no_problems() {
        let (mut entries, head, stub) = stubbed();
        keep(&mut entries[1], stub.prefix(), stub.suffix(), &[]);
        entries[1].redacted = true;
        assert_eq!(check(&entries, Some(head)), []);
    }

    #[test]
    fn redacted_stub_with_chaining_values_is_reported() {
        let (mut entries, head, _) = stubbed();
        entries[1].redacted = true;
        assert_eq!(
            check(&entries, Some(head)),
            [ProblemKind::Digest { seq: 1 }]
        );
    }

    #[test]
    fn missing_entry_is_reported_once_as_a_gap_and_a_head_mismatch() {
        let (mut entries, head) = entries(&["one\n", "two\n", "three\n", "four\n"]);
        entries.remove(1);
        let problems = check(&entries, Some(head));
        assert_eq!(
            problems[0],
            ProblemKind::Seq {
                expected: 1,
                found: 2
            }
        );
        assert_eq!(
            problems[1],
            ProblemKind::Offset {
                seq: 2,
                expected: 4,
                found: 8,
            }
        );
        assert!(matches!(problems[2], ProblemKind::Head { .. }));
        assert_eq!(problems.len(), 3);
    }

    #[test]
    fn wrong_head_is_reported() {
        let (entries, mut head) = entries(LINES);
        head.chain = Digest::of(b"forged");
        assert!(matches!(
            check(&entries, Some(head))[..],
            [ProblemKind::Head { .. }]
        ));
        assert!(matches!(
            check(&entries, None)[..],
            [ProblemKind::Head { .. }]
        ));
    }

    #[test]
    fn unreadable_entry_keeps_the_chain() {
        let (entries, head) = entries(LINES);
        let mut check = GenerationCheck::new(stream(), 0);
        check.entry(&entries[0]);
        let e = &entries[1];
        check.unreadable(e.seq, e.offset, e.len, e.digest, String::from("bad frame"));
        check.entry(&entries[2]);
        let (count, problems) = check.finish(Some(head));
        assert_eq!(count, 3);
        assert_eq!(
            problems.into_iter().map(|p| p.kind).collect::<Vec<_>>(),
            [ProblemKind::Unreadable {
                seq: 1,
                error: String::from("bad frame"),
            }]
        );
    }

    #[test]
    fn generation_gaps_are_reported() {
        let missing: Vec<u32> = missing_generations(&stream(), &[1, 2, 5])
            .into_iter()
            .map(|p| p.generation)
            .collect();
        assert_eq!(missing, [0, 3, 4]);
        assert_eq!(missing_generations(&stream(), &[0, 1]), []);
    }
}
