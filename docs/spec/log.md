# Log

The contract of a topic's log: what an entry is, how entries are numbered
and chained, and what an append, a read and a training do. The traits
`LogWrite`, `Logs` and `LogRead` in `crates/taipe-core/src/log/mod.rs` own
the signatures. `crates/taipe-core/src/log/memory.rs` is the reference
implementation, and `crates/taipe-core/src/log/conformance.rs` is the suite
that it and the SQLite implementation in `crates/taipe-sqlite` both pass
([ADR 0002](../decisions/0002-contracts-with-in-memory-references.md)).

## Entries and LSNs

- A topic's log is append-only and never drops an entry: an entry is kept
  until its topic is deleted or archived. An archived topic's entries are
  in its archive file ([backup.md](backup.md)).
- Each entry gets an LSN when it commits. LSNs increase strictly from 1.
  LSN 0 precedes every entry, so it is the position of an empty index.
- An entry carries its stream, harness, generation, seq, offset, `len`,
  `digest`, what the log kept of its line, whether that is a stub, whether
  it is redacted, `stored_digest`, the topic chain at its LSN, and its
  stored time.
- An entry's stored time is the time given to the store that stored it
  ([Stores](#stores)), in milliseconds since the Unix epoch, or for an
  entry a restore or an unarchive stored, the stored time its record
  holds ([backup.md](backup.md#what-a-backup-holds)). The wall clock can
  step back and a restore keeps its records' times, so stored times need
  not increase with LSN. No entry's `digest` or `stored_digest` and no
  chain covers it, no append is decided on it, a scrub does not check it,
  and no message of the ingest protocol carries it. In a backup or an
  archive file it is under a chunk's data digest
  ([backup.md](backup.md#file-format)), which guards the file's bytes
  against corruption only.
  [ADR 0043](../decisions/0043-the-append-time-is-kept-with-the-head-and-out-of-backups.md#update-2026-12-17)
  has the reasoning.
- A lost entry carries all of that but what the log kept of its line.
  An entry whose kept bytes do not decode reads as lost, and one a restore
  stored as lost has no kept bytes
  ([ADR 0039](../decisions/0039-lost-entries-are-read-indexed-and-backed-up-as-lost.md)).
  Nothing decodes a lost entry's bytes, and every chain over it holds, as
  its leaf needs none of them.
- The log treats the harness as an opaque name and knows nothing about
  formats. It keeps every generation as sent. Telling format versions
  apart and deduplicating across generations belong to indexing
  ([index.md](index.md)).
- LSN order is the order in which appends commit. Entries of different
  streams interleave only in that order.

## Rolled-back commits

A power loss or kernel crash can roll back the newest commits
([storage.md](storage.md)), and their LSNs are then assigned again. An LSN
alone therefore does not identify an entry outside the log's database.

- Every checkpoint held outside the log's database carries the topic
  chain at its LSN and is checked on use. A mismatch means the log no
  longer agrees with what the holder saw. A cursor holds only the first 8
  bytes of the topic chain at its LSN, checked against the index's
  checkpoint there ([search.md](search.md#pages-and-cursors)). An entry
  reference holds only a prefix of the topic chain at its entry, and the
  topic chain of the checkpoint it resolves to is checked against the
  log's at its LSN.
- Agreement at LSN k implies agreement at every earlier LSN, so a holder
  with its own record of the topic chain at the LSNs it saw finds the last
  agreeing LSN by binary search.
- A single entry's digest is not such a check: after a rollback, k can be
  assigned an identical entry while an earlier LSN changed.
- An entry the collector sends again after a rollback is stored with the
  stored time of the new store. When it takes the LSN it had after the
  same entries, it has the topic chain it had, and a holder that saw the
  first copy agrees with the log there though it saw another stored
  time ([index.md](index.md#the-fold)).

[ADR 0003](../decisions/0003-rolled-back-commits-and-the-topic-chain.md)
has the reasoning.

## Streams and generations

- A stream is identified by (identity, path). Different identities never
  share a stream.
- A path is bytes, not necessarily UTF-8. The server stores, hashes and
  compares it as the collector sent it, and never reads it as a path on
  its own host.
- A stream is a sequence of generations, numbered from 0. When a file is
  truncated or rewritten, its offsets restart at 0 in the next generation,
  and earlier generations stay in the log untouched.
- Within a generation, entries are contiguous: their byte offsets follow
  each other, and `seq` numbers them from 0.
- An entry's `len` and `digest` are those of the line the collector read,
  whatever the log kept of it. Offsets and the generation chain cover whole
  lines.
- The head of a stream is the end of its newest generation: the
  generation, the end offset, the next seq and the generation chain up to
  there.
- A log keeps, with each stream's head, the stream's append time: the
  time it was given by the latest store that stored an entry of the
  stream, an append's or a restore's ([Stores](#stores)). A store is
  given the wall clock's time, in milliseconds since the Unix epoch
  ([storage.md](storage.md#log-database)). The wall clock can step back,
  so a later store can record an earlier time.
- The append time is in no digest and no chain, no append is decided on
  it, and neither a result nor a head the collector reads carries it.
  What stores nothing leaves it as it was: a `Duplicate`, a `Conflict`,
  an append without lines, a store that is refused or fails before it
  commits. A restore's call refused after its entries were stored has
  set it.
  [ADR 0043](../decisions/0043-the-append-time-is-kept-with-the-head-and-out-of-backups.md)
  has the reasoning.

## Digests

All digests are BLAKE3 with 32 bytes of output. Integers are little-endian.

- `digest` is BLAKE3 of the line's bytes as the collector read them. For a
  stub sent in an append the server computes it from what the stub keeps
  and the chaining values the collector sent with it (see
  [Stubs](#stubs)). It is consistent with the kept bytes and `len`, not
  with the file: the bytes left out enter it only through those chaining
  values.
- `stored_digest` is the server's own digest of what it kept:
  - a whole line: BLAKE3 of the kept bytes, which equals `digest` unless
    the entry is redacted;
  - a stub: BLAKE3 of the prefix's length (u64), then the prefix, then the
    suffix, so bytes moved between prefix and suffix change it.

The log thus keeps what it observed apart from what it was told, and a
scrub can check every stored byte
([ADR 0005](../decisions/0005-stubs-and-redacted-lines-keep-the-collectors-digest.md)).

## Generation chain

    chain(i) = Hm(chain(i-1) ‖ digest(entry(i)))

- chain(-1), the generation chain before any entry, is 32 zero bytes.
- Hm is keyed BLAKE3. Its key is BLAKE3 key derivation with the context
  `taipe generation chain link v1` over the empty string.
- A head's chain covers every entry before its end, so one value commits
  to the whole prefix of the generation.
- The collector computes this chain too and never learns its topic, so the
  generation chain starts the same for every topic.

## Topic chain

The topic chain links every entry of a topic in LSN order:

    topic(0) = seed
    topic(n) = Hl(topic(n-1) ‖ leaf(entry(n)))

- The seed is BLAKE3 key derivation with the context
  `taipe topic chain seed v1` over the topic's id: 16 random bytes made
  when the topic is created and kept through renames. Chains of different
  topics therefore disagree from LSN 0.
- Hl is keyed BLAKE3. Its key is BLAKE3 key derivation with the context
  `taipe topic chain link v1` over the empty string, so no value of the
  generation chain can pass for one of the topic chain.
- The leaf is BLAKE3 in key-derivation mode with the context
  `taipe topic chain leaf v1` over these fields, in this order:

  | Field | Encoding |
  |---|---|
  | identity | 16 bytes, the identity's id |
  | path | u64 length, then the path's bytes |
  | harness | u64 length, then UTF-8 |
  | generation | u32 |
  | seq | u64 |
  | offset | u64 |
  | len | u64 |
  | digest | 32 bytes |
  | stored_digest | 32 bytes |
  | redacted | one byte, 0 or 1 |

- The leaf commits to an entry's stream, harness, generation, seq,
  offset, `len`, `digest` and redaction, and through `stored_digest` to
  what the log kept of its line. The LSN is left out because the entry's
  place in the chain gives it.
- `topic_chain(lsn)` answers without decoding entries: the seed for LSN 0,
  nothing past the last entry.

`crates/taipe-core/src/log/chain.rs` and `crates/taipe-core/src/log/topic.rs`
hold the constructions. The known-answer test in `topic.rs` fixes the
seed, the leaf, both links and a stub's leaf with values computed outside
this code; a change to any encoding above must fail it.

## Appends

An append names its stream's harness, the generation, the start offset,
the generation chain before its lines (`before`) and after them (`after`),
and the lines. `proto/taipe/ingest/v1/ingest.proto` states the message and
its limits.

An append is decided atomically with storing its lines:

| Situation | Result |
|---|---|
| No stream yet; generation 0, offset 0, `before` is the empty chain | `Committed`, creating the stream |
| Current generation; `start` is the head's end and `before` is the head's chain | `Committed` |
| Current generation; at least one line, starting at a stored entry, and its line digests match the stored ones | `Duplicate`: a resend after a lost acknowledgement |
| Next generation; offset 0, `before` is the empty chain | `Committed`, starting the generation |
| Anything else | `Conflict`: the collector reads the head again and resynchronises |

- Every result carries the stream's head after the decision.
- An append without lines stores nothing. One that starts the next
  generation is answered with that generation's empty head, and the
  stream's head stays where it was until a line of the new generation is
  stored, so a stream and its heads exist only with entries.
- A stream that does not exist yet behaves as an empty generation 0, so a
  conflict on it reports that head.
- Lines that would end their generation past 2⁶³ − 1 bytes continue no
  head: such an append is a `Conflict`.
- Before committing, the server recomputes the generation chain from
  `before` over the lines as sent, with each stub's `digest` computed as
  [Stubs](#stubs) states, before redacting them. If the result differs
  from `after`, the append fails as `Corrupt` and nothing is stored.
- A storage failure fails the request, and nothing is stored. The
  collector's resend is the only retry above the store, and conditional
  appends make it safe: a stale collector process gets `Duplicate` or
  `Conflict` and cannot corrupt a stream.
- The head and the entries commit in one transaction.
- An append is decided against the head, and then stored on condition
  that the log still ends where it ended and the stream is still at that
  head (see Stores).

`decide` and `verify` in `crates/taipe-core/src/log/rules.rs` are the
rules every implementation shares.
[ADR 0004](../decisions/0004-conditional-appends-and-a-stateless-collector.md)
has the reasoning.

## Stores

Entries reach a log in one way, `LogWrite::store`, which an append and a
restore both end in. It takes lines that `crates/taipe-core` has verified,
and stores them only if the log still ends at the LSN and topic chain they
were verified against and each stream is at the head they continue;
otherwise it stores nothing and returns where the log now ends, that
a stream's head moved, or where the log's writer stopped. It assigns
their LSNs, gives an append's entries the time it is given as their
stored time, links both chains, updates the heads, sets each stored
stream's append time to the time it is given, updates the trainable
bytes and compresses the lines, in one transaction.

- An append's lines are verified by `Append::verify`, which checks the
  generation chain and redacts them.
- A restore's are verified from a section of a backup or an archive file
  ([backup.md](backup.md)). Each entry is stored as kept, with its
  redacted mark and its stored time, and is not redacted again. Its
  generation must be its stream's current one or the next, as an append's
  must; a stub that is not redacted must be cut as [Stubs](#stubs) states
  and carry the chaining values that give its `digest`, and a redacted
  one must carry none; a line kept whole and not redacted must have its
  `digest`; it must end its generation within 2⁶³ − 1 bytes; and its
  `stored_digest` is computed from the bytes it keeps.
- A restore's lost entry ([backup.md](backup.md#what-a-backup-holds)) is
  stored as lost, with the `stored_digest` its record carries. Its
  generation and its end are checked as any entry's; nothing else is.
- After a restore's last entry the log must end at the end the section
  names, and an unarchive's at the end the registry recorded.
- Only an append redacts. No other path stores lines it has not taken
  from a log.
- A log that records where its writer stopped, for a topic being
  archived, stores nothing and trains nothing: an append to it fails
  with an error of its own, and it still answers reads
  ([backup.md](backup.md)).

## Stubs

- A stub stands for a line longer than the line ceiling less 256 bytes,
  the most a line may keep ([wire.md](wire.md) has the charge): its first
  and last bytes, with the whole line's length and digest. A stub sent in
  an append carries the chaining values of the bytes between its first
  and last ones, and what it keeps and its chaining values together are
  within the line ceiling less 256 bytes. The log keeps them with the
  stub unless the stub is redacted.
- A stub sent in an append, and one the log keeps that is not redacted,
  cuts its line on BLAKE3's 1024-byte chunks. With p the prefix's length
  and q the line's `len` less the suffix's length: p is greater than 0,
  p and q are multiples of 1024, and p < q < `len`.
- Its chaining values are those of the subtrees of the line's BLAKE3 tree
  that lie within [p, q) and whose parent does not, 32 bytes each, in
  the order of their offsets. These subtrees cover [p, q) exactly once,
  so their number follows from `len`, p and q.
- The server computes the `digest` of a stub sent in an append as BLAKE3
  of a line `len` bytes long whose first p bytes are the prefix and whose
  bytes from q on are the suffix, taking the chaining value of each
  subtree above from the stub instead of hashing its bytes
  (`crates/taipe-core/src/log/stub.rs`). A restore or an unarchive
  ([Stores](#stores)) and a scrub ([storage.md](storage.md#scrub)) check
  the `digest` of a stub that is not redacted this way.
- A stub sent in an append whose `len` is at most the line ceiling less
  256 bytes, or whose cuts, or whose kept bytes and chaining values
  together, break a rule above, ends the connection with `PROTOCOL`
  ([wire.md](wire.md)).
- Offsets and the generation chain cover the whole line, so a stub drops
  bytes without breaking resume or duplicate detection.
- Whether an entry is a stub is stored, not inferred from lengths, since
  redaction changes them.

[collector.md](collector.md) says when a collector sends one, and
[ADR 0005](../decisions/0005-stubs-and-redacted-lines-keep-the-collectors-digest.md)
has the reasoning.

## Redaction

- The server redacts each line before storing it: every match of a rule is
  replaced by `[RDCTD]`. The placeholder does not name the rule.
- The placeholder is shorter than any match, so redaction never lengthens
  a whole line or a stub's suffix. Only a stub's prefix, redacted up to
  its cut, can grow, by at most 4 bytes.
- A redacted entry keeps the `digest` and `len` of the line as sent, so
  offsets, the generation chain, resume and duplicate detection are
  unaffected. `redacted` marks it, and `stored_digest` covers what was
  kept.
- The order within an append is fixed: the generation chain is checked
  over the lines as sent, then each line is redacted, then the lines are
  stored. No path stores a line unredacted: a restore stores entries as
  an append stored them first.
- Redaction is final. A new rule applies to lines appended after it, and
  stored entries are never rewritten: that would change their
  `stored_digest` and every topic chain from there on.
- No rules are built in. The server redacts with the rules of the file
  that the configuration's `ingest.worker.rules_file` names, then those of
  its `ingest.worker.rules` ([operations.md](../operations.md) says which
  the configuration must give).

Rules:

- A rule is an `id` and a `regex`, and any other field is refused (`Rule`
  in `crates/taipe-redact/src/rule.rs`). The `id` names the rule in errors
  and never reaches stored data.
- The file that `ingest.worker.rules_file` names is TOML holding one key,
  `rules`, a list of rules; any other key is refused.
  `crates/taipe-redact/rules.toml` is such a file.
- The file's rules and those of `ingest.worker.rules` are admitted as one
  list, and two rules with one `id` are refused.
- A rule is a regex over bytes. It is refused unless every match is
  between 8 bytes and 16 KiB long and starts with one of a finite set of
  literals of 3 bytes or more.
- A match runs from its leftmost start to the furthest end any rule
  reaches from there, and overlapping matches merge.
- A replaced span widens so that it cuts no UTF-8 sequence.
- Matching runs on the raw line, not on parsed JSON. A redacted line
  usually still parses but is not guaranteed to, and a parser treats one
  that does not like any other line it cannot parse.

Stubs, whose prefix and suffix are cut out of a longer line:

- In the prefix, a match that starts with a rule's whole literal and is
  still alive at the cut is redacted up to the cut. A cut through the
  literal leaves none of the secret behind.
- The suffix cannot show where a secret began, so a run of 8 or more token
  bytes (`[A-Za-z0-9+/=_.\\-]`) that opens it is redacted.
- Checking a stub costs a bounded number of steps. Past the bound the
  candidate counts as a match, so adversarial input is redacted too much
  and does not stall the writer.

`Redact` in `crates/taipe-core/src/log/redact.rs` is the interface an
append takes; `crates/taipe-redact` holds the rules' admission and
matching. [ADR 0006](../decisions/0006-redaction-at-ingest-is-final.md)
has the reasoning.

## Dictionaries

How a store compresses entries is its own business and invisible through
this contract, except for training:

- A dictionary is topic content: it lives in the topic's log, is removed
  with it, and is never shown outside the topic.
- A dictionary is trained only on stored entries read back from the log,
  after redaction.
- A dictionary applies to lines appended after it. Stored entries are
  never re-encoded.
- The log keeps a running total of trainable bytes, updated in each
  store's transaction, and each dictionary records the total it was
  trained at. `trainable` returns both. What an entry adds is
  `Kept::trainable` in `crates/taipe-core/src/log/mod.rs`: the bytes a
  whole entry keeps, up to a cap, and nothing for a stub or for a lost
  entry a restore stores. A training passes over lost entries, and
  samples the start of each of the newest whole entries, up to the same
  cap (`Sampling` in `crates/taipe-core/src/log/training.rs`).
- `train` is conditional, as an append is on its head: it trains only if
  the current dictionary is the one trained at the `trained` total the
  caller names and something trainable was appended since. Otherwise it
  returns nothing and does nothing.
- `train` refuses a sample below the minimum in
  `crates/taipe-core/src/log/training.rs`.
- The in-memory reference trains nothing, keeps the same numbers and takes
  the same samples.

## Reads

- `read` returns entries from an LSN on, in LSN order, each lost entry
  marked lost in its place. It stops at the limit's count of entries, or
  after the entry that brings their stored bytes to the limit's bytes, so
  it returns at least one entry when one exists.
- `read_stream` returns the entries of one generation of one stream by
  seq, without the bytes they keep or their stored times.
- `topic` returns the id of the topic the log was made for, whose seed
  `topic_chain` gives at LSN 0.
- `streams` returns the streams after a given one, or from the first,
  in byte order of identity and then path, at most a given count, each
  with its append time.
- `identities` returns, for each identity with a stream in the log, how
  many streams it has there and its last append: the newest of its
  streams' append times.
- `chains_after` returns the topic chains of the entries after an LSN, in
  LSN order, at most a given count, from one state of the log, as `read`
  gives them for those entries.
- `topic_chain` is described under [Topic chain](#topic-chain).

## Scrub

A scrub decodes every entry, recomputes every `stored_digest` and both
chains, and reports what does not agree
(`crates/taipe-core/src/log/scrub.rs`). It reports an entry a restore
stored as lost as lost, not as damage, and links both chains over it. It
detects damage, not a writer of the database who rewrites digests and
chains together.

## References

- BLAKE3: https://github.com/BLAKE3-team/BLAKE3
