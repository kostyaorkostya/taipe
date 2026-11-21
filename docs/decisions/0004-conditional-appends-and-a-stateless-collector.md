# Appends are conditional, and the collector keeps no state

A stream's progress lives on the server, in its head, and commits in the
same transaction as the entries: the pattern of Kafka's exactly-once source
connectors (KIP-618). Every append names its generation, where it starts
and the generation chain before and after its lines, and the log decides it
atomically with storing them: `Committed`, `Duplicate` or `Conflict`. The
collector keeps no state of its own, and its resend is the only end-to-end
retry, which the condition makes safe.

## Considered options

- Progress kept by the collector, as the usual log shippers do. They
  deliver at least once.
- Overwriting a stream when its file is truncated or rewritten. Instead
  the file starts the stream's next generation at offset 0, and earlier
  generations stay in the log verbatim; skipping the copies this makes is
  indexing's job
  ([ADR 0007](0007-index-is-a-deterministic-fold-in-its-own-database.md)).

## Consequences

- On connect the collector reads each stream's head and recomputes the
  generation chain over that much of its file, which verifies the whole
  prefix, as rsync's `--append-verify` does. If the chains differ, or the
  file is shorter than the head's end, it starts the next generation.
- A collector can be wiped and restarted, and commits lost to a power loss
  ([ADR 0003](0003-rolled-back-commits-and-the-topic-chain.md)) are sent
  again, without loss or duplicates.
- A stale collector process gets `Duplicate` or `Conflict` and cannot
  corrupt a stream. Fencing is therefore not needed for safety: it makes a
  misconfiguration, two live collectors sharing one identity, fail loudly.
- The server recomputes the generation chain over the lines it received
  and stores nothing if the result differs from the one the append names.
  Noise protects the bytes on the wire; this catches taipe's own bugs in
  splitting, reassembling and compressing lines.
- A storage error is opaque to the collector. The store retries what can
  be retried, such as SQLite's busy wait, and what remains fails the
  request.

## Invariants

- A head and the entries it covers commit together.
- Within a generation entries are contiguous: their byte offsets follow
  each other, and `seq` numbers them from 0.
- The generation chain starts from the same value in every topic, because
  the collector computes it too and never learns its topic.

[spec/log.md](../spec/log.md) has the table that decides an append, and
[spec/collector.md](../spec/collector.md) how the collector resumes. The
collector's recovery tests kill, restart, truncate and rewrite, and check
the outcome with an oracle that compares, per generation, the entries
stored with the lines the files held.

## References

- Kafka KIP-618, exactly-once source connectors:
  https://cwiki.apache.org/confluence/display/KAFKA/KIP-618%3A+Exactly-Once+Support+for+Source+Connectors
- Exact recovery testing with a generation-aware oracle:
  https://arxiv.org/abs/2608.01564
