# Appends are conditional, and the collector keeps no state

How far a stream has been stored is kept on the server, in its head, and
commits in the same transaction as the entries: the pattern of Kafka's
exactly-once source connectors (KIP-618). Every append names its generation, where it starts
and the generation chain before and after its lines, and the log decides it
atomically with storing them: `Committed`, `Duplicate` or `Conflict`. The
collector keeps no state of its own, and its resend is the only end-to-end
retry, which the condition makes safe.

## Considered options

- The collector recording how far it has sent, as the usual log shippers
  do. They deliver at least once.

## Consequences

- A file that is truncated or rewritten starts its stream's next
  generation at offset 0, and earlier generations stay in the log
  verbatim; skipping the copies this makes is indexing's job
  ([ADR 0007](0007-index-is-a-deterministic-fold-in-its-own-database.md)).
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

## Update, 2026-12-21

The collector verified a stream again only when it first found the
stream, after a connection ended with a request of the stream unanswered,
when an append was answered with a head other than the one the append
ended at, on any `Conflict`, or after a rewrite it detected, not on every
connect. So commits lost to a power loss were not sent again for a stream
at rest until its file changed or the collector restarted, against the
consequence above.

The reply now carries a start nonce, which the ingest key holder draws at
random once as it starts. A log left consistent but shorter than what was
acknowledged needs a power loss or kernel crash, or a restore, each of
which ends with every server process started anew, so the reply after one
carries another nonce. A revert of the host's memory and disk together,
such as a virtual machine's snapshot taken while it ran, also leaves such
a log, with no process restarted, and the start nonce need not change
after it ([spec/storage.md](../spec/storage.md#durability)). A collector that
reads another nonce than in its last reply starts over as at its own
start; the first reply after its start only records the nonce
([spec/collector.md](../spec/collector.md#the-start-nonce)). The
collector still keeps no state of its own: the nonce lives in its memory
only.

- Any restart of the ingest group, whichever of its processes exits, also
  changes the nonce, and every collector then verifies all its files
  once, as at its own start. That cost is accepted. What this lets a
  credential holder learn and a compromised process cause is in
  [threat-model.md](../threat-model.md).
- A check of the last line's digest before reading on, which would catch
  a transcript rewritten in place to a longer content
  ([spec/collector.md](../spec/collector.md#resuming)), was considered and
  left out, as the operator judged such a rewrite unlikely.
