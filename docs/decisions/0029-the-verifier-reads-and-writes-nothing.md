# The verifier reads and writes nothing

A server that injects faults into itself needs something that checks,
while it runs, that nothing it holds was damaged. A process of its own,
the verifier, scrubs every log and checks every index against its log, on
by default. It reads the logs and the indexes and writes nothing, not
even a scratch copy: disk on the hosts taipe runs on is at a premium.

[spec/processes.md](../spec/processes.md) states what the verifier checks
and how it runs, and [operations.md](../operations.md) how it is
configured and what it reports.

## Considered options

- A second index per topic, folded beside the live one and compared with
  it. It doubles the disk the indexes take.
- A scratch index rebuilt from LSN 0 for each check. It still writes as
  much as an index, every time.
- Checking only a stopped server, or a backup copy of its data. Faults
  injected into a running server would go unchecked until someone ran it.

## Consequences

- The verifier parses every entry again, checking a batch of entries
  against the docs the index holds for them; copies and tools resolve
  against the docs the index already holds, which never change once
  applied. Its cost is CPU, which it takes only when no other process
  wants it, and reads.
- The index's full-text rows are not checked: search matches the docs and
  the index only proposes
  ([ADR 0010](0010-search-is-substring-match-the-index-only-proposes.md)),
  so a damaged row loses a hit rather than giving a wrong one.
- The verifier parses hostile input like the indexer, so it is narrowed
  like the query worker, reading the logs and the indexes and nothing
  else.

## Update, 2026-12-21

The starter now kills a verifier that stops beating, as it does any
process ([spec/processes.md](../spec/processes.md#heartbeat-pages)). A
verifier that started its pass again from the first topic after each end
would, if something kept ending it within one topic, never verify the
topics after it. So a verifier goes on with the pass of the one before it,
from the topic that one was in, and once two verifiers in a row began a
topic without finishing it, passes over that topic for that pass and
reports it, whatever ended them. The topic and the count are kept on the
verifier's heartbeat page, which the starter keeps; the verifier still
writes no file. A topic passed over is not verified in that pass; the next
pass begins it again.
