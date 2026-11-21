# Parser crashes are handled by the watchdog

Parsers read untrusted bytes, so an entry can crash the indexer, and a
restarted indexer reads the same entry again: one bad entry would stop
indexing for good. Every process aborts on a panic, so a parser's panic is
a crash like a stack overflow or an out-of-memory kill, with one path to
handle all of them. The starter's watchdog restarts the indexer and, once
an entry has failed twice in a row, restarts it with that entry as a skip,
in whose place the indexer applies a placeholder doc.

[spec/index.md](../spec/index.md) states the heartbeat, the timeouts and
the placeholder doc.

## Considered options

- Unwinding from a parser's panic and catching it. A stack overflow and
  an out-of-memory kill would still need the watchdog, so there would be
  two paths. With an abort nothing unwinds through a half-applied batch,
  and the crash leaves a core dump where the parser failed.
- State of its own for the skips. The placeholder doc is stored with its
  batch, so a skip outlives restarts of both processes without any.
- Judging the indexer by its progress alone. A heartbeat tells an idle
  indexer, waiting for new sessions, from a hung one.
- One timeout for every beat. Recovering an index or applying a batch
  beats nothing for as long as it takes, which on a slow card can be far
  longer than any entry; under the timeout for parsing alone, an indexer
  that needed longer would be killed and restarted without end. So a beat
  that names an entry gets a short timeout and one that names none a long
  one.

## Consequences

- An entry that panics a parser costs two restarts before it is skipped,
  and indexing stops for every topic meanwhile. Parsers are written not
  to panic.
- A starter that dies before the batch holding the placeholder doc is
  applied costs one more failure to find the entry again.
- A failure while a batch is written, slow storage or an out-of-memory
  kill, is no entry's and costs no entry a skip.

## Invariants

- The indexer beats before each entry it parses, naming it, and names
  none while it does anything else. It never knows who listens.
- The watchdog never parses anything.
- A skipped entry has a doc in the index, stored with the batch the
  entry belongs to.
