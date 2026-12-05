# Parser crashes are handled by the watchdog

Parsers read untrusted bytes, so an entry can crash the indexer, and a
restarted indexer reads the same entry again: one bad entry would stop
indexing for good. Every process aborts on a panic, so a parser's panic is
a crash like a stack overflow or an out-of-memory kill, with one path to
handle all of them. The starter's watchdog restarts the indexer and, once
an entry has failed twice in a row, restarts it with that entry as a skip,
in whose place the indexer applies a placeholder doc.

[spec/processes.md](../spec/processes.md) states the heartbeat and the
timeouts, and [spec/index.md](../spec/index.md) the placeholder doc.

## Considered options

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

- With an abort nothing unwinds through a half-applied batch, and the
  crash leaves a core dump where the parser failed.
- An entry that panics a parser costs two restarts before it is skipped,
  and indexing stops for every topic meanwhile. Parsers are written not
  to panic.
- A starter that dies before the batch holding the placeholder doc is
  applied costs one more failure to find the entry again.
- A failure while a batch is written, slow storage or an out-of-memory
  kill, is no entry's and costs no entry a skip.

## Update, 2026-11-26

No process of the server dumps core, so that a crash puts no key or log
content in a crash report ([spec/processes.md](../spec/processes.md)). A
parser's crash no longer leaves a core dump where it failed; a panic's
message still goes to standard error, and the watchdog still finds the
entry.

## Update, 2026-12-05

The indexer now trains each topic's index's dictionaries
([spec/processes.md](../spec/processes.md)), and a training that crashes
or hangs the indexer would run again after every restart, as an entry
would be parsed again. The watchdog handles a training as it handles an
entry: the heartbeat names the training before it runs, a failure while
it names one is that training's, and a training that fails the indexer
twice in a row is skipped.

- A training's skip holds the trainable bytes the training ran at, and the
  topic's index trains again only once it is due past them, so indexing
  goes on and the index keeps compressing its docs as it did. Unlike an
  entry's skip, which a rebuild needs again, a training's skip ends once
  the indexer that holds it trains the topic's index or drops its record
  of the failed training.
- The indexer, not the starter, ends a training's skip, by clearing it on
  the heartbeat page: the starter cannot see a training or a reset.
- A training cannot beat while it runs, and its trainer takes about a
  tenth of a second on a 2 MiB sample, so a beat that names a training
  shares the entry's short timeout, `starter.parse_timeout` renamed
  `starter.suspect_timeout`. The timeout also covers the training's read
  of its sample and its commit, so on slow storage a training can be
  skipped: the index then compresses without a new dictionary until its
  next threshold, and indexing goes on.
- Past the page's capacity, training skips are left out before entry
  skips: a rebuild needs an entry's skip again, while a training's skip
  ends.
- A training that crashes the indexer costs two restarts before it is
  skipped, and indexing stops for every topic meanwhile, as for an entry.
  A starter that dies forgets its training skips, and each costs two more
  failures to find again.
