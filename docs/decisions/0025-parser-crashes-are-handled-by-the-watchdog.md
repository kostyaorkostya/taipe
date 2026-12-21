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

The indexer now trains each topic's index's dictionaries, and a training
that crashes or hangs the indexer would run again after every restart, as
an entry would be parsed again. The watchdog therefore handles a training
as it handles an entry, and skips one that fails the indexer twice in a
row ([spec/processes.md](../spec/processes.md), "The watchdog").

- A training's skip holds the trainable bytes the training ran at, and the
  topic's index trains again only once it is due past them, or once a
  rewind or a reset of the index clears them, so indexing goes on and the
  index keeps compressing its docs as it did.
- Unlike an entry, a training has no doc to stand in for it, and the
  page's 64 slots cannot hold every training skip still needed. So a
  training's skip is state of its own, the option rejected above for
  entries: it is kept in the topic's index, so that it outlives the
  indexer and the starter, unless a power loss rolls back its commit, and
  needs no room on the page ([spec/index.md](../spec/index.md),
  [spec/processes.md](../spec/processes.md)). A skip still in the
  starter's list, unrecorded because its recording failed or because the
  page left it out, is recorded the next time an indexer whose page holds
  it recovers the topic's index, even into an index that started over,
  which delays that index's training.
- The page carries a training's skip only until the next indexer records
  it in the index. The indexer then clears it on the page, because the
  starter cannot see the index.
- A training cannot beat while it runs, and its trainer takes about a
  tenth of a second on a 2 MiB sample, so a beat that names a training
  shares the entry's short timeout, `starter.parse_timeout` renamed
  `starter.suspect_timeout`. The timeout also covers the training's read
  of its sample and its commit, so on slow storage a training can be
  skipped: the index then compresses without a new dictionary until its
  next threshold, and indexing goes on.
- zstd parses a dictionary only when it first compresses with it. A
  training therefore compresses its sample with the new dictionary, under
  its beat and before storing it, and discards the output. A dictionary
  that crashes or hangs zstd while the training compresses its sample is
  the training's failure and is never stored. Work zstd does with it once
  it is stored, compressing later docs, runs in the batches that follow
  with nothing named, and a crash there is no training's.
- A skip the starter makes again, or a training's skip that replaces the
  topic's earlier one, becomes the newest, so it is on the next page.
  Before, a skip made again kept its old place and could stay off the
  page for good. A training's skip made at the failure of an indexer that
  cleared the same one is dropped with it, and costs two more failures.
- A training that crashes the indexer costs two restarts before it is
  skipped, and indexing stops for every topic meanwhile, as for an entry.
  A starter that dies forgets only the training skips no indexer has
  recorded yet. A power loss can roll back a recorded one, which then
  costs two more failures.

## Update, 2026-12-21

The watchdog now watches every process the starter runs, each through a
heartbeat page of its own with one layout, the indexer's page among them
([spec/processes.md](../spec/processes.md#heartbeat-pages)), so that a
process whose work stops is noticed, not only the indexer. Any other
process whose count of beats stops moving is killed between one and two
`starter.heartbeat_timeout` after its last beat, and its group
restarted, as an indexer that stopped beating is.

- Blame, skips and `starter.suspect_timeout` stay the indexer's alone.
  The indexer's timeouts, blame and skips are as above.
- The verifier names the entry it is about to parse, as before, but a
  verifier killed for not beating blames nothing: the starter counts each
  of its own kills as no entry's, and a verifier, which runs at the lowest
  CPU priority where `cpu.idle` is set, can be starved on a healthy entry
  for longer than its timeout.
