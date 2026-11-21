# The index is a deterministic fold over the log, in its own database

Parsing happens only into the index: the log stores what the collector
sent, and parsers never change it. A parser sees one entry and nothing
else, and docs never change once applied, so an index is a function of the
log up to its position and the parsers' version, and rebuilding it from LSN
0 gives the same results. It can therefore be dropped and built again at
any time. It lives in a database of its own so that indexing never takes
the log's writer lock.

## Considered options

- The index's tables in the log's database. Indexing would then hold the
  writer lock that appends need.

## Consequences

- A power loss can leave an index ahead of its log
  ([ADR 0003](0003-rolled-back-commits-and-the-topic-chain.md)). Each
  batch records a checkpoint at every entry it covers; on open the indexer
  finds the last checkpoint the log agrees with and rewinds to it.
- A change to any parser bumps the parsers' version, and every index is
  emptied and built again. So is an index whose header holds another
  topic's seed.
- Copies of a record, which resumed and forked sessions and rewritten
  files produce, are skipped here and kept in the log: the first doc with
  a given doc key wins.
- A tool output names only its call. It takes the tool of the first stored
  tool call with the same call id, and if that has not been indexed yet
  the tool stays unknown.

## Invariants

- The index holds nothing that the log and the parsers cannot reproduce.
- The index up to an LSN is the same however its entries were batched: a
  parser sees one entry, and copies and tool lookups resolve only against
  earlier LSNs. A rewind can therefore land inside a batch.
- Docs are never changed after they are applied, and only a rewind removes
  any, so the docs up to a position stay the same while the index grows.
- An index only ever extends the topic chain it covers: the indexer
  relinks the chain over the entries it reads.

[spec/index.md](../spec/index.md) states the fold and the parser contract;
[ADR 0008](0008-a-database-pair-per-topic.md) covers the files.
