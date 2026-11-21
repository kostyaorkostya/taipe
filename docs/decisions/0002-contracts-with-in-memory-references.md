# Each core contract has an in-memory reference that is its specification

At its core taipe is grep over logs, with the log, indexing, search and the
registry kept apart as small contracts. Each contract has an in-memory
reference implementation that doubles as its specification, and one
conformance suite that the reference and the SQLite implementation must
both pass.

For search the reference is `GrepSearch`, which uses no index at all: the
SQLite search must return the pages it returns
([ADR 0010](0010-search-is-substring-match-the-index-only-proposes.md)).
The collector follows the same pattern: one conformance suite runs against
an upload into a log in memory and against a running server.

## Consequences

- A change to a contract lands in the trait, the reference and the
  conformance suite together; the SQLite implementation follows the suite.
- What belongs to one store stays invisible through the contract. `append`
  knows nothing of compression: a training makes a zstd dictionary in
  SQLite and nothing in the reference, which keeps the same numbers and
  takes the same samples.
- The protocol's state machines are tested in the same spirit, byte for
  byte and without sockets
  ([ADR 0021](0021-protobuf-over-noise-without-grpc-or-http.md)).

Each spec file names its contract's trait, reference and conformance
suite: [spec/log.md](../spec/log.md), [spec/index.md](../spec/index.md),
[spec/search.md](../spec/search.md),
[spec/registry.md](../spec/registry.md) and
[spec/collector.md](../spec/collector.md).
