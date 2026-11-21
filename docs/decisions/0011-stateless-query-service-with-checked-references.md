# The query service is stateless, and clients carry checked references

The query service keeps nothing between requests. What a later request
needs travels with the client: a cursor carries the checkpoint its first
page was computed at, a hit carries an entry reference, and an agent that
refines a search keeps its own list of what to exclude. The server checks
every reference on use and refuses a stale one rather than resolve it to a
different entry, which a bare LSN would allow after a power loss
([ADR 0003](0003-rolled-back-commits-and-the-topic-chain.md)).
[spec/search.md](../spec/search.md) states the rules.

The same line is drawn around what the server computes. The query CLI
turns a command line into a structured query, so the server never parses
query syntax, and the hits are the answer: the calling agent does the
synthesis, and no LLM runs on the server.

## Considered options

- Search sessions kept by the server, holding a search's pages or an
  agent's exclusions. Not done: the client carries both.
- References by bare LSN. A power loss can roll back the newest commits,
  after which their LSNs are assigned again, so a bare LSN can come to
  name a different entry.
- A query language on the wire. Not done: query syntax exists only in the
  query CLI.
- Summaries or answers composed by the server. Not done: the agent that
  asked reads the hits.

## Consequences

- `Relevance` ranks its capped set of matching docs again for every page, since
  no page's ranking is kept. The set is the same at the same position, so
  the pages agree.
- A query's lists are capped so that the largest query and the largest
  page each fit one wire message.
- A cursor is bound to its search only by what it carries. The query CLI
  wraps it with a fingerprint of the search, so one passed to another
  search is refused.

## Invariants

- Every hit and cursor that leaves the server carries the topic chain at
  each LSN it holds.
- A stale reference is an error, never a silent resolution to another
  entry. The one exception is an excluded entry the index does not hold at
  the page's position: it is ignored and reported by its place in the
  list.
- A cursor from another order, or whose checkpoint the index no longer
  holds, is refused.
- A search reads one state of the index, so a rewind meanwhile cannot
  tear a page.
