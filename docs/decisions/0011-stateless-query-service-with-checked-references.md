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

## Update, 2026-11-29

A search no longer excludes entries by entry reference or docs by the
digest of their text, and the query CLI no longer takes `--not-entry` and
`--not-text`: once the CLI prints only what an agent reads or passes back
to a command, neither has a use left. What an agent excludes is terms and
whole sessions, and it still carries that list itself.

## Update, 2026-11-29

A hit's entry reference is a prefix of the topic chain at its entry,
which the server resolves in the index, inside the request's read, rather
than a checked LSN
([ADR 0037](0037-entry-references-are-prefixes-of-the-topic-chain.md)).
The service still keeps nothing between requests. It still refuses a
stale reference, and never answers with an entry whose topic chain does
not begin with the reference; but after a rollback, a reference to a
rolled-back entry names an entry stored after the rollback whose topic
chain begins with the same letters, once the index has folded it
([ADR 0003](0003-rolled-back-commits-and-the-topic-chain.md)).

## Update, 2026-11-30

A cursor no longer carries its first page's checkpoint in the clear, and
the query CLI no longer wraps it with a fingerprint of the search. The
query worker seals it, with the LSN and the first 8 bytes of the topic
chain at it and the first page's time range, under a hash of its search,
and refuses as stale a cursor that another search sends
([ADR 0038](0038-cursors-are-sealed-by-the-query-worker.md)). The service
still keeps nothing between requests: the key it seals with is the
worker's, drawn when it starts, not a request's.

## Update, 2026-11-30

A page, a `show` answer and a failure carry no field that no command of
the query CLI prints, uses to decide what it prints or when to ask
again, or uses to build a command: an agent builds on whatever it can
read, so whatever an answer carries becomes a contract. A hit no longer
carries its entry's LSN and topic chain, its doc's place in the entry,
the digest of its doc's text, the tool invocation it makes or answers,
or its score, and a page no longer carries the index position it was
computed at. `show` no longer gives the stream's identity, path and
generation, an entry's LSN and topic chain, seq, harness or count of
docs, or a doc's place in its entry, digest or tool invocation. An entry
is named by its entry reference, and a page's position travels sealed in
its cursor, so neither needs a checkpoint the client can read.

What stays has a use. A hit keeps its entry reference, kind, tool,
session and subagent handles, time, whether it comes from a stub, and
its snippet's text and matches, which the CLI prints, the matches
marked; and its text's length and its snippet's start, which tell
whether the text printed is the whole of it. `show` keeps each entry's
reference and whether it is the named one, a stub or redacted, and each
doc's kind, tool, handles, time and text, which the CLI prints; a doc's
start and length, for the same test; and where cut text continues and
whether there is more before or after, from which it builds the next
`show`. A page keeps its cursor, which the next page's command carries.
A failure keeps its reason and its detail, which the CLI prints; its
wait, how long the CLI waits before sending again; the input it refuses,
which picks the value a candidate replaces; and its candidates, each as
the CLI prints it, with its text's length for the same test and whether
its handle makes the cursor page on, and whether there are more.

## Update, 2026-12-04

A hit and each doc `show` returns carry whether the doc's text is of its
line's two ends and lacks its middle (`truncated`), which the CLI prints
as `cut`: a stub's doc, or that of an entry whose kept bytes do not fit
the line ceiling ([spec/index.md](../spec/index.md#parsers)). A shown
entry no longer carries whether it is a stub, which no command uses.

## Update, 2026-12-16

A hit and each doc `show` returns carry no subagent handle: the handle is
gone, and the session handle they carry is that of the doc's own session,
a subagent's included
([ADR 0036](0036-sessions-and-subagents-named-by-derived-handles.md)).

## Update, 2026-12-16

A hit of a search collapsed by session carries the handle of its main
session in place of its doc's own session
([spec/search.md](../spec/search.md#hits)), so `sessions` lists main
sessions, a subagent's docs under its main session. Every other hit, and
each doc `show` returns, still carries its doc's own session.
