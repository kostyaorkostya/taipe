# Sessions and subagents are named by handles derived over the topic

The query CLI named a session by the id the agent gave it, and agents
build on whatever the CLI prints, so every agent came to depend on one
harness's id format. taipe names a session by a session handle of its own
instead, and a subagent by a subagent handle: 16 bytes of BLAKE3 key
derivation over the topic's id, the harness and the agent's ids. The
server prints the shortest start of a handle that names one session or
subagent, at least 8 hex digits, and takes any start of a session
handle back.
[spec/index.md](../spec/index.md) states the derivation and the tables,
and [spec/search.md](../spec/search.md) how a start resolves.

## Considered options

- The agent's ids as they are. Not done: an agent would depend on each
  harness's own format, and a session would not be named the same way
  whatever its harness.
- Docs holding the 16-byte handle itself, with tables keyed by it. Not
  done: the operator chose tables with an integer row id and a unique
  handle, which docs name by row, so a doc's session takes a few bytes on
  disk where the handle would take 16.

## Consequences

- A handle is a function of the log, so the index stays one
  ([ADR 0007](0007-index-is-a-deterministic-fold-in-its-own-database.md)):
  a rebuild gives the same handles, and only their printed length may
  change as sessions are added. For that the index's header holds the
  topic's id, from which its seed is derived.
- The index keeps a row for each handle a doc names, and only while one
  does; a rewind deletes the rows its deleted docs leave unnamed. The
  verifier checks the rows in both directions, as it checks docs
  ([ADR 0029](0029-the-verifier-reads-and-writes-nothing.md)).
- The start of a session handle that names no session is refused as
  stale, where a session filter by harness id that matched nothing gave
  no hits. A start that names more than one is refused as ambiguous, with
  some of the sessions it names. The CLI refuses a value that is not hex
  digits, such as Claude Code's own session id, before sending it.
- A start is resolved against the index alone, so a session the log holds
  but the index has not yet folded, as during a rebuild, is refused as
  stale: only parsing an entry finds the session it belongs to.
- Handles are about dependence, not secrecy: what a handle is derived
  from is not kept from a reader of its topic, whose log text can hold
  the agent's ids.
- The same session id under two harnesses is two sessions, and collapsing
  by session keeps one hit for each.

## Update, 2026-12-16

A subagent is now a session of its own, and the subagent handle is gone.
The subagent handle assumed that a subagent's lines name its parent's
session, which only two of the eight harnesses surveyed do. A parser now
gives a subagent's docs one session id, which it may compose from the
agent's ids, `<sessionId>/<agentId>` for Claude Code, and the index
derives a session handle from it as from any other; the derivation is
unchanged. A parent link, which a parser may state from any entry, says
within which session a subagent was started, and each doc stores its main
session ([spec/index.md](../spec/index.md#parent-links)).

- The server prints the shortest start among every session handle,
  subagents' included, and a start resolves to a subagent's session, or
  offers it, like any other.
- A doc names its main session's row as well as its own session's, so a
  session keeps its row while a doc names it either way.
- A subagent's handle changes once, on the rebuild the new parsers'
  version brings, since it is derived over another id.
