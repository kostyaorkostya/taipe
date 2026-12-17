# Parsers anchor on the documented API format inside each record

Agents' session log formats are undocumented and change between releases,
and taipe does not own them. A parser therefore anchors on the documented
API format inside each record, not on the agent's own wrapper around it,
and reads from the wrapper only the record's id, session, subagent and
time. For Claude Code the anchor is the `message` object of the Anthropic
Messages API. A change in an agent then costs search quality, not indexing,
and taipe keeps working across releases without changes of its own.

## Considered options

- Telling text the agent injects into the user's turn, such as Claude
  Code's `<system-reminder>`, apart from the prompt. That would take the
  agent's private markers, and a reader can always fetch the context. Such
  text is a prompt like the rest.

## Consequences

- A doc's kind comes from the role and the block type alone. A block of an
  unknown type becomes an `Other` doc of its strings, and a wrapper key an
  agent adds later costs only noise.
- An entry that does not parse, and a stub, is indexed as one `Other` doc
  of its raw text, so planting malformed records cannot hide their content
  from search. A record that parses but has an unexpected shape keeps its
  id, session and time.
- A duplicate of a key the parser reads a record or a part into makes
  that record or part unparsable here even if the agent read it: the
  record is indexed as its raw text, the part as an `Other` doc of its
  strings. Other repeated keys are not checked, but as
  [spec/index.md](../spec/index.md#untrusted-input) states.
- A parser makes no security decision. The worst a hostile record can do
  is to be classified wrongly, or to crash or stall the indexer
  ([ADR 0025](0025-parser-crashes-are-handled-by-the-watchdog.md)).

[spec/index.md](../spec/index.md) gives the mapping from records to docs,
what is never indexed and the limits on hostile input;
[harnesses/claude-code.md](../harnesses/claude-code.md) records what is
known of Claude Code's format.

## References

- Anthropic Messages API: https://platform.claude.com/docs/en/api/messages
- serde, stack overflow deserializing a deep `Value`:
  https://github.com/serde-rs/serde/issues/3023
- Parsing JSON is a Minefield: https://seriot.ch/security/parsing_json.html

## Update, 2026-12-16

Write-once files reach the parser as entries, and a parser now reads more
than the wrapper: it decides from an entry's stream path what the entry
is, a line of a transcript or a write-once file and which one, and may
take a session's ids from the path. Claude Code's tool output files, which
state no session, take theirs from the directory they sit in.

- A stub, and an entry over the line ceiling, keeps the kind and the
  session its path gives: a stub of a Claude Code tool output file is a
  `ToolOutput` doc of its two ends. It is an `Other` doc where the path
  gives no kind, as for a transcript's line, and no doc for a file the
  parser passes over, such as a subagent's metadata file.
- An entry whose path the parser does not know is one `Other` doc of its
  raw text, as a line that does not parse is, so a file collected by
  mistake cannot hide its content either.
- A doc whose record states no time the parser reads is dated by the
  entry's stored time
  ([ADR 0043](0043-the-append-time-is-kept-with-the-head-and-out-of-backups.md)).
- A subagent is a session of its own, so "session, subagent" above reads
  as the ids a session is made of.

The rules are in [spec/index.md](../spec/index.md#parsers).

## Update, 2026-12-17

The rule is widened to harnesses whose records embed no documented API
object. Where a record embeds one, the parser anchors on it, as above.
Otherwise it reads the fewest keys of the agent's own record that give
each doc's kind, text and `call`, and the record's time, and a record of
a shape it does not know becomes an `Other` doc of its strings. Any
format change then still costs search quality, not indexing.

Antigravity CLI is the first such harness. Its transcript records are its
own shape and hold no conversation, record or call id as a key, and the
API it speaks to its model does not appear in them. Its parser reads a
record's `step_index`, `source`, `type`, `created_at` and the keys that
hold text, takes the session from the stream path, and names a tool's
call by its position in the conversation, which is observed and not
documented.

- A doc's kind comes from the role and the block type where the record
  embeds an API object, and from the agent's own keys the parser reads
  otherwise.
- What a parser reads of an agent's own shape is an observation, recorded
  in the harness's note. Correcting it is a parser update, which bumps the
  parsers' version and rebuilds every index.
- A stub of an Antigravity CLI tool output file keeps the call its path
  gives, as well as the kind and the session. An Antigravity CLI
  subagent's metadata file is not passed over by its path: one kept whole
  that names its child yields the link and no doc, and any other, a stub
  included, is an `Other` doc unless its text is empty or never indexed.
- A file its harness's section passes over whatever it keeps, such as
  Claude Code's subagent metadata file, yields nothing even when it is
  malformed, so the consequence above that planting malformed records
  cannot hide their content holds for transcript records and for other
  files.

The rules are in [spec/index.md](../spec/index.md#parsers), and what
Antigravity CLI writes in
[harnesses/antigravity-cli.md](../harnesses/antigravity-cli.md).
