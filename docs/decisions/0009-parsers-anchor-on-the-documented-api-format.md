# Parsers anchor on the documented API format inside each record

Agents' session log formats are undocumented and change between releases,
and taipe does not own them. A parser therefore anchors on the documented
API format inside each record, not on the agent's own wrapper around it,
and reads from the wrapper only the record's id, session, subagent and
time. For Claude Code the anchor is the `message` object of the Anthropic
Messages API. A change in an agent then costs search quality, not indexing,
and taipe keeps working across releases without changes of its own.

## Considered options

- Modelling the agent's own record schema. It is the part that is
  undocumented and changes.
- Telling text the agent injects into the user's turn, such as Claude
  Code's `<system-reminder>`, apart from the prompt. That would take the
  agent's private markers, and a reader can always fetch the context. Such
  text is a prompt like the rest.

## Consequences

- A doc's kind comes from the role and the block type alone. A block of an
  unknown type becomes an `Other` doc of its strings, and a wrapper key an
  agent adds later costs only noise.
- A line that does not parse, and a stub, is indexed as one `Other` doc of
  its raw text, so planting malformed records cannot hide their content
  from search. A record that parses but has an unexpected shape keeps its
  id, session and time.
- Points where JSON parsers disagree, such as duplicate keys, make a
  record unparsable here even if the agent read it, which only changes its
  kind.
- A parser makes no security decision. The worst a hostile record can do
  is to be classified wrongly, or to crash or stall the indexer
  ([ADR 0025](0025-parser-crashes-are-handled-by-the-watchdog.md)).

## Invariants

- Every line yields at least one doc or is left out by a rule that
  [spec/index.md](../spec/index.md) names.
- Records deserialize into typed structs with `serde_json`'s depth limit
  kept, never through a `serde_json::Value`, which skips the limit.

[spec/index.md](../spec/index.md) gives the mapping from records to docs,
what is never indexed and the limits on hostile input;
[harnesses/claude-code.md](../harnesses/claude-code.md) records what is
known of Claude Code's format.

## References

- Anthropic Messages API: https://platform.claude.com/docs/en/api/messages
- serde, stack overflow deserializing a deep `Value`:
  https://github.com/serde-rs/serde/issues/3023
- Parsing JSON is a Minefield: https://seriot.ch/security/parsing_json.html
