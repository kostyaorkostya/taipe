# The topic is the unit of isolation, derived from the identity

Every entry belongs to exactly one topic, and a reader sees exactly one. A
client never names the topic it reads or writes: the server derives it from
the authenticated identity, which has one topic for as long as it exists.
Which host writes where therefore follows from the identity it is given,
and no request can reach across topics by naming one.

The unit is called a topic and not a project because Claude Code already
calls its per-directory transcript folders projects.

## Consequences

- Any number of identities can share a topic, so several hosts can write
  into one.
- Each collector instance needs an identity of its own, because a stream
  is keyed by its identity and path.
- Moving a client to another topic means adding a new identity, not
  changing the one it has.

## Invariants

- An identity that can read, search or write has exactly one topic, which
  never changes. One with only `admin` has none.
- No message of the wire protocol carries a topic or an identity for the
  server to act as.

[spec/registry.md](../spec/registry.md) states the rules a change to an
identity must pass, and [ADR 0008](0008-a-database-pair-per-topic.md) how
the boundary is kept on disk.
