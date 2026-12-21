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

[spec/registry.md](../spec/registry.md) states the rules a change to an
identity must pass, and [ADR 0008](0008-a-database-pair-per-topic.md) how
the boundary is kept on disk.

## Update, 2026-11-22

The backup socket names topics and the identities of streams, to back up,
restore, archive and unarchive them
([ADR 0031](0031-backups-are-logical-and-restored-through-the-writers.md)).
It is a Unix socket on the server host, like the admin socket, and no
client of a network listener names either.

## Update, 2026-12-07

A client names the topic it reads: every search or show names the one
topic it runs on by its id, and an identity is allowed to read and search
any number of topics, each with its own capabilities
([ADR 0040](0040-a-query-names-its-topic-by-id.md)). Writing is
unchanged: an identity writes to at most one topic, fixed when it is
added, and an ingest request names no topic. The topic stays the unit of
isolation: a search or a show runs on one topic, and only on one its
identity is allowed; a head or an append runs only on its identity's
write topic; a list request runs on no topic. Moving a reader to another
topic is an allow, not a new identity; moving a collector still takes a
new identity.

## Update, 2026-12-21

A search or a show no longer always names the topic it runs on: one that
names none runs on its identity's only allowed topic
([ADR 0040](0040-a-query-names-its-topic-by-id.md#update-2026-12-21)).
It still runs on one topic, and only on one its identity is allowed.
