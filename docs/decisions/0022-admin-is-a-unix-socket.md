# Admin is a Unix socket

Topics and identities are managed only through the admin socket, a Unix
socket on the server host. Whoever can open it holds every capability:
access to that host is the root of trust, and the socket's file
permissions are the access control. The socket carries the same messages
and RPC layer as the listeners, without Noise.

The socket manages the registry and nothing else. Reading or writing a
topic takes an identity, as for any other client.
[spec/registry.md](../spec/registry.md) states the changes it accepts.

## Considered options

- Network identities holding `admin`, for example for a web UI. Deferred,
  not refused: the `admin` capability exists for them. What else `admin`
  would allow, such as reading every topic, is decided then, and so is a
  capability to remove entries from a topic.
- Noise on the admin socket. The file permissions already decide who can
  connect.

## Consequences

- Managing topics and identities takes access to the server host.
- The admin CLI is the server's own binary, so it speaks the server's
  version of the protocol.
- The audit log names who made a change by the Unix user the socket's
  peer credentials give, not by an identity.

## Update, 2026-11-22

The admin socket also begins every operation, takes the changes that
archive and unarchive a topic, and the replay of a backup's audit log in
restore mode. Topics' content is read and written without an identity,
but through the backup socket, not this one, and only within an
operation this one began
([ADR 0033](0033-one-operation-at-a-time-held-by-the-admin-connection.md),
[ADR 0031](0031-backups-are-logical-and-restored-through-the-writers.md),
[ADR 0032](0032-archived-topics-keep-their-end-in-the-registry.md)).

## Update, 2026-11-24

The `admin` capability is removed. It allowed nothing, and an identity
holding it alone was refused on both listeners; it was kept only for the
deferred network identities above. Every identity now reads, searches or
writes, so every identity has a topic. Network identities that manage
the registry, if they come, bring a capability back with them.
