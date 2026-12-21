# Authorize every request, and fail closed

Each front has an ACL server of its own, which looks up a client's static
key during the handshake and authorizes every request against the registry
as it is now, so a revocation also cuts off open connections. Nothing
touches a log or an index unchecked. When the registry cannot be read the
request fails as unavailable, and a missing control database denies
everything. [spec/registry.md](../spec/registry.md) states what
`authorize` denies, and [spec/processes.md](../spec/processes.md) the ACL
server's place.

## Considered options

- Authorizing a connection once, at its handshake. A revoked identity
  would keep every connection it had open.
- One ACL server for both fronts. A failed ACL server would take down
  both services. One per front keeps their restarts apart.
- Answering from the registry last read when the control database cannot
  be read. That registry may predate a revocation.
- Configuring which accesses an ACL server allows. The server sets them
  per listener instead, `write` for ingest and `read` and `search` for
  query.

## Consequences

- Every request costs a read of the control database's
  `PRAGMA data_version`, and a reload of the registry when it changed.
- While the control database cannot be read, both services refuse every
  handshake and fail every request as unavailable, though every log and
  index is intact.
- A compromised ACL server can answer its front wrongly. It only reads the
  control database, so it cannot add an identity or set a capability, nor
  answer the other front.

## Invariants

- An identity that holds an access of each listener is accepted by both.

## Update, 2026-11-22

Requests on the backup socket are not authorized by an ACL server: its
file permissions are the access control, as for the admin socket
([ADR 0031](0031-backups-are-logical-and-restored-through-the-writers.md)).
What it may read and write is bounded by the operation in progress and
the server's mode instead: an unarchive only of the topic the operation
names, and a restore only in restore mode
([ADR 0033](0033-one-operation-at-a-time-held-by-the-admin-connection.md)).

## Update, 2026-11-24

An ACL server no longer takes the client's key from its front: it reads
it from a ticket. Its group's key holder decrypts each hello and mints a
ticket carrying the client's key, and the front passes the ticket to the
ACL server, which opens it and checks it against the registry
([ADR 0034](0034-a-key-holder-per-group.md)). Without the ticket key a
front cannot make up what the ACL server checks. While the control
database cannot be read, every ticket is refused.

## Update, 2026-11-25

An ACL server authorizes a request by its connection, not by an identity
its front names: the front names the connection id, the method, the id
and the request's hash, and the ACL server takes the identity from its
connection table and the access from the method. It answers a request it
allows with a voucher, which the worker checks with the client's MAC
before it runs the request
([ADR 0034](0034-a-key-holder-per-group.md)), so a front can no longer
name an identity, a topic or an access. A revocation no longer stops a
request already vouched for, until its voucher expires.

## Update, 2026-12-07

A search or a show names its topic, and the front names it to its ACL
server beside the connection id, method, id and hash. The ACL server
authorizes `read` and `search` on that topic: it denies a topic the
identity holds no allowance of with the capability, one the registry
does not hold, and a deleted or archived one, all alike. The worker runs
the request only if the topic the client named, under its MAC, is the
voucher's, and answers it denied only if that topic is the one the
denial voucher names. A front that names another topic than its client
named, or none when its client named one, therefore gets no answer the
worker MACs, and cannot have the request run on any topic but the one
its client named ([ADR 0040](0040-a-query-names-its-topic-by-id.md)).
The query listener also serves `list`, which an identity holds apart
from any topic. A list names no topic, and the front sends it whole to
its ACL server in place of its method, id and hash; the ACL server
hashes it itself, checks `list` for each list request against the
registry as it is now, and builds the page from that registry. An
identity that holds `write` holds nothing else, so no identity is
accepted by both listeners.

## Update, 2026-12-21

A search or a show may name no topic, and then runs on its identity's
only allowed topic, which the ACL server takes from the registry
([ADR 0040](0040-a-query-names-its-topic-by-id.md#update-2026-12-21)).
The voucher says whether the front named the topic, and the worker runs
a request whose client named none only under a voucher saying the front
named none. A front that names another topic than its client named,
none when its client named one, or one when its client named none,
still gets no answer the worker MACs. A request whose client named no
topic runs on the topic the ACL server took, not on one its client
named.
