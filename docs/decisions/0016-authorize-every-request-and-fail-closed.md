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

- `authorize` is a pure function of a registry. It denies an unknown or
  revoked identity, a missing capability and a deleted topic.
- A front passes a request to its worker only after its ACL server
  allowed it.
- An ACL server denies every access but its listener's, and refuses the
  handshake of an identity that holds none of them. An identity that
  holds an access of each listener is accepted by both.
- The two listeners never share an accepted hello: their prologues differ
  ([ADR 0019](0019-hello-replay-refused-by-a-recorded-window.md)).
- No request is answered from a registry older than the control database.
