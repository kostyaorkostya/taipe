# The registry is a fold over audited changes

The registry is a fold over changes, as a log is over appends. The admin
server applies each change, and the audit log is the list of changes
applied, each with its time and the Unix user that made it. One function,
`check`, decides every change for every store; a store may keep the folded
state, as the SQLite one keeps rows that a change inserts or updates.
Nothing is ever removed: a
deleted topic and a revoked identity stay, so the identity that wrote an
entry can always be named, and no id or key is used twice.
[spec/registry.md](../spec/registry.md) states the changes and their
refusals.

## Considered options

- Removing the row of a deleted topic or a revoked identity. The identity
  that wrote an entry could then no longer be named, and its id or key
  could be given out again.
- Counting ids up. The control database can be restored from an older
  backup while the logs keep the streams its ids wrote: a counter that
  went back would hand an id out again, and its new holder would inherit
  the old one's streams. Ids are 16 random bytes, made by the caller.
- Separate databases for topics and for identities. Each identity names
  its topic, and a change to both, such as deleting a topic and revoking
  its identities, must be one transaction. SQLite does not keep a
  transaction over attached databases atomic in WAL mode, nor enforce
  foreign keys across them.

## Invariants

- `check` decides every change the same way for the in-memory registry
  and the SQLite one. A refused change stores nothing.
- A change commits with its audit record in one transaction.
- The control database keeps a row for every topic and identity it ever
  held. Deleting and revoking mark the row.
- `check` refuses an id or a key that the registry ever held. Names are
  unique only among live topics and among live identities, so a deleted
  topic's name can be given again, and are at most 128 bytes, so that a
  page of them fits one message.
- The registry holds public keys only. `issue` prints the credential once
  and the private key is not kept. A credential holds no address: the
  server knows only the address it listens on, not the one each client
  dials.
- An identity keeps the topic it was added with
  ([ADR 0001](0001-topic-is-the-isolation-unit.md)).
