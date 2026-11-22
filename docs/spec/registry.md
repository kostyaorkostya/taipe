# Registry

The contract of the registry: which topics and identities exist, which
changes it admits, and what each request is allowed. The contract is the
`RegistryWrite` and `RegistryRead` traits and `Registry` in
`crates/taipe-core/src/registry/mod.rs`. The in-memory reference is
`registry/memory.rs`, and both it and the SQLite store in
`crates/taipe-sqlite/src/registry.rs` pass the conformance suite in
`registry/conformance.rs` ([ADR 0002](../decisions/0002-contracts-with-in-memory-references.md)).
The admin socket's messages are in `proto/taipe/admin/v1/admin.proto`.

Terms are those of [GLOSSARY.md](../../GLOSSARY.md).

## Topics and identities

- A topic has an id and a name. An identity has an id, a name, an X25519
  public key, a set of capabilities and at most one topic.
- An id is 16 random bytes from the operating system's random source,
  made by whoever applies the change
  ([ADR 0013](../decisions/0013-registry-is-a-fold-over-audited-changes.md)).
- A topic is in one of five states: live, archiving, archived,
  unarchiving or deleted. Only a live topic is written
  ([backup.md](backup.md)).
- A name is not empty and is at most 128 bytes (`MAX_NAME_BYTES`). Names
  are unique among topics not deleted and among live identities, so the
  name of a deleted topic or a revoked identity can be given again, and
  an archived topic keeps its name.
- The registry keeps every topic and identity it ever held. Deleting a
  topic and revoking an identity mark it; nothing removes it. The identity
  that wrote an entry can therefore always be named.
- A `Registry` value is the whole registry at one point, deleted topics
  and revoked identities included.

## Capabilities

- The capabilities are `write`, `read`, `search` and `admin`. None implies
  another, and an identity's capabilities are always listed in full.
- An identity holds at least one capability.
- An identity has a topic exactly when it is added with `read`, `search`
  or `write`, and the topic never changes
  ([ADR 0001](../decisions/0001-topic-is-the-isolation-unit.md)). Taking
  those capabilities away leaves the topic in place. An identity added
  without a topic can never be set `read`, `search` or `write`.
- `admin` allows nothing on either listener. Topics and identities are
  managed over the admin socket only, and whoever can open it may make
  every change
  ([ADR 0022](../decisions/0022-admin-is-a-unix-socket.md)).

## Changes

The registry is a fold over changes
([ADR 0013](../decisions/0013-registry-is-a-fold-over-audited-changes.md)).
`Registry::check` decides every change for every store, so all stores
refuse alike, and a refused change stores nothing. The changes and what
`check` requires of each:

| Change | Admitted when |
|---|---|
| `CreateTopic` | the name is valid; the registry never held the id; no topic not deleted has the name |
| `RenameTopic` | the name is valid; the topic is not deleted; no other topic not deleted has the name |
| `DeleteTopic` | the topic is not deleted |
| `ArchiveTopic` | the topic is live |
| `CompleteArchive` | the topic is archiving, under the number the change names |
| `CancelArchive` | the topic is archiving |
| `UnarchiveTopic` | the topic is archived |
| `CompleteUnarchive` | the topic is unarchiving |
| `CancelUnarchive` | the topic is unarchiving |
| `AddIdentity` | the name is valid; the registry never held the id or the key; the key does not have small order; no live identity has the name; the capabilities are not empty; a topic is named exactly when the capabilities include `read`, `search` or `write`, and it is not deleted |
| `SetCapabilities` | the identity is live; the capabilities are not empty; they include `read`, `search` or `write` only if the identity has a topic |
| `RevokeIdentity` | the identity is live |

- `DeleteTopic` marks the topic deleted and revokes every identity of it,
  as one change.
- `ArchiveTopic` marks a topic archiving and `CancelArchive` live again.
  `CompleteArchive` marks it archived and records the LSN and topic chain
  at which its log ended. `UnarchiveTopic` marks it unarchiving,
  `CancelUnarchive` archived again, and `CompleteUnarchive` live. The
  recorded end stays with the topic from `CompleteArchive` until
  `CompleteUnarchive`. [backup.md](backup.md) states what each process
  does at each.
- The registry numbers the `ArchiveTopic` changes of each topic from 1,
  and its `UnarchiveTopic` changes likewise. `CompleteArchive` names the
  number of the `ArchiveTopic` it completes, so an archive file written
  before a `CancelArchive` cannot complete a later one.
- An id or a key that the registry ever held is refused, including those
  of deleted topics and revoked identities.
- A public key of small order is refused whether the identity is issued
  or granted: every X25519 exchange with such a key yields zero, so anyone
  who knows the server's public key could complete a handshake as its
  identity. The handshake also fails any exchange that yields zero
  ([wire.md](wire.md)).
- The refusals are the `Refusal` enum in `registry/mod.rs`; `check`
  returns the first that applies.

## Audit log

- The audit log is the list of changes applied, in order. Each has a
  `seq`, counted from 1, the time it was applied and the Unix user that
  made it, when known. The admin server takes the user from the admin
  socket's peer credentials (`SO_PEERCRED`).
- A change and its audit record commit in one transaction. A refused
  change, or one the store fails to apply, changes and records nothing.
- A restore replays a backup's audit records: each is applied with its
  own `seq`, time and user, if its `seq` is one past the last applied and
  `check` admits its change. The admin server takes a replay only in
  restore mode, and no other change there ([backup.md](backup.md)).

## Issuing and granting

- Issue: the server makes the key pair and the identity's id, records the
  public key with the identity's name, capabilities and topic, and prints
  the credential once. The credential holds the identity's private key
  and the server's public key, which the client pins. The server does not
  keep the private key.
- Grant: the key pair is made on the client host. Only the public key
  reaches the server, which makes the id.
- The registry stores public keys only.
- A credential holds no address. Where to connect is the client's own
  configuration.

## Authorization

`Registry::authorize` is a pure function of a `Registry`, an identity and
an access (`Read`, `Search` or `Write`). It returns the identity's topic,
or denies:

- an identity the registry does not hold;
- a revoked identity;
- an identity that lacks the capability;
- an identity whose topic is deleted;
- `Write` on a topic that is not live, and every access on a topic that
  is archived or unarchiving.

Rules for its use
([ADR 0016](../decisions/0016-authorize-every-request-and-fail-closed.md)):

- Every request is authorized before a front passes it to a worker, so
  nothing touches a log or an index unchecked, and a revocation cuts off
  open connections on their next request.
- A client never names a topic or an identity. The topic of a request is
  the one `authorize` returns for the identity the handshake
  authenticated.
- An append needs `write`, a `search` needs `search` and a `show` needs
  `read`.
- The ingest listener serves `write`; the query listener serves `read`
  and `search`. Each listener's ACL server denies any other access, and
  refuses the handshake of an identity that holds none of the accesses
  its listener serves. No identity that holds only `admin` is accepted on
  either listener. The accesses a listener serves are not configurable.
- The handshake is also refused for a key no identity has and for a
  revoked identity. [wire.md](wire.md) states the rest of what a
  handshake needs (freshness and replay) and that a refused handshake
  gets no reply.
- An ACL server reads the registry afresh before each answer when the
  control database changed. A change is in effect for the next request
  after its commit.
- A registry that cannot be read fails the request as unavailable. It is
  never answered from a registry read earlier.
- A control database that does not exist reads as an empty registry,
  which denies everything.

## Deleting a topic

A topic exists when the registry holds it, and is deleted by the
`DeleteTopic` change, which keeps it
([ADR 0014](../decisions/0014-deleted-topics-keep-their-row.md)):

1. From the change's commit, the ACL servers refuse the topic and every
   identity of it.
2. The ingest worker removes the topic's log. Once it has read the
   change it refuses the topic even while the log remains, and it removes
   what an unarchive staged for it.
3. The indexer removes the topic's index once the log is gone.

- A log is removed only for a topic the registry marks deleted, never
  for one the registry lacks. A log whose topic the registry does not
  hold is an orphan: it is reported and kept.
- Removal is asked of every deleted topic, so one cut short is finished
  later; it is idempotent.
- The ingest worker creates a log only for a live topic the registry
  holds, besides a restore's log of an archiving topic and an unarchive's
  staged log, and in restore mode only for a section it is sent
  ([backup.md](backup.md)). No request can make it create one for any
  other topic.
- A log is also removed for a topic marked archived, once the log ends at
  the recorded end; one that ends elsewhere is reported and kept
  ([ADR 0032](../decisions/0032-archived-topics-keep-their-end-in-the-registry.md)).
- No message carries a registry change between processes: each reader
  sees it by reading the control database
  ([ADR 0015](../decisions/0015-one-writer-per-tree-coordinating-through-the-databases.md)).

## Admin CLI

`taipe-server admin` speaks to the admin socket on the server host. Its
commands, arguments and defaults are its `--help`
(`crates/taipe-server/src/admin_cli.rs`). What a caller can rely on
beyond that:

- Topics and identities are named by name, and capabilities are given as
  a comma-separated list of capability names.
- A command that succeeds prints its outcome as one line of JSON on
  standard output: the topic or identity it changed, or an array for a
  list. Ids and keys are in hex.
- A command that fails prints a line of text on standard error, nothing
  on standard output, and exits with status 1.
- Once the answer is printed the command succeeds. A connection that then
  ends badly is a warning on standard error, since the change is made and
  a printed credential is the only copy.
- `identity issue` prints the identity with `private_key` and
  `server_key`. `identity grant` takes the public key of a pair made on
  the client host.
