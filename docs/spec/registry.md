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
  public key, and either a write topic or else its allowances and whether
  it holds `list`
  ([ADR 0040](../decisions/0040-a-query-names-its-topic-by-id.md)).
- An id is 16 random bytes from the operating system's random source,
  made by whoever applies the change
  ([ADR 0013](../decisions/0013-registry-is-a-fold-over-audited-changes.md)).
- A topic is in one of three states: live, archived or deleted. Only a
  live topic is written, and not while it is being archived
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

- The capabilities are `write`, `read`, `search` and `list`. None implies
  another.
- An identity with a write topic holds `write` on it and nothing else.
  The write topic is given when the identity is added and never changes
  ([ADR 0001](../decisions/0001-topic-is-the-isolation-unit.md)).
- An identity without a write topic holds an allowance of each topic it
  is allowed, at most one per topic: `read`, `search` or both, listed in
  full. It holds `list` or not, apart from any topic.
- An identity may hold nothing that authorizes, once the topics it is
  allowed or its write topic are deleted, or after a disallow. It stays
  live, and its hello is refused (see Authorization): an identity without
  a write topic until an allow gives it a capability, a write identity
  for good; revoking it frees its name.
- No capability manages the registry. Topics and identities are managed
  over the admin socket only, and whoever can open it may make every
  change ([ADR 0022](../decisions/0022-admin-is-a-unix-socket.md)).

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
| `DeleteTopic` | the topic is not deleted; the operation in progress does not archive or unarchive it |
| `ArchiveTopic` | the topic is live |
| `UnarchiveTopic` | the topic is archived |
| `AddIdentity` | the name is valid; the registry never held the id or the key; the key does not have small order; no live identity has the name; it gives a write topic, or allowances, `list` or both, and not a write topic with either; it gives at most `MAX_FIRST_ALLOWANCES` (256) allowances, each with capabilities not empty; the write topic and every topic allowed are not deleted |
| `Allow` naming a topic | the identity is live; it has no write topic; the capabilities are not empty; the topic is not deleted |
| `Allow` naming no topic | the identity is live; it has no write topic |
| `Disallow` naming a topic | the identity is live; it holds an allowance of the topic |
| `Disallow` naming no topic | the identity is live; it holds `list` |
| `RevokeIdentity` | the identity is live |

- `AddIdentity` gives at most `MAX_FIRST_ALLOWANCES` allowances, one per
  topic, as one change; `Allow` gives any others. The bound is on the
  change, not on the allowances an identity holds.
- `Allow` naming a topic sets the identity's capabilities on it, in place
  of any it held there; naming no topic, it gives the identity `list`.
  `Disallow` naming a topic removes the identity's allowance of it;
  naming no topic, it takes `list`. An `Allow` that changes nothing is
  admitted.
- An archived topic may be allowed: it is denied until it is unarchived.
- `DeleteTopic` marks the topic deleted and revokes no identity. The
  topic's allowances and its write identities stay recorded, and
  authorize nothing. A topic is named over the admin socket among those
  not deleted, so no `Disallow` there reaches a deleted topic's allowance
  (`admin.proto`).
- `ArchiveTopic` marks a topic archived and records the LSN and topic
  chain it names, at which the topic's log ended. `UnarchiveTopic` marks
  it live and keeps the recorded end as the end it was unarchived at. Each
  completes an operation (see Operations), and [backup.md](backup.md)
  states what each process does before and after it.
- A topic created live has no end it was unarchived at. A live topic
  keeps the end it was unarchived at until `ArchiveTopic` replaces it
  with the end that change records, or `DeleteTopic` deletes the topic.
  No other change removes or alters it.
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
- A request over the admin socket makes at most one change, with two
  exceptions. A replay applies the records it is sent (below). An
  `IssueIdentity` or a `GrantIdentity` that asks to replace
  (`admin.proto`) and finds a live identity of its name makes two:
  `RevokeIdentity` of that identity, then `AddIdentity`. If the add is
  refused, as for a key the registry ever held, that identity stays
  live. `check` decides each against the registry as the change before
  it leaves it.
- A request's changes and their audit records commit in one
  transaction. If one is refused, or the store fails to apply one before
  the commit, the request changes and records nothing. If the commit
  itself fails, the request may have taken effect, all of it or none.
  Its records take consecutive
  `seq`s and, outside a replay, each has the request's time and user.
- A restore replays a backup's audit records: each is applied with its
  own `seq`, time and user, if its `seq` is one past the last applied and
  `check` admits its change. The records of one replay are applied all
  or none, and the changes of one request may fall in different
  replays. The admin server takes a replay only within
  a restore whose replay has not ended, and no other change in restore
  mode
  ([backup.md](backup.md)).

## Operations

The operator runs one command at a time, and a backup, a restore, an
archiving or an unarchiving in progress is an operation
([ADR 0033](../decisions/0033-one-operation-at-a-time-held-by-the-admin-connection.md)).

- The admin server begins an operation on a request of the connection it
  serves, and records it in the control database: an id of 16 random
  bytes, its kind and, for an archiving or an unarchiving, its topic. At
  most one is recorded.
- Outside restore mode it begins a backup at any time, an archiving for
  a live topic and an unarchiving for an archived one. In restore mode
  it begins only a restore, and only if no restore has begun in the data
  directory.
- `Registry::check_begin` decides every beginning for every store: it
  refuses one while another operation is in progress, a restore once a
  restore has begun in the data directory, an archiving of a topic that
  is not live, and an unarchiving of a topic that is not archived at the
  end the unarchiving names. With `check`, it keeps an
  archiving's topic live, and an unarchiving's archived at that end,
  until the change that completes the operation. The record does not
  hold the end: a store reads it from the topic.
- The record is not a change. The audit log does not hold it, and
  neither does a backup. A `Registry` value carries the operation in
  progress beside the topics and identities, so every reader of the
  control database reads it with the registry it belongs to.
- Beginning a restore also records, in the same transaction, the
  restore's id and whether its replay has ended. That record stays once
  the restore ends. Like the operation's, it is not a change, the audit log
  and a backup do not hold it, and a `Registry` value carries it.
- An operation ends when its connection ends, however it ends, and when
  the change that completes it commits, in that change's transaction.
  The admin server removes an operation it finds recorded when it
  starts, since no connection holds it.
- A connection holds at most one operation. Within it the admin server
  takes reads, and no change but the one that completes it:
  `ArchiveTopic` for an archiving of that topic, `UnarchiveTopic` for an
  unarchiving of it, replays for a restore, none for a backup. It takes
  `ArchiveTopic`, `UnarchiveTopic` and replays in no other way.
- Within a restore the admin server also takes the end of the replay,
  which is not a change. It records the replay ended, and from then on
  refuses every replay, in the replay's own transaction, one of no
  records included.
- That a change completes an operation is the admin server's rule and
  not `check`'s, so that a replayed `ArchiveTopic` is admitted by the
  topic's state alone.
- [wire.md](wire.md) states what a second connection gets while one is
  served.

## Issuing and granting

- Issue: the server makes the key pair and the identity's id, records the
  public key with the identity's name and what `AddIdentity` gives it,
  and prints the credential once. The credential holds the identity's
  private key and the server's public key, which the client pins. The
  server does not keep the private key.
- Grant: the key pair is made on the client host. Only the public key
  reaches the server, which makes the id.
- The registry stores public keys only.
- A credential holds no address. Where to connect is the client's own
  configuration.

## Authorization

`Registry::authorize` is a pure function of a `Registry`, an identity, an
access (`Read`, `Search` or `Write`) and, for `Read` and `Search`, the
topic a request names, if any. It returns, for `Read` and `Search`, the
topic named or, for a request that names none, the identity's only
allowed topic, and for `Write`, the identity's write topic, or denies:

- an identity the registry does not hold;
- a revoked identity;
- for `Read` and `Search`, a topic the identity holds no allowance of with
  the capability, a topic the registry does not hold, and a request that
  names no topic from an identity that holds an allowance of no live
  topic or of several;
- for `Write`, an identity without a write topic;
- a topic that is deleted or archived, and `Write` on a topic that the
  operation in progress archives.

An identity's only allowed topic is the one live topic it holds an
allowance of, whatever the allowance's capabilities, when exactly one of
the topics it holds an allowance of is live. An allowance of an archived
or deleted topic does not count, so whether a request that names no
topic is denied, and which topic it runs on, depends only on the topics
`authorize` authorizes the identity to read or search, and tells nothing
of a topic it denies. The topic taken is then checked as a topic named
is, so a request lacking the capability on it is denied.

`authorize` takes no access for `list`: an identity holds `list` or not,
and admission and `Registry::list` check it (below and Listing).

Rules for its use
([ADR 0016](../decisions/0016-authorize-every-request-and-fail-closed.md)):

- Every request is authorized by its connection: a worker runs a request
  only under a voucher of its ACL server
  ([processes.md](processes.md)), so nothing touches a log or an index
  unchecked, and a revocation cuts off open connections on their next
  request authorized.
- A client never names an identity: the identity of a request is the one
  the ACL server admitted the request's connection as. A search or a show
  names its topic, or names none for the identity's only allowed topic,
  and runs on that topic unless `authorize` denies it; a head or
  an append names none, and runs on the identity's write topic
  ([ADR 0040](../decisions/0040-a-query-names-its-topic-by-id.md)).
- The access is derived from the request's method: a head and an append
  need `write`, a `search` needs `search` and a `show` needs `read`.
- The ingest listener serves `write`; the query listener serves `read`,
  `search` and `list`. Each listener's ACL server refuses a request whose
  method its listener does not serve, and refuses the ticket of a hello
  from an identity that holds none of the capabilities its listener
  serves. The capabilities a listener serves are not configurable.
- An identity holds `write` while it has a write topic that is not
  deleted, `read` or `search` while it holds an allowance with that
  capability of a topic not deleted, and `list` while it holds `list`.
  An archived topic still counts: its requests are denied, not its hello.
- The ticket is also refused for a key no identity has and for a revoked
  identity. [processes.md](processes.md) states the rest of what admitting
  a ticket checks, and [wire.md](wire.md) that a refused hello gets no
  reply.
- An ACL server reads the registry afresh before each answer when the
  control database changed. A change is in effect for the next request
  authorized after its commit. A request authorized before it still runs
  under its voucher until the voucher expires
  ([processes.md](processes.md)).
- A registry that cannot be read fails the request as unavailable. It is
  never answered from a registry read earlier.
- A control database that does not exist reads as an empty registry,
  which denies everything.

## Listing

`Registry::list` is a pure function of a `Registry`, an identity and an
`after`, a topic id or none, that answers a list request
([ADR 0040](../decisions/0040-a-query-names-its-topic-by-id.md)). It
denies an identity the registry does not hold, a revoked identity and
one that does not hold `list`, and otherwise returns a page
(`TopicPage`):

- the live topics the identity holds an allowance of whose id is greater
  than `after`, in the order of their ids' bytes, at most
  `TopicPage::MOST`, the cap `ListResponse.topics` in
  `proto/taipe/query/v1/query.proto` states, each with its id, its name
  and its allowance's capabilities;
- whether another such topic follows the last one on the page.

An allowance of an archived or deleted topic counts toward neither, so a
page depends only on `after` and on the topics `authorize` authorizes
the identity to read or search, with their names and capabilities, and
tells nothing of a topic it denies. The ACL server builds the page from
the registry it checks `list` against, under the rules of Authorization
above.

## Deleting a topic

A topic exists when the registry holds it, and is deleted by the
`DeleteTopic` change, which keeps it
([ADR 0014](../decisions/0014-deleted-topics-keep-their-row.md)):

1. From the change's commit, the ACL servers deny every access to the
   topic (see Authorization). No identity is revoked.
2. The ingest worker removes the topic's log. Once it has read the
   change it refuses the topic even while the log remains, and it removes
   what an unarchive staged for it.
3. The indexer removes the topic's index once the log is gone.

- A log is removed only for a topic the registry marks deleted or, as
  below, archived, never for one the registry lacks. A log whose topic the registry does not
  hold is an orphan: it is reported and kept.
- Removal is asked of every deleted topic, so one cut short is finished
  later; it is idempotent.
- Outside restore mode, the ingest worker creates a log only for a live
  topic the registry holds that has no end it was unarchived at, besides
  an unarchive's staged log. In restore mode it creates one only for a
  section it is sent ([backup.md](backup.md)). No request can make it
  create one for any other topic.
- A log is also removed for a topic marked archived that no operation in
  progress unarchives, once the log ends at the recorded end; one that
  ends elsewhere is reported and kept
  ([ADR 0032](../decisions/0032-archived-topics-keep-their-end-in-the-registry.md)).
- No message carries a registry change between processes: each reader
  sees it by reading the control database
  ([ADR 0015](../decisions/0015-one-writer-per-tree-coordinating-through-the-databases.md)).

## Admin CLI

`taipe-server admin` speaks to the admin socket on the server host. Its
commands, arguments and defaults are its `--help`
(`crates/taipe-server/src/admin_cli.rs`). What a caller can rely on
beyond that:

- Topics and identities are named by name, and an allowance's
  capabilities are given beside its topic as a comma-separated list of
  capability names.
- `identity issue` and `identity grant` take a write topic, any number of
  first allowances and `list`, each optional, and the registry admits or
  refuses what they give.
- `--replace` on `identity issue` and `identity grant` asks to replace
  the live identity of the name, if there is one
  ([Audit log](#audit-log)).
- An identity command that names a topic empty, or allows one topic
  twice, fails before it connects. The admin server answers such a
  request as `admin.proto` states.
- No command gives `list` unless it is told to.
- A command that succeeds prints its outcome as one line of JSON on
  standard output: the topic or identity it changed or, with
  `--replace`, added, or an array for a list. Ids and keys are in hex.
- A command that fails prints a line of text on standard error, nothing
  on standard output, and exits with status 1.
- Once the answer is printed the command succeeds. A connection that then
  ends badly is a warning on standard error, since the change is made and
  a printed credential is the only copy.
- `identity issue` prints the identity with `private_key` and
  `server_key`. `identity grant` takes the public key of a pair made on
  the client host, and prints the identity with `server_key`.
