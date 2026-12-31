# Front/worker split

Each service, ingest and query, is split in two processes: a front that
speaks the wire protocol and opens no database, and a worker that holds
the databases. The process reachable from the network then holds no
database, and the one holding the databases is not reachable from the
network.

[spec/processes.md](../spec/processes.md) states what each process holds
and [the threat model](../threat-model.md) what each boundary defends.

## What a compromised front can do

A front is the process an attacker reaches first. It terminates Noise, so
a worker trusts the identity and topic a front attaches to each request: a
compromised front can act as any identity of its listener, and so on any
topic. It cannot reach the database files, the host's network beyond its
listener, or the other service's worker.

A front's ACL server is the next process an attacker reaches. It only
reads the control database, so a compromised one can answer its front
wrongly but cannot add an identity or set a capability, nor answer the
other front. Only the admin server, behind the admin socket, can.

## Considered options

- A front per topic. It is what keeping topics apart from a compromised
  front would take, and it is not done.
- Protobuf between the server's processes. Protobuf is only for the
  outside world: the processes exchange Rust enums encoded with postcard.
  Every process of a run is one build
  ([ADR 0026](0026-starter-reexecs-itself-with-named-descriptors.md)), so
  these messages follow no evolution rules. Each channel opens with a
  channel hello naming the incarnation id and the protocol, and a mismatch is a
  hard error.
- `SOCK_SEQPACKET` channels. A record could not exceed the socket's send
  buffer, and a line can, so channels are `SOCK_STREAM` with a length
  prefix.

## Consequences

- The split does not keep topics apart from a compromised front.
- A front, its worker and its ACL server restart together, since each
  channel needs both its ends made anew.

## Invariants

- Workers and ACL servers decode what a front sends, so the internal
  decoders are fuzzed as the wire's are.
- postcard decodes without a depth limit and trusts the length of a
  sequence whose elements take no bytes. A type sent between processes is
  therefore never recursive and never holds a sequence of zero-sized
  values: nesting from a compromised front would overflow a worker's
  stack, and a huge length would keep it decoding nothing.
- A cancels table gives a front no more than cancelling its own calls.
  A cancel written to it is visible at once, never queues behind requests
  and needs neither a thread nor a system call. The worker reads a slot
  only as an id to compare, and checks the table's seals and size before
  it maps it: a front that shrank the table would make the worker's next
  load fault with `SIGBUS`.

## References

- postcard: https://docs.rs/postcard

## Update, 2026-11-24

Each group gains a key holder, which holds the server's private keys
([ADR 0034](0034-a-key-holder-per-group.md)): a front, its worker, its ACL
server and its key holder restart together. Like workers and ACL servers,
the key holder decodes what its front sends, so the invariants above hold
for its channel.

## Update, 2026-11-25

A worker no longer trusts the identity and topic its front attaches. It
runs a request only under its ACL server's voucher and the client's MAC
of the request, and takes the identity and topic from the voucher
([ADR 0034](0034-a-key-holder-per-group.md)). A compromised front can no
longer act as any identity of its listener, on any topic: it can make up
no request and alter none, though it still reads every connection's
traffic and makes every answer ([the threat model](../threat-model.md)).
Protobuf now crosses one channel
([ADR 0021](0021-protobuf-over-noise-without-grpc-or-http.md)), and the
invariants above cover the worker's decoder of it too.

## Update, 2026-11-25

A front no longer makes the answers its clients act on, but for those
[spec/wire.md](../spec/wire.md) sends without a MAC, which leave a
request's outcome unknown, such as busy. The worker MACs each other
answer under the connection's response key, which no front holds, and
the front passes it on unchanged; a denial and a fencing reach the
client through the worker too. A compromised front still reads every
answer ([ADR 0034](0034-a-key-holder-per-group.md)).

## Update, 2026-11-27

The backup server joins the ingest group, and the ingest worker serves
its channel beside the front's, so the ingest front, its worker, its ACL
server, its key holder and the backup server restart together
([ADR 0031](0031-backups-are-logical-and-restored-through-the-writers.md)).
The worker binds the front's channel to the ingest protocol and the
backup server's to a protocol of its own, so a compromised front cannot
make the backup server's requests
([ADR 0035](0035-the-backup-servers-channel-carries-no-key.md)). The
invariants above cover the worker's decoder of the backup server's
channel too.

## Update, 2026-12-31

Outside restore mode, when a web socket is configured or handed over,
the web server joins the query group and the query front serves its
stream-multiplexing `web-bridge` channel beside the TCP query listener
(or alone in web-only mode, with no TCP query listener), so the query
front, its worker, its ACL server, its key holder and the web server —
five processes — restart together
([ADR 0045](0045-web-ui-over-websocket-through-a-unix-socket-web-server.md)).
The web server holds no private, group or connection key and bridges
opaque wire bytes, and the query front treats every stream arriving on
`web-bridge` as untrusted wire input. Both ends decode what the other
sends as fixed-header, non-recursive frames with no cancels table, and
the decoder and fuzzing invariants above cover `web-bridge` (`web_mux`)
too.
