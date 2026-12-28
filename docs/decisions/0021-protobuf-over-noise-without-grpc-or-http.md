# Protobuf over Noise, without gRPC or HTTP

Requests and responses are length-delimited protobuf messages sent
straight over the Noise connection, with a small RPC layer of ids and
ordered responses. There is no gRPC or HTTP layer. The protocol is written
sans-IO, as a stack of state machines that never touch sockets, clocks or
threads, so it is tested byte for byte and fuzzed without a network, and
the query CLI, with blocking I/O on one thread, drives the same state
machines as the fronts on compio.

[spec/wire.md](../spec/wire.md) states the layers and their limits; the
`.proto` files under `proto/taipe/` state the messages.

## Considered options

- gRPC or HTTP. Not used. The transport they would have to run over is
  decided in
  [ADR 0017](0017-noise-ik-with-pinned-keys-and-a-silent-server.md) and
  [ADR 0020](0020-unobservable-wire.md).
- An announced limit on a message's size. The limit is a constant of the
  protocol's major version instead, since it bounds what a decoder buffers
  before it knows what a message is. Lines longer than a message travel in
  pieces.
- Relying on the transport to signal the end. Noise has no close signal,
  so every connection ends with an explicit end message.
- Noise on the admin socket. It carries the same messages and RPC layer
  without it; see [ADR 0022](0022-admin-is-a-unix-socket.md).
- protoc. Code is generated with prost and protox, which do not need it.

## Invariants

- The messages are linted with `buf lint`, and `buf.yaml` configures
  `buf breaking` for protobuf's evolution rules. While taipe is
  pre-release the messages change in place, as `AGENTS.md` says. Either
  concerns the wire only: the server's processes speak another encoding
  among themselves ([ADR 0023](0023-front-worker-split.md)).

## References

- Noise Protocol Framework, revision 34, §3 and §13:
  https://noiseprotocol.org/noise.html
- compio-quic, `src/connection.rs`: compio driving the sans-IO
  quinn-proto state machine in the same way.

## Update, 2026-11-25

A client's protobuf messages now cross one channel between the server's
processes: a front passes a request's messages to its worker as the
client sent them, as bytes inside a postcard message, and the worker
decodes them itself. The worker checks the client's MAC over exactly the
bytes it decodes, which it could not over a request its front decoded and
encoded again ([ADR 0034](0034-a-key-holder-per-group.md)). The channels
stay postcard, and the invariant above holds for these bytes as for the
wire.

## Update, 2026-12-28

taipe is now deployed with live wire peers and on-disk databases, so the
pre-release exception in Invariants above no longer holds. The v1
protobuf packages (`taipe.ingest.v1`, `taipe.query.v1`, `taipe.admin.v1`
and `taipe.backup.v1`) no longer change in place: edits must pass
`buf breaking --against proto/v1.binpb` under `WIRE_JSON` (`buf.yaml`),
and breaking changes require explicit operator approval and a new major
version. Channels between the server's processes remain postcard and are
not part of the v1 wire contract.
