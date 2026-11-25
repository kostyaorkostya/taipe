# Noise IK with pinned keys and a silent server

The transport is Noise IK over TCP. A client pins the server's static
public key and authenticates with a static key pair of its own, which its
credential holds. IK puts the client's static
key, encrypted, in the hello, so the server checks it against its
identities before it sends anything, and a connection from an unknown key
gets no reply at all. [spec/wire.md](../spec/wire.md) states the handshake
and frame layouts.

## Considered options

- TLS. The credential model is pre-shared static keys, and rustls does not
  support pre-shared keys (rustls issue 174, "Status of PSK Support?", is
  open); as far as the operator recalls no other Rust TLS implementation
  does either, which was not verified. No proxy that terminates TLS in
  front of a TCP service supports them either. And the operator holds that
  traffic should be encrypted end to end, to the server itself, which a
  terminating proxy would not give.
- Answering a hello the server does not accept, with an error or by
  closing at once. Either tells anyone who connects that a taipe server
  listens there ([ADR 0020](0020-unobservable-wire.md)).
- Keeping one pair of transport keys for a connection's life. A
  collector's connection is long-lived, and a front compromised during it
  could decrypt the frames recorded before. Each end rekeys its sending
  and receiving keys after every frame (Noise §11.3); TCP's ordering keeps
  the two ends in step without a signal.

## Consequences

- The client's identity is encrypted to the server's static key without
  forward secrecy (Noise §7.8, property 4). A later leak of the server key
  would reveal which identities connected, not what they sent.
- The hello's payload can be replayed (Noise §7.7, property 2), so it
  carries only a timestamp, and the server needs a record of the hellos it
  accepted
  ([ADR 0019](0019-hello-replay-refused-by-a-recorded-window.md)).
- A client cannot tell why a server stays silent: a server key that is
  not this server's, an unknown or revoked identity, a clock outside the
  freshness window and a wrong address all look the same.
- Key material is not all wiped: snow does not wipe its chaining key or
  cipher keys when dropped, nor libcrux the ephemeral ML-KEM private key,
  nor BLAKE3 the state of a frame mask stream, and curve25519-dalek takes
  private keys by value, so copies stay on the stack. The X25519 private
  keys taipe itself holds are wiped.
- Any Noise error ends the connection, since a failed frame leaves the two
  ends' nonces, keys and masks out of step. No limit on a connection's
  volume is needed: ChaCha20-Poly1305 has none, and snow fails, rather
  than wraps, at nonce 2⁶⁴ − 1.

## References

- Noise Protocol Framework, revision 34:
  https://noiseprotocol.org/noise.html
- Noise IK over a byte stream: tailscale, `control/controlbase`
- WireGuard's handshake: wireguard-go, `device/noise-protocol.go`
- rustls, "Status of PSK Support?":
  https://github.com/rustls/rustls/issues/174

## Update, 2026-11-24

snow runs the handshake only. Both ends take the transport keys from its
split and seal and open frames with taipe's own Noise cipher state (Noise
§5.1); the frames on the wire are unchanged. taipe's cipher state holds the
transport keys and refuses nonce 2⁶⁴ − 1 itself, and it wipes the keys when
dropped, which snow's transport state did not. snow itself still wipes
nothing: its chaining key, the handshake's cipher key and its own copy of
the transport keys stay in memory after the handshake state is dropped
([threat-model.md](../threat-model.md#accepted-costs)).

The server's side of the handshake runs in the key holder, the one
process of a group that holds the server's private keys
([ADR 0034](0034-a-key-holder-per-group.md)). The front reads the hello
and passes it on, sends the reply the key holder wrote, and runs the
connection's transport from the keys the key holder hands it. The server
still sends nothing to a hello it does not accept: the front sends the
reply only once the ACL server admits the hello's ticket or tells it
busy.
