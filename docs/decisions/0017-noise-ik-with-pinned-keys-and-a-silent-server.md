# Noise IK with pinned keys and a silent server

The transport is Noise IK over TCP. A client pins the server's static
public key and authenticates with a static key pair of its own, which its
credential holds; there are no certificates. IK puts the client's static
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
- A handshake in which the server speaks first, or answers a hello it does
  not accept with an error. Either tells anyone who connects that a taipe
  server listens there ([ADR 0020](0020-unobservable-wire.md)).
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

## Invariants

- The server sends nothing on a connection before it has accepted the
  hello.
- The prologue names the service and the major version, so mismatched
  peers fail the handshake (Noise §6), and a hello recorded on one
  listener is not answered by the other, though both hold the same static
  key.
- A client never falls back to an older major version after a silent
  server: an attacker who drops its packets could force the downgrade.
- A public key of small order is refused, whether issued or granted, and
  the handshake fails any exchange that yields zero, as WireGuard's does.
  Every X25519 exchange with such a key yields zero, so anyone who knows
  the server's public key could complete a handshake as its identity.

## References

- Noise Protocol Framework, revision 34:
  https://noiseprotocol.org/noise.html
- Noise IK over a byte stream: tailscale, `control/controlbase`
- WireGuard's handshake: wireguard-go, `device/noise-protocol.go`
- rustls, "Status of PSK Support?":
  https://github.com/rustls/rustls/issues/174
