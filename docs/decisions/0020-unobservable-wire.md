# The wire is unobservable

A passive observer of a connection sees uniformly random bytes in randomly
sized writes, and an active prober learns nothing from how the server
reacts. taipe does not need its traffic to be unidentifiable: this is built
and shipped because the operator wants to learn how it is done, with obfs4
as the prior art.

The means are Elligator2 representatives for the ephemeral keys, masked
lengths, random padding in both handshake messages and in every frame, and
a close deadline that does not depend on how far a hello got.
[spec/wire.md](../spec/wire.md) gives the byte layouts and
[the threat model](../threat-model.md) the observers.

## Considered options

- Lengths in the clear. An observer could tell where a handshake message
  or a frame ends. Handshake lengths are masked under the server's public
  key and frame lengths under the connection's mask seed.
- Clean ephemeral points. A clean point always has prime order, and an
  observer who decodes a representative could test for that, so the
  published point has a random point of small order added, which every
  clamped scalar annihilates in the exchange.
- A mask from a hash that is not a pseudorandom function, such as xxHash.
  An observer could predict the masks. BLAKE3 is used keyed, as SipHash is
  in obfs4.
- Frame masks from the handshake hash alone. The hash is not secret
  (Noise §15.2): anyone with a recording and the server's public key,
  which every credential holds, can compute it. The mask seed travels
  encrypted under keys that need the ephemeral keys, so even the server's
  private key does not reveal it; obfs4 likewise derives its length masks
  from a secret of the handshake.
- Kemeleon for the KEM's public key and ciphertext. Not needed: `hfs`
  places them after a DH, so they are encrypted, and ML-KEM values that are
  not uniform never reach the wire.
- Closing at once on a bad hello. When a connection closes would then
  reveal how far its hello got. See also
  [ADR 0017](0017-noise-ik-with-pinned-keys-and-a-silent-server.md).
- Configuring the server's public key beside its private key. A server
  holding the public key of another pair would discard every hello, each
  being masked and encrypted to the key the clients pin.

## Consequences

- Not addressed: timing and volume patterns, and the TCP and IP layers.
- A frame's data length comes last, so that a frame decrypts straight
  into the connection's buffer, which is then cut to the data, and a frame
  can be padding alone; none are sent yet.
- A source past its cap on handshakes has each new connection closed
  before anything is read from it, which tells a prober only that it
  opened too many. A source is an IPv4 address or the /64 of an IPv6 one:
  a single host is commonly given a whole /64, and counted by address it
  could pass for countless sources. An IPv4 address mapped into IPv6
  counts as itself, since all of them share one /64.

## Invariants

- Each front draws its close deadline once, when it starts, as obfs4
  does, so neither when a connection closes nor how that varies between
  connections reveals how far its hello got.

## References

- obfs4, length masks and close deadlines: `obfs4.go` and `framing.go`
- Noise Protocol Framework, revision 34, §15.2:
  https://noiseprotocol.org/noise.html
- Kemeleon, uniform encodings of ML-KEM values:
  https://datatracker.ietf.org/doc/draft-irtf-cfrg-kemeleon/
- BLAKE3: https://github.com/BLAKE3-team/BLAKE3

## Update, 2026-11-24

The fronts unmask hello lengths under the server's public keys and hold
no private key ([ADR 0034](0034-a-key-holder-per-group.md)). The starter
derives each public key from its private key and hands the public keys
to the fronts, so they are still never configured.

## Update, 2026-12-24

The handshake messages carry no length and no mask, and the fronts
unmask nothing. A mask under the server's public key hid the length from
no one who holds that key, which every credential holds and the server
reports as it starts: they could unmask it and compare it with the size
of the flight, since a client sends nothing between its hello and the
reply, and tell from a recording that the peer is a taipe server and
which of its keys the client pins. That is the reason the frame masks
are not made from public values. Each message is now its Noise message,
of one size for each message and listener, whose encrypted payload ends
with the length of the padding, then that many random bytes outside
Noise ([spec/wire.md](../spec/wire.md#handshake-messages)). A message can
have the same sizes as before.

Nothing authenticates the padding
([threat model](../threat-model.md#attacker-on-the-path)). Its content
changes no key and no transcript. An attacker on the path who changes
its length makes the front discard the hello or wait out its deadline,
or the client's first frame fail or the client wait out its deadline, as
cutting the connection does; and that the bytes past the Noise message
go uninterpreted tells it no more than relaying a client's hello does.

A mask only the two ends can compute was the other fix. It needs the
server's private key, which the front does not hold, so the front would
ask its key holder twice for every hello; without a mask, only a hello
whose padding the front does not hold when its first call's turn comes
needs a second
([ADR 0034](0034-a-key-holder-per-group.md#update-2026-12-24)).
Narrowing the claim above was the other option, and the operator chose
the fix.
