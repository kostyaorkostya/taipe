# Hybrid forward secrecy with ML-KEM-768

The handshake adds a KEM through Noise's `hfs` modifier: the client sends
a fresh KEM public key in the hello and the server an encapsulation to it
in the reply, so the transport keys depend on the KEM as well as on
X25519. Traffic recorded today then stays private even if X25519 falls to
a quantum computer later. The KEM is ML-KEM-768 (FIPS 203), from
`libcrux-ml-kem`, whose implementation is formally verified.
[spec/wire.md](../spec/wire.md) states the handshake.

## Considered options

- X25519 alone. A recording of today's traffic would be readable once
  X25519 falls.
- Post-quantum authentication as well. Not done: authentication and
  identity hiding stay classical. A future quantum computer cannot
  impersonate anyone in a past connection; it could learn which identities
  connected, as a leak of the server key would
  ([ADR 0017](0017-noise-ik-with-pinned-keys-and-a-silent-server.md)).
- Kemeleon, to make the KEM's public key and ciphertext uniform on the
  wire. Not needed: `hfs` places them after a DH, so snow encrypts them,
  and ML-KEM values that are not uniform never reach the wire
  ([ADR 0020](0020-unobservable-wire.md)).

## Consequences

- The protocol name is
  `Noise_IKhfs_25519+Kyber1024_ChaChaPoly_BLAKE2s`, and the KEM is not
  Kyber1024. snow knows one KEM, which it names `Kyber1024`, and sizes the
  KEM's messages by what the resolver's KEM reports, so taipe's resolver
  supplies ML-KEM-768 under that name.

## Invariants

- The protocol name is not evidence of the KEM in use.
- The KEM's public key and ciphertext never travel in the clear.

## References

- Noise HFS, the hybrid forward secrecy modifier:
  https://github.com/noiseprotocol/noise_hfs_spec, and snow's
  `apply_hfs_modifier` in `src/params/patterns.rs`
- ML-KEM, FIPS 203: https://csrc.nist.gov/pubs/fips/203/final
- libcrux ML-KEM: https://github.com/cryspen/libcrux
- Kemeleon, uniform encodings of ML-KEM values:
  https://datatracker.ietf.org/doc/draft-irtf-cfrg-kemeleon/
