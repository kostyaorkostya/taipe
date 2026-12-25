# Previous server keys are found by trial decryption

The server holds a primary key, which the credentials it issues pin, and
may hold previous keys, so that clients still pinning one go on working
while their credentials are replaced. Nothing in a hello names the key it
is to: the server unmasks the hello's length under each key and tries to
decrypt it under each key whose length fits, as TLS servers that withhold
ECH configuration identifiers do. Clients and the wire are unchanged, and
a client pins one key.

## Considered options

- Noise Pipes' fallback (Noise §10.4), which answers a hello that fails to
  decrypt with `XXfallback`, as for a responder whose static key changed.
  It replies to a hello the server does not accept, which tells anyone
  who connects that a taipe server listens there
  ([ADR 0017](0017-noise-ik-with-pinned-keys-and-a-silent-server.md)),
  and the client would then need a way to trust the key it is sent.
- A key identifier in the hello. It travels in the clear before any
  exchange, so it would set taipe's hellos apart from random bytes
  ([ADR 0020](0020-unobservable-wire.md)).
- Credentials that pin several keys. A client would try them one after
  another, waiting out the silence of each that fails.
- Only replacing the key at once. Every client is then silent from the
  restart until its credential is replaced.

## Consequences

- Removing a key from the server, and only that, stops anyone holding its
  private key from making the server accept hellos with it
  ([threat model](../threat-model.md)). A key that leaked is therefore
  never kept as a previous key.
- A hello costs the server an exchange and an AEAD for each key under
  which its length fits, so a prober can make it do as many as the server
  holds keys. The caps on handshakes bound how many run at once, not how
  often.
- Since nothing ends an overlap but the operator, each front reports an
  identity the first time it connects through a previous key
  ([operations.md](../operations.md)).

## References

- Noise Protocol Framework, revision 34, §10.4 and §10.5:
  https://noiseprotocol.org/noise.html
- RFC 9849, TLS Encrypted Client Hello, §8.1 and §10.4:
  https://www.rfc-editor.org/rfc/rfc9849

## Update, 2026-11-24

The trial decryption runs in the key holder
([ADR 0034](0034-a-key-holder-per-group.md)). The front unmasks the
hello's length under each public key and hands the hello to the key
holder with the keys under which it fits; the key holder tries those
keys. The ticket it mints names the server key the hello decrypted
under, by its public key, and each ACL server, not each front, reports an
identity the first time it connects through a previous key after the ACL
server starts.

## Update, 2026-12-24

A hello carries no length the front could unmask
([ADR 0020](0020-unobservable-wire.md#update-2026-12-24)). The front
lists every key for every hello, the primary key first, and the key
holder tries them in that order. A hello therefore costs an exchange and
an AEAD for each key up to the one it decrypts under, and one that
decrypts under none costs one for each key the server holds, whoever
sent it. A hello whose padding the front passes in a second call costs
one more, under the key that decrypted it
([spec/processes.md](../spec/processes.md#the-handshake)). Nothing on the
wire names the key.
