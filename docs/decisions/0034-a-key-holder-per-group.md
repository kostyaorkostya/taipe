# A key holder per group

Each group has a key holder: a process that holds the server's private
keys, serves its front alone and calls no process. It is a process of its
own, not a part of the ACL server, because the keys must not sit in a
process that a front reaches through `Authorize` and that reads SQLite.

The handshake is split so that no front holds a private key. The front
unmasks a hello's length under the server's public keys and hands the
hello to the key holder, which decrypts it, writes the reply and returns
it with the connection's transport keys and a ticket. The ticket carries
what admitting the hello needs, sealed under a ticket key that, besides
the starter, only the key holder and the ACL server hold: a front reads
only its associated data and cannot forge it. The front passes it to the
ACL server, which opens it and admits the hello, tells it busy, or
refuses it with one answer that gives no reason.

The ACL server also keeps its group's connection table: the connections
it admitted, each until its front reports it closed or it is fenced. It
enforces the caps on connections, in all and per identity, against that
table. On the ingest listener an admitted connection fences the
identity's connections whose hello is older than its own.

[spec/processes.md](../spec/processes.md) states what the key holder holds,
how it starts and stops, and the calls of the handshake, and
[the threat model](../threat-model.md) what a compromised one gives.

## Considered options

- The keys in the ACL server, which is such a process.
- One key holder for both groups. As with the ACL servers
  ([ADR 0016](0016-authorize-every-request-and-fail-closed.md)), the two
  groups' restarts would be coupled, and one service would reach the
  other.
- The key holder calling the ACL server. It would need channels to more
  than one process, a blocking client and a rule that keeps calls between
  processes acyclic.
- A key holder that only computes exchanges with the private keys, for a
  front that runs the handshake itself, behind `HiddenDh`. Such an oracle
  lets a front decrypt recorded hellos and forge hellos as any identity
  whose public key it knows (key-compromise impersonation); Bhargavan et
  al. analyse such a key oracle for Keyless SSL.
- Fencing in the order in which connections are admitted, as the fronts
  did. A withheld older hello, admitted late, would fence the connection
  its client opened since.
- Naming the server key a hello decrypted under by its index in the
  ticket. The ACL server, which reports the identities that pin a previous
  key, would then need the server's public keys handed to it as well.

## Consequences

- Outside restore mode a group is four processes, and they restart
  together ([ADR 0023](0023-front-worker-split.md)).
- A front holds the server's public keys only: it cannot take the private
  keys, decrypt a recorded hello or get a forged one accepted. It still
  learns whether a hello decrypted under one of the keys, from whether the
  key holder answers with a ticket.
- Since a front reads only a ticket's associated data, the key holder is
  no oracle for who sent a recorded hello.
- The starter draws the ticket key each time a group starts, so a ticket
  opens only in the run of the group it was minted in.
- The connection table lives in the ACL server's memory. An ACL server
  that exits restarts its group, so no connection outlives the table
  that counts it.
- Which of two collectors sharing an identity is fenced depends on their
  clocks and on the order their hellos are admitted. One whose hello is
  older than the hello of the other's live connection fences nothing: at
  the default per-identity cap of 1 it is told busy until it sends a newer
  hello, and above 1 both stay live until one reconnects.

## Invariants

- The key holder has no channel but its control channel and the one to
  its front, and on that one it answers and never calls.
- No front holds a server private key or the ticket key.
- An ACL server admits a hello only through a ticket that opens under its
  group's ticket key.

## References

- K. Bhargavan, I. Boureanu, P.-A. Fouque, C. Onete, B. Richard, "Content
  delivery over TLS: a cryptographic analysis of Keyless SSL", IEEE
  EuroS&P 2017: https://doi.org/10.1109/EuroSP.2017.52
- s2n-tls, connection serialization, which hands an established TLS
  connection to another process:
  https://github.com/aws/s2n-tls/blob/main/docs/usage-guide/topics/ch14-connection-serialization.md
- Google ALTS, whose handshaker service runs the handshake for an
  application:
  https://docs.cloud.google.com/docs/security/encryption-in-transit/application-layer-transport-security
- Google's end-user context tickets, which a front carries to a backend
  that checks them: https://docs.cloud.google.com/docs/security/beyondprod
- BoringSSL split handshakes, which handed a handshake to another process
  and back, and whose APIs were removed in October 2026:
  https://github.com/google/boringssl/blob/66da97b9420113c1cab4ca567b4f4d6f2aa2178c/ssl/handoff.cc
- Kerberos tickets, sealed for a service and carried by a client that
  cannot read them: RFC 4120, §5.3,
  https://www.rfc-editor.org/rfc/rfc4120#section-5.3
