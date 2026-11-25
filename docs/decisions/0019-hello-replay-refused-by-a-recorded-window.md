# Hello replay is refused by a record of accepted hellos

A hello can be replayed (Noise §7.7, property 2), so it carries only the
client's clock, and the server answers each hello at most once: one whose
timestamp falls within the freshness window and which it has not accepted
before. Each ACL server records the hellos it accepted within that window,
as TLS 1.3 records its ClientHellos (RFC 8446 §8.2), and keeps the record
in memory only. Without this a replayed hello would fence the live
collector, and established connections, which leave the caps on
handshakes, could fill the server's.

[spec/wire.md](../spec/wire.md) states what a hello carries and when one
is accepted.

## Considered options

- The newest timestamp per peer, as WireGuard keeps. It fits one sender
  per key. Here processes sharing a credential, and hosts whose clocks
  differ by less than the freshness window, must be able to connect in any
  order.
- Persisting the record. A write per handshake would make it the control
  database's busiest table.
- Refusing every hello for a freshness window after a start, as RFC 8446
  §8.2 advises for a record lost in a restart. It would silence every
  client after every restart.

## Consequences

- After a restart the horizon is the ACL server's start. A hello recorded
  before the restart gets no reply, unless its client's clock ran ahead of
  the server's by more than the time from recording to restart; that hello
  is answered at most once more.
- A client whose clock runs behind the server's by some time is refused
  for that long after every restart of its ACL server.
- An identity that sends more hellos within the freshness window than the
  record
  holds, 256 by default, narrows only its own tolerance for reordering: a
  full record refuses older hellos and never answers a repeat.
- Not addressed, as in WireGuard and obfs4: an attacker on the path who
  drops a client's hello and sends it from a connection of its own within
  the freshness window gets the reply, which tells it a taipe server
  listens there. It cannot complete the handshake.

## Invariants

- Every hello an ACL server accepted is either in its record or at or
  below the identity's horizon, whatever the server's clock does.
- What is recorded is the handshake hash after the hello, which covers
  only what the hello binds: the same hello encoded differently on the
  wire has the same hash.

## References

- Noise Protocol Framework, revision 34, §7.7:
  https://noiseprotocol.org/noise.html
- RFC 8446, §8.2: https://www.rfc-editor.org/rfc/rfc8446#section-8.2
- WireGuard handshake replay protection: wireguard-go,
  `device/noise-protocol.go`

## Update, 2026-11-24

The ACL server checks a hello through the ticket its key holder minted for
it ([ADR 0034](0034-a-key-holder-per-group.md)), which carries the hello's
timestamp and the handshake hash after it. It refuses a ticket that does
not open, was minted longer ago than the longest handshake deadline, or
names another listener, and only then checks freshness, the registry and
the record, in that order; the registry came first before.

Every refusal is one answer with no reason, which the ACL server reports
itself. A front gets the answer and learns from it only that the hello
was refused, not whether it was stale, replayed or from an identity the
registry does not admit.

## Update, 2026-11-25

A hello the ACL server tells busy, because its connection would pass a
cap on connections, is recorded as an accepted one is: its client got
the reply, so the hello has been answered once.
