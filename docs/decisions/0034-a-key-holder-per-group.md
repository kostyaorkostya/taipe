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
it admitted, each until its front reports it closed, it is fenced or its
lifetime ends. It enforces the caps on connections, in all and per
identity, against that table. On the ingest listener an admitted
connection fences the identity's connections whose hello is older than
its own.

Hellos waiting for the key holder queue in the front, which keeps one
call to it in flight, so that the front, not the key holder's channel,
decides which hello is tried next, and a hello whose handshake ended is
never tried. The queue is fair between the prefixes of the hellos'
sources, then between sources, and charges each call one trial
decryption for each key it lists, so a source not admitted recently that
floods hellos delays mainly the other sources of its prefix that were not
admitted recently either. Sources whose hello was admitted recently are
served first, so clients that connected recently go ahead of a flood from
sources that did not.

Requests are checked past the front. The key holder derives each
connection's request key from a connection-key root it shares with the
worker, and sends it to the client inside the reply, which the front
cannot read. The client MACs each request under it, over the request's
messages as sent. The front asks the ACL server to authorize the request
by its connection, method, id and hash; the ACL server, which holds no
per-connection secret, checks the connection and that the id is above
the connection's last, and answers with a voucher: a MAC under a voucher
key it shares with the worker, naming the identity and topic. The worker
checks the voucher and the client's MAC over the bytes it decodes itself,
and trusts nothing else its front sends. Neither the front nor the ACL
server can make up a request alone.

Answers are checked by the client, so that a front can forge none but
those that leave a request's outcome unknown. The key holder derives
each connection's response key from the connection-key root too, and
sends it in the reply beside the request key. The worker MACs under
that key each answer but those [spec/wire.md](../spec/wire.md) sends
without a MAC, over the id and hash of the request it answers, and the
front passes both on unchanged. A denial and a fencing reach the client
through the worker as well. The ACL server answers a request the
registry denies with a denial voucher, a MAC under the voucher key over
the request's connection, method, id and hash, and names each connection
a hello fences with a fence voucher, a MAC over that connection's id and
the fencing hello's timestamp. The worker answers `DENIED` only once the
denial voucher, the request and its client's MAC pass the checks a
vouched request passes but its expiry, and makes a fenced connection's
`End` with `FENCED`, under that connection's response key, only for a
fence voucher that verifies. A client acts on a message only once its
MAC verifies, but for a fixed few that a front may send alone and that
leave a request's outcome unknown.

Each connection has a lifetime, drawn by the key holder between half
`<service>.connection_ttl` and the whole of it. The key holder writes it
in the reply and in the ticket's associated data, so the ACL server and
the front count the lifetime from when the ticket was minted, and a
front cannot lengthen it. The ACL server admits no ticket whose lifetime
has ended and vouches for no request after the lifetime has ended, and
the front ends a connection whose lifetime has ended with `EXPIRED`,
which carries no MAC. A client ends its connection itself shortly before
then, once its requests are answered, and connects again, so that a
request is rarely cut off and less work is wasted. The lifetime bounds
the connection table and how long a connection keeps its request,
response and transport keys; no authentication rests on it. As in
Kafka's KIP-368, the server tells the client the lifetime when it
authenticates; unlike it, the client connects anew before the lifetime
ends rather than authenticating again on the same connection, and the
server ends a connection once its lifetime has ended, used or not.

[spec/processes.md](../spec/processes.md) states what the key holder holds,
how it starts and stops, the calls of the handshake, what a worker
checks of a request, the vouchers and the connection's lifetime,
[spec/wire.md](../spec/wire.md) the client's and the worker's MACs, what
a client acts on and the connection's lifetime, and
[the threat model](../threat-model.md) what a compromised process gives.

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
- The ACL server checking the client's MAC under a per-connection key. It
  could then make up requests with a front.
- No connection-key root, the worker taking each connection's keys from
  the ACL server. The ACL server could then make up requests with a front,
  and forge answers too.
- The worker calling the ACL server itself. It would put a call to the
  ACL server in the ingest worker's serial path, and the query worker's
  lanes would ask about a connection's ids out of order.
- A digest over the request's decoded fields. Each field would need a
  canonical form, a trap for paths, decoded cursors and the search
  budget; the hash covers the messages as sent instead.
- Hashing the MAC's and the voucher's inputs with SequenceHash. Messages
  carry their length and every other input has a fixed width, so plain
  keyed BLAKE3 is unambiguous.
- A voucher sealed with an AEAD, carrying a key for the worker. It needs
  nonces managed under the voucher key, and the worker derives each
  connection's keys from the connection-key root, so a MAC does the same.
- Ids that must each be the last plus one. They break on the first
  `BUSY`, which the front answers without asking the ACL server.
- A request key derived from the static-static exchange. That exchange is
  the same on every connection of a client under one server key, and
  authentication resting on it is open to key-compromise impersonation
  (Noise, revision 34, §7.7, property 2): whoever holds the server's
  private key could MAC requests as any client.
- A signing key for each identity. It would change every credential, and
  this design changes none.
- A signing key of the worker's, which clients pin. It would change every
  credential, and this design changes none.
- A MAC on `DEADLINE`. A front can make a search run past its budget by
  delaying it, so the MAC would tell the client nothing.
- A client that starts no request in the last minute of its connection's
  lifetime. The operator rejected that idle minute as wasteful.
- A client that skips its backoff after `EXPIRED` within the last minute
  of its connection's lifetime. `EXPIRED` carries no MAC, so a front
  could forge it to make its clients reconnect in a storm.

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
  hello, and above 1 both stay live until one reconnects, which each does
  within its lifetime, at most `ingest.connection_ttl`.
- Under a flood from many prefixes, a source not admitted recently waits
  its turn among them, and its handshake may end before its hello is
  tried. The front keeps the sources admitted recently in memory, so
  after a group restart no source is served first until one of its
  hellos is admitted again.
- A front keeps what a bounded number of sources and prefixes with no
  hello held have had of the key holder. Under a flood of new ones it
  forgets some, and then a source it holds nothing of may wait while each
  prefix waiting, and each source waiting in its own prefix, gets up to
  one trial decryption more than the server has keys beyond the turn it
  would get anyway.
- A recent admission counts for a source, not for an identity: anyone
  who shares an IPv4 address, behind NAT, or an IPv6 /64 with a client
  admitted recently goes first with it, with or without a credential.
- Sources admitted recently are served strictly first, so a flood from
  them, a credential holder's or those that share its address, holds
  back every source not admitted recently for as long as it lasts.
- An attacker on the path that sends a client's hello from a connection
  of its own gets its own source admitted, again with each hello it
  relays, so it goes first and its flood holds back every source not
  admitted recently.
- A credential admitted from more sources than
  `<service>.front.max_connections` pushes every other source out of
  the sources admitted recently.
- A front can make up no request and alter none, act as no identity that
  has not connected and reach no topic or capability the identity lacks.
  It still decides which requests reach the worker and when: it can
  withhold a request and pass it on later, and have the worker run a
  request vouched for again, which an append answers with `Duplicate` or
  `Conflict` and a query only until its voucher expires.
- A front can forge no answer and alter none but those that leave a
  request's outcome unknown. With those it can make a client send again
  or reconnect, or make the query CLI give up a request, as cutting the
  connection can, but never make a collector exit or stop sending a
  stream.
- The ACL server, alone, can vouch for a client's request as another
  identity or on another topic, and vouch for one id twice; it cannot
  make up a request. It can deny any request of its front's clients and
  fence any connection of its ingest front, and so make a collector exit,
  but forge no other answer.
- The key holder and the worker each hold the connection-key root, so
  each can derive every connection's request and response keys. The
  worker already runs every request and makes every answer a client
  acts on that does not leave a request's outcome unknown.
- A voucher outlives a revocation until it expires: a search's or a
  show's within the search or show cap, a head's or an append's until
  the ingest front's drain timeout past the end of its connection's
  lifetime.
  Binding the registry's state into vouchers, which would shorten this,
  is deferred.
- The ACL server records an id before the worker checks the request, so a
  request whose MAC fails at the worker has used up its id.
- The starter draws the voucher key and the connection-key root each
  time a group starts, so a voucher and a connection's keys hold only in
  the run of the group that made them.

## Invariants

- The key holder has no channel but its control channel and the one to
  its front, and on that one it answers and never calls.
- No front holds a server private key, the ticket key, the voucher key,
  the connection-key root, a request key or a response key.
- No ACL server holds the connection-key root, a request key or a
  response key.
- A front has at most one call to its key holder in flight.
- An ACL server admits a hello only through a ticket that opens under its
  group's ticket key.
- A worker runs a request its front passes only under a voucher that
  verifies under its group's voucher key and a client's MAC that verifies
  over the bytes it decodes.
- A worker MACs an answer only to a request that passes its checks under
  a voucher, or, with `DENIED` only, under a denial voucher, and an `End`
  with `FENCED` only under a fence voucher that verifies under its
  group's voucher key.
- No id of a connection gets more than one voucher or denial voucher.
- No request of a connection whose lifetime has ended gets a voucher or
  a denial voucher.

## References

- K. Bhargavan, I. Boureanu, P.-A. Fouque, C. Onete, B. Richard, "Content
  delivery over TLS: a cryptographic analysis of Keyless SSL", IEEE
  EuroS&P 2017: https://doi.org/10.1109/EuroSP.2017.52
- D. Naylor et al., "Multi-Context TLS (mcTLS): Enabling Secure
  In-Network Functionality in TLS", ACM SIGCOMM 2015, which gives
  middleboxes keys to read or write parts of a TLS session:
  https://doi.org/10.1145/2785956.2787482
- K. Bhargavan, I. Boureanu, A. Delignat-Lavaud, P.-A. Fouque, C. Onete,
  "A Formal Treatment of Accountable Proxying over TLS", IEEE S&P 2018,
  which shows mcTLS open to middlebox confusion: what an intermediary
  passes on of a connection must come from a party that saw its
  transcript: https://doi.org/10.1109/SP.2018.00021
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
- Noise Protocol Framework, revision 34, §7.7, on the authentication
  properties of each pattern's payloads:
  https://noiseprotocol.org/noise.html
- Kerberos KRB_SAFE, a message protected by a keyed checksum under the
  session key or a subkey, with a timestamp or a sequence number against
  replay: RFC 4120, §3.4,
  https://www.rfc-editor.org/rfc/rfc4120#section-3.4
- HTTP Message Signatures, which sign a canonical form of chosen message
  components, since intermediaries change messages in transit: RFC 9421,
  §1.2 and §2.5, https://www.rfc-editor.org/rfc/rfc9421
- AWS Signature Version 4, whose signing key is derived from the secret
  key for each date, region and service:
  https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_sigv-create-signed-request.html
- Kafka KIP-368, in which the broker tells a SASL client its session's
  lifetime in the last authentication response, the client authenticates
  again on the same connection before it uses it past that lifetime, and
  the broker closes a connection used past it for anything else:
  https://cwiki.apache.org/confluence/display/KAFKA/KIP-368%3A+Allow+SASL+Connections+to+Periodically+Re-Authenticate
- WireGuard's handling of handshakes under load, in wireguard-linux: once
  its queue of incoming handshakes is an eighth full, and for a second
  after, it answers a handshake message whose first MAC is valid but
  which carries no valid cookie with a cookie bound to the sender's
  address and port, and limits each source, an IPv4 address or an IPv6
  /64, to 20 handshakes a second:
  https://github.com/WireGuard/wireguard-linux/blob/6d02c757940afc798e0eb294108262c3e55b1c5d/drivers/net/wireguard/receive.c,
  https://github.com/WireGuard/wireguard-linux/blob/6d02c757940afc798e0eb294108262c3e55b1c5d/drivers/net/wireguard/cookie.c,
  https://github.com/WireGuard/wireguard-linux/blob/6d02c757940afc798e0eb294108262c3e55b1c5d/drivers/net/wireguard/ratelimiter.c

## Update, 2026-11-27

The ingest group also holds the backup server, which has a channel to
the ingest worker and no key
([ADR 0031](0031-backups-are-logical-and-restored-through-the-writers.md),
[ADR 0035](0035-the-backup-servers-channel-carries-no-key.md)): outside
restore mode it is five processes when a backup server runs.

## Update, 2026-12-07

A search or a show names its topic by id, under the client's MAC, and
the front names that topic to its ACL server. The voucher keeps its
layout and names the topic the ACL server authorized; the worker runs a
request only if the topic it decodes is the voucher's
([ADR 0040](0040-a-query-names-its-topic-by-id.md)). The ACL server,
alone, can therefore vouch for a search or a show only on the topic its
client named, even one the identity is not allowed, and for an ingest
request, a head or an append, still on any topic.

A denial voucher names the topic the front named, if any, under its tag,
and the worker answers a search or a show `DENIED` under it only if the
topic it decodes is that one. A search or a show whose topic field is
not 16 bytes is named to the ACL server as naming no topic. The ACL
server reads the registry for it as for every request, so it fails as
unavailable while the registry cannot be read, and otherwise answers a
denial voucher naming no topic, under which the worker answers it
`INVALID`. ADR 0040 refuses such a request as invalid, and a client acts
on `INVALID` only under the worker's MAC, which the worker gives only
under a voucher or a denial voucher. Answering it `DENIED`, or having
the front end the connection with `PROTOCOL`, would not refuse it as
invalid; a voucher kind of its own would cost another structure and
domain string for the same answer. The invariant that a worker MACs only
`DENIED` under a denial voucher therefore now reads: under a denial
voucher, a worker MACs `DENIED` to a search or a show that names the
topic the denial voucher names and to a head or an append under one
naming no topic, and `INVALID` to a search or a show whose topic field
is not 16 bytes under one naming no topic. A list names no topic, and
under a denial voucher naming none the worker answers it `INVALID` when
its `after` is neither empty nor 16 bytes or its topic field is not
empty, and `DENIED` otherwise.

The ACL server answers a list request with a list voucher that carries
the page it builds from the registry; the worker checks it as any
voucher, the client's MAC included, and answers with the page
([ADR 0040](0040-a-query-names-its-topic-by-id.md)). The ACL server,
alone, can thus also make up the page that answers a client's list
request; beside that page, it still forges only the denials and
fencings above. A front can make up a list request on a connection
whose identity holds `list` and read, from the list voucher its ACL
server answers, the page it carries, though the worker answers no such
request. On any connection, whether its identity holds `list` or not,
a front learns whether that identity may read or search a topic id from
the voucher or denial voucher its ACL server answers to a search or a
show it makes up naming that id, each such request using up an id of
the connection. The invariants on vouchers hold for list vouchers too:
a worker MACs an answer to a list only under a list voucher or a
denial voucher that verifies under its group's voucher key, an id of a
connection gets at most one of a voucher, a list voucher and a denial
voucher, and no request of a connection whose lifetime has ended gets
any of them. A list voucher expires within the show cap, so a page
outlives a disallow or a revocation until then.

## Update, 2026-12-21

The voucher no longer keeps its layout: it gains a byte saying whether
the front named the topic, 0 for a head and an append
([ADR 0040](0040-a-query-names-its-topic-by-id.md#update-2026-12-21)).
A search or a show whose topic field is not 16 bytes no longer always
goes under a denial voucher. An empty field names no topic: the ACL
server authorizes the request on the identity's only allowed topic, and
otherwise denies it under a denial voucher naming no topic. A field
neither empty nor 16 bytes is authorized likewise, and the worker
answers it `INVALID` under either voucher, or `UNAVAILABLE` if a
voucher expires first. The invariant on what a
worker MACs under a denial voucher naming no topic now reads: `DENIED`
to a search or a show whose topic field is empty and to a head or an
append, and `INVALID` to a search or a show whose topic field is
neither empty nor 16 bytes; lists as before. The ACL server, alone, can
vouch for a search or a show naming no topic on any topic.

## Update, 2026-12-24

The front no longer unmasks a hello's length
([ADR 0020](0020-unobservable-wire.md#update-2026-12-24)). Once it holds
a hello's Noise message it calls its key holder listing every key, and
the call is charged that many. When the hello's padding is not all in
the call as its turn comes, the key holder answers with the key that
decrypted it and the hello's length, and draws and mints nothing; the
front then calls once more, listing that key alone and charged one, once
it holds the whole hello. A connection makes at most two calls. The key
holder mints the ticket and writes the reply only for a hello passed
whole, so the lifetime still counts from after the hello's last byte,
and a front still cannot lengthen it.

- A front that passes fewer bytes than the hello learns from the answer
  under which key the hello decrypted and how long it is.
- A hello that takes two calls waits its turn twice, so on a loaded key
  holder, or with its last byte close to its deadline, it can miss a
  deadline that one call would have met.

## Update, 2026-12-31

Outside restore mode, when a web socket is configured or handed over,
the query group also holds the web server, which has a
stream-multiplexing `web-bridge` channel to the query front and holds no
key — neither a server private key nor any group or connection key
([ADR 0045](0045-web-ui-over-websocket-through-a-unix-socket-web-server.md)):
the query group is then five processes that restart together, with the
query front serving `web-bridge` beside the TCP query listener (or alone
in web-only mode). Connections bridged over `web-bridge` share a single
source (`Source::Web`) in the query front's key-holder queue, distinct
from every IP address
([spec/processes.md](../spec/processes.md#the-handshake)), and the
channel-decoder and fuzzing invariants of
[ADR 0023](0023-front-worker-split.md#update-2026-12-31) cover
`web-bridge` (`web_mux`) too.
