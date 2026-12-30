# Threat model

Who attacks taipe, what each boundary holds against them, and what is left
undefended. The mechanisms are in the spec files and the arguments in the
decision records; this file states the positions and links both.

## Assets

- The contents of each topic: its log and its index.
- The registry: which identities exist, what each may do and on which
  topics.
- Credentials, and the server's static private keys.
- Backups and archive files, once written: they hold every entry of what
  they cover and are in the operator's keeping, not the server's.
- Which identities connect, and that a taipe server listens at an address
  at all.

## Trusted

- The server host and whoever can open the admin socket there. That holder
  has every capability; the socket's file permissions are the access
  control ([ADR 0022](decisions/0022-admin-is-a-unix-socket.md)).
- Whoever can open the backup socket. That holder reads and writes only
  within an operation, which only the admin socket begins: it reads the
  logs a backup or an archiving covers, and writes a restore in restore
  mode and an unarchive of the topic the operation names
  ([ADR 0031](decisions/0031-backups-are-logical-and-restored-through-the-writers.md)).
- Whoever can open the web socket, and the reverse proxy (such as Caddy)
  in front of it. The web socket's file permissions are its access
  control; the reverse proxy is trusted for TLS termination, honest `Host`
  forwarding and, together with the web server, browser code integrity
  when serving the web UI's HTML, JavaScript and WebAssembly over HTTPS
  ([ADR 0045](decisions/0045-web-ui-over-websocket-through-a-unix-socket-web-server.md)).
  The web server still defends itself against malformed or slow HTTP and
  WebSocket traffic on the web socket.
- The backup a restore is given. A full restore stores what it holds,
  checked only against itself.
- The stored times of the archive file an unarchive is given, which no
  chain checks (see Tampered archive file).
- The operator's wiring: the collector's read access to its roots, the
  path from a sandbox to the server, and how credentials reach their
  hosts. taipe provides the tools and does none of this itself.

## Adversaries

### Passive observer of the network

Sees uniformly random bytes in writes of random size: no length or message
boundary travels in the clear, and the ephemeral keys travel as
Elligator2 representatives, which look uniform
([spec/wire.md](spec/wire.md),
[ADR 0020](decisions/0020-unobservable-wire.md)). One who also holds the
server's public key, as every credential does, learns from a
handshake's bytes only the sizes and timing anyone sees: no byte outside
its encryption takes a value that depends on that key or on where a
message ends. One who records traffic to decrypt it with a later quantum
computer gets no content, since the keys of a connection also depend on
ML-KEM-768
([ADR 0018](decisions/0018-hybrid-forward-secrecy-with-ml-kem-768.md)).
Such a computer could still learn which identities connected.

### Active prober without a credential

Gets no reply. The server answers a hello only from a key the registry
holds, and never reacts to a bad one at a protocol boundary: the
connection closes when the client gives up or at a deadline that does not
depend on how far the hello got. Caps on handshakes in progress, in all
and for each source, bound what a prober can make a front hold
([ADR 0017](decisions/0017-noise-ik-with-pinned-keys-and-a-silent-server.md),
[ADR 0020](decisions/0020-unobservable-wire.md)).
A front shares its key holder between the prefixes of the hellos'
sources, then between sources, and serves first the sources from which
it had a hello admitted recently, within the past hour or the connection
TTL if that is longer. A prober that shares an IPv4 address or an IPv6
/64 with a client admitted recently goes first with it, and its flood
holds back every source not admitted recently. Clients that reach a
listener through one forwarder
([spec/wire.md](spec/wire.md#handshake)) are one source to it, and so is
every process that can connect to the forwarder's socket
([operations.md](operations.md#the-servers-configuration-file)). Not
defended: a flood from many prefixes can delay a hello from a source not
admitted recently past its handshake deadline
([ADR 0034](decisions/0034-a-key-holder-per-group.md)). Unlike the silent
TCP listeners, an HTTPS and WebSocket endpoint serving the web UI is
observable as a web server. All web clients share one source
(`Source::Web`) in the query front: it does not share `127.0.0.1`'s
per-source handshake cap or recent-admission entry, while still sharing
the global handshake cap and key-holder queue and, once any web client has
been admitted recently, competing in the recent-admission tier ahead of
non-recent TCP clients ([spec/processes.md](spec/processes.md#the-handshake)).

### Attacker on the path

- A recorded hello is answered at most once, so replaying it gets no reply
  and cannot fence the live collector. After an ACL server restart, one
  from a client whose clock ran ahead can be answered once more
  ([ADR 0019](decisions/0019-hello-replay-refused-by-a-recorded-window.md)).
- A hello recorded on one listener fails on the other, since the prologue
  names the service.
- Dropping packets cannot force an older protocol: a client never falls
  back to an older major version after silence.
- A hello withheld and delivered later fences only the identity's
  connections whose hello is older, so it cannot end a connection its
  client opened since
  ([ADR 0034](decisions/0034-a-key-holder-per-group.md)).
- Not defended: an attacker who drops a client's hello and sends it from a
  connection of its own within the freshness window gets the reply. It
  learns that a taipe server listens there and cannot complete the
  handshake. Its own source is then admitted recently, again with each
  hello it relays, so it goes first and its flood holds back every source
  not admitted recently
  ([ADR 0034](decisions/0034-a-key-holder-per-group.md)).
- Not defended: nothing authenticates the padding of a handshake message,
  so an attacker who changes its length makes the handshake fail, as
  cutting the connection does
  ([ADR 0020](decisions/0020-unobservable-wire.md#update-2026-12-24)).

### Holder of a credential

Acts as one identity: on the topics it is allowed, with the capabilities
each allowance gives, or on its write topic with `write`, and no others
([ADR 0001](decisions/0001-topic-is-the-isolation-unit.md),
[ADR 0040](decisions/0040-a-query-names-its-topic-by-id.md)). A search
or a show names its topic, and a denial of it does not tell whether that
topic exists; a list gives only the topics the identity may use now
([spec/wire.md](spec/wire.md),
[spec/registry.md](spec/registry.md#listing),
[ADR 0040](decisions/0040-a-query-names-its-topic-by-id.md)). A search or
a show that names no topic runs on the identity's only allowed topic
([spec/registry.md](spec/registry.md#authorization)), and is otherwise
denied with the same message whether the identity is allowed no live
topic or several, or lacks the request's capability on its only one. So
a holder without `list` learns whether its identity is allowed exactly
one live topic and holds the request's capability on it; one that can
name a live topic it is allowed learns, from a denial of a request
naming none whose capability it holds on that topic, that it is allowed
another live topic; and by sending such a request again it learns when
either changes. It cannot read another client's traffic. From the start
nonce of each reply on the ingest listener it learns whether the ingest
group restarted since its last connection
([spec/wire.md](spec/wire.md#handshake-messages)).
Every request is authorized again, so revoking the identity cuts off its
open connections, but for requests already authorized (see Accepted
costs), and a registry that cannot be read denies the request
([ADR 0016](decisions/0016-authorize-every-request-and-fail-closed.md)).
A public key of small order is refused, since anyone who knows the
server's public key could complete a handshake as its identity
([spec/registry.md](spec/registry.md)).
Its sources' hellos go ahead of those of sources not admitted recently
for an hour after it is admitted from them, or for the connection TTL if
that is longer, and a flood from them holds back every source not
admitted recently. Admitted from enough sources, it pushes every other
source out of those served first
([ADR 0034](decisions/0034-a-key-holder-per-group.md)).

What a holder of `write` can do is append: it cannot remove or change
entries, and a stale or replayed append cannot corrupt a stream
([spec/log.md](spec/log.md)). It can fill its write topic.

A holder of `read` without `search` on a topic can still enumerate its
entries: `show` resolves an entry reference's prefix of any length, and
answers an ambiguous one with some of the entries it names, so a few
letters tried in turn reach every entry the index holds docs for
([ADR 0037](decisions/0037-entry-references-are-prefixes-of-the-topic-chain.md)).

### Later leak of a static key

Recorded content stays private, since the keys of a connection come from
fresh ephemeral keys. A leaked server key reveals which identities
connected, not what they sent: the client's static key is encrypted to the
server's without forward secrecy. A leaked credential lets its holder act
as the identity until it is revoked.

A leaked server key also lets whoever has it:

- Pose as the server to every client that pins it, from a position on the
  path: a collector uploads to it, and a query CLI takes its answers.
  Only replacing the pin in the client's credential ends this.
- Make the server accept a hello as any identity whose public key it
  knows, which any hello recorded from that identity reveals, without the
  identity's private key: the hello's authentication rests on a
  static-static exchange (Noise §7.7, property 1). It cannot complete the
  handshake, but an accepted hello to the ingest listener fences the
  identity's live collector, which then exits. Only removing the key from
  the server ends this, so a leaked key is never kept among its previous
  keys
  ([ADR 0030](decisions/0030-previous-server-keys-by-trial-decryption.md)).

### Reader of crash reports

Gets none of the server's memory from a crash. No process of the server
writes a core file, and a core-dump program the kernel pipes a crash to
regardless gets the registers of the process's threads but none of its
memory ([spec/processes.md](spec/processes.md)). Not defended: key
material those registers held at the crash.

### Reader of the metrics socket

Whoever the metrics socket's file permissions admit
([operations.md](operations.md#metrics)). It learns counts and timings
of the whole server: what each process records, aggregate storage tree
sizes and data-filesystem capacity, each cgroup's memory, CPU,
out-of-memory kills and memory and I/O pressure, the state of each
process (its starts and when it last started, its exits and why each
last one failed, whether it runs), the kills under memory pressure,
each fault chaos injected, and the build's SHA-256, its version and
`starter.build_label`. When `starter.metrics_max_topics` is above 0, it
also learns up to that many live topic ids and their names at server
startup (from `taipe_topic_info`) and their per-topic metrics, with
overflow and topics created after startup aggregated under
`topic="other"`; setting `starter.metrics_max_topics` to 0 omits
`taipe_topic_info` and every per-topic metric. Every other label value
of a metric in a page is listed in the build's table, so no metric
carries an identity, a path, an entry's text or a query's terms
([ADR 0041](decisions/0041-metrics-are-pages-the-starter-keeps.md)).
This bounds a reader of another user. One that runs as the server's user,
or as root, is the server host, which is trusted, and reaches every page
and key through `/proc` without the metrics socket. Not defended: a
reader that scrapes between two requests learns what each moved, such as
one append's sizes or one search's counts, which depend on the entries'
text and the query's terms, as the volume patterns on the wire do.

It reaches the metrics server alone, which bounds a request's head, how
many connections it serves at once and how long each lasts
([spec/processes.md](spec/processes.md#scrapes)), so a malformed,
oversized or stalled request crashes nothing and costs bounded memory.
Not defended: a reader that keeps every connection the metrics server
serves open keeps other scrapers waiting.

Any compromised process of the server can make the metrics it owns say
anything, and a reader of the metrics socket takes nothing else from its
page. So it can send what it holds, log text for the indexer and the
workers, and every request it reads for a front, to every reader of the
metrics socket and whatever store a scraper keeps: per scrape, at most 8
bytes per slot of the metrics it owns. When `starter.metrics_max_topics`
is above 0, a process that owns per-topic metrics in the build's topic
table also holds a per-topic metrics page, adding at most 8 bytes per
slot of its per-topic metrics across the tracked topics and `other` per
scrape; processes other than the metrics server that own no per-topic
metric receive neither a per-topic metrics page nor the topic manifest.
A process that owns no metric, as the verifier today, sends nothing
through its page. Counters it forged outlive its restarts until the
incarnation ends. Every process, the verifier included, also chooses
when and how it exits, and how much memory it takes, and so what the
starter's metrics say about it and about the processes its exits and its
memory move: a few bits per restart of its group, at the pace the
restart backoff allows, per kill under memory pressure, at the pace the
starter's relief allows, and per kill by the kernel's out-of-memory
killer, at the pace of the killed process's restarts
([ADR 0041](decisions/0041-metrics-are-pages-the-starter-keeps.md)).
Under delegated cgroups, every process — the key holders and the
verifier included — can also move its own cgroup's memory, CPU and
pressure metrics at the 5 s cadence of the starter's cgroup samples
([spec/processes.md](spec/processes.md#metrics-pages)). In
addition, any process with a writable temporary directory or tree —
including the verifier, the workers, the indexer, the ACL servers, the
admin server and the backup server — can move the starter's storage
size, filesystem-available and (for writers of `logs/` and `indexes/`)
per-topic storage gauges by allocating or freeing disk blocks, at the
30 s cadence of the starter's storage samples
([spec/processes.md](spec/processes.md#storage-sampling)).

### Hostile or misconfigured tree on the agent host

An agent can write anything beneath the collector's roots. The collector
follows no symlink, opens regular files only and nothing outside its
roots, does not parse what it reads, and narrows itself to reading the
roots and connecting to the server, through its Unix socket when its
configuration names one (see Accepted costs for kernels older than
Landlock ABI 9)
([spec/collector.md](spec/collector.md),
[ADR 0024](decisions/0024-every-process-narrows-itself.md)). A compromised
collector holds one `write` credential and is a holder of it, as above.

### Compromised front

A front is the process an attacker reaches first. It terminates Noise
and opens no database
([ADR 0023](decisions/0023-front-worker-split.md)). Its worker runs a
request only if the client MAC'd it under the connection's request key,
which no front holds, and the ACL server vouched for it by the
connection, and takes the identity and topic from the voucher, and a
list's page from the list voucher
([ADR 0034](decisions/0034-a-key-holder-per-group.md)). It runs a search
or a show, or answers it denied, only if the topic its client named is
the one the voucher or denial voucher names, and one whose client named
none only under a voucher that says its front named none, or under a
denial voucher naming none
([ADR 0040](decisions/0040-a-query-names-its-topic-by-id.md)). The
worker MACs under the connection's response key, which no front holds
either, every answer a client acts on that does not leave a request's
outcome unknown, and a client acts on no answer without its MAC but a
few that leave the outcome unknown, such as busy
([spec/wire.md](spec/wire.md)). A compromised front therefore cannot
have the worker run or answer a request it makes up, alter a request,
act as an identity that has not connected, or reach a topic or
capability the identity lacks. For a search or a show, naming its ACL
server another topic than its client named, none when its client named
one, or one when its client named none, gets it no answer the worker
MACs; for a head or an append, the ACL server vouches only for the
identity's write topic whatever the front names, and the worker answers
no denial that names a topic. It cannot forge or alter an
acknowledgement, a head, `Corrupt`, a denial, a fencing, a hit, a doc, a
list's page or the limits a client keeps, nor make a collector exit or
stop sending a stream. It still reads every
connection's traffic. For any connection, it learns whether its identity
may read or search each topic id it names in a search or a show it makes
up, from the voucher or denial voucher its ACL server answers, each such
request using up an id of the connection. From the answer to one it
makes up naming no topic it learns, likewise, the id of the identity's
only allowed topic from a voucher, and from a denial voucher naming no
topic that the identity is allowed no live topic or several, or lacks
the request's capability on its only one. For a connection whose
identity holds `list`, it also learns the ids, names and capabilities of
the topics that identity may use, from the list voucher of a list
request it makes up and its ACL server answers. With an answer of those
few it can make a client send again or reconnect, or make the query CLI
give up a request, as cutting the connection can. It can drop, delay and
withhold requests, and pass a withheld one on until the end of its
connection's lifetime, or, once the ACL server has vouched for it, until
its voucher expires: a head or an append
`ingest.front.accepting.drain_timeout` past the end of that lifetime
([spec/processes.md](spec/processes.md)). It can have the worker run a
request the ACL server vouched for again: an append then comes back
`Duplicate` or `Conflict`, and a query runs again until its voucher
expires. It cannot reach the database files, the host's network beyond
its listener or the other service's worker, and it cannot decrypt frames
recorded before the compromise, since both ends replace their keys after
every frame.

A front holds the server's public keys and neither a private key, the
ticket key, the voucher key nor the connection-key root, so it cannot
take the server's keys, decrypt a recorded hello or get a forged hello
accepted: the ACL server admits a hello only by the ticket its key holder
sealed ([ADR 0034](decisions/0034-a-key-holder-per-group.md)). Of the
hellos it hands on, it learns whether each decrypted under one of the
server's keys, under which and how long it is, and whether the ACL
server admitted it or told it busy, and it can spot a replay of one it
saw; it never learns why a hello was refused.

The query worker alone holds the cursor key
([spec/processes.md](spec/processes.md#the-cursor-key)), so a query front
can neither open nor forge a cursor, nor alter one so that it pages
([ADR 0038](decisions/0038-cursors-are-sealed-by-the-query-worker.md)).
A query front that exits restarts its worker, which makes every cursor
stale: a denial of service, as cutting connections is. An ingest front
that exits, as any process of the ingest group can, restarts the ingest
key holder, which draws another start nonce: every collector then
starts over as at its own start, once per restart of the group
([spec/collector.md](spec/collector.md#the-start-nonce)). Like every
process, before the server first reports ready it can hold that back
through its serving slot or its exit, as a connection already in its
listener's backlog can make it do, and systemd then stops every group
(see Accepted costs).

A front asks for trainings, and the ingest worker refuses one the topic
is not due for, by the log's numbers and the worker's own record of the
topic's failed trainings. A compromised front makes a topic's log train
only as often as appends, its own included, make it due, each on a sample
of bounded size, and repeats a failing training no sooner than the worker
would, except that a front that exits restarts its worker, which forgets
the failures: once per restart of its group it can repeat the failing
training of each topic that the log's numbers alone make due
([spec/processes.md](spec/processes.md)).

The ingest worker decodes the ingest front's channel as the ingest
protocol, which has no request to store a restore's or an unarchiving's
entries, to finish a restore or to train for the backup server; those
come only on the backup server's channel, which the starter hands the
backup server alone. A compromised ingest front therefore can make none
of them, whatever protocol it names in its channel hello
([ADR 0035](decisions/0035-the-backup-servers-channel-carries-no-key.md)).
It can still hold the ingest worker's thread, which serves both channels,
in two ways. It sends part of a request once its channel is next, and the
worker waits for the rest and runs no other request, with no exit or
restart, reported only as the ingest worker not answering the backup
server in time. Or it reads no answers until the worker's write of one
blocks; the worker then beats no more, and the starter kills it between
one and two `starter.heartbeat_timeout` after its last beat, reports the
kill and restarts the ingest group, after which the front can do it
again ([spec/processes.md](spec/processes.md#heartbeat-pages)). For as
long as it holds it, the backup server's calls, trainings
included, wait, and every unarchiving fails as unavailable at the backup
server's bound on its wait. While the worker's write of an answer is
blocked, the worker does not sync either, so an archiving's end stays
pending; a part of a request leaves its syncs running. Restore mode runs
no front, and backups need nothing of the worker
([spec/processes.md](spec/processes.md#serving-several-channels)).

### Compromised backup server

Reads every log and the control database, and writes no tree.
It holds a channel to the ingest worker, which decodes what it sends and
serves it on the thread that serves the ingest front. It can hold that
thread for as long as it runs, with no exit, restart or report: it sends
part of a request once its channel is next, and the worker waits for the
rest and runs no other request. Ingest then stops until the operator
acts, and collectors wait rather than reconnect, as appends carry no
deadline. It can also read no answers until the worker's write of one
blocks: the worker then beats no more, and the starter kills it between
one and two `starter.heartbeat_timeout` after its last beat, reports the
kill and restarts the ingest group, the backup server with it; ingest
stops meanwhile, and again each time a backup server does it again
([spec/processes.md](spec/processes.md#heartbeat-pages)).
Short of that it takes up to `ingest.worker.backup_share` of the
worker's time, and can make the worker train the logs its operation
stored when they are due. It ranks just before the ingest worker for the
out-of-memory killer, and the starter never kills it to relieve memory,
so only its own limit caps its memory: `memory.max`, which charges all
of it, or without the memory controller `RLIMIT_DATA`, which caps its
private writable memory but not memory it shares through a memfd
([operations.md](operations.md)). Where the kernel lacks Landlock and the
starter makes cgroups, it can raise its own `memory.max` (see Accepted
costs). The ingest worker stores its batches only within an operation the
admin server recorded: as a restore in restore mode, when no network
listener runs, or as an unarchive of the topic the operation names, where
nothing but the archived entries end at the recorded topic chain, though
under whatever stored times it sends (see Tampered archive file). It
cannot change the registry, and the network does not reach it
([ADR 0031](decisions/0031-backups-are-logical-and-restored-through-the-writers.md)).
It can answer that an unarchived log is in place when it is not, and the
admin CLI then completes the unarchiving: the topic is live with no log,
and stays unavailable until the operator restores an earlier backup or
deletes it
([ADR 0032](decisions/0032-archived-topics-keep-their-end-in-the-registry.md)).
Like every process, before the server first reports ready it can hold
that back through its serving slot or its exit (see Accepted costs).

### Compromised ACL server

Reads the control database and nothing else. It holds its group's ticket
key and no server key, so it reads the client key, timestamp and hash of
each hello its front asks it to admit, and cannot take the server's keys.
It can answer its own front wrongly; it cannot issue an identity, allow
a topic, give a capability or answer the other front. It holds its
group's voucher key, so it can vouch for a request its client sent as
another identity, for a search or a show on the topic its client named,
or on any topic when its client named none, even one the identity may
not use, for a head or an append on any topic, and for one id twice.
Only a client that names no topic can thus get an answer the worker
MACs on a topic the ACL server picks; one that names its topic, by
`--topic` or its configuration's `topic`, is served only that topic.
With a list voucher it can make up the page that answers a list request
of its front's clients: topics the identity is not allowed, their names
and capabilities, and whether more follow.
With a denial or a fence voucher it can have the worker deny any
well-formed request of its front's clients and, on the ingest listener,
end any collector connection of its front with `FENCED`, either of which
makes the collector exit. It holds no request or response key, so it
cannot make up a request or forge any other answer. Only the admin
server, behind the admin socket, changes the registry. Like every
process, before the server first reports ready it can hold that back
through its serving slot or its exit (see Accepted costs).

### Compromised key holder

Holds the server's private keys, its group's ticket key and its group's
connection-key root, from which every connection's request and response
keys derive, so a compromised one gives what a leaked server key gives
(see Later leak of a static key), and more. It can mint a ticket for any
client key it knows, which any hello from that identity reveals, act as
that identity, and on the ingest listener fence the identity's live
collector. It writes every reply, derives every connection's transport
keys and draws its mask seed, so it can disclose any connection's
traffic to whoever records the wire, and with its front or whoever is on
the path forge any answer on any connection, a denial or a fencing that
makes a collector exit included. It opens no file and no database, has
no network, and the only process it serves is its front. Besides what
the starter hands it, it decodes only what its front sends
([ADR 0034](decisions/0034-a-key-holder-per-group.md)). Like every
process, before the server first reports ready it can hold that back
through its serving slot or its exit (see Accepted costs).

### Compromised worker, indexer or verifier

Bounded by what the process narrowed itself to: its own tree to write,
the trees it reads, the system calls of its part, no new process and no
new socket ([spec/processes.md](spec/processes.md),
[ADR 0024](decisions/0024-every-process-narrows-itself.md)). The indexer is
the process that parses hostile input; it writes indexes, which can be
rebuilt, and reads logs, which it cannot change. Against a crafted index,
a process that reads it bounds what it decodes of a doc's text, by its
own line ceiling, and each dictionary it loads, by the largest a
training makes ([spec/storage.md](spec/storage.md#index-database));
nothing else it reads from an index is bounded. The verifier parses the
same input again and writes nothing. A worker holds its group's voucher key and connection-key root, and the
query worker its cursor key, which give it no request it does not
already run, no answer it does not already make and no cursor it does
not already seal. When `starter.metrics_max_topics` is above 0, any of
these processes that owns per-topic metrics in the build's topic table
reads the sealed `topic-manifest` (up to `starter.metrics_max_topics`
live topic ids and startup names) and maps its own `topic-metrics` page
at startup, retaining only the id-to-slot mapping and closing both
descriptors before narrowing itself
([spec/processes.md](spec/processes.md#per-topic-metrics-pages)); one
that owns no per-topic metric receives neither descriptor.

Like every process, each holds its own heartbeat page, and where Landlock
holds it no other. What it writes there can get it killed and its group
restarted, as its own exit can, and say whether it serves. The verifier's
can make the next verifier pass over an entry or topics it could leave
unchecked itself, and the indexer's names what the starter blames
([ADR 0025](decisions/0025-parser-crashes-are-handled-by-the-watchdog.md)).
It reaches no other process through its page but through its own exit,
and, for the indexer, a skip, which also stops chaos
([spec/processes.md](spec/processes.md#heartbeat-pages)), and, before
the server first reports ready, through systemd's start timeout (see
Accepted costs).

### Compromised metrics server

Holds the metrics socket, its own metrics page and heartbeat page, and
every other metrics page as a read-only mapping, with no descriptor for
any page. When `starter.metrics_max_topics` is above 0, it also reads
the sealed `topic-manifest` (up to `starter.metrics_max_topics` live
topic ids and startup names) and maps each running owning process's
per-topic metrics page read-only, closing the manifest descriptor and
every topic-page descriptor before narrowing itself. Besides the pages
and any topic manifest it holds what every process is handed: the
configuration, which names the server's paths and settings and holds no
key, the incarnation id and the server's public key, and, handed to it
alone, the SHA-256 of the server's executable
([spec/processes.md](spec/processes.md#starting-a-process)). It can
serve any of these to every reader of the metrics socket, and anything
as any process's metrics, the starter's included, and so make `status`
print any state of any process; `status`, which runs as the server's
user or as root, caps raw answer bytes at 4 MiB within a 60 s deadline
and rejects malformed, conflicting or truncated framing
([operations.md](operations.md#status)), so the metrics server cannot
amplify memory, bypass the cap through chunk framing or make `status`
wait past the deadline. Its
filter lets it open nothing and send or receive no descriptor, so it
cannot reopen a page for writing, hand a page, the manifest, its
listener or any other descriptor to a peer of the metrics socket, nor
reach a database, a log or a key, and it writes no page but its own;
Landlock grants it no path
but the journal's socket when it reports there, and it has no channel
but its control channel, so it reaches no other process, except, before
the server first reports ready, as every process can (see Accepted
costs). What it serves
ends with its restart, but for the counters of its own page and its
exits, as for every process. The starter acts on nothing a metrics page
holds ([spec/processes.md](spec/processes.md#metrics-pages)).

It can also make the metrics socket serve nothing past its own restarts,
forging nothing. It shares the listening socket with the starter, and
shutting it down makes every later connection refused: until the
server's next start when the starter bound it at `listen.metrics`, and
until its socket unit restarts when it was handed over. Under socket
activation the shutdown can also make systemd start the service again
after every stop, or fail the socket unit, until the socket unit is
stopped or reaches its trigger limit. Changing the shared listener's
flags, such as making it non-blocking, is of the same kind.

### Compromised web server

Holds only the web socket, its stream-multiplexing channel to the query
front, its own aggregate metrics page and heartbeat page, the server's
configuration, incarnation id and primary public key, and the embedded
read-only static assets ([spec/processes.md](spec/processes.md),
[spec/web.md](spec/web.md)). Its narrowing grants it no filesystem path
(except the journal's socket when reporting there), forbids opening files,
creating sockets and sending or receiving descriptors (`sendmsg`,
`recvmsg`), and it holds no server private key, TLS key, connection key,
ticket key, voucher key, cursor key, topic manifest or per-topic metrics
page. Even on kernels without Landlock or older than Landlock ABI 9, it
cannot reach `admin.sock`, `backup.sock`, or any database
([ADR 0045](decisions/0045-web-ui-over-websocket-through-a-unix-socket-web-server.md)).

Because it serves the web UI's HTML, JavaScript and WebAssembly to
browsers, it sits — together with the reverse proxy — in the client
code-integrity TCB on standard HTTPS loads: a compromised web server (or
compromised reverse proxy) can serve trojanized assets to capture
credentials or alter displayed hits or docs. Release
`dist/taipe-web-assets.sha256` (covered by `dist/SHA256SUMS`) publishes
deterministic hashes of the embedded assets for out-of-band verification.
For a browser running untampered assets behind a non-trojanizing proxy or
passive observer, the browser's end-to-end Noise handshake and worker MACs
still guarantee that credentials, queries, hits and docs never appear in
HTTP headers, URLs (fragment routing stays client-side), cookies or proxy
access logs, and that an observer or compromised web server cannot decrypt
Noise traffic or forge worker-MAC'd answers; it can still inspect
metadata, drop, delay or corrupt WebSocket streams.

It can disrupt service in five ways:

- Like the metrics server on the metrics socket, it shares the listening
  web socket descriptor with the starter, so calling `shutdown()` disables
  accepting on the web socket across its own restarts until the server
  restarts (when starter-bound at `listen.web`) or `taipe-web.socket`
  restarts (under socket activation, where it can also trigger repeated
  service starts or fail the socket unit). Other open-file-description
  flag or socket-option changes persist across restarts when they conflict
  with what the restarted process expects.
- Before the server first reports ready, it can hold back `READY=1`
  through its serving slot, by withholding its `web-bridge` channel hello
  from the query front, or by exiting repeatedly before the query group
  serves, tripping systemd's start timeout across the whole server (see
  Accepted costs).
- Because it joins the query group, crashing, exiting, stalling the
  `web-bridge` channel, or being killed at `oom_score_adj` rank 825 (ahead
  of the indexer at 800) by starter PSI memory-pressure relief or the
  kernel out-of-memory killer restarts the entire query group —
  disconnecting TCP query CLIs and replacing the query worker's cursor
  key, which invalidates active search cursors. The query front bounds
  outbound buffering on the `web-bridge` channel and fails the channel if
  the web server stalls, so a stalled web server cannot block the query
  front's reactor or starve TCP query CLIs.
- Over the `web-bridge` channel, it can flood handshakes under
  `Source::Web` up to the per-source and global handshake caps; once any
  web client has been admitted recently, that flood shares the
  recent-admission tier in the query key holder's queue and can delay
  handshakes from non-recent TCP clients
  ([spec/processes.md](spec/processes.md#the-handshake)).
- Like every process, it can forge the metrics it owns on its own
  aggregate metrics page (at most 8 bytes per slot per scrape).

### Cross-site web attacker

A hostile web page in a browser can attempt Cross-Site WebSocket
Hijacking (CSWSH) or connection flooding against `/ws`. After RFC 9112
§3.2 `Host` validation, the web server parses `Origin` strictly and
checks it either against `web.allowed_origins` when non-empty (replacing
same-origin matching) or against the normalized `Host` and expected scheme
(`X-Forwarded-Proto` when present, or `https` when absent, including on
loopback hosts), rejecting mismatches with `403 Forbidden` before opening
any stream to the query front
([spec/web.md](spec/web.md#origin-validation)). Concurrent HTTP and
WebSocket connections are capped by `web.max_connections`, and all web
streams map to `Source::Web` in the query front under the shared global
handshake cap and per-source handshake cap, without sharing `127.0.0.1`'s
per-source cap or recent-admission entry (though once any web client is
admitted recently, `Source::Web` competes in the recent-admission tier
ahead of non-recent TCP clients). Credentials live only in WASM linear
memory, never in `localStorage`, `sessionStorage`, IndexedDB, cookies or
URLs, and are wiped on `Disconnect`.

### Hostile content in session logs

Session logs carry text from web pages and tool output, and an agent can
plant whole records in its own transcripts, and whole files beside them. A
parser treats every entry, its stream path included, as hostile and makes
no security decision, so the worst a record can do is to be classified
wrongly, or to crash or stall the indexer, which the watchdog handles, or
the verifier, which passes over the entry it crashed on, and passes over
for that pass a topic in which two verifiers in a row ended
([spec/processes.md](spec/processes.md#the-verifier),
[spec/index.md](spec/index.md),
[ADR 0025](decisions/0025-parser-crashes-are-handled-by-the-watchdog.md)).
A line that does not parse is still searchable, so malformed records
cannot hide their content. Short of compromising a parser, a record
cannot hold back the server's first report of ready: the indexer and the
verifier set their serving slots before they read an entry, and a crash
or a stall leaves the slot set
([spec/processes.md](spec/processes.md#heartbeat-pages),
[Readiness](spec/processes.md#readiness)); a parser it
compromises can (see Accepted costs). An entry appended under a higher line
ceiling, here or on a server a restore or an unarchive brought it from,
whose kept bytes do not fit the current one is searchable by its two
ends at most, as a stub of the same entry is. Search carries this text
into new sessions, so every hit says what produced it. In the web UI,
untrusted session log text is rendered exclusively via text nodes (never
`innerHTML`, `outerHTML` or `insert_adjacent_html`) under the strict
Content-Security-Policy in [spec/web.md](spec/web.md#security-headers),
with control and bidirectional reordering characters escaped.

### Tampered archive file

The ingest worker moves an unarchived log into place only if its entries
end at the LSN and topic chain the registry recorded when the topic was
archived, which commits to every entry but its stored time, and outside
restore mode creates no other log for the topic. An archive file whose
entries were changed but for their stored times, or one swapped for
another topic's, is refused, and what it stored is removed. No chain
covers an entry's stored time, so a file whose stored times were changed,
with its chunk digests recomputed from their public key contexts, is
moved into place with them, and an index built from the unarchived
log dates docs by the changed times
([spec/log.md](spec/log.md#entries-and-lsns)): archive files, like
backups, are the operator's to keep untampered. The topic chain commits
to a lost entry's `stored_digest` and not to its bytes, so a file that
stands a lost record in for an entry is moved into place, with that
entry lost; the admin CLI reports how many lost entries it stored
([ADR 0039](decisions/0039-lost-entries-are-read-indexed-and-backed-up-as-lost.md)). The admin CLI
completes the unarchiving only once the backup server answers that the
log is in place
([ADR 0032](decisions/0032-archived-topics-keep-their-end-in-the-registry.md)).

### Restore of an older control database

Ids are random, not counted, so an id handed out after a restore cannot
collide with one whose streams the logs still hold
([ADR 0013](decisions/0013-registry-is-a-fold-over-audited-changes.md)).

## Accepted costs

- The client's identity has no forward secrecy against a later leak of the
  server's key.
- Authentication and identity hiding are classical.
- Two collectors sharing an identity whose clocks differ within the
  freshness window, or whose newer hello is admitted first, are not
  fenced: above a per-identity cap of 1 both stay live until one
  reconnects, which each does within its lifetime, at most
  `ingest.connection_ttl`; at 1 the older hello is told busy
  ([ADR 0034](decisions/0034-a-key-holder-per-group.md)).
- A request authorized before its identity is revoked, before its topic
  is disallowed or deleted, or before `list` is taken from its identity,
  still runs or is answered under its voucher or list voucher until that
  expires: a search or a show within the search or show cap it was
  authorized under, a list's page within the show cap, a head or an
  append until `ingest.front.accepting.drain_timeout` past the end of its
  connection's lifetime ([spec/processes.md](spec/processes.md)).
- A stub that is not redacted keeps the chaining values of the bytes it
  leaves out, in its log and in the backups and archive files that hold
  it. A chaining value lets whoever reads it there and knows the rest of
  the bytes it stands for guess a short secret among them offline; the
  smallest stand for one 1024-byte chunk. No answer of the query service
  carries one
  ([spec/search.md](spec/search.md#show),
  [ADR 0005](decisions/0005-stubs-and-redacted-lines-keep-the-collectors-digest.md)).
- Key material is not wiped everywhere: snow keeps its chaining key, the
  handshake's cipher key and its own copy of the transport keys when
  dropped, libcrux the ephemeral ML-KEM private key and BLAKE3 the state
  of a mask stream; curve25519-dalek takes private keys, and snow's split
  returns the transport keys, by value, so copies stay on the stack. A
  client's private key is left unwiped where a crate copies the text that
  holds it: toml copies the whole of a configuration it refuses, and
  decodes a string value with an escape into a string of its own;
  serde_json decodes a credential file's string with an escape into its
  own buffer; and reading a configuration or a credential file longer
  than its size as stated when opened, such as a pipe, frees the buffers
  it outgrows. The X25519 private keys and the transport keys taipe itself
  holds are wiped. In the web UI, credentials are cleared from DOM inputs
  immediately on submit and zeroized in WASM linear memory on disconnect,
  but transient JavaScript strings created by reading `<input>.value`
  cannot be deterministically zeroized before browser garbage collection.
- The backup server is in the ingest group, so an ingest front that
  exits interrupts a backup, an archiving or an unarchiving in progress,
  and a backup server that exits ends every collector connection
  ([ADR 0031](decisions/0031-backups-are-logical-and-restored-through-the-writers.md)).
- The web server is in the query group when a web socket is configured, so
  a web server that exits, stalls, or is killed at `oom_score_adj` rank
  825 (ahead of the indexer at 800) by starter PSI memory-pressure relief
  or the kernel out-of-memory killer restarts the entire query group,
  disconnecting TCP query CLIs and invalidating active search cursors, and
  a query-group restart drops active web UI WebSockets
  ([ADR 0045](decisions/0045-web-ui-over-websocket-through-a-unix-socket-web-server.md)).
- All web UI clients behind the reverse proxy share one source
  (`Source::Web`) in the query front: per-client IP fairness behind the
  proxy is not provided, and valid-origin WebSocket floods compete with
  legitimate web clients under the query front's per-source handshake cap.
  `Source::Web` keeps web traffic out of `127.0.0.1`'s per-source cap and
  recent-admission entry, but still shares the global handshake cap and
  key-holder queue and, once any web client has been admitted recently,
  competes in the recent-admission tier ahead of non-recent TCP clients
  ([spec/processes.md](spec/processes.md#the-handshake)).
- An HTTPS and WebSocket endpoint serving the web UI is observable as a
  web server, unlike the silent TCP `ingest` and `query` listeners
  ([ADR 0020](decisions/0020-unobservable-wire.md)).
- The ingest worker serves the ingest front and the backup server on one
  thread, so a compromised ingest front can stall every unarchiving and
  archiving by holding it (see Compromised front), and a compromised
  backup server can stop ingest the same way (see Compromised backup
  server): by leaving a request half sent, for as long as it runs, and by
  leaving its answers unread, until the ingest worker is killed for not
  beating and the ingest group restarts
  ([spec/processes.md](spec/processes.md#serving-several-channels)).
- Before the server first reports ready, one process can keep it from
  doing so ([spec/processes.md](spec/processes.md#readiness)), in two
  ways that need no write to another process's page: it clears its own
  serving slot after setting it, before the starter's next reading of it;
  or it exits at each start of its group, before the group's other
  processes have first served, so that the starter kills and restarts the
  group each time. A front compromised, or crashed by a bug, through a
  connection already waiting in its listener's backlog can do the latter,
  as it accepts before its worker and its ACL server serve; so can the web
  server if it crashes through a connection on the web socket before the
  query group has served. Separately, an already-compromised or pre-loop
  stalled web server can hold back `READY=1` without exiting by
  withholding its `web-bridge` channel hello from the query front. Either
  way
  systemd stops the whole server at its start timeout and
  `Restart=on-failure` starts it again, for as long as the cause lasts:
  one process reaches every group through systemd. Once the server has
  reported ready, a process's slot reaches only `status` and systemd's
  `Status:` line, and its exit only its own group.
- Where the kernel lacks Landlock, as the Raspberry Pi kernels do, a
  process is held by seccomp and the unit's sandbox alone, and reports so.
  A server process allowed to open files can then reopen another's memfd
  through `/proc/<pid>/fd`, which exposes the group keys and the topic
  manifest (which remains write-sealed) and lets it write any metrics
  page or per-topic metrics page, the starter's included, so that the
  metrics socket serves whatever it chooses as any process's metrics and
  state, and,
  unless Yama's `ptrace_scope` is 1 or more, read and write another's
  memory through `/proc/<pid>/mem`, which gives it whatever that process
  holds, the backup server's channel to the ingest worker included
  ([ADR 0035](decisions/0035-the-backup-servers-channel-carries-no-key.md)).
  Where the starter makes cgroups, it can kill or freeze any server
  process by writing its cgroup's `cgroup.kill` or `cgroup.freeze`, and
  set any process's limits, its own included, such as `memory.max`,
  `memory.high`, `cpu.max`, `cpu.weight` and `pids.max`: the starter
  makes each process's cgroup, and so its files, as the one user every
  process runs as, and the kernel checks nothing of a writer of those
  files but their mode ([Delegation](operations.md#delegation)). The
  starter makes its own cgroup, `supervisor`, as that user too, so the
  process can write its `cgroup.kill`, which kills the starter and with it
  the whole server, its `cgroup.freeze`, which freezes the starter, or its
  `pids.max`, set so low that the starter starts no process again. None
  of the unit's own cgroup's limit files, such as `pids.max` and
  `memory.max`, is among what it can write: systemd hands the unit's user
  none of them (`cg_set_access` in systemd's
  `src/shared/cgroup-setup.c`), so the unit's `TasksMax=` still bounds the
  server's threads. It
  can also write any process's heartbeat page
  ([spec/processes.md](spec/processes.md#heartbeat-pages)): stop that
  process's count, so that the starter kills it and restarts its group,
  again after every restart; on the indexer's page, name an entry or a
  training that the starter blames and skips; on the verifier's, name an
  entry the next verifier passes over, and move the topic its pass
  resumes in and the count of verifiers that began it, so that topics are
  passed over; and set or clear any process's serving slot, so that the
  server reports ready before every process has served, or never does
  and is stopped and started again at systemd's start timeout, and so
  that `status` and systemd's `Status:` line show what it chooses. Nothing else
  bounds the pages on such a kernel: following `/proc/<pid>/fd` takes the
  ptrace read access Yama does not restrict, and the server's processes
  run as one user and stay dumpable, so `ProtectProc=invisible` hides
  none of them from another.
- Where the kernel's Landlock is older than ABI 9 (Linux 7.1), or where
  the kernel has no Landlock, a collector or a query CLI configured with a
  Unix socket can connect to any pathname Unix stream socket its user may
  reach, not only its server's, and, where Landlock is older than ABI 6
  (Linux 6.12) or absent, to any abstract one. Such sockets include a
  message bus, systemd's varlink services, a container runtime and an ssh
  control socket, and through one of them it reaches what that service
  reaches, such as name lookups past a unit's IP allowlist or a TCP
  connection through ssh. It still makes no socket but a Unix stream
  socket. As it narrows itself, with an older Landlock each warns that it
  is not held to its socket; without Landlock the collector reports
  `sandboxed` as not enforced and the query CLI says that the kernel
  enforces no Landlock
  ([spec/collector.md](spec/collector.md#narrowing),
  [spec/search.md](spec/search.md#query-cli)). Whatever its server, a
  collector that reports to the journal can likewise send datagrams,
  through the socket it holds for the journal, to any datagram socket at
  a path its user may write and, on the kernels named above for abstract
  sockets, to any abstract one.

## Not defended

- Timing and volume patterns, and the TCP and IP layers.
- The traffic through a compromised front, of whatever topic: it reads
  every connection's requests and answers.
- A backup altered before a restore: a full restore checks it against
  itself, not against anything the server kept.
- The stored times of an archive file altered before an unarchive: no
  chain covers them (see Tampered archive file).
- Tampering by someone who can write the databases: the chains detect
  damage, not a writer who recomputes them, which would take a key held
  outside the database.
- Secrets that the redaction rules did not recognise when a line arrived,
  and personal data inside conversation text. The log keeps both for
  longer than the agent keeps its own copy
  ([ADR 0006](decisions/0006-redaction-at-ingest-is-final.md)).
- Browser code integrity against a compromised reverse proxy (such as
  Caddy), compromised web server or compromised browser extensions on
  standard HTTPS loads
  ([ADR 0045](decisions/0045-web-ui-over-websocket-through-a-unix-socket-web-server.md)).
