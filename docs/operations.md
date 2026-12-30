# Operations

What the operator provides and configures to run the server, the
collector and the query CLI, and what they report. The configuration
structs are the authority for keys and defaults: `ServerConfig` in
`crates/taipe-server/src/config.rs` with the per-process `Config` structs
of `crates/taipe-roles`, `CollectorConfig` in
`crates/taipe-collector/src/config.rs`, and `Config` in
`crates/taipe/src/config.rs`.

taipe provides tools of the right shape. Wiring them into hosts and
sandboxes is the operator's job: giving the collector read access, opening
a path from an agent's sandbox to the server, distributing credentials and
running the processes. The server also runs under another supervisor or
by hand; where this guide names a systemd directive, it says what the
directive provides.

`taipe`, `taipe-server` and `taipe-collector`, given `--version` as
their only argument, print the build's version, the line of the file
`VERSION` in the tree it was built from. A build by the release
workflow, run for a tag, says its tag and the first twelve characters of
its commit, as `v0.1.0 af63fa484e88`; every other build says
`unreleased`. Each, given `--version` or `--help`, exits 0 once the
text is printed, when the reader of its standard output closed it early,
and when its standard output is not open; and 1, saying so on standard
error, when it cannot print to an open standard output.

How the processes work together is in
[spec/processes.md](spec/processes.md).

## Installing the packages

A release carries three Debian packages for each of amd64 and arm64:
`taipe-server`, `taipe-collector` and `taipe`, the query CLI. It also
carries `taipe-web-assets.sha256` ([Serving the web UI](#serving-the-web-ui));
all are listed in its `SHA256SUMS`. `taipe-server` and `taipe-collector`
need systemd 257 or later (`Depends: systemd (>= 257)`): Debian 13
(trixie), Ubuntu 26.04 or later.

- `taipe-server` installs the server's executable and units
  ([Running the server](#running-the-server)), `/etc/taipe/server.toml`,
  and the starting redaction rules as `/usr/share/taipe/rules.toml`,
  which `server.toml` names in `ingest.worker.rules_file`. Installing it
  makes the server's key, `/etc/taipe/server.key`, when there is none,
  enables the server's five default sockets and unit (leaving
  `taipe-web.socket` disabled until the operator enables it;
  [Serving the web UI](#serving-the-web-ui)), and, on a host booted with
  systemd, starts the enabled sockets, so the server starts at boot or
  when a socket is first used.
- `taipe-collector` installs the collector's executable, unit, user and
  `/srv/taipe` ([Running the collector](#running-the-collector)),
  `/etc/taipe/collector.toml`, and the mount unit as an example, as
  `/usr/share/doc/taipe-collector/examples/srv-taipe-roots-claude.mount`,
  which the steps below read. A host whose dpkg leaves out
  `/usr/share/doc` (`--path-exclude`, dpkg(1)) has no such file; take it
  from `packaging/systemd/srv-taipe-roots-claude.mount` in the release's
  source instead. Installing `taipe-collector` enables nothing, since
  the collector has no credential and no root yet.
- An upgrade restarts the server and the collector, each if it runs. An
  upgrade to a build of another data directory format takes the steps
  [Backups, restores and archiving](#backups-restores-and-archiving)
  gives.

On one host, as root, these commands install the packages, make a topic,
an identity for the collector and one for a reader, and run the reader's
first search; `scripts/units-check.sh` runs them. They take an agent's
user `agent`, whose Claude Code writes under
`/home/agent/.claude/projects`, a reader's user `reader`, and `jq`. On
arm64 the packages' names end in `_arm64.deb`.

```sh
address=127.0.0.1
dpkg -i taipe_amd64.deb taipe-server_amd64.deb taipe-collector_amd64.deb
topic=$(taipe-server admin topic create agents | jq -r .id)
taipe-server admin identity issue collector --write agents |
	install -m 0600 /dev/stdin /etc/taipe/collector.credential
sed -i "s/192\.0\.2\.10/$address/" /etc/taipe/collector.toml
printf '[Service]\nIPAddressAllow=\nIPAddressAllow=%s\n' "$address" |
	systemctl edit --stdin --drop-in=address.conf taipe-collector.service
sed "s/u:1000:990:1 g:1000:990:1/u:$(id -u agent):$(id -u taipe-collector):1 g:$(id -g agent):$(id -g taipe-collector):1/" \
	/usr/share/doc/taipe-collector/examples/srv-taipe-roots-claude.mount >/etc/systemd/system/srv-taipe-roots-claude.mount
systemctl daemon-reload
systemctl enable --now taipe-collector.service
install -d -m 0700 -o reader -g reader ~reader/.config ~reader/.config/taipe
taipe-server admin identity issue reader --allow agents=read,search |
	install -m 0600 -o reader -g reader /dev/stdin ~reader/.config/taipe/reader.credential
printf 'server = "%s:4434"\ncredential = "reader.credential"\n' "$address" |
	install -m 0600 -o reader -g reader /dev/stdin ~reader/.config/taipe/query.toml
runuser -u reader -- taipe --config ~reader/.config/taipe/query.toml --topic "$topic" search TERMS
```

- `address` is the server's address as the collector and the reader
  reach it. The first `sed` puts it in the collector's configuration in
  place of `192.0.2.10`, and the drop-in makes it the one address the
  collector's unit allows (`IPAddressAllow=`).
- The first `taipe-server admin` command starts the server through its
  admin socket.
- The second `sed` writes the mount unit for the agent's root
  ([Running the collector](#running-the-collector)).
- The search finds `TERMS` once the collector has uploaded a transcript
  that holds them.

## The NixOS modules

The flake's `nixosModules.server` and `nixosModules.collector` install
the units of `packaging/systemd` ([Running the server](#running-the-server),
[Running the collector](#running-the-collector)), installing and enabling
the server's unit, its four always-required sockets, `taipe-query.socket`
unless `services.taipe-server.sockets.query` is `false`,
`taipe-web.socket` only when `services.taipe-server.web.enable` is true,
and the collector's unit. The server module adds each enabled optional
socket to `taipe-server.service`'s `Sockets=` drop-in and tracks socket
enablement, `sockets.ingest`, `sockets.query` and `web.socketGroup` in
`restartTriggers`, so while `taipe-server.service` is running, a live
switch stops any removed socket and restarts `taipe-server.service` and
its active sockets cleanly.

| Option | Type | Meaning | Default |
|---|---|---|---|
| `services.taipe-server.enable` | boolean | Runs the server. | `false` |
| `services.taipe-server.package` | package | The build whose executable and units are installed. | the flake's `default` package |
| `services.taipe-server.keyFile` | string | Absolute path of the server's key, handed to the units with `LoadCredential=`. | required |
| `services.taipe-server.sockets.ingest` | null or string | The address `taipe-ingest.socket` listens on, as `ListenStream=` takes it; null keeps the unit's own. | `null` |
| `services.taipe-server.sockets.query` | null, string or `false` | The address `taipe-query.socket` listens on, as `ListenStream=` takes it; null keeps the unit's own; `false` disables `taipe-query.socket` for web-only query mode. | `null` |
| `services.taipe-server.web.enable` | boolean | Enables `taipe-web.socket` so the web server listens on `/run/taipe-web/web.sock` ([Serving the web UI](#serving-the-web-ui)). | `false` |
| `services.taipe-server.web.socketGroup` | null or string | Group set as `SocketGroup=` on `taipe-web.socket` when `web.enable` is true (such as `"caddy"`); null keeps the unit's own. | `null` |
| `services.taipe-server.settings` | TOML | `/etc/taipe/server.toml` ([The server's configuration file](#the-servers-configuration-file)). The module sets `key`, and `data` and `listen.admin` unless given. | `{}` |
| `services.taipe-collector.enable` | boolean | Runs the collector. | `false` |
| `services.taipe-collector.package` | package | The build whose unit and `tmpfiles.d` entry are installed; its executable goes on no `PATH`, the unit runs it from the store. | the flake's `default` package |
| `services.taipe-collector.credentialFile` | string | Absolute path of the credential `identity issue` printed, handed to the unit with `LoadCredential=`. | required |
| `services.taipe-collector.serverAddresses` | non-empty list of strings | The server's addresses, the only ones the collector's unit allows, each as `IPAddressAllow=` takes it. | required |
| `services.taipe-collector.roots.<name>.directory` | string | Absolute path of an agent's directory, mounted read-only at `/srv/taipe/roots/<name>`, its owner shown as the collector's user. A root in `settings` takes that path. | required in a root |
| `services.taipe-collector.roots.<name>.owner` | string | The user in `users.users` who owns the directory; its uid and its group's gid must be set. | required in a root |
| `services.taipe-collector.settings` | TOML | `/etc/taipe/collector.toml` ([Running the collector](#running-the-collector)). The module sets `credential`. | `{}` |

The server module names no rules: a site gives `ingest.worker.rules` or
`ingest.worker.rules_file` in `settings`, as the configuration table
says. The package's starting rules are at
`<package>/share/taipe/rules.toml`. The flake's `default` package builds
without `TAIPE_WEB_ASSETS_DIR`, which leaves the web UI assets
unembedded; when `services.taipe-server.web.enable` is true (or
`listen.web` is set), override the package with
`package.override { webAssets = <path>; }` pointing at an asset directory
built by `scripts/build-web-ui.sh`
([Serving the web UI](#serving-the-web-ui)). The collector's user,
`taipe-collector`, has uid and gid 399 under the module; the Debian
package's comes from `sysusers.d/taipe-collector.conf`.

A switch starts the server's sockets and unit again, which stops a
running restore unit. So while the restore unit is running, the server
module's pre-switch check refuses to activate a configuration that imports
the server module, whether or not it enables the server: it stops
`nixos-rebuild switch` and `test`, and `switch-to-configuration` `switch`,
`test` and `check`, before they touch a unit. Stop the restore unit first
([Backups, restores and archiving](#backups-restores-and-archiving)), or
set `NIXOS_NO_CHECK=1`, which skips every pre-switch check. `boot` and
`dry-activate` go ahead.

A switch that changes a root's `owner` or `directory` restarts that
root's mount and the collector, and exits 4 if a process holds the mount
busy. The mount then keeps the old owner, and a second switch changes
nothing: once the path is free, run
`systemctl restart srv-taipe-roots-<name>.mount`, then
`systemctl start taipe-collector.service`.

## The server's configuration file

`taipe-server run --config <file>` starts the server. The file is TOML.

- Unknown fields are refused, so a typo fails at start.
- The starter checks the whole file, and the file that
  `ingest.worker.rules_file` names, before it starts any process.
- A restarted process runs the configuration and the rules the server
  started with, not what the files hold by then. A change to either takes
  a restart of the server.
- Durations are written as `30s`, `250ms`, `10m`.

| Key | Meaning | Default |
|---|---|---|
| `data` | Directory holding `format`, `logs/`, `indexes/` and `control/`, and `tmp/` unless `temp.path` is set. Must be an absolute path: SQLite would look up a narrowed process's working directory to resolve a relative one. The root of an ext2, ext3 or ext4 file system holds `lost+found`, which the starter refuses as something with no `format` (see [Running the server](#running-the-server)), so `data` names a directory below it. | required |
| `temp.path` | The server's temporary directory. Each run of the starter makes a directory in it for each process that opens files, where SQLite writes what it spills, and removes it as the server stops ([spec/processes.md](spec/processes.md#trees)). As it starts, the starter removes every directory in it named as an incarnation id, so it belongs to one server. Its files hold what the databases hold, so it needs the data directory's protection. On a tmpfs its files are charged to memory, as if `temp.spill` had no bound. Must be an absolute path. | `tmp/` under `data` |
| `temp.spill` | Bytes of a statement journal a process keeps in memory before it writes it to its temporary directory. 0 writes every one. At most 2,147,483,647. | 1 MiB |
| `key` | File of the server's static key. See below. | required |
| `previous_keys` | Files of keys the server held before `key`, which it still answers. See below. | `[]` |
| `listen.ingest` | Address to listen on when the ingest socket is not handed over. Outside restore mode, required unless handed over by socket activation. | unset |
| `listen.query` | Address to listen on when the query socket is not handed over. Outside restore mode, optional when a web socket is configured or handed over (web-only query mode); if neither a query socket nor a web socket is configured or handed over, the starter refuses to start. | unset |
| `listen.admin` | Path of the admin socket when it is not handed over. Unset and not handed over: no admin server runs, and restore mode refuses to start. Must be an absolute path, as `data` must. Must be a path outside `data` ([spec/storage.md](spec/storage.md#layout)): as it starts, the starter refuses a socket path that leads into `data`, or to `data` itself, naming the key and the path. It tells directories apart by device and inode, so a socket path that reaches `data` through a symbolic link, a `..`, or a bind mount of `data` or of a directory above it counts, and it takes each `..` below a directory not yet made as a step back up. A bind mount of a directory inside `data` is not seen: a socket path through it passes. | unset |
| `listen.backup` | Path of the backup socket when it is not handed over. Unset and not handed over: nothing serves backups, restores or archiving, and restore mode refuses to start. Must be an absolute path other than `listen.admin`, and outside `data` as `listen.admin` is. | unset |
| `listen.metrics` | Path of the metrics socket when it is not handed over. Unset and not handed over: no metrics server runs, and the processes still record their metrics. Must be an absolute path other than `listen.admin` and `listen.backup`, and outside `data` as `listen.admin` is. | unset |
| `listen.web` | Path of the web socket when it is not handed over ([spec/web.md](spec/web.md)). Unset and not handed over: no web server runs. In restore mode no web server runs, and `listen.web` is not bound. Must be an absolute path other than `listen.admin`, `listen.backup` and `listen.metrics`, and outside `data` as `listen.admin` is. Outside restore mode, a release build without embedded web UI assets refuses to start when `listen.web` is set or a `web` socket is handed over. | unset |
| `backup.batch_bytes` | Bytes of an encoded store call within which the backup server ends a batch of a restore or an unarchiving. A call passes it only when it holds a single entry that, with the call's envelope, does, which an entry near the line ceiling can; the ingest worker holds one batch in memory. At most 4 GiB less one byte, the longest frame of the backup server's channel. | 1 MiB |
| `backup.in_flight_bytes` | Bytes of encoded calls the backup server lets wait for the ingest worker on its channel, in memory; the calls number at most this over `backup.batch_bytes`, rounded down, plus one ([spec/backup.md](spec/backup.md)). At least twice `backup.batch_bytes`, so that one call waits while the worker runs another; at twice, that holds only while each call fits `backup.batch_bytes`. Keep this over `backup.batch_bytes` below about 270: the ingest worker writes its answers blocking, and that many small answers must fit its socket's buffer, which charges each about 768 bytes, so about 270 fit the default 208 KiB. | 4 MiB |
| `log.format` | `auto`, `journald` or `json`. | `auto` |
| `log.level` | Least severe level reported: `error`, `warn`, `info`, `debug`, `trace`. | `info` |
| `checkpoints.every` | Time between checkpoints of every database. | `1s` |
| `checkpoints.wal_limit` | Bytes past which a database's WAL is truncated. | 64 MiB |
| `ingest.worker.rules` | Redaction rules, after those of `ingest.worker.rules_file`. Required unless `ingest.worker.rules_file` is given, since none are built in; `[]` redacts nothing. Format in [spec/log.md](spec/log.md#redaction). | required without `ingest.worker.rules_file` |
| `ingest.worker.rules_file` | A file of redaction rules, such as `crates/taipe-redact/rules.toml` ([spec/log.md](spec/log.md#redaction)). A relative path is taken beside the configuration file. The starter reads it as it starts, and stops, naming the file, when it cannot read or parse it or refuses its rules with those of `ingest.worker.rules`. | unset |
| `ingest.worker.sync` | Time between checks of the registry for topics created or deleted. | `1s` |
| `ingest.worker.backup_share` | The backup server's part of the ingest worker's time while both it and the ingest front have requests waiting; the front gets the rest ([spec/processes.md](spec/processes.md)). Above 0 and below 1. | 0.5 |
| `ingest.front.line_ceiling` | The line ceiling, in bytes. A collector sends a line whole up to the ceiling less 256 bytes; longer ones arrive as stubs. At least 4,352 bytes, 4 KiB plus 256. At most 16 MiB less 8 KiB, so that an entry fits a record of a backup. It also bounds the text of an index's doc and what a reader of an index decodes. A change empties every index and builds it again; after a lowering, until a topic's index is rebuilt, a search or a show on it that reads a doc longer than the new ceiling fails. | 1 MiB |
| `ingest.front.max_in_flight` | Requests of one connection read and not yet answered. | 32 |
| `ingest.front.memory_budget` | Bytes held for requests in flight on all connections; past it a request is refused as busy. At least two connections' windows of the largest requests, `2 × max_in_flight` of them: the line ceiling plus 4,160 bytes for the longest path and harness name. | 256 MiB |
| `ingest.front.max_connections` | Connections served at once, not counting those a newer hello fences. As many fenced connections may still be finishing what their ACL server answered before the fencing; one fenced past them is cut short ([spec/wire.md](spec/wire.md)). Also how many sources admitted recently the front serves first ([spec/processes.md](spec/processes.md)). | 4096 |
| `ingest.front.max_connections_per_identity` | Connections served at once for one identity, not counting those a newer hello fences. At 1 a collector that reconnects is still admitted, since its newer hello fences its old connection. At most 18,078, fewer with a line ceiling under 480 KiB, so that the ACL server's answer, which carries a fence voucher for each connection a hello fences, fits a frame; the bound applies to the lower of this and `max_connections`. | 1 |
| `ingest.front.retry_after` | About how long a collector refused as busy waits. Collectors hold the wait to between 1 s and 60 s ([spec/collector.md](spec/collector.md)), so a value above 40 s, whose draws pass 60 s ([spec/wire.md](spec/wire.md)), makes some of them send again before the server's wait has passed. At least `2s`, so that no wait drawn is under the 1 s collectors wait anyway. | `5s` |
| `ingest.acl.freshness`, `query.acl.freshness` | How far a hello's timestamp may be from the server's clock. | `2m` |
| `ingest.acl.recorded`, `query.acl.recorded` | Hellos recorded per identity within the freshness window. | 256 |
| `ingest.connection_ttl`, `query.connection_ttl` | The longest lifetime drawn for a connection. Each connection's lifetime is drawn between half this and this ([spec/processes.md](spec/processes.md)), and a collector connects again shortly before its lifetime ends ([spec/collector.md](spec/collector.md)). Above an hour, also how long a source admitted counts as admitted recently ([spec/processes.md](spec/processes.md)). At least `2m`. | `30m` |
| `query.worker.lanes` | Threads of the query worker, so requests that run at once. | 2 |
| `query.front.max_in_flight` | Requests of one connection read and not yet answered. | 2 |
| `query.front.max_connections` | Connections served at once. Also how many sources admitted recently the front serves first ([spec/processes.md](spec/processes.md)). | 128 |
| `query.front.max_connections_per_identity` | Connections served at once for one identity. | 32 |
| `query.front.max_queued_per_identity`, `max_queued_per_topic` | Requests waiting for the worker; one past them is refused as busy. Denials of every topic, and lists, count as one topic's, and an identity's denials and lists apart from its other requests ([spec/processes.md](spec/processes.md)). | 64, 256 |
| `query.front.search_budget` | How long a search may take. A search budget near or above the margin in which clients start no request ([spec/wire.md](spec/wire.md#lifetime)) lets a search started just before that margin be cancelled at the end of the lifetime. At least twice `query.front.min_run`. | `2s` |
| `query.front.show_budget` | How long a `show` or a list may take, and how long a show's voucher or a list voucher holds. | `1s` |
| `query.front.lag` | How far behind the others a topic or identity that becomes busy again starts, in worker time. | `250ms` |
| `query.front.min_run` | Least time a request must have left when its turn comes. | `50ms` |
| `query.front.retry_after` | About how long a CLI refused as busy waits. CLIs hold the wait to at least 500 ms and give up after 30 s in all ([spec/search.md](spec/search.md)). At least `1s`, so that no wait drawn ([spec/wire.md](spec/wire.md)) is under the 500 ms CLIs wait anyway. | `1s` |
| `query.front.idle_timeout` | How long a connection may have nothing in flight. | `30s` |
| `web.max_connections` | HTTP and WebSocket connections the web server serves at once, and logical streams it opens at once on its stream-multiplexing channel to the query front ([spec/web.md](spec/web.md#mux-channel)). At least 1, and low enough that the channel's scaled outbound ceiling does not overflow. | 64 |
| `web.allowed_origins` | Allowed `http` or `https` origins for `GET /ws` WebSocket upgrades, validated and normalized at start ([spec/web.md](spec/web.md#origin-validation)). Empty: same-origin `Host` matching (`https` unless `X-Forwarded-Proto` names `http`). Non-empty: closed-world allowlist replacing `Host` matching. | `[]` |
| `indexer.batch_entries`, `indexer.batch_bytes` | Bounds of one batch: entries, and bytes of stored entries. | 1000, 8 MiB |
| `indexer.poll` | Wait when no topic has work. The indexer also reads every topic's log end again for the `taipe_index_*_behind` gauges, at the start of the first round once this has passed since it last did. Besides, it reads a topic's log end when it finds the topic, and a turn raises it to the last entry it indexed, reading nothing; so those gauges can lag the logs by up to this plus a round. | `250ms` |
| `starter.suspect_timeout` | How long the indexer may work on what its last beat names, parsing one entry or running one training, before it is killed and that suspect blamed. | `30s` |
| `starter.heartbeat_timeout` | How long a process's heartbeat must stay still before the starter kills the process and restarts its group, for the indexer while its last beat names nothing. The kill comes between this and twice this after the last beat ([spec/processes.md](spec/processes.md#heartbeat-pages)). An idle process beats at least every quarter of it, the indexer every `indexer.poll`. At least twice `indexer.poll` and at least `starter.suspect_timeout`. | `10m` |
| `starter.cgroups` | `auto`, `require` or `off`. See Resource limits. | `auto` |
| `starter.build_label` | Text the operator names the running build by, such as a revision or a release; the server gives it no meaning. At most 4096 bytes, the longest label value VictoriaMetrics keeps by default; Prometheus keeps any by default. Reported beside the SHA-256 of the server's executable, and served beside it in `taipe_build_info` ([Metrics](#metrics)). | empty |
| `starter.metrics_max_topics` | Live topics tracked individually for per-topic metrics in `/metrics`, frozen at server startup in ascending order of topic id, from 0 to 128. Topics past this cap or created after startup accumulate under `topic="other"`. `0` disables per-topic metrics and `taipe_topic_info` and skips reading the control database at startup ([Metrics](#metrics)). | 64 |
| `verifier.enabled` | Whether the verifier checks every log and index while the server runs ([spec/processes.md](spec/processes.md)). | true |
| `verifier.every` | Time from the start of one pass over every topic to the start of the next, above zero. | `1h` |
| `resources.*` | See Resource limits. | unset |
| `chaos.mode` | `off`, `leashed` or `on`: whether the starter injects faults into the processes, or only reports the ones it would. See [spec/processes.md](spec/processes.md). | `off` |
| `chaos.interval` | Mean time between injections, above zero and at most 100 years. | `1h` |
| `chaos.settle` | How long a group runs, and the server goes without a kill under memory pressure, before a fault is injected into it. | `10m` |
| `chaos.seed` | Seed of the draws, so that a run can be replayed. Unset, the starter draws one and reports it. | unset |
| `chaos.kill.<process>`, `chaos.stop.<process>`, `chaos.slow.<process>`, `chaos.squeeze.<process>` | Weight of the process in the choice of the one to kill, stop, slow down or squeeze. A mode other than `off` needs one above 0, and none on the verifier when `verifier.enabled` is false. A process the server does not run, such as `metrics` without a metrics socket or `web` without a web socket, is never chosen. | 0 |
| `chaos.stop.duration`, `chaos.slow.duration`, `chaos.squeeze.duration` | How long a stop, a slowdown or a squeeze lasts, above zero and at most 100 years for a fault with a weight. | `10s` |
| `chaos.slow.cpus` | CPUs a slowed process gets, above 0 and at most 65536. | 0.1 |

Each front also has an `accepting` section (`ingest.front.accepting`,
`query.front.accepting`):

| Key | Meaning | Default |
|---|---|---|
| `max_handshakes` | Handshakes in progress at once, past which the front stops accepting. | 128 |
| `max_handshakes_per_source` | Handshakes in progress at once from one source: an IPv4 address, an IPv6 /64 or, on the query front, the web server. | 16 |
| `handshake_timeout_min`, `handshake_timeout_max` | Bounds of the time a connection is given for its handshake. Each front draws the time once as it starts, between them ([spec/wire.md](spec/wire.md)), and the ACL server refuses a ticket minted longer ago than the maximum ([spec/processes.md](spec/processes.md)). | `30s`, `90s` |
| `drain_timeout` | How long a stopping front waits for its connections before it drops them. On the ingest front, also how long past the end of a connection's lifetime the ingest worker still runs a head or an append vouched for on it ([spec/processes.md](spec/processes.md)). | `10s` |
| `write_timeout` | How long one write to a client may take before the connection is dropped. | `30s` |

Behind a forwarder, every client's connection comes from the forwarder's
address, one source: `max_handshakes_per_source` bounds their handshakes
together ([spec/wire.md](spec/wire.md#handshake)), and they are admitted
recently together ([spec/processes.md](spec/processes.md)). Every
WebSocket connection bridged from the web server likewise shares one
source of its own, distinct from `127.0.0.1` and every other TCP source
([spec/processes.md](spec/processes.md#the-handshake)):
`query.front.accepting.max_handshakes_per_source` (default 16) bounds
their handshakes in progress together, while `web.max_connections`
(default 64) bounds total concurrent HTTP and WebSocket connections.

An ACL server's capabilities are not configurable: the server sets them
per listener, `write` for ingest and `read`, `search` and `list` for
query. A listener admits an identity that holds one of its capabilities
([spec/registry.md](spec/registry.md#authorization)).

`read` on a topic lets an identity enumerate the topic's entries by
reference prefix, the entries an ambiguous prefix names included, even
without `search`
([ADR 0037](decisions/0037-entry-references-are-prefixes-of-the-topic-chain.md)).

A service's ACL server, not its front, enforces its `max_connections`
and `max_connections_per_identity`
([spec/processes.md](spec/processes.md)).

## The server's key

- Any 32 random bytes are a key: `head -c32 /dev/urandom > server.key`.
- `key` names the file: as given if absolute, else in
  `$CREDENTIALS_DIRECTORY` when it is set (systemd's `LoadCredential=`),
  else beside the configuration file.
- The starter refuses a key that is not a regular file of 32 bytes, or,
  outside the credentials directory, one that anyone but its owner can
  reach. In the credentials directory the mode is not checked: systemd
  makes a credential readable by the service alone through an ACL, which
  shows in the mode as group read.
- Each front reports the server's public key as it starts serving. Clients
  pin it; credentials the admin server issues carry it.
- `taipe-server public-key <file>` prints the public key of the key in
  `<file>`, which it checks as the starter checks a key outside the
  credentials directory, without starting anything.
- `previous_keys` names files of keys the server held before `key`, each
  found and checked as `key` is. The server also answers clients that pin
  one of them, and refuses to start when two of its keys are the same.
  Credentials the admin server issues pin `key`.

### Replacing the server's key

A client's identity does not depend on the server's key, so replacing the
key reissues no identity and leaves the control database as it is: only
the `server_key` of each credential changes. A collector reads its
credential as it starts, so it takes a new one when restarted; a query CLI
takes it on its next run. A client pinning a key the server does not hold
gets no reply, as an unknown identity does, and a collector retries until
it gets one.

As routine, with both keys answered meanwhile:

1. Write a new key and print its public key with `taipe-server
   public-key`.
2. Move the old key's file to `previous_keys`, name the new one `key`, and
   restart the server. Each front reports both as it starts serving.
3. Replace `server_key` in each credential with the new public key, and
   restart each collector.
4. Each ACL server reports an identity the first time it connects
   through a previous key after the ACL server starts, and a collector
   connects only when it starts or its connection ends. So once the
   credentials are replaced, restart the server: every collector connects
   again, and each ACL server reports those still pinning the old key.
   When none is reported, and the query CLIs have had time to run, remove
   the old key from `previous_keys` and restart the server.

When the key has leaked, whoever has it can pose as the server to
clients that pin it and make the server accept hellos as any identity
whose public key it knows ([threat-model.md](threat-model.md)):

1. Write a new key, name it `key`, keep the leaked one out of
   `previous_keys`, and restart the server at once.
2. Replace `server_key` in each credential and restart each collector.
   Until then, an attacker on a collector's path can pose as the server and
   receive what it uploads, so stop any collector whose credential cannot
   be replaced soon.

What connections carried stays private, and no identity needs to be
issued again.

## Running the server

`packaging/systemd/` holds the units that the packages install
([Installing the packages](#installing-the-packages));
`scripts/units-check.sh` installs the packages and runs the units on a
disposable machine.
`taipe-server.service` runs the server as a dynamic user, its main process
the starter, with the sockets of `taipe-ingest.socket`,
`taipe-admin.socket`, `taipe-backup.socket` and `taipe-metrics.socket`,
plus whichever of the optional query sockets are active:
`taipe-query.socket` (enabled by default) and `taipe-web.socket` (at
`/run/taipe-web/web.sock`, disabled by default;
[Serving the web UI](#serving-the-web-ui)). Handed its sockets, the
server needs no network of its own, and the unit gives it none
(`PrivateNetwork=`). The admin, backup and metrics sockets are in
`/run/taipe`, reachable by root alone. `server.toml` is the
configuration it reads. `server.toml` sets no `listen.metrics`: give
`taipe-server status` `--metrics-socket /run/taipe/metrics.sock`.
`taipe-server-restore.service` runs the server in restore mode in the
server's place, as the same dynamic user on the same state directory,
conflicting with `taipe-server.service` and its sockets (including
`taipe-web.socket`), with sockets of its own,
`taipe-restore-admin.socket` and `taipe-restore-backup.socket`, at
`/run/taipe-restore/admin.sock` and `/run/taipe-restore/backup.sock`, and
none for metrics or the web server
([Backups, restores and archiving](#backups-restores-and-archiving)).

- The executable. The user the server runs as must be able to read the
  server's executable, not only run it: the starter reads it for its
  SHA-256, and stops at once, naming it, when it cannot open it.
- Sockets. The starter takes its listening sockets by socket activation,
  named `ingest`, `query`, `admin`, `backup`, `metrics` and `web`
  (`LISTEN_FDNAMES`, `FileDescriptorName=web` for the web socket), or
  unnamed in that order, as systemfd passes them.
  Each name takes one socket; one listening on `[::]` takes IPv4 too
  unless `BindIPv6Only=ipv6-only`. A socket of another name is reported.
  The starter takes them when `LISTEN_FDS` is set and `LISTEN_PID` is
  unset or its own process id; a `LISTEN_PID` that names another process,
  or is not a number, leaves them untaken. A value of `LISTEN_FDS`,
  `LISTEN_PID`, `LISTEN_FDNAMES` or `LISTEN_FDS_FIRST_FD` that is not
  UTF-8 counts as unset. The starter refuses to start, reporting `the
  server did not start` with `<variable> does not describe the sockets
  passed by socket activation`, naming `LISTEN_FDS` when it is not a
  number above 0, when it is above 6 with no `LISTEN_FDNAMES`, or when the
  last descriptor it counts from `LISTEN_FDS_FIRST_FD` would be above
  2147483647; naming `LISTEN_FDNAMES` when it does not hold as many names
  as `LISTEN_FDS` counts; and naming `LISTEN_FDS_FIRST_FD` when it is not
  a number.
  Without activation the starter binds the `listen` addresses. Outside
  restore mode, the starter needs an ingest socket and at least one of a
  query socket or a web socket; when neither a query socket nor a web
  socket is configured or handed over, it refuses to start.
- The admin socket. Whoever can open it holds every capability over topics
  and identities, so its file permissions are the access control. The
  admin server serves one connection at a time, and refuses a second
  admin CLI as busy. Socket
  activation sets the mode (`SocketMode=0600`). A socket the starter binds
  at `listen.admin` is left to the starter's user alone and removed when
  the server stops. A stale socket at that path, one where connecting is
  refused, is removed first; one another server still listens on stops the
  start.
- The backup socket. Whoever can open it reads and writes topics' logs
  within an operation, so its file permissions are the access control,
  as the admin socket's are. Every operation begins on the admin socket,
  so a backup needs both. A socket the starter binds at `listen.backup`
  is kept as the
  one at `listen.admin` is.
- The metrics socket. Whoever can open it reads every metric
  ([Metrics](#metrics)), so its file permissions are the access control.
  A socket the starter binds at `listen.metrics` is kept as the one at
  `listen.admin` is, so a scraper running as another unprivileged user
  needs the socket handed over with a mode or group that admits it
  (`SocketMode=`, `SocketGroup=`).
- The web socket. A reverse proxy reaches the web server over HTTP/1.x
  and WebSocket on the web socket ([spec/web.md](spec/web.md)). A socket
  the starter binds at `listen.web` is kept as the one at `listen.admin`
  is, so a reverse proxy running as another unprivileged user needs the
  socket handed over with a mode or group that admits it (`SocketMode=`,
  `SocketGroup=`). [Serving the web UI](#serving-the-web-ui) gives the
  unit setup, reverse proxy configuration, web-only query mode and asset
  verification.
- Signals. SIGTERM or SIGINT to the starter stops the server. The other
  processes keep both blocked, so a terminal's interrupt or a stray
  SIGTERM acts on the starter alone. The unit sets `KillMode=mixed`,
  which sends the stop signal to the starter alone.
- Stopping. The fronts stop accepting and drain for up to their
  `drain_timeout`, and the web server, the admin server and the metrics
  server stop with them; the web server stops accepting and closes idle
  HTTP connections at once, draining active WebSocket connections until
  the query front shuts down the stream-multiplexing channel
  ([spec/processes.md](spec/processes.md#stopping)); the workers, the ACL
  servers and the key holders follow, the backup server once the ingest
  front is down, and the indexer once every other process but the
  verifier is down. In restore mode the backup server stops at once and
  the ingest worker follows it. The starter kills what remains 10 s past
  the longer drain timeout, and at once on a second stop signal. systemd
  kills what remains after `TimeoutStopSec=`.
- Readiness. The unit is `Type=notify` with `NotifyAccess=main`: systemd
  counts the server started when the starter sends `READY=1`, soon after
  every process has first served, and `systemctl status` shows on its
  `Status:` line the processes not serving, `every process serves` or
  `stopping` ([spec/processes.md](spec/processes.md#readiness)). The unit leaves
  `TimeoutStartSec=` at `DefaultTimeoutStartSec=` (systemd-system.conf(5),
  90 s unless changed). A server whose slowest process takes longer to
  first serve than `TimeoutStartSec=`, such as an ingest worker whose
  first sync is slow, needs a longer one: past it, systemd stops the
  server and counts the start failed, and `Restart=on-failure` starts it
  again. Before `READY=1`, a stop signal sent straight to the starter
  (`kill`, `systemctl kill`), not through `systemctl stop`, also ends in a
  start systemd counts as failed, and `Restart=on-failure` starts the
  server again.
- Data. The starter creates `format`, `logs/`, `indexes/` and `control/`
  under `data`. The databases need one host and a local file system.
- The data directory's format. `format` holds the version of the data
  directory's format, 1 for this build
  ([spec/storage.md](spec/storage.md#layout)). In either mode, before it
  makes anything under `data`, the starter refuses to start, with a
  report that names what it found and the format this build reads,
  when `format` holds another version (`the data directory ... is of
  format ...`), holds no version (`... holds no format version but ...`,
  quoting at most its first 64 bytes) or cannot be read, and when there
  is no `format` but `data` holds something (``... holds something and no
  `format` ``), such as the trees of a build that wrote none, or the
  `lost+found` at the root of an ext2, ext3 or ext4 file system.
- Another format. A data directory of another format moves to this
  build's through a backup and a restore alone: back it up with a build
  that reads its format, then restore the backup with this build, in
  restore mode, into a missing or empty data directory
  ([Backups, restores and archiving](#backups-restores-and-archiving)).

## Backups, restores and archiving

`taipe-server admin` makes and takes them, over the admin socket
(`--socket`, `/run/taipe/admin.sock` by default) and the backup socket
(`--backup-socket`, `/run/taipe/backup.sock`). What they hold and do is in
[spec/backup.md](spec/backup.md).

| Command | Does |
|---|---|
| `admin backup <file>`, `admin backup -- -` | Writes a backup to a file that does not exist yet, or to standard output. |
| `admin restore <file>`, `admin restore -- -` | Restores a backup, from a file or standard input, into a server in restore mode. |
| `admin topic archive [--yes] <name> <file>` | Writes the topic's archive file, which must not exist yet, then archives the topic. |
| `admin topic unarchive <name> <file>`, `admin topic unarchive -- <name> -` | Stores the topic's log from its archive file, or standard input, and unarchives it. |
| `print [--salvage] <file>` | Prints a backup or an archive file as JSON lines. |
| `run --config <file> --restore` | Runs the server in restore mode. |

- One command runs at a time. A backup, a restore, an archiving and an
  unarchiving each hold the admin socket until they end, and any other
  `taipe-server admin` command is refused as busy meanwhile. A change
  that cannot wait, such as a revocation, takes interrupting the command
  in progress, which leaves nothing behind but a file to delete.
- A backup runs while the server serves, and writes to a file or to
  standard output, so it can be piped to an encrypting tool. Encrypting
  and signing backups and archive files is the operator's job: they hold
  every entry, and the secrets redaction missed. A backup or archive file
  the admin CLI writes is a new file created with mode 0600, which the
  umask or the directory's default ACL narrows, so no one but its owner
  can read it; standard output is the caller's.
- A restore needs the server in restore mode, `taipe-server run --config
  <file> --restore`, on a missing or empty data directory. The server then
  serves the admin socket, the backup socket and, if it has one, the
  metrics socket, and no network listener or web socket.
  A data directory takes one restore: another `admin restore` is refused
  until the data directory is emptied. A restore cut short leaves
  `logs/.restoring`, and the server starts in no other mode until the
  data directory is emptied and the restore run again. A file the admin
  CLI cannot open, or whose header it cannot read or is not a backup's,
  is refused with nothing begun, and the server takes a restore as before
  ([spec/backup.md](spec/backup.md#restore)); a backup cut short or
  damaged past its header fails after the restore began. When the admin
  CLI reports `the restore failed after it began` or `the restore may
  have begun`, `logs/.restoring` tells the outcome: gone, the restore
  finished; there, empty the data directory and run the restore again. A
  restore refused
  because one has begun leaves the earlier restore's outcome as it was. Once the restore finishes, stop the server and start it
  as usual. Collectors then send again what their files hold past the
  backup.
- Under the units of `packaging/systemd`, with `/var/lib/private/taipe`
  empty (`/var/lib/taipe` is a link to it), a restore takes these steps:
  1. `systemctl start taipe-server-restore.service`, which stops
     `taipe-server.service` and its sockets, starts the restore unit's
     sockets, and starts the restore unit once the server's units have
     stopped.
  2. `taipe-server admin --socket /run/taipe-restore/admin.sock
     --backup-socket /run/taipe-restore/backup.sock restore <file>`.
  3. `systemctl stop taipe-server-restore.service
     taipe-restore-admin.socket taipe-restore-backup.socket`. A connection
     to a socket of the restore unit left listening starts the restore
     unit, which stops the server.
  4. `systemctl start taipe-ingest.socket taipe-query.socket
     taipe-admin.socket taipe-backup.socket taipe-metrics.socket
     taipe-server.service` (include `taipe-web.socket` if enabled, and
     omit `taipe-query.socket` in web-only query mode).

  The restore unit refuses a data directory that holds something, as
  restore mode does, and leaves the server's units stopped; step 4 starts
  them again. It is started again on each refusal until its start limit,
  and is then left failed: before starting it again, run `systemctl
  reset-failed taipe-server-restore.service`.
- Under the packages, an upgrade to a build of another data directory
  format ([Running the server](#running-the-server), Another format)
  takes the steps below. Unless the restore unit is running, an upgrade
  on a host booted with systemd starts the server's sockets that are
  enabled, and a connection to one starts the server; step 2 disables
  them, so that the new build meets the emptied data directory in restore
  mode alone:
  1. `taipe-server admin backup <file>`, with the old build serving.
  2. `systemctl disable --now taipe-ingest.socket taipe-query.socket
     taipe-admin.socket taipe-backup.socket taipe-metrics.socket
     taipe-server.service` (include `taipe-web.socket` if enabled, and
     omit `taipe-query.socket` if already disabled for web-only query
     mode).
  3. `dpkg -i` the new `taipe-server` package.
  4. `find /var/lib/private/taipe -mindepth 1 -delete`.
  5. Steps 1 to 3 of the restore above, with `<file>`.
  6. `systemctl enable --now` the units of step 2.
- Archiving writes the archive file to a path, not to standard output,
  since the topic's log is removed once the file is written and checked.
  On a terminal the admin CLI asks before it lets the log be removed;
  `--yes` answers for it. Without either, and whenever the command is
  interrupted or fails, the topic is live and written as before, and the
  file archives nothing. Once archived, the archive file is the only copy
  of the topic's entries; no backup holds them.
- Unarchiving runs while the server serves. The topic stays denied until
  the archive file's entries are stored and end where the registry says,
  and is then read, searched and written as before. An unarchiving that
  is interrupted or fails leaves the topic archived. One completed without
  its log in place leaves the topic stranded, which the ingest worker
  reports; restore an earlier backup or delete the topic
  ([ADR 0032](decisions/0032-archived-topics-keep-their-end-in-the-registry.md)).
- A backup, an archiving, a restore and an unarchiving each print how
  many lost entries each topic's section holds, when it holds any. A lost
  entry is one whose bytes did not decode when the section was read; a
  restore or an unarchive stores it as lost, and the scrub of its log
  reports it ([spec/backup.md](spec/backup.md#what-a-backup-holds)).
- `print` checks each chunk and the order of the records, and stops at the
  first that does not check; `--salvage` goes on past such a chunk and
  prints a line for it. It exits 0 when it has printed the file to its
  end, and 1, naming the file and the error on standard error, when it
  fails.
- The admin CLI holds one chunk of the file it writes or reads: 1 MiB of
  records and the record that passes it, so at most 17 MiB, decoded and
  compressed. Writing, zstd's state at level 9 with a 2 MiB window takes
  about 11 MiB more.

## Resource limits

The starter caps each process's memory and threads, so that a runaway
parse kills the indexer alone, caps the server's memory and CPU as a
whole, and ranks the processes for the out-of-memory killer. It runs
on what the kernel and its supervisor give it and reports what they do
not.

### Delegation

The starter takes over a cgroup only if it is marked delegated and holds
no other process.

- The mark is the extended attribute `user.delegate` set to `1`. systemd's
  system manager sets it on the cgroup of a unit with `Delegate=`, from
  systemd 251. Under a user manager's unit or another supervisor, set it
  with `setfattr -n user.delegate -v 1 <cgroup>`.
- The unit sets `Delegate=cpu memory pids` and
  `ProtectControlGroups=private`, which gives the starter a writable
  cgroup namespace rooted at its own cgroup.
- The unit does not set `DelegateSubgroup=`: systemd before 258 roots the
  namespace at the subgroup.
- `starter.cgroups = "auto"` uses the cgroup and the controllers the
  starter is given and reports the rest, such as under a login session,
  whose cgroup is not delegated. `require` refuses to start without a
  delegated cgroup with the cpu, memory and pids controllers. `off`
  creates no cgroups and writes no cgroup files, while still reading the
  `memory.max` of the cgroup the starter started in best-effort for
  memory limits and metrics.

Below its cgroup the starter makes `supervisor`, which holds the starter
itself, and `server`, which holds the whole server's limits and a cgroup
per process, named as the process is: `ingest-front`, `ingest-worker`,
`ingest-acl`, `ingest-key-holder`, `query-front`, `query-worker`,
`query-acl`, `query-key-holder`, `indexer`, `verifier`, `admin`, `backup`,
`metrics`, `web`. It kills what a crashed starter left in those cgroups.

### Memory

- `resources.memory` caps the server, in bytes (written to
  `server/memory.max` with delegated cgroups and the memory controller).
  The `memory.max` of the cgroup the starter started in (such as a
  unit's `MemoryMax=`) caps it too, read best-effort at start even
  without delegated cgroups (including under `starter.cgroups = "off"`,
  an undelegated cgroup, or a shared cgroup, without failing if
  unreadable). The tighter applies; with delegated cgroups and the
  memory controller, a server limit left unset is written as `max`, so
  one dropped from the configuration goes at the next start.
- `resources.<process>.memory` caps one process, in bytes.
  `resources.<process>.memory_share` gives it a part, above 0 and at most
  1, of the tightest of the server's limits and the host's memory. A
  process takes one or the other, not both.
- By default the indexer and the query worker take a share of 0.4 each and
  the ingest worker 0.2, as their memory grows with the topics. The others
  take their floor.
- A process's limit is never below its floor. A floor is an estimate, not
  a bound: 16 MiB for the process idle, plus what its configuration lets
  it hold, counting its large buffers only, plus a margin of a tenth of
  that, or 16 MiB if more, for what the allocator keeps and the buffers it
  does not count.
- What each floor counts: for the ingest front, the memory budget and two
  messages for each of `max_connections` connections served and as many
  fenced ones finishing what their ACL server answered before the fencing,
  but not the fenced ones it cuts short, which it holds for at most 200 ms
  each; its connections' buffers for the query front, plus, when a web
  socket is configured or handed over outside restore mode, 64 KiB per
  connection of `web.max_connections` and its stream-multiplexing
  channel's outbound ceiling (at least 512 KiB, scaled with
  `web.max_connections`); a batch and a line for the indexer and the
  verifier; 8 MiB a lane for the query worker; the backup server's below;
  and for the web server, 80 KiB per connection of `web.max_connections`
  (its 64 KiB receive window and 16 KiB send buffer) plus its
  stream-multiplexing channel's outbound ceiling (at least 512 KiB,
  scaled with `web.max_connections`). The ingest worker, the ACL servers,
  the key holders, the admin server and the metrics server count nothing
  but idle and the margin. The metrics server streams scrapes through a
  fixed per-connection buffer, giving it a flat 32 MiB floor regardless
  of `starter.metrics_max_topics`. The web server's floor (and the query
  front's stream-multiplexing channel buffers) are counted toward the
  server's memory limit only when a web socket is configured or handed
  over (outside restore mode).
- The indexer's estimate leaves out a training of an index's dictionary:
  the sample it reads and the memory the trainer works in.
- The verifier's, the ACL servers' and the admin server's estimates leave
  out what grows with the data: for the verifier, its batch's stored
  documents and parsed text beside its entries, and a topic's streams
  while it scrubs; for the ACL servers and the admin server, the registry,
  which keeps every identity ever issued, and the ACL servers' recent
  hellos. A large deployment sets their `resources.<process>.memory` above
  the floor.
- The backup server's floor counts the two buffers of calls the ingest
  worker has not answered, at eight times the larger of
  `backup.in_flight_bytes` and the longest store call, plus the larger of
  a read and a store. A read counts up to 8192 entries decoded, 4 MiB of
  the bytes they keep, and a line. A store counts its batch decoded and
  the record being decoded. It does not count the stream path and head a
  store keeps for each stream of its section, so a section of very many
  streams can need `resources.backup.memory` set above the floor.
- A limit set below a floor, or floors past the server's limit, stop the
  starter. Floors past the host's memory are reported.
- The ingest worker's floor is also protected from reclaim
  (`memory.low`), so reclaim takes from the others first. Against the
  host's reclaim that holds only as far as the unit's `MemoryLow=` covers
  it.

### CPU

- `resources.cpus` caps the server at that many CPUs, such as `1.5`,
  above 0 and at most 65536, as the unit's `CPUQuota=` does.
- `resources.<process>.cpu_weight`, from 1 to 10000, weighs a process
  against the others. It is 100 by default and 50 for the indexer, so that
  indexing yields to serving.
- The verifier's cgroup has `cpu.idle` (Linux 5.15), so it runs only on CPU
  no other process wants. A kernel without it is reported, and the
  verifier then runs at its `cpu_weight`. With `cpu.idle`, under load
  from the other processes or from outside the server, which a lower
  `resources.cpus` makes heavier, one entry can take the verifier longer
  than `starter.heartbeat_timeout` between two beats, and the verifier
  may then be killed for not beating. The next verifier resumes in the same
  topic and meets the same entry; after a second unfinished try the topic
  is passed over for that pass and reported
  ([What the server reports](#what-the-server-reports)). While the load
  lasts, that can repeat in every pass, and the topic is then not
  verified.

### Threads

- Each process's cgroup has a `pids.max`, which bounds its threads: the
  threads the process runs, plus a headroom of 4. That is 518 for each
  front: its two own threads, the up to 256 its runtime keeps in its pool,
  and 256 more as a margin, not a bound: compio counts a pool thread only
  once it runs, and stops counting it before it exits, so a front can
  still pass its limit, and then fails as a process at its limit does; 7
  for the indexer; 6 for the ingest worker and the verifier; 5 plus
  `query.worker.lanes` for the query worker; and 5 for every other
  process, the web server included (it polls its descriptors on one thread
  rather than running a thread pool). With the default lanes they total
  1097 without the web server, and 1102 with it.
- A process at its limit cannot start a thread, and fails: it reports
  `the process failed`, or it aborts and the starter reports it `killed by
  a signal`. The starter restarts its group, and the kernel logs `fork
  rejected by pids controller` the first time for that cgroup.
- The unit's `TasksMax=2048` bounds the whole server, the starter
  included: the starter's own cgroup, `supervisor`, has no limit of its
  own; what a server process can change of these limits is in
  [threat-model.md](threat-model.md#accepted-costs). A `query.worker.lanes`
  above 952 needs a higher `TasksMax=` (above 947 with the web server). When the unit's limit is met
  rather than a process's own, the process that cannot start a thread
  fails as above, and the kernel's line names that process's cgroup,
  whichever limit was met. To tell which, compare the unit's
  `pids.current` with its `pids.max`; from Linux 6.1, the unit's
  `pids.peak` equals its `pids.max` once the unit's limit was met.

### Descriptors

- The unit sets `LimitNOFILE=65536`, soft and hard, which every process
  inherits from the starter. No process raises it: raising a hard limit
  takes `CAP_SYS_RESOURCE` (getrlimit(2)), which the unit grants none.
  Outside systemd, raise the soft limit before starting the server, such
  as with `ulimit -n 65536`, within the hard limit.
- The ingest front's descriptors grow with its connections: up to twice
  `ingest.front.max_connections` served or fenced, and
  `ingest.front.accepting.max_handshakes` more. The ingest worker, the
  indexer and the verifier keep open the databases of every topic they
  have opened, so their descriptors grow with the topics; the query
  worker's grow with the topics times `query.worker.lanes`, as each lane
  keeps its own. The backup server holds one log open at a time. The web
  server's descriptors grow with `web.max_connections`, one per active
  HTTP or WebSocket connection plus its listening socket and channels.
- A front that cannot accept for want of descriptors warns `cannot accept
  a connection` and tries again after 100 ms.

### Running out of memory

- A process over its own limit is killed alone; its group restarts.
- When the server or the host runs out, the kernel kills by a rank the
  starter gives each process, in this order: the verifier first, then the
  metrics server, the web server, the indexer, the query worker, the
  query front, the ingest front, the ACL servers, the key holders, the
  admin server and the backup server, and the ingest worker last, each
  before the starter. The kernel weighs each rank against the process's
  size, so a much larger process can go before a smaller one ranked above
  it. The starter ranks the processes in the range above its own
  `oom_score_adj`, which the unit's `OOMScoreAdjust=` sets. Unprivileged,
  it cannot rank a process below its own value, and at 1000 the ranks
  meet.
- Where the kernel has pressure stall information, the starter acts before
  the out-of-memory killer: when the server stalls on memory it kills the
  first process in that order that holds more than its floor, never the
  backup server or the ingest worker, and reports the kill. Killing the
  backup server would restart the ingest group; killing the web server
  restarts the query group, as killing any other query-group process does.

`scripts/cgroup-check.sh` starts the server and checks its cgroups, limits
and out-of-memory report on the host's kernel. Run as root under systemd,
it starts the server as `taipe-server.service` does. Otherwise it needs the
parent of its own cgroup delegated to its user: it starts the server in a
new cgroup there, marked delegated, with the cpu, memory and pids
controllers the parent has, and the starter keeps the caller's
`oom_score_adj`.

## What the kernel provides

Under `starter.cgroups = "auto"` the server starts without each of these
and reports what it lacks.

| Feature | Used for | Without it |
|---|---|---|
| Delegated cgroup | A cgroup per process. | Under `auto`, no cgroups and a report; under `require`, no start. |
| Memory controller | `memory.max` per process and for the server, `memory.low`, the out-of-memory report. | Each process's private writable memory is capped at the same limit with `RLIMIT_DATA`, or at the starter's own hard limit if lower, strictly below `RLIM_INFINITY`. An allocation past it aborts the process or fails in SQLite, and the starter is not told why. An out-of-memory kill is reported as a kill by `SIGKILL`. |
| CPU controller, CFS bandwidth | `cpu.weight`, `cpu.max`. | The limit goes unset and is reported under `auto`; under `require`, no start. |
| PIDs controller | `pids.max` per process. | The limit goes unset and is reported under `auto`; under `require`, no start. |
| Pressure stall information | Killing the most expendable process before the out-of-memory killer acts. | Reported; the kernel's killer decides. |
| Landlock | Confining each process to the trees and ports it needs. | Unenforced and reported in `sandboxed`; seccomp and the unit's sandbox remain. |

## What the server reports

Each process reports events to the journal, over its native protocol
(https://systemd.io/JOURNAL_NATIVE_PROTOCOL/), when its standard error is
the stream `$JOURNAL_STREAM` names, with the field `ROLE` and the
identifier `taipe-<process>`. Otherwise it writes each event to standard
error as one JSON line led by its `role`. `log.format` forces either. A
process that fails before it has set up its reports from the configuration
says so in a line of text on standard error, `taipe-<process>: <report>:
<error>`.

Reports carry topics, LSNs, heads, paths and error text, never an entry's
text or a query's terms. The web server never includes untrusted HTTP or
WebSocket strings (such as `Origin`, paths or headers) in reports
([spec/processes.md](spec/processes.md#reports)). Keeping reports off the
disk is the journal's configuration (`Storage=volatile`, or a
`LogNamespace=` of its own).

The starter reports `build` as it starts, with the SHA-256 of the
server's executable, the build's version (`version`) and
`starter.build_label`.

Events an operator acts on:

- `the server did not start`, from the starter, with the error, when it
  stops before it starts any process, such as when it cannot open the
  server's executable or read its configuration, the socket activation
  variables do not describe the sockets
  ([Running the server](#running-the-server)), neither a query socket nor
  a web socket is configured or handed over outside restore mode, a
  release build without embedded web UI assets has `listen.web` set or a
  `web` socket handed over outside restore mode (naming
  `scripts/build-web-ui.sh`), or its configuration, keys, limits,
  cgroups, sockets, temporary directory or data directory stop the start;
  and, before it reads its configuration, `cannot forbid core dumps` and
  `cannot take signals`, with the error. After each of the three the
  starter exits 1;
- the public key and any previous keys, from each front as it starts
  serving, and from each ACL server an identity the first time it
  connects through a previous key (`an identity pins a previous key`);
- `sandboxed`, from each process, with how fully the kernel enforces its
  Landlock ruleset;
- each process's limits as it starts, whether or not the starter can set
  them, with its thread limit, `pids_max`, only where the server's cgroup
  has the pids controller, and each limit the kernel refused;
- a process that exited with a failure, was killed by a signal, or was
  killed by the out-of-memory killer, and the restart of its group;
- a process the starter killed because its heartbeat stopped for longer
  than its timeout (`the process stopped beating, killing it`, and for the
  indexer `the indexer stopped beating, killing it`), with its process id;
- a process killed because the server stalled on memory;
- an entry the indexer failed parsing or a training it failed running,
  and one skipped after it failed twice;
- from the indexer, `cannot load the index's dictionary`, with the error
  and, when the index's header reads, the topic, when the dictionary a
  topic's index compresses with fails to load as the indexer opens the
  index, rewinds it or trains it.
  The index's new docs are then stored without a dictionary. A search
  leaves out a doc compressed with the damaged one, and a show that reads
  one fails, as does the verifier's check of that index (`cannot verify
  the index`);
- from the query worker, `a doc does not read back`, with the topic, the
  doc and the error, for each doc a search leaves out because its text
  does not decode ([spec/search.md](spec/search.md#hits));
- from the ingest worker, `cannot load the log's dictionary`, with the
  topic and the error, when the dictionary a topic's log compresses with
  fails to load as the worker opens the log or trains it. The log's new
  entries are then stored without a dictionary, and those compressed
  with the damaged one read as lost entries
  ([spec/storage.md](spec/storage.md#log-database));
- from the indexer, `recording a training's skip failed`, with the topic
  and the error, when it cannot write a training's skip into the topic's
  index ([spec/processes.md](spec/processes.md#the-watchdog) says what
  happens next);
- from the indexer, `indexing failed` with `the log disagreed with the
  index at LSN <LSN> and agreed again on recovery`, and the topic, when a
  step diverged at that LSN and the recovery that followed found the log
  in agreement with the index at its position
  ([spec/processes.md](spec/processes.md#the-indexer)). While that keeps
  happening, the topic is indexed no further and the report comes back
  with each such recovery, except one after which the turn trains the
  index. A damaged log also fails the verifier's scrub (`the log does not
  scrub clean`);
- from the verifier: a log that does not scrub clean (`the log does not
  scrub clean`, or `cannot scrub the log`), each way an index disagrees
  with its log but in the time of a doc whose expected time is its
  entry's stored time, an entry a verifier failed parsing, and an index
  that awaits its build, or its rebuild for other parsers or another line
  ceiling. Each index checked is reported as `verified the index`, with
  how far it was checked and how many findings were reported;
- from the verifier, `the verifier passed over a topic two verifiers began
  and did not finish`, with the topic: two verifiers in a row ended within
  that topic, whatever ended them (the starter reports each exit), and the
  topic's log and index are not verified in that pass
  ([spec/processes.md](spec/processes.md#the-verifier));
- chaos stopping for the rest of the run because an entry or a training
  was skipped;
- a log whose topic the registry has never held, reported as an orphan and
  kept;
- from the admin server, an operation it began, and one it ended because
  its connection ended;
- from the ingest worker: a log stopped for an archiving (`stopped the log
  for an archiving`), and resumed when the archiving ended without
  archiving the topic (`resumed the log of a topic no longer being
  archived`); a log removed for a deleted or an archived topic, and one
  kept because it does not end where the registry recorded; a staged log
  removed because no unarchiving stores it; a store of a restore or an
  unarchiving it refused (`refused a store`), with the reason; an
  unarchived log moved into place; `restored` once a restore finished;
  and, as an error, a stranded topic (`the unarchived topic has no
  log`), at each sync with the registry (as it starts, and
  each time the registry changes) and on each append or head request to
  it;
- from a worker, `a forwarded request failed a check` for a voucher, a
  list voucher or a denial voucher whose tag does not verify, bytes that
  are not the voucher's request, or an ingest request that breaks a rule
  of its listener, which no honest front forwards;
- from the ingest front, `connection established` and `connection
  closed`, at `info` under a shared rate limit, for each connection
  served past its handshake (including one dropped after the drain
  timeout). Both carry `identity`, `source` and `connection`, and
  `suppressed` when earlier connection reports were skipped since the
  last one emitted; `connection closed` also carries `duration_ms` and
  `reason` (`done`, `expired`, `fenced`, `shutdown`, `protocol`, `eof`
  or `failed`). The query front reports the same events at `debug`,
  without rate limiting, with `idle` in place of `fenced`
  ([spec/processes.md](spec/processes.md#reports));
- from the ingest front, `fenced connection cut short`, when as many
  fenced connections as `ingest.front.max_connections` are still
  finishing what their ACL server answered before the fencing, with how
  many are;
- from the ingest worker, `a fence voucher failed a check` for a fence
  voucher whose tag does not verify, which only a faulty front or ACL
  server causes;
- from the backup server: a store or a restore's finish that waited 30 s
  for the ingest worker ([spec/backup.md](spec/backup.md)), which fails
  the command; and, as an
  error, a read for a backup or an archiving of a stranded topic (`the
  unarchived topic has no log`), which fails the command;
- from the starter, `cannot read the control database for per-topic
  metrics, tracking no topics` or `cannot build topic metrics manifest
  from control database, tracking no topics`, as a warning at startup
  when reading the control database or validating a live topic's name
  for the topic manifest fails (startup proceeds with zero tracked
  topics), and `cannot read filesystem space`, as a warning when
  `statvfs(2)` on `data` fails during a storage sample (both filesystem
  capacity gauges are set to 0);
- a system call outside a process's filter: the starter reports the kill,
  and the kernel records the call in its own log.

Chaos reports `chaos` as it starts, with its mode, seed, interval and
settle, and reports each injection before it is made, with the process,
the fault and its number, as `injecting a fault`, or as `would inject a
fault` when leashed, and with the duration of a fault that lasts; such a
fault's end is reported as `ending a fault`. A fault that cannot be made
or ended is reported as `cannot inject the fault` or `cannot end the
fault`. While a fault lasts, or until its group restarts, a `SIGKILL` exit
of its group and the group's restart are reported at `info` with
`injected`, so they are told from failures, and so is a kill under memory
pressure while a squeeze lasts. Without the cpu or the memory controller,
chaos reports that it cannot slow down or squeeze.

## Metrics

The metrics server serves on the metrics socket what every process
records in its metrics page
([spec/processes.md](spec/processes.md#metrics-pages)), over HTTP:
`curl --unix-socket <socket> http://localhost/metrics` reads it.

- `GET /metrics` is answered with the metrics in the Prometheus text
  format, version 0.0.4, whose histograms are cumulative `le` buckets.
  [spec/processes.md](spec/processes.md#scrapes) states every answer, and
  the bounds on a request, on the connections served at once and on how
  long one lasts.
- `taipe_build_info{sha256="…",version="…",label="…"} 1` names the
  build: the SHA-256 of the server's executable, which the starter also
  reports in `build`, the build's version and `starter.build_label`.
- When `starter.metrics_max_topics` is above 0,
  `taipe_topic_info{topic="<32-hex-id>",name="…"} 1` lists up to that
  many live topics frozen at server startup in ascending order of topic
  id, without a `process` label so it joins with per-topic series.
  Topics created after startup or past the cap accumulate under
  `topic="other"`; renamed topics keep their startup name in
  `taipe_topic_info` and deleted or archived topics remain listed until
  the server restarts. Setting `starter.metrics_max_topics = 0` omits
  `taipe_topic_info` and every per-topic metric.
- Every series of the starter and of each process the server runs is
  there from the start, at zero; a process the server does not run has
  no series but those the starter's page holds about it. Counters and
  histograms carry on across a process's restarts and start again from
  zero with the server, which a scraper reads as a counter reset.
- A scrape that fails while the metrics server is down or stopped, after
  a chaos fault for instance, is the scraper's to retry: the pages lose
  nothing.

### List of metrics

Every metric of the aggregate metrics pages, with its type, the
processes that record it, its labels and what it counts;
`taipe_build_info` and `taipe_topic_info`, above, and
[Per-topic metrics](#per-topic-metrics), below, are the metrics besides.
Every series of a page's metric carries a `process` label: the process
that recorded it, or, for a metric listed with the label `process`, the
process the starter tells of. A metric listed with the label `cgroup`
carries `server`, for the parent `server` cgroup, and each process's
name, alongside `process="starter"`. Counters in seconds
(`_seconds_total`) are rendered in decimal seconds to six decimal
places. A histogram's buckets are powers of two of its unit, from the
first bound named to the last, each bound inclusive. A gauge reads 0
from when its process takes its page at each start until the process
sets it.

Byte counts say which bytes they count:

- line bytes: the line as the collector read it, newline included: the
  length every entry keeps, also for a stub or a redacted entry. They are
  the measure of how much was ingested.
- stored bytes: what the log's row holds of the line, after redaction and
  compression.
- doc text bytes: the text of the docs an entry yields, before
  compression.

| Metric | Type | Processes | Labels | Counts |
|---|---|---|---|---|
| `taipe_starter_process_starts_total` | counter | starter | `process` | Times the starter spawned the process. |
| `taipe_starter_process_start_timestamp_seconds` | gauge | starter | `process` | Wall-clock time of the process's last spawn, in whole seconds since the Unix epoch. |
| `taipe_starter_process_running` | gauge | starter | `process` | 1 from the process's spawn until the starter reaps it, else 0. |
| `taipe_starter_process_not_serving` | gauge | starter | `process` | 1 while the process is one of the incarnation's and the starter does not take it to serve, as of the starter's last reading of the serving slots, else 0. |
| `taipe_starter_process_exits_total` | counter | starter | `process` | Exits of the process the starter reaped. |
| `taipe_starter_process_exits_failed_total` | counter | starter | `process`; `reason`: `code`, `sandbox`, `oom`, `signal` | Exits of the process the starter reaped that failed, by reason. |
| `taipe_starter_process_last_exit_failed` | gauge | starter | `process`; `reason`: `code`, `sandbox`, `oom`, `signal` | 1 for the reason the process's last reaped exit failed with; 0 for every reason if it succeeded or none was reaped. |
| `taipe_starter_memory_pressure_kills_total` | counter | starter | `process` | Times the starter killed the process to relieve memory pressure. |
| `taipe_starter_chaos_injections_total` | counter | starter | `process`; `fault`: `kill`, `stop`, `slow`, `squeeze` | Faults the starter injected into the process, by fault; not those chaos only reports when leashed. |
| `taipe_starter_cgroup_memory_current_bytes` | gauge | starter | `cgroup` | Current memory usage of the cgroup, in bytes (`memory.current`), as of the starter's last sample; 0 without cgroups or the memory controller. |
| `taipe_starter_cgroup_memory_peak_bytes` | gauge | starter | `cgroup` | Peak memory usage of the cgroup, in bytes (`memory.peak`, Linux 5.19+), as of the starter's last sample; 0 without cgroups, the memory controller or `memory.peak`. |
| `taipe_starter_cgroup_memory_max_bytes` | gauge | starter | `cgroup` | Memory limit of the cgroup, in bytes: `memory.max`, or the finite `RLIMIT_DATA` limit the starter applies without cgroups or the memory controller; for `server`, the tighter of `server/memory.max` (or `resources.memory` without cgroups or the memory controller) and the `memory.max` of the cgroup the starter started in, as of the starter's last sample; 0 if unlimited or 0. |
| `taipe_starter_cgroup_oom_kills_total` | counter | starter | `cgroup` | Out-of-memory kills in the cgroup (`memory.events` `oom_kill`) since the incarnation started, as of the starter's last sample; 0 without cgroups or the memory controller. |
| `taipe_starter_cgroup_cpu_usage_seconds_total` | counter | starter | `cgroup` | CPU time used by the cgroup (`cpu.stat` `usage_usec`) since the incarnation started, in seconds, as of the starter's last sample; 0 without cgroups or `cpu.stat`. |
| `taipe_starter_cgroup_cpu_throttled_periods_total` | counter | starter | `cgroup` | Periods in which the cgroup was throttled by its CPU cap (`cpu.stat` `nr_throttled`) since the incarnation started, as of the starter's last sample; 0 without cgroups or the cpu controller. |
| `taipe_starter_cgroup_cpu_throttled_seconds_total` | counter | starter | `cgroup` | Time the cgroup spent throttled by its CPU cap (`cpu.stat` `throttled_usec`) since the incarnation started, in seconds, as of the starter's last sample; 0 without cgroups or the cpu controller. |
| `taipe_starter_cgroup_memory_pressure_seconds_total` | counter | starter | `cgroup`; `kind`: `some`, `full` | Time tasks in the cgroup spent stalled on memory (`memory.pressure` `some` and `full` `total`) since the incarnation started, in seconds, as of the starter's last sample; 0 without cgroups or pressure stall information. |
| `taipe_starter_cgroup_io_pressure_seconds_total` | counter | starter | `cgroup`; `kind`: `some`, `full` | Time tasks in the cgroup spent stalled on I/O (`io.pressure` `some` and `full` `total`) since the incarnation started, in seconds, as of the starter's last sample; 0 without cgroups or pressure stall information. |
| `taipe_ingest_requests_total` | counter | ingest-front |  | Heads and appends the ingest front read from collectors, those it refused as busy included. |
| `taipe_ingest_requests_failed_total` | counter | ingest-front | `reason`: `busy`, `denied`, `unavailable`, `unanswered` | Requests the ingest front read and gave no outcome of the log, by reason: refused as busy, denied, answered unavailable, or left unanswered, those whose connection ended before their answer included. A request counts by its own answer even if the collector never receives it; one answered successfully after an earlier request of its connection was denied or rejected counts as no failure, though the collector never receives its answer. |
| `taipe_ingest_connections` | gauge | ingest-front |  | Connections the ingest front serves past their handshake, fenced ones still draining included. |
| `taipe_ingest_in_flight_bytes` | gauge | ingest-front |  | Bytes of `ingest.front.memory_budget` held for requests read and not yet answered, as of the front's last read, answer or end of a connection. |
| `taipe_ingest_appends_total` | counter | ingest-worker |  | Appends the ingest worker committed, empty ones included; not a duplicate or a conflict. |
| `taipe_ingest_entries_total` | counter | ingest-worker |  | Entries the ingest worker's appends committed. |
| `taipe_ingest_line_bytes_total` | counter | ingest-worker |  | Line bytes of the entries the ingest worker's appends committed. |
| `taipe_ingest_stored_bytes_total` | counter | ingest-worker |  | Stored bytes of the entries the ingest worker's appends committed. |
| `taipe_ingest_commit_duration_seconds` | histogram, `le` 0.000016 to 16.777216 | ingest-worker |  | From the ingest worker handing an append to its topic's log to the log's return, for each append the log committed: checks, redaction, compression and the transaction. |
| `taipe_index_entries_total` | counter | indexer |  | Entries the indexer indexed. |
| `taipe_index_line_bytes_total` | counter | indexer |  | Line bytes of the entries the indexer indexed. |
| `taipe_index_docs_total` | counter | indexer |  | Docs the indexer wrote for the entries it indexed, placeholder docs of skipped entries included. |
| `taipe_index_doc_text_bytes_total` | counter | indexer |  | Doc text bytes of the docs the indexer wrote. |
| `taipe_index_unrecognised_entries_total` | counter | indexer |  | Entries whose harness has no parser that the indexer folded into an index since the server started, not a skipped or a lost entry; a server restart starts it from zero though the indexes keep such entries. The indexer counts again the entries it folds again into an index rebuilt or rewound, and a batch folded just before the indexer is killed goes uncounted. |
| `taipe_index_batch_duration_seconds` | histogram, `le` 0.000064 to 67.108864 | indexer |  | From the indexer reading a batch of a topic's entries from its log to the index holding them, for each batch that indexed an entry. |
| `taipe_index_trainings_total` | counter | indexer |  | Dictionaries the indexer trained for an index. |
| `taipe_index_training_duration_seconds` | histogram, `le` 0.001024 to 268.435456 | indexer |  | From the indexer starting the training of an index's dictionary to its end, whether or not it trained one. |
| `taipe_index_topics_behind` | gauge | indexer |  | Topics whose log ended past their index's position, as of the indexer's last reading of each log's end: when it finds the topic, at the start of a round once `indexer.poll` has passed since the last reading, and raised by each batch it indexes past it; so this gauge and the other `taipe_index_*_behind` gauges can lag the logs by up to `indexer.poll` plus a round. A topic whose index position the indexer does not know, because it has not read it since it started or a recovery of it failed, counts as at position 0. |
| `taipe_index_entries_behind` | gauge | indexer |  | Entries of every topic's log past its index's position, as of the indexer's last reading of each log's end, counted as for `taipe_index_topics_behind`. |
| `taipe_index_largest_topic_entries_behind` | gauge | indexer |  | Entries past its index's position of the topic furthest behind, as of the indexer's last reading of each log's end, counted as for `taipe_index_topics_behind`. |
| `taipe_storage_checkpoint_duration_seconds` | histogram, `le` 0.000016 to 16.777216 | ingest-worker, indexer |  | From the checkpointer starting a database's checkpoint to its end: a passive one, then a truncation if the WAL is past `checkpoints.wal_limit`; failed ones left out. |
| `taipe_storage_bytes` | gauge | starter | `tree`: `logs`, `indexes`, `control`, `tmp` | Allocated bytes on disk (`st_blocks * 512`) of regular files under the tree, as of the starter's last sample. |
| `taipe_storage_filesystem_bytes` | gauge | starter |  | Total size of the filesystem holding `data`, in bytes (`f_blocks * f_frsize`, or `f_bsize` if `f_frsize` is 0), as of the starter's last sample; 0 if unavailable. |
| `taipe_storage_filesystem_available_bytes` | gauge | starter |  | Bytes available to unprivileged processes on the filesystem holding `data` (`f_bavail * f_frsize`, or `f_bsize` if `f_frsize` is 0), as of the starter's last sample; 0 if unavailable. |
| `taipe_query_requests_total` | counter | query-front | `method`: `search`, `show`, `list` | Searches, shows and lists the query front read from query clients, by method. |
| `taipe_query_requests_failed_total` | counter | query-front | `method`: `search`, `show`, `list`; `reason`: `busy`, `deadline`, `denied`, `unavailable`, `unanswered` | Searches, shows and lists the query front read that got no answer of the query worker running them, by method and reason: `busy`, refused because the request's identity's or topic's queue was full or too little of its budget, `query.front.search_budget` for a search and `query.front.show_budget` for a show or a list, was left at its turn; `deadline`, run past that budget; `denied`, denied by the ACL server and answered by the query worker under the denial voucher, an `INVALID` answer included; `unavailable`, answered unavailable; or `unanswered`, left unanswered, those whose connection ended before their answer included. An answer of the query worker running the request counts as no failure, one refusing it as invalid, not indexed, stale or ambiguous included. A request counts by its own answer even if the query client never receives it. |
| `taipe_query_wait_duration_seconds` | histogram, `le` 0.000016 to 16.777216 | query-front |  | From the query front queueing a request for the query worker to handing it to the worker, for each request handed over, denials included. |
| `taipe_query_run_duration_seconds` | histogram, `le` 0.000016 to 16.777216 | query-worker | `method`: `search`, `show`, `list` | From the query worker taking a search, show or list from the query front to its answer, by method, for each that passed the worker's checks, those it refused as invalid, not indexed, stale or ambiguous included; denials left out. |
| `taipe_query_candidates_total` | counter | query-worker |  | Candidates the index proposed that the query worker's searches with terms took, those of searches that failed included. |
| `taipe_query_docs_checked_total` | counter | query-worker |  | Docs whose text the query worker's searches read back and matched against their terms and excluded terms, those of searches that failed included. |
| `taipe_query_hits_total` | counter | query-worker |  | Hits on the pages the query worker's searches returned. |
| `taipe_web_http_requests_total` | counter | web | `class`: `1xx`, `2xx`, `3xx`, `4xx`, `5xx` | HTTP responses the web server sent, by status class (`1xx` for `101 Switching Protocols` WebSocket upgrades). |
| `taipe_web_ws_connections` | gauge | web |  | Active WebSocket connections the web server bridges to the query front. |
| `taipe_web_ws_bytes_total` | counter | web | `direction`: `in`, `out` | WebSocket binary payload bytes bridged by the web server, by direction (`in` from browsers, `out` to browsers). |
| `taipe_web_origin_rejections_total` | counter | web |  | WebSocket upgrade requests the web server rejected with `403 Forbidden` during `Origin` validation. |

When `temp.path` is on a separate mount or quota from `data`,
`taipe_storage_filesystem_*` measures `data`'s filesystem only.

### Per-topic metrics

Every metric of the per-topic metrics pages, exported when
`starter.metrics_max_topics` is above 0. Every series carries `process`
(the owning process) and `topic` (the 32-lowercase-hex id of a topic in
`taipe_topic_info`, or `other` for topics past
`starter.metrics_max_topics` or created after startup). A histogram's
buckets are powers of two of its unit, from the first bound named to the
last, each bound inclusive. Counters and histograms carry on across a
process's restarts; a gauge reads 0 from when its process takes its page
at each start until the process sets it. Restore and unarchive stores do
not record into the ingest worker's per-topic metrics. A list request
has no topic and is recorded only in the aggregate query metrics.

| Metric | Type | Processes | Labels | Counts |
|---|---|---|---|---|
| `taipe_storage_topic_log_bytes` | gauge | starter | `topic` | Allocated bytes on disk (`st_blocks * 512`) of regular files under the topic's log directory (`logs/<topic>/`), or summed across untracked topics for `other`, as of the starter's last sample. |
| `taipe_storage_topic_index_bytes` | gauge | starter | `topic` | Allocated bytes on disk (`st_blocks * 512`) of regular files under the topic's index directory (`indexes/<topic>/`), or summed across untracked topics for `other`, as of the starter's last sample. |
| `taipe_ingest_topic_appends_total` | counter | ingest-worker | `topic` | Appends the ingest worker committed for the topic, empty ones included; not a duplicate or a conflict. |
| `taipe_ingest_topic_entries_total` | counter | ingest-worker | `topic` | Entries the ingest worker's appends committed for the topic. |
| `taipe_ingest_topic_line_bytes_total` | counter | ingest-worker | `topic` | Line bytes of the entries the ingest worker's appends committed for the topic. |
| `taipe_ingest_topic_stored_bytes_total` | counter | ingest-worker | `topic` | Stored bytes of the entries the ingest worker's appends committed for the topic. |
| `taipe_ingest_topic_commit_duration_seconds` | histogram, `le` 0.000016 to 16.777216 | ingest-worker | `topic` | From the ingest worker handing an append to the topic's log to the log's return, for each append the log committed: checks, redaction, compression and the transaction. |
| `taipe_index_topic_entries_total` | counter | indexer | `topic` | Entries the indexer indexed for the topic. |
| `taipe_index_topic_entries_behind` | gauge | indexer | `topic` | Entries of the topic's log past its index's position, or summed across untracked topics for `other`, as of the indexer's last reading of each log's end, counted as for `taipe_index_topics_behind`; tracked topics that catch up or whose logs are removed drop to 0. |
| `taipe_index_topic_batch_duration_seconds` | histogram, `le` 0.000064 to 67.108864 | indexer | `topic` | From the indexer reading a batch of the topic's entries from its log to the index holding them, for each batch that indexed an entry. |
| `taipe_query_topic_run_duration_seconds` | histogram, `le` 0.000016 to 16.777216 | query-worker | `topic`; `method`: `search`, `show` | From the query worker taking a search or show for the topic from the query front to its answer, by method, for each that passed the worker's checks, those it refused as invalid, not indexed, stale or ambiguous included; denials left out. |
| `taipe_query_topic_hits_total` | counter | query-worker | `topic` | Hits on the pages the query worker's searches returned for the topic. |

## Status

`taipe-server status --config <file>` prints what the data directory the
file names holds and what the metrics socket it scrapes serves, on a
running or a stopped server, as JSON lines, each one record whose `kind`
says what it is
([ADR 0042](decisions/0042-status-reads-the-databases-and-the-metrics-socket.md)).
It reads the file as it is now, which a running server may not have
started with, and checks it and the file that its
`ingest.worker.rules_file` names as the starter does. It reads the
configuration's `data` and needs read access to it, so it runs as the
server's user or as root. It reads the control database, then each live
topic's index and log, read-only, one topic at a time
([spec/storage.md](spec/storage.md#one-writer-per-tree)).

It learns the state of the processes from the metrics socket alone:
`--metrics-socket <path>` if given, else `listen.metrics`. A socket handed over by
activation need not be at `listen.metrics`, even when that is set, and
`--metrics-socket` then names it. Such a socket accepts while its socket
unit listens, the server stopped or not: scraping it starts a stopped
service, or fails after 60 s.

For each topic the registry holds, deleted and archived ones included, it
prints, for a live topic whose log it reads, a `stream` record for each
stream of that log, then the topic's `topic` record. Then it prints an
`identity` record for each identity, then one `storage` record, then one
`server` record, then a `process` record for each process, if it could
read their state. Ids are in lowercase hex, and times in UTC as RFC 3339
to the millisecond (`2026-11-29T09:00:00.000Z`).

| Record | Fields |
|---|---|
| `topic` | `id`, `name`, `state` (`live`, `archived` or `deleted`), and for an archived topic `end`, as `admin topic list` prints them. `log_end`: the LSN of the log's last entry, 0 for an empty log. `streams`: how many streams the log holds. `index_position`: the index's position, 0 for an index that has no header yet ([spec/index.md](spec/index.md#header-and-recovery)). It is read before the log end, so it is past the log end only after a power loss rolled the log back. `entries_behind`: `log_end` less `index_position`, counting a topic with no index yet as at 0, and 0 while the index is past the log end. `last_append`: the newest append time of the log's streams ([spec/log.md](spec/log.md#streams-and-generations)). `log_bytes`, `index_bytes`: allocated bytes on disk (`st_blocks * 512`) of regular files under `logs/<id>/` and `indexes/<id>/`. `log_error`, `index_error`: why the log or the index could not be read, else null. |
| `stream` | `topic`, `identity`: their ids; `path`, and `last_append`: the stream's append time. A topic's `stream` records are in byte order of identity and then path. `path` is a string when it is UTF-8, and otherwise in base64 under `path_base64`, as `print` prints a path ([spec/backup.md](spec/backup.md#printing)). |
| `identity` | `id`, `name`, `write_topic`, `streams`: how many streams of the identity its write topic's log holds, and `last_append`: the newest append time of those streams. |
| `storage` | `control_bytes`, `logs_bytes`, `indexes_bytes`, `tmp_bytes`: allocated bytes on disk (`st_blocks * 512`) of regular files under `control/`, `logs/`, `indexes/` and the server's temporary directory (0 when a directory does not exist, null on another directory read error). `filesystem_bytes`, `filesystem_available_bytes`: total size (`f_blocks * unit`) and bytes available to unprivileged processes (`f_bavail * unit`, where `unit` is `f_frsize` if nonzero else `f_bsize`) on the filesystem holding `data`, via POSIX `statvfs(2)`, or null if `data` does not exist or `statvfs(2)` fails. |
| `server` | `processes`: whether the `process` records follow. If not, `reason`: `no_socket` when neither `--metrics-socket` nor `listen.metrics` names one, `unreachable` when connecting to it failed, as on a stopped server that bound its own socket, or `failed` when the scrape failed, a connect that waits past the deadline included, or answered without one of the starter's metrics or without the indexer's `taipe_index_unrecognised_entries_total`; and `error`, what failed, for the last two. `socket`: the path it scraped, or null. |
| `process` | `name`, as the starter's metrics label it. `running`: whether the starter has spawned it and not yet reaped it. `starts`: how many times the starter spawned it. `last_start`: when it last did, or null if never. `last_exit`: null if the starter has reaped no exit of it, `success`, or the reason the last one failed: `code`, `sandbox`, `oom` or `signal`. `not_serving`: whether it is a process of the server's incarnation that does not serve, as of the starter's last reading of the serving slots ([spec/processes.md](spec/processes.md#readiness)). `unrecognised_entries`, in the indexer's record alone: the value of `taipe_index_unrecognised_entries_total` ([List of metrics](#list-of-metrics)). |

- A field it could not read is null. Every field read from a database or
  topic directory is null for a topic that is not live, whose databases
  and directories it does not read, `log_bytes`, `index_bytes`,
  `log_error` and `index_error` included. For a live topic: its `log_end`
  and `streams` when no log is in place (before the ingest worker's sync,
  or for a stranded topic) or its log could not be read;
  its `index_position` when it has no index yet or its index could not be
  read; its `entries_behind` when its `log_end` is null or its index could
  not be read; its `last_append` when its `log_end` is null or its log
  holds no stream; its `log_bytes` or `index_bytes` when the respective
  directory (`logs/<id>/` or `indexes/<id>/`) does not exist or cannot be
  read (measured independently of SQLite, so a live topic whose database
  is damaged still reports its directory bytes). A topic with no log in
  place has a null `log_error`. An identity's `streams` is null when it
  has no write topic or that topic's `log_end` is null, and its
  `last_append` when its `streams` is null or 0. In the `storage` record,
  `filesystem_bytes` and `filesystem_available_bytes` are null when
  `data` does not exist or `statvfs(2)` fails (never falling back to a
  parent directory).
- A topic's `stream` records are read a batch at a time, after the other
  fields its log gives, so a stream's `last_append` can be newer than its
  topic's or its identity's, and on a running server a stream created
  while they are read may have no record, or one that the topic's and
  its identity's `streams` do not count. If the log fails while they are
  read, the `stream` records printed stay, the `topic` record's
  `log_error` says why, and its fields from the log, and the `streams`
  and `last_append` of the identities whose write topic it is, are null
  as for a log that could not be read. A restore or an unarchive sets the
  append times of what it stores
  ([spec/log.md](spec/log.md#streams-and-generations)).
- A topic whose log or index cannot be read is reported in its record and
  does not stop the others.
- Its output is for the operator who ran it: besides the ids and names of
  topics and identities, it names the path of each stream it prints and
  the metrics socket's path, and its error texts may name the
  configuration file and the data directory's files.
- The `process` records are what the metrics socket serves of the
  starter's metrics, `taipe_starter_*`, which only the starter's page
  holds ([Metrics](#metrics)): one for each process the starter can run,
  whether or not this incarnation runs it, with the indexer's
  `unrecognised_entries` from the indexer's page. They are read in one scrape
  after the databases, so they and the other records are of slightly
  different moments.
- It reads at most 4 MiB of raw answer bytes from the metrics server
  (head, chunk framing, trailers and body combined) within 60 s of
  beginning to connect, decoding both chunked (HTTP/1.1) and
  non-chunked answers. An answer that exceeds that cap, takes longer, or
  carries malformed, conflicting or truncated framing is a `failed`
  scrape.
- A missing data directory, or one without a control database (as before
  the server first ran with an admin socket), reads as an empty
  registry: no `topic` and no `identity` record, followed by the
  `storage` record (with 0 for missing trees and null for
  `filesystem_bytes` and `filesystem_available_bytes` when `data` does
  not exist) and the `server` (and `process`) records.
- It exits 1 when it cannot read the configuration, the file that its
  `ingest.worker.rules_file` names, or a control database that is there,
  printing nothing, and after printing every record when a topic's log or
  index could not be read; else 0, whether or not `data` exists,
  `storage` fields are null, or the state of the processes could be read.

### Terms of the output of status

This term holds only within the output of `status`:

- **Record**: one JSON line `status` prints, named by its `kind`.

## Restarts

- A process that exits, or that the starter kills for not beating, is
  restarted with its group: a front with its worker, its ACL server and
  its key holder, the ingest group also holding the backup server when
  one runs, and the query group also holding the web server when one
  runs. In restore mode the ingest worker and the backup server restart
  together. The admin server, the indexer, the verifier and the metrics
  server restart alone.
- A restart of the ingest group interrupts the backup, archiving,
  unarchiving or restore in progress ([spec/backup.md](spec/backup.md)
  states what each leaves).
- A group restarts after a wait drawn up to 1 s, its ceiling doubled for
  each failure that follows within a minute of a start, up to 30 s.
- Collectors, query CLIs and web UI clients reconnect. A collector resends what was not
  answered, which loses and duplicates nothing. After a restart of the
  ingest group, every collector starts over and verifies all its files
  once ([spec/collector.md](spec/collector.md#the-start-nonce)), and
  reports `the ingest service restarted; starting over`.
- A restart of the query group, a chaos `kill` of one of its processes
  included, makes every cursor an agent holds stale: the agent searches
  again ([spec/processes.md](spec/processes.md#the-cursor-key)).
- After an ACL server restarts, a client whose clock runs behind the
  server's is refused for as long as it is behind
  ([ADR 0019](decisions/0019-hello-replay-refused-by-a-recorded-window.md)).

## Known issues

- A writer killed while it commits, a chaos `kill` included, can leave its
  database's WAL index torn: about once in 30 000 kills of a writer under
  load. Every read of that database then fails until its writer restarts,
  and for up to a second after
  ([spec/storage.md](spec/storage.md#one-writer-per-tree)): a search or a
  show of the topic fails as unavailable, and the indexer, the verifier
  and the backup server fail their reads of it. The error reads "attempt
  to write a readonly database". It clears without action.
- A read can fail with SQLite's `SQLITE_READONLY_CANTINIT` while the
  database's writer commits, from a race in SQLite 3.54
  ([check-in 30a301835b](https://sqlite.org/src/info/30a301835b588f9d)), more
  often under load; a search fails as unavailable for it. SQLite 3.55.0
  fixes it, and taipe takes the fix when rusqlite bundles it.

## A client's credential

The admin CLI's `identity issue` makes a credential and prints it.
Instead, `taipe keygen` and `taipe-collector keygen` make the key pair on
the client host, and the operator grants an identity for its public key
with `identity grant --key`, so the private key never leaves that host. Both commands
are the same:

- `keygen --server-key <hex>` takes the server's public key, as each front
  reports it and `taipe-server public-key` prints it. It reads no
  configuration, connects to nothing and does not narrow itself; the
  client narrows itself when it runs. A command line that gives
  `taipe keygen` a `--config` or a `--topic`, or `taipe-collector keygen`
  a `--config`, is refused.
- With `-o <file>` (`--output`) it writes the credential to a new file of
  mode 0600, less the umask, and syncs it and its directory. It refuses a
  file that exists, leaving it as it is. It then prints the public key on
  standard output. Without `-o` it prints the credential on standard
  output and the public key on standard error.
- The credential is one line of JSON holding the `private_key` and
  `server_key` that `identity issue` prints, without the `identity`. The
  public key is 64 hex digits, as `identity grant --key` takes it.
- It exits 0 once both are written, 1 when it cannot draw random bytes,
  write or sync the file or its directory, or print, and 2 for a command
  line it refuses. A file it made before such a failure is left, without
  its public key printed, and must be removed before keygen writes there
  again.

`identity grant` prints the identity it added and, as `server_key`, the
public key of `key`, which the credentials the admin server issues pin.

`identity issue` and `identity grant` take `--replace` to give a name that a
live identity has to the new identity: what the request changes is in
[spec/registry.md](spec/registry.md#audit-log).

A configuration's `credential` names a credential file, or holds the
credential inline as a table of the same two keys:

```toml
[credential]
private_key = "…"
server_key = "…"
```

A configuration that does both gives `credential` twice and is refused.
Inline, whoever can read the configuration file can act as the identity,
so the file needs the protection a credential file has: readable by the
client's user alone. Under the shipped collector unit the credential file
comes through `LoadCredential=`, which systemd makes readable by the
service alone, while `/etc/taipe/collector.toml` is read by the
collector's user itself, so an inline credential there has only that
file's own owner and mode to protect it. A query CLI's agent can read its
key either way ([spec/search.md](spec/search.md#query-cli)). A
configuration refused is reported without quoting its lines.

## Running the collector

`taipe-collector --config <file>` runs it. The file is TOML, and unknown
fields are refused.

| Key | Meaning | Default |
|---|---|---|
| `server` | The ingest listener as `host:port`, resolved once as the collector starts, or as `unix:` and the absolute path of a forwarder's Unix socket ([spec/wire.md](spec/wire.md#handshake)). Only a value that begins with `unix:/` names a Unix socket. | required |
| `credential` | The file `identity issue` printed or `taipe-collector keygen` wrote: as given if absolute, else in `$CREDENTIALS_DIRECTORY` when it is set, else beside the configuration file. Or the credential itself, inline ([A client's credential](#a-clients-credential)). | required |
| `rescan` | How often every root is walked whole, however quiet its watches. | `5m` |
| `log` | As the server's. | |
| `[[root]]` | One table per root: `name`, `path`, `harness`, `transcripts` and `write_once`. | |

- A root's `name` is the first component of every stream's path under it,
  so a root that moves keeps its streams. It is 1 to 64 bytes, not `.` or
  `..`, without `/` or NUL, and unique. `path` is absolute. `harness`
  names the agent program that writes the root's files, in 1 to 64 bytes;
  every append of the root's files carries it, and the indexer reads them
  with the parser of that name, if there is one
  ([spec/index.md](spec/index.md)).
- `transcripts` and `write_once` are lists of patterns of the files read
  as transcripts and as write-once files, matched as
  [spec/collector.md](spec/collector.md#roots-and-streams) says. Either
  key may be left out, and is then empty. A root needs at least one
  pattern, and every pattern must parse. Each
  harness's note under [harnesses/](harnesses/) gives the
  root to configure for it. Claude Code's is:

  ```toml
  [[root]]
  name = "claude"
  path = "/home/agent/.claude/projects"
  harness = "claude-code-cli"
  transcripts = ["**/*.jsonl"]
  write_once = ["**/subagents/*.meta.json", "**/tool-results/*.txt"]
  ```

  Antigravity CLI's ([harnesses/antigravity-cli.md](harnesses/antigravity-cli.md))
  is:

  ```toml
  [[root]]
  name = "agy"
  path = "/home/agent/.gemini/antigravity-cli/brain"
  harness = "antigravity-cli"
  transcripts = ["*/.system_generated/logs/transcript_full.jsonl"]
  write_once = [
    "*/.system_generated/subagents/*.json",
    "*/.system_generated/steps/*/output.txt",
  ]
  ```
- Each collector needs an identity of its own with the `write` capability,
  because streams are keyed by identity. A connection fences its
  identity's connections whose hello is older than its own, so two live
  collectors sharing one identity fail loudly.
- The collector needs read access to its roots and nothing else. Claude
  Code creates its files 0600, so group permissions and ACLs cannot grant
  it; a read-only idmapped bind mount (`X-mount.idmap=` in mount(8)) that
  shows the files as owned by the collector's user is the clean option.
- A root whose path does not resolve, as when nothing is there or a
  directory on the way is not searchable, fails the start as the
  collector narrows itself: it reports `the collector failed`, with the
  error `cannot narrow to root <name>'s path: Landlock cannot open
  <path>: ...`, and exits with status 1. A root that is not a directory,
  or that the collector's user cannot read, fails it just after: it
  reports `the collector failed`, with the error `cannot open root
  <name>'s path <path>: ...`, and exits with status 1.
- The collector follows no symlinks and opens regular files only, so the
  roots' symlinks need not be hidden from it. It never propagates a
  deletion: the server keeps what it was sent.
- Its descriptors grow with its roots and not with the files under them
  ([spec/collector.md](spec/collector.md#what-is-opened)). With several
  hundred roots it stays within the default soft limit of 1024
  (`DefaultLimitNOFILE=` in systemd-system.conf(5)). With more, or when
  it warns `cannot open` or `cannot walk` with `EMFILE`, raise
  `LimitNOFILE=` in its unit (systemd.exec(5)).
- When opening a stream's file fails for want of descriptors (`EMFILE` or
  `ENFILE`, open(2)), it warns `cannot open`, naming the stream, and
  starts no request for at least 1 s. When it cannot open a stream's file
  for any other reason but its being gone, it warns `cannot open`, naming
  the stream. When discovery cannot look at a file, for any reason but its
  being gone, it warns `cannot open`, naming the root and the path.
- When the server answers an append `Corrupt`, it reports `the server
  found an append corrupt`, naming the stream, and sends nothing more of
  that stream until a wait drawn between 5 and 15 minutes has passed; it
  then takes the stream up again
  ([spec/collector.md](spec/collector.md#corrupt-answers)).
- It reports `build` as it starts, with the build's version
  (`version`).
- It narrows itself as the server's processes do and reports `sandboxed`
  with how fully the kernel enforces Landlock.
- With a Unix socket, it narrows itself to what is at the path as it
  starts, and exits with status 1 when nothing is there. Ordering its
  unit after the forwarder's (`After=` with `Requires=` or `Wants=`) is
  enough only for a forwarder that systemd counts as started once its
  socket exists: one whose socket a socket unit holds, or a service of
  `Type=notify` that reports ready once it has bound the socket. For any
  other forwarder, make the socket exist before the collector starts, or
  give its unit a longer `RestartSec=`: under the defaults it is started
  again 100 ms after it exits, and left failed after 5 starts within
  10 s (systemd.service(5), systemd-system.conf(5)). Where its unit
  hides the socket's directory, as the shipped unit hides `/tmp`,
  `/run/user` and `/srv`, bind into the unit (`BindReadOnlyPaths=` will
  do) a directory that holds the socket and outlives the forwarder's
  restarts, not the socket file, and not a directory the forwarder's unit
  makes anew, such as a `RuntimeDirectory=` removed when it stops. A bind
  mount keeps the file or directory it was made from, so after the
  forwarder makes a new socket, or a new directory, the collector would
  find the old one, which nothing listens on, and retry for ever.
- With a Unix socket, it also warns `cannot narrow to the server's
  socket`, with the path, whenever it reports `sandboxed` as partly
  enforced: so on every kernel whose Landlock is older than ABI 9
  ([threat-model.md](threat-model.md#accepted-costs) states what it can
  then reach), and on any kernel for a root that names a file, which then
  fails the start. Without Landlock it reports `sandboxed` as not
  enforced and gives no such warning. A
  forwarder listening on a TCP port the collector reaches instead keeps
  it to that port from Landlock ABI 4 (Linux 6.7).
- It gives the server 2 s to answer its hello, twice as long after each
  hello left unanswered in time, up to 16 s, and 2 s again once a
  handshake succeeds.
- It reconnects after the wait a busy server named, held to between 1 s
  and 60 s ([spec/collector.md](spec/collector.md)), or else after a wait
  drawn up to its backoff's ceiling. The ceiling starts at 1 s and
  doubles, up to 60 s, with each wait drawn. It goes back to 1 s after a
  connection from which the collector read something, bytes or the close
  of the stream, 60 s or more after connecting and no later than the
  server's `End`; a connection that is reset, falls silent or fails a
  send counts only what was read before then. It also goes back to 1 s,
  whatever the connection's age, when the collector replaces a connection
  before its lifetime ends and reads an `End` with `DONE` before any send
  on it fails
  ([spec/collector.md](spec/collector.md#reconnecting-before-the-lifetime-ends)).
  It gives up only when the server's worker, in an answer MAC'd under the
  connection's response key, says its identity is denied or fenced, or
  when it may not make or connect to its Unix socket, refused with
  `EACCES` or `EPERM`
  ([spec/collector.md](spec/collector.md#giving-up) gives the causes).
  On that refusal it exits with status 1 for its unit to start it again;
  where nothing starts it again on that status, it stays down. A
  forwarder whose socket a socket unit holds keeps the socket across the
  forwarder's restarts (systemd.socket(5)).
- SIGTERM or SIGINT stops it: it waits up to 10 s for the answer it is
  awaiting, says it is done, waits up to 10 s more for the server to end
  the connection, and exits. Past either wait it drops the connection,
  which leaves what was in flight of unknown outcome, as a crash would.
  It does not wait for a reconnection, nor for the end of a connection
  it is replacing before its lifetime ends.

Its exit status tells whether starting it again could help:

| Status | Meaning |
|---|---|
| 0 | stopped by a signal, or `--version`, `--help` or `keygen` done |
| 1 | failed |
| 2 | command line, configuration or credential refused |
| 3 | identity denied |
| 4 | fenced by another collector holding its identity |

A unit sets `Restart=on-failure` with `RestartPreventExitStatus=2 3 4`. It
runs the collector as a user of its own, with its roots bound read-only
(`BindReadOnlyPaths=`, over an idmapped mount where the files are another
user's) into an otherwise empty tree (`TemporaryFileSystem=`), its
credential from `LoadCredential=`, and `IPAddressDeny=any` with
`IPAddressAllow=` the server's address.

`packaging/systemd/` holds such a unit, `taipe-collector.service`, and
what it needs, which the `taipe-collector` package installs, the mount
unit as an example only
([Installing the packages](#installing-the-packages)):

- `sysusers.d/taipe-collector.conf`: the collector's user, with a fixed
  uid, since an idmapped mount names uids, not users, and is made before
  the service starts.
- `srv-taipe-roots-claude.mount`: the agent's `~/.claude/projects` at
  `/srv/taipe/roots/claude`, read-only, its owner shown as the collector's
  user (`X-mount.idmap=` in mount(8), util-linux 2.39 or later). Through
  it, a file of any other owner shows as the overflow uid and cannot be
  read, even by the agent. The file system of the root must support
  idmapped mounts, as ext4, xfs, btrfs and tmpfs do and NFS and CIFS do
  not.
- `tmpfiles.d/taipe-collector.conf`: `/srv/taipe` as root's alone, so that
  no other user reaches the mount.
- `collector.toml`: the configuration it reads.

The steps of [Installing the packages](#installing-the-packages) put the
host's uids in the mount unit. Another home directory goes in the
mount's `What=`, and each root takes a mount of its own.

What the collector reads and sends is in
[spec/collector.md](spec/collector.md).

## Running the query CLI

The query CLI, `taipe`, reads `--config <file>`, or
`$XDG_CONFIG_HOME/taipe/query.toml` (`~/.config` when that is unset).
The file is TOML, and unknown fields are refused.

| Key | Meaning | Default |
|---|---|---|
| `server` | The query listener as `host:port`, or as `unix:` and the absolute path of a forwarder's Unix socket ([spec/wire.md](spec/wire.md#handshake)). Only a value that begins with `unix:/` names a Unix socket. | required |
| `credential` | The file `identity issue` printed or `taipe keygen` wrote: as given if absolute, else beside the configuration file. Or the credential itself, inline ([A client's credential](#a-clients-credential)). | required |
| `topic` | The id of the topic every command but `topics` reads, in hex as `--topic` takes it; `--topic` overrides it. Without either, a command reads the identity's only allowed topic ([spec/registry.md](spec/registry.md#authorization)). | none |

What the query CLI promises an agent is in
[spec/search.md](spec/search.md#query-cli).

`taipe skill` prints a `SKILL.md`, embedded in the binary, that tells an
agent how to search with the CLI, in the
[Agent Skills](https://agentskills.io/specification) format. Its `name` is
`taipe`, and the format wants it in a directory of that name. It reads no
configuration, connects to nothing and does not narrow itself; a command
line that gives it a `--config` or a `--topic` is refused. With
`-o <file>` (`--output`) it writes the text to a new file, created with
mode 0666, which the umask or the directory's default ACL narrows, and
refuses a file that exists, leaving it as it is. It exits 0 once the text is
written, when the reader of its standard output closed it early, and when
its standard output is not open; 1 when it cannot write the file or cannot
print to an open standard output; and 2 for a command line it refuses. A
file it made before failing to write is left, and must be removed before
it writes there again.

## Serving the web UI

The web server (`web`) serves the web UI's static assets and bridges
WebSocket byte streams to the query front on the web socket
([spec/web.md](spec/web.md)). The server terminates no TLS and holds no
TLS keys: a reverse proxy (such as Caddy) terminates HTTPS and WSS and
forwards HTTP/1.1 and WebSocket requests to `/run/taipe-web/web.sock`.

### Enabling the web socket

`packaging/systemd/taipe-web.socket` listens at
`/run/taipe-web/web.sock` with `DirectoryMode=0755`, `SocketMode=0660`,
`FileDescriptorName=web` and `Service=taipe-server.service`. Keeping it
under `/run/taipe-web` (`0755`, owned by root) leaves `/run/taipe` at
`0700` for root alone while allowing a reverse proxy's group to traverse
`/run/taipe-web`; `SocketMode=0660` enforces access control on the
socket inode (`root:root` by default, or `root:<group>` once
`SocketGroup=` is set). `taipe-server` installs `taipe-web.socket`
disabled, and `taipe-server.service` lists both optional query sockets
(`taipe-query.socket` and `taipe-web.socket`) in `After=` only, without
`Requires=`, `Wants=` or `Sockets=`, relying on each socket unit's
`Service=taipe-server.service` to pass its descriptor whenever active.
On package upgrades, `taipe-web.socket` is started only if already
enabled, and on package removal it is stopped.

To expose the web socket to a same-host Caddy running in group `caddy`
(Debian 13 / trixie's packaged `caddy`), grant the group access via a
drop-in, stop `taipe-server.service` together with its active sockets
(systemd refuses to start an `Accept=no` socket unit while its service
is active, and stopping the sockets prevents an incoming connection from
re-activating the service mid-change), enable `taipe-web.socket`, and
start the enabled sockets and `taipe-server.service` together:

```sh
printf '[Socket]\nSocketGroup=caddy\n' |
	systemctl edit --stdin --drop-in=group.conf taipe-web.socket
systemctl daemon-reload
systemctl stop taipe-server.service taipe-ingest.socket taipe-query.socket \
	taipe-admin.socket taipe-backup.socket taipe-metrics.socket taipe-web.socket
systemctl enable taipe-web.socket
systemctl start taipe-ingest.socket taipe-query.socket taipe-admin.socket \
	taipe-backup.socket taipe-metrics.socket taipe-web.socket taipe-server.service
```

Without systemd, set `listen.web` to an absolute path outside `data` in
`server.toml` (owned by the starter's user alone), or pass the socket by
socket activation named `web` (or unnamed as the sixth socket, file
descriptor 8 from the default `SD_LISTEN_FDS_START` of 3;
[Running the server](#running-the-server)).

### Reverse proxy configuration

With Caddy on the server host (Debian 13 / trixie):

```caddyfile
taipe.example.com {
	reverse_proxy unix//run/taipe-web/web.sock
}
```

Caddy forwards `Host` and `X-Forwarded-Proto` by default, which satisfies
the web server's default same-origin `Origin` check
(`web.allowed_origins = []`,
[spec/web.md](spec/web.md#origin-validation)) for
`https://taipe.example.com`. If the browser origin differs from the
forwarded `Host` header, or for plaintext `http://` access without
`X-Forwarded-Proto: http`, list each permitted origin in
`web.allowed_origins`.

With an outer Caddy on another host, run a local TLS terminator (such as
a local Caddy instance, `hitch` or `stunnel`) on the server host
terminating an internal certificate and forwarding to
`unix//run/taipe-web/web.sock`, and proxy to it over HTTPS while pinning
the internal CA:

```caddyfile
# On the server host (local TLS terminator):
:8443 {
	tls /etc/caddy/internal.crt /etc/caddy/internal.key
	reverse_proxy unix//run/taipe-web/web.sock
}
```

```caddyfile
# On the outer Caddy host:
taipe.example.com {
	reverse_proxy https://taipe-internal.example.net:8443 {
		header_up Host {hostport}
		transport http {
			# Debian 13 (trixie) Caddy 2.6.2 (and Caddy < 2.8);
			# on Caddy 2.8+, use `tls_trust_pool file /etc/caddy/internal-ca.crt`.
			tls_trusted_ca_certs /etc/caddy/internal-ca.crt
		}
	}
}
```

`header_up Host {hostport}` preserves the public `Host` header across
all Caddy 2.x versions (including Caddy 2.11+, which otherwise rewrites
`Host` to the upstream address) while keeping TLS SNI set to
`taipe-internal.example.net`; the inner listener on `:8443` accepts that
forwarded `Host` header while presenting the internal certificate. Use
`tls_trusted_ca_certs /etc/caddy/internal-ca.crt` on Debian 13
(trixie)'s packaged Caddy 2.6.2 (and Caddy < 2.8), or
`tls_trust_pool file /etc/caddy/internal-ca.crt` on Caddy 2.8+.
Alternatively, omit `header_up Host` (or if another host TLS terminator
rewrites `Host` or drops `X-Forwarded-Proto`) and list the browser's
exact origin in `web.allowed_origins`.

Any identity holding `read`, `search` or `list` signs in on the web UI's
login form using its credential JSON or separate `server_key` and
`private_key` ([A client's credential](#a-clients-credential),
[spec/web.md](spec/web.md#credentials-and-storage)).

### Web-only query mode

Outside restore mode, the query group starts whenever a query listener,
a web socket, or both are configured or handed over
([spec/processes.md](spec/processes.md#the-process-set)).

- Without systemd: set `listen.web` and omit `listen.query` in
  `server.toml`.
- Under `packaging/systemd/`: because `taipe-server.service` lists both
  `taipe-query.socket` and `taipe-web.socket` in `After=` only, stop
  `taipe-server.service` together with its active sockets, enable
  `taipe-web.socket` (with any `SocketGroup=` drop-in), disable
  `taipe-query.socket`, and start the remaining sockets and
  `taipe-server.service`:

  ```sh
  systemctl stop taipe-server.service taipe-ingest.socket taipe-query.socket \
  	taipe-admin.socket taipe-backup.socket taipe-metrics.socket taipe-web.socket
  systemctl enable taipe-web.socket
  systemctl disable taipe-query.socket
  systemctl start taipe-ingest.socket taipe-admin.socket taipe-backup.socket \
  	taipe-metrics.socket taipe-web.socket taipe-server.service
  ```

- Under the NixOS module: set `services.taipe-server.web.enable = true`
  and `services.taipe-server.sockets.query = false`
  ([The NixOS modules](#the-nixos-modules)).

### Building and verifying embedded assets

`scripts/build-web-ui.sh <output-dir>` builds the `taipe-web-ui`
WebAssembly bundle deterministically and writes `manifest.json`, the
uncompressed and `.zst` content-hashed assets, and
`taipe-web-assets.sha256` into `<output-dir>`. Running it twice into
separate directories produces byte-identical outputs.

Building `taipe-server` with `TAIPE_WEB_ASSETS_DIR=<output-dir>` embeds
that bundle into the server binary (`crates/taipe-web-assets`).
`scripts/release-build.sh` runs `scripts/build-web-ui.sh`, exports
`TAIPE_WEB_ASSETS_DIR` for the server build, and writes
`taipe-web-assets.sha256` into `dist/` before generating
`dist/SHA256SUMS`. [spec/web.md](spec/web.md#embedded-assets-and-content-encoding)
states when a release build without embedded assets refuses to start.

For out-of-band verification of the assets served by the web server or
reverse proxy ([threat-model.md](threat-model.md#compromised-web-server)),
verify `taipe-web-assets.sha256` against the release's `SHA256SUMS` and
compare the SHA-256 of `/` and `/assets/<filename>` against it: a
response served with `Accept-Encoding: zstd` matches the `.zst` entry,
and one served with `Accept-Encoding: identity` (or decompressed) matches
the uncompressed entry.
