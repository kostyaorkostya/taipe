# Collector

What a collector must do for the log to hold exactly what the files under
its roots held: which files it reads, how a file becomes lines, and how it
resumes. `crates/taipe-collector` owns it. Discovery is the `Discover`
trait (`src/discover.rs`) and what ingestion sends through is the `Upload`
trait (`src/upload.rs`); `src/conformance.rs` is one suite run against both
uploads, a log in memory and a running server.

The messages a collector exchanges with the ingest service, and their
limits, are in `proto/taipe/ingest/v1/ingest.proto`. The outcome of an
append is in [log.md](log.md). Configuration, exit statuses and the unit
that runs a collector are in [operations.md](../operations.md).

## Roots and streams

- A collector is configured with a list of roots, each with a name, a
  harness and two lists of patterns, `transcripts` and `write_once`
  (`RootConfig` in `src/config.rs`). The harness is a non-empty name
  within the protocol's cap on harness names
  (`proto/taipe/ingest/v1/ingest.proto`), and the collector gives it no
  meaning
  ([ADR 0044](../decisions/0044-roots-name-their-files-by-pattern.md)).
- A file under a root whose path under the root matches one of the
  root's `transcripts` patterns is a transcript, read line by line.
  Otherwise, one that matches one of its `write_once` patterns is a
  write-once file. Any other file is not collected, and nor is a file
  more than 32 directories below its root, whatever its path matches
  (`RootConfig::MAX_DEPTH` in `src/config.rs`).
- A pattern is the `glob` crate's `Pattern`, matched case-sensitively
  against the whole path under the root. No `*`, `?` or `[...]` matches a
  `/`. `**`, as a whole component, matches any number of whole
  directories, none included; as the last component, it matches every
  path beneath. A leading `.` needs no special syntax:
  `*/.system_generated/*` matches `s/.system_generated/x`. A path that is
  not UTF-8 matches no pattern.
- Either list may be left out, and is then empty. A root with no
  pattern, or with a pattern that does not parse, is a configuration the
  collector refuses at start.
- A collector whose root does not exist, or does not open as a directory
  it can read, does not start, and its report names the root and its
  path.
- A stream's path is its root's name followed by the file's path under the
  root, such as `claude/<project>/<session>.jsonl`, so a root that moves on
  disk keeps its streams.
- The collector turns a stream's path into bytes the same way every time,
  and two files never into the same bytes; on Unix, the bytes are the
  path's own.
- A file whose stream path would pass the protocol's cap on paths is
  skipped.
- Every append names its root's harness, which is stored with each entry.
  A root that is reconfigured changes only the entries appended after it.
- Each collector instance needs an identity of its own, because a stream
  is keyed by identity.

## What is opened

- The collector never follows a symlink and opens regular files only,
  beneath its roots. [threat-model.md](../threat-model.md) says what
  this defends.
- The collector opens a stream's file each time it reads from it, and
  closes it again before it waits for anything, a server's answer
  included, so the files it holds open do not grow with the number under
  its roots.
- It reads the file at a stream's path as it opens it: of what the file
  held when discovery offered it, only what that file still holds is
  read.
- The collector forgets a stream whose file is gone when it opens it, and
  discovery looks at the path again: it offers the file, as a first
  offer, once it finds it there.
- When opening a stream's file fails for want of descriptors, the
  collector warns, starts no request until a wait has passed
  ([operations.md](../operations.md#running-the-collector) gives it), and
  then tries that stream again. When it fails for any other reason but
  the file being gone, the collector warns, naming the stream, and tries
  again at the latest when discovery offers the file again or when it
  next connects.
- The collector sends bytes as read and does not parse them.

## Discovery

- Filesystem notifications give latency and a periodic rescan of every
  root gives correctness. A collector that relied on notifications alone
  would miss changes: the notification queue can overflow, a new directory
  is watched before it is scanned, and watches can run out, at which point
  the collector polls.
- Discovery offers a file by its path and its device, inode, size and
  change time, and keeps none open. It offers nothing but regular files,
  whether a walk finds them or a notification names them.
- When discovery cannot look at a file, for any reason but its being
  gone, it looks at it again at the next rescan or change to it.
- Deletions are never propagated. A file that disappears leaves its
  stream in the log as it was.

## Transcripts

- Only complete, newline-terminated lines are sent. A line's bytes, and
  so its `len` and `digest`, include the newline.
- A line is committed whole or not at all, however it was read from the
  file.
- The server announces its line ceiling in the reply. An append counts
  each line 256 bytes beyond its own, so a line longer than the line
  ceiling less 256 is sent as a stub: the line's first bytes, its last
  ones and the chaining values of the bytes between, together within the
  ceiling less 256. The stub's header names the whole line's `len` and no
  digest; the server computes the digest ([log.md](log.md#stubs)). The
  collector computes the chaining values as it reads past, so line length
  never bounds its memory. A line whose stub would not fit within the
  ceiling less 256 is one the collector cannot read: it sends nothing more
  of that stream, and warns `cannot read`, naming the stream, each time it
  reads it.
- A line containing NUL bytes is read again later, and sent as read if the
  NULs persist. JSON never contains raw NULs, but a filesystem can expose
  zero-filled regions after a crash or over NFS. Such a line does not
  parse, and is indexed as its raw text without the NULs
  ([index.md](index.md)).

## Write-once files

- A write-once file is a stream with one entry per generation: the whole
  content of the file.
- It is sent once its size, inode and change time stay the same across
  two scans. The collector stats it again after reading it, and sends
  nothing if the file changed since discovery offered it.
- A later change arrives as the next generation.

## Resuming

The collector keeps no state of its own. How far each stream has got is
its head, which the server commits in the same transaction as the entries
([ADR 0004](../decisions/0004-conditional-appends-and-a-stateless-collector.md)).

- A full verification of a transcript's stream takes the stream's head
  and recomputes the generation chain over that much of its file, which
  verifies the whole prefix.
  - If the chains match, it resumes at the head's end.
  - If they differ, or the file is shorter than the head's end, it starts
    the next generation from offset 0.
- The collector verifies a transcript's stream in full, with the head it
  reads, when discovery first offers its file, after a connection ends
  with a request of the stream unanswered ([wire.md](wire.md#ingest)),
  after a rewrite it detects, and when it takes the stream up again after
  a `Corrupt` answer ([Corrupt answers](#corrupt-answers)); and with the
  head the answer carries, when an append is answered with a head other
  than the one the append ends at, and on any `Conflict`.
- A write-once stream takes its head in the same cases but a detected
  rewrite, and then follows [Write-once files](#write-once-files).
- While reading, the collector keeps a running generation chain, so each
  append carries `before` and `after` without re-reading old bytes.
- A file rewritten in place behind the read position is caught at the
  next full verification. An inode change, a shrink, or a change time
  that moves without growth triggers one. The collector finds one when
  discovery offers the file and when it opens a transcript's file to read
  it, each time against the file as last offered, or as last found
  rewritten.
- A transcript rewritten in place to a longer content, on the same device
  and inode, is taken for one that grew: the collector reads on from
  where it was, and the rewrite is caught only at the stream's next full
  verification.
- An append whose answer was lost with its connection is not sent again
  as it was: the collector reads the stream's head and goes on from it.

### The start nonce

The reply carries the ingest key holder's start nonce
([wire.md](wire.md#handshake-messages),
[ADR 0004](../decisions/0004-conditional-appends-and-a-stateless-collector.md#update-2026-12-21)).

- The collector keeps the start nonce of the last reply it read, in
  memory only. The first reply after its start only records it.
- When a reply carries another start nonce, the collector starts over as
  at its own start: it forgets every stream, and discovery offers every
  file again, each then a first offer (above).

## Order and concurrency

- A stream has at most one request in flight, and its appends are sent in
  file order.
- Across streams the collector keeps as many requests in flight as the
  reply allows, and takes the limits of each new connection's reply.
- It follows each request with a `Mac` under the request key of its
  connection's reply ([wire.md](wire.md)).

## Reconnecting before the lifetime ends

Once it may start no more requests on a connection
([wire.md](wire.md#lifetime)), the collector waits for the answers to
those in flight, sends `DONE` and reads on until the server's `End`.
After an `End` with `DONE` read before any send on the connection failed,
it starts its backoff over and connects again after the backoff's next
wait. Otherwise it does as after any connection that ended: after an
`End` with `EXPIRED`, it reconnects after its ordinary backoff
([operations.md](../operations.md#running-the-collector)).

## Busy servers

After a `Failure` with `BUSY` the collector sends no request, and after an
`End` with `BUSY` it does not connect, until the wait named in
`retry_after_ms` has passed, held to at least 1 s and at most 60 s, without
jitter ([wire.md](wire.md)).

## Unavailable answers

After a `Failure` with `UNAVAILABLE` the collector sends no request until
a wait drawn up to its unavailable backoff's ceiling has passed. A
`Failure` with `UNAVAILABLE` that arrives before that wait has passed
draws no other. The backoff's ceiling starts at 1 s and doubles, up to
60 s, with each wait drawn, and goes back to 1 s once a request is
answered otherwise.

## Corrupt answers

When an append is answered `Corrupt` ([log.md](log.md#appends)), the
collector reports it, naming the stream, and sends no request of that
stream until a wait drawn at random has passed
([operations.md](../operations.md#running-the-collector) gives it). Once
the wait has passed, it takes the stream up again: it reads the stream's
head and goes on from it as [Resuming](#resuming) says for the stream's
kind. Each `Corrupt` answer, one after the stream is taken up included,
draws a wait of its own. Other streams go on meanwhile. Starting over
([The start nonce](#the-start-nonce)) forgets the stream and its wait.

## Giving up

Of what the server sends, only a `Failure` with `DENIED` or an `End`
with `FENCED` whose `Mac` verified ([wire.md](wire.md)) makes the
collector give up, with the exit status
[operations.md](../operations.md) gives each. On a message the server
sends without a `Mac`, and on a connection that fails, it sends again or
reconnects: it neither gives up nor leaves a stream on one. The one
exception is a Unix socket it may not make or connect to, refused with
`EACCES` or `EPERM`: by Landlock, for a socket put at the path after the
collector narrowed itself (see Narrowing), by the file permissions of
what is at the path or on the way to it, or by another security module
or a cgroup program. On that it exits with the status
[operations.md](../operations.md) gives a failure, so that, started
again, it narrows itself to what is at the path then.

## Fencing

A connection fences its identity's connections whose hello is older than
its own: the server ends them with `FENCED`, but may send none on one it
cuts short or makes no `End` for ([wire.md](wire.md)). A fenced collector
reports the timestamp of the hello that fenced it, which the `End` carries
(see Giving up), and one that gets no `FENCED` reconnects as after a
connection cut short. Conditional appends already make a stale process
harmless; fencing makes two live collectors sharing one identity fail
loudly.

## Narrowing

The collector reaches the ingest listener over TCP or through a Unix
socket ([wire.md](wire.md#handshake)), as its configuration names. Once
it has read its configuration and credential, set up its reports and, for
TCP, resolved the server's name, the collector narrows itself as the
server's processes do, while it has one thread and before its runtime
exists
([ADR 0024](../decisions/0024-every-process-narrows-itself.md),
[processes.md](processes.md)).

- Landlock leaves it reading its roots, the journal's socket when it
  reports there, and either TCP connections to the server's port or
  connecting to the Unix socket found at the configured path as it
  narrows itself. Landlock checks connecting to a Unix socket at a path
  from its ABI 9 (Linux 7.1) on; there, it refuses a connect to a socket
  put at the path later (see Giving up). Where the kernel's Landlock is
  older or absent, the collector is not held to its socket
  ([threat-model.md](../threat-model.md#accepted-costs) states what it
  can reach). With an older Landlock it warns so as it narrows itself;
  without one it reports `sandboxed` as below.
- With nothing at the configured path as it narrows itself, it does not
  start.
- Seccomp leaves it what every process needs, opening and listing files
  and directories, inotify, waiting on many descriptors, sending and
  receiving messages that can carry descriptors (`sendmsg`, `recvmsg`),
  and making sockets and connecting them: TCP sockets, or Unix stream
  sockets alone for a Unix socket. `io_uring_setup` fails in it as in the
  fronts.
- It can create, change or remove no file and make no process.
- It reports `sandboxed` with how fully the kernel enforces Landlock.
  Without Landlock it runs under seccomp alone.
