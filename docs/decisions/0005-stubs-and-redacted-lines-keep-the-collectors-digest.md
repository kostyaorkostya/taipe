# Stubs and redacted lines keep the collector's digest

A line too long to send whole under the line ceiling is stored as a stub,
its first and last bytes, and a line holding a secret is stored redacted.
In both cases the entry's `digest` and `len` stay those of the line the
collector read, so offsets, generation chains, resuming and duplicate
detection are unaffected. A second digest, `stored_digest`, is the server's own
over what it kept, so the log keeps what it observed apart from what it was
told, and a scrub can check every stored byte.

## Considered options

- Inferring that an entry is a stub from its lengths. Redaction changes
  lengths too, so both facts are stored as flags.
- A keyed digest, to stop someone who can write the database from
  rewriting an entry and both its digests. That would take a key held
  outside the database, and is not done.

## Consequences

- The server cannot check a stub's digest, only that what it keeps is
  shorter than the line. For a stub or a redacted entry `digest` is the
  collector's claim about the line it read.
- A stub keeps the end of its line as well as the start because records
  put their ids and times last: Claude Code writes `uuid` and `timestamp`
  after `message`.
- The collector hashes a long line as it streams past and keeps only the
  two ends, so line length never bounds its memory.
- Each line of an append counts 256 bytes beyond its own against the line
  ceiling, so the longest line sent whole is 256 bytes shorter than the
  ceiling. Those 256 are about what the server holds for a line while the
  append is received: an append of thousands of tiny lines, which one
  header can declare, then costs what the ceiling allows rather than many
  times it.
- A stub's `stored_digest` covers the prefix's length as well, so bytes
  moved between prefix and suffix change it.

[spec/log.md](../spec/log.md) defines stubs and both digests,
[spec/collector.md](../spec/collector.md) when the collector sends a stub,
and [ADR 0006](0006-redaction-at-ingest-is-final.md) covers what redaction
replaces.

## Update, 2026-11-25

The server computes the `digest` of a stub sent in an append instead of
taking it as sent: it now binds the kept bytes and `len`, and only the
bytes left out remain the collector's claim
([spec/log.md](../spec/log.md#digests)). For a stub sent in an append,
this supersedes the consequence that the server cannot check a stub's
digest. The collector cuts a stub on BLAKE3's chunks and sends the
chaining values of the bytes between its ends
([spec/log.md](../spec/log.md#stubs)). It still hashes the whole line as
it streams past, but through BLAKE3's tree: it keeps the two ends and the
chaining values of the bytes between, and takes the line's digest from
them, so line length still never bounds its memory. The suffix holds the
line's last chunk, whose chunk counter and length, which the server hashes
itself, bind `len`; an empty suffix would leave `len` unbound.

A stub of a line that would fit whole under the line ceiling is refused,
so that a collector cannot stub a short line to hide its middle. The line
ceiling has a floor of 4 KiB plus 256 bytes; at the floor, a stub that
keeps one chunk at each end has room for the chaining values of any line
shorter than 8 TiB.

The Bao crates, which verify slices of a BLAKE3 input against its root,
were not used, for the memory of the tree they keep beside the input or
the larger slices they send.

The log keeps the chaining values of a stub that is not redacted, and
backups and archive files carry them, so a restore, an unarchive and a
scrub check such a stub's `digest` from what it keeps, as they check a
whole line's ([spec/log.md](../spec/log.md#stubs)). For these stubs too
this supersedes the consequence that the server cannot check a stub's
digest. A redacted stub keeps none: its kept bytes no longer give its
digest. A restore no longer checks that a redacted stub keeps fewer
bytes than `len`: a placeholder can be longer than what it replaces, so
a stub an append stored could keep more. For redacted stubs this
supersedes the consequence's "only that what it keeps is shorter than
the line". When any redaction rule is configured, a stub keeps them
only if the run of token bytes that opens its suffix is shorter than 8
bytes, since one of 8 bytes or more is redacted
([spec/log.md](../spec/log.md#redaction)). The
operator chose that no answer of the query service carries them
([spec/search.md](../spec/search.md#show));
[threat-model.md](../threat-model.md#accepted-costs) has what keeping
them costs.

## Update, 2026-12-04

With the placeholder `[RDCTD]`
([ADR 0006](0006-redaction-at-ingest-is-final.md)), a stub an append
stores keeps fewer bytes than its line: its middle is at least 1,024
bytes, and redaction lengthens its prefix by at most 4. Only a stub that
a restore or an unarchive stores can keep more, and a restore still does
not check this.
