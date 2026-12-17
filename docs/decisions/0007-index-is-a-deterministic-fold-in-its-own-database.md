# The index is a deterministic fold over the log, in its own database

Parsing happens only into the index: the log stores what the collector
sent, and parsers never change it. A parser sees one entry and nothing
else, and docs never change once applied, so an index is a function of the
log up to its position and the parsers' version, and rebuilding it from LSN
0 gives the same results. It can therefore be dropped and built again at
any time. It lives in a database of its own so that indexing never takes
the log's writer lock.

## Consequences

- A power loss can leave an index ahead of its log
  ([ADR 0003](0003-rolled-back-commits-and-the-topic-chain.md)). Each
  batch records a checkpoint at every entry it covers; on open the indexer
  finds the last checkpoint the log agrees with and rewinds to it.
- A change to any parser bumps the parsers' version, and every index is
  emptied and built again. So is an index whose header holds another
  topic's seed.
- Copies of a record, which resumed and forked sessions and rewritten
  files produce, are skipped here and kept in the log: the first doc with
  a given doc key wins.
- A tool output names only its call. It takes the tool of the first stored
  tool call with the same call id, and if that has not been indexed yet
  the tool stays unknown.

[spec/index.md](../spec/index.md) states the fold and the parser contract;
[ADR 0008](0008-a-database-pair-per-topic.md) covers the files.

## Update, 2026-11-29

An index's header holds its topic's id in place of the topic's seed, since
the index derives session and subagent handles from the topic's id
([ADR 0036](0036-sessions-and-subagents-named-by-derived-handles.md)). An
index whose header holds another topic's id is emptied and built again,
as one holding another topic's seed was.

## Update, 2026-12-04

An index's docs are a function of the log up to its position, the
parsers' version, the line ceiling and the entries skipped
([spec/index.md](../spec/index.md#the-fold)). A reader of an index
bounds what it decodes of a doc's text by its own line ceiling, so the
indexer keeps every doc within it: an entry whose kept bytes do not fit,
which only one appended under a higher line ceiling can be, here or on a
server a restore or an unarchive brought it from, is indexed as its two
ends ([spec/index.md](../spec/index.md#parsers)). The header holds the
line ceiling, and an index built under another is emptied and built
again, as one built by other parsers is, so a change of the line ceiling
rebuilds every index.

## Update, 2026-12-05

An index is no longer wholly a fold: its docs still are, but its
dictionaries depend on when it trained, and its skipped training on which
training failed the indexer twice in a row
([spec/index.md](../spec/index.md#the-fold)). The index trains its own
dictionaries ([ADR 0008](0008-a-database-pair-per-topic.md)), and keeps a
training's skip so that it outlives the indexer and the starter
([ADR 0025](0025-parser-crashes-are-handled-by-the-watchdog.md)).

## Update, 2026-12-06

An index's docs are a fold over the log as read: an entry whose kept bytes
cannot be read back is a lost entry, and the indexer puts a placeholder
doc in its place. The same log therefore indexes differently where a
dictionary is damaged than where it is not
([ADR 0039](0039-lost-entries-are-read-indexed-and-backed-up-as-lost.md)).

## Update, 2026-12-16

A tool output takes the tool of the first stored tool call of its own
session with the same call, not of one across the index: call ids are
not unique across sessions, and a harness without call ids names calls
by their position within a session. An output stored without a tool is
printed with that call's tool once the index holds the call, for a hit
among the docs up to its page's position, for a shown doc from the index
as read. The fold stores what it already knows and a read joins the
rest, so docs still never change
([spec/index.md](../spec/index.md#docs),
[spec/search.md](../spec/search.md#hits)).

## Update, 2026-12-16

Session handles are now the only handles the index derives over the
topic's id: the subagent handle is gone, and a subagent is a session of
its own
([ADR 0036](0036-sessions-and-subagents-named-by-derived-handles.md)).

## Update, 2026-12-17

An index's docs are a function of the log up to its position but for
stored times: no chain covers the stored time
([ADR 0043](0043-the-append-time-is-kept-with-the-head-and-out-of-backups.md#update-2026-12-17)),
so an index can keep a stored time its log no longer holds for an entry,
after a rolled-back entry is sent again or an unarchived log takes the
place of one whose index survives, and date docs by it where a rebuild
from LSN 0 dates them by the log's. The index and a rebuild can differ
so until the index is built again
([spec/index.md](../spec/index.md#the-fold)). That is accepted.

## Update, 2026-12-17

The parsers' version is bumped by any change to what indexing makes of an
entry, not only by a change to a parser: the indexer makes the
placeholder doc of a skipped or a lost entry itself, and a change to it,
such as giving it a doc key apart from every parsed doc's, rebuilds every
index too ([spec/index.md](../spec/index.md#header-and-recovery)).
