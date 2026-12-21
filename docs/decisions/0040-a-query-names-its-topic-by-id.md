# A query names its topic by id, and reading is allowed per topic

An identity had exactly one topic, which every request ran on, and a
client never named one
([ADR 0001](0001-topic-is-the-isolation-unit.md)). An agent that needs
several topics then needs a credential per topic. Reading and searching
are now allowed per topic, any number of them, and every query request
names the one topic it runs on by its id. Writing is unchanged: an
identity writes to at most one topic, fixed when it is added, and an
ingest request names no topic.

## The model

- An identity has a name, an id, a public key, and either a write topic
  or a set of allowances and `list`, never both. An allowance is a topic
  with `read`, `search` or both.
- An identity with a write topic holds `write` on that topic and
  nothing else: no allowance, not `list`.
- `AddIdentity` takes either the write topic, or the first allowances
  and whether the identity holds `list`. It is refused when it gives
  both, when it gives nothing, and when its write topic or a topic it
  allows is deleted.
- To allow is the change `Allow`: it sets an identity's capabilities on
  one topic, listed in full, `read`, `search` or both. It is admitted
  when the identity is live, has no write topic, and the topic is not
  deleted. An archived
  topic may be allowed; it is denied until it is unarchived.
- To disallow is the change `Disallow`: it removes an identity's
  allowance of one topic. It is admitted when the identity is live and
  holds an allowance of the topic.
- `SetCapabilities` goes. `write` is given only by adding an identity and
  taken only by revoking it.
- `DeleteTopic` revokes no identity. A deleted topic authorizes nothing,
  and its allowances and write identities stay recorded, as everything in
  the registry does
  ([ADR 0014](0014-deleted-topics-keep-their-row.md)).
- An identity may hold nothing that authorizes, after a deletion or a
  disallow. It stays live; a listener refuses its hello as that of an
  identity holding none of the accesses the listener serves, until an
  allow gives it one.

## The request

- `QueryRequest` carries the topic's id, 16 bytes. Any other length is
  refused as invalid.
- `Registry::authorize` takes the access and, for `read` and `search`,
  the topic named. It denies a topic the identity holds no allowance of
  with that capability, a topic the registry does not hold, and a
  deleted or archived topic, all as one `DENIED`, so a denial does not
  tell whether a topic exists. For `write` it returns the identity's
  write topic, as before.
- The query front sends its ACL server the topic the request names
  beside the connection id, method, id and hash. The voucher keeps its
  layout: the topic it carries is the one the ACL server authorized.
- The query worker runs a request only if the topic it names is the
  voucher's. The client's `Mac` covers the topic it named, so a front
  that names another topic to its ACL server gets a request the worker
  rejects.
- A cursor's associated data covers the topic, so a cursor pages only
  the topic its search ran on. An entry reference resolves only in the
  topic named.
- A search or a show runs on one topic. Searching several is several
  searches, which the query CLI may run.

## Listing the topics allowed

- A new capability, `list`, held by the identity and not per topic, lets
  an identity ask the query listener which topics it is allowed. It is
  given when the identity is added, and `Allow` and `Disallow` naming no
  topic give and take it, on an identity with no write topic. Only the
  operator gives it, explicitly: no command gives it by default.
- The query listener serves `list`, so an identity holding only `list`
  is admitted, and its list is empty.
- A list request carries `after`, the last topic id of the previous
  page, empty for the first. A page holds at most 64 topics, each with
  its id, name and capabilities, in id order, and says whether more
  follow. A topic allowed below `after` while a client pages is missed.
- The front sends its ACL server a list request whole, as it is small.
  The ACL server hashes it, reads `after` from it, checks `list` and
  builds the page from the registry it authorized with. It answers with
  a list voucher: the voucher's fields under a domain string of its own,
  then the page, under one tag.
- The worker checks a list voucher as any voucher, the client's `Mac`
  over the request's hash included, so the page answers the `after` the
  client sent. It answers with the page and reads no registry.

## Considered options

- Several topics in one search. Not done: scores of separate indexes do
  not compare, a cursor would carry a position per topic, and a voucher
  one topic.
- Naming the topic by name. Not done: a name changes with a rename and
  can be given again after a deletion, and the query worker, which does
  not read the control database, could not check a name against the
  voucher's topic id without the voucher carrying the name too.
- Capabilities per identity, applying to every topic it holds. Not done:
  the operator wanted `read` and `search` given and taken per topic.
- Allowing `write` per topic as well. Not done: a stream is keyed by its
  identity and path, and a collector never names a topic, so which topic
  a host writes still follows from its identity alone.
- `DeleteTopic` revoking every identity of the topic, as before. Not
  done: it would cut a reader off from its other topics.
- The ACL server answering a list request itself. Not done: it would
  need the connection-key root to MAC the answer, and could then forge
  any answer to any client.
- The query worker reading the registry to answer it. Not done: the
  worker would gain the control database, and read it apart from the
  read that authorized the request.
- A cap on allowances, so that a list fits one answer. Not done: the
  list pages instead.

## Consequences

- An agent's credential can serve several topics, and the operator
  changes which without issuing a new one.
- A collector's identity can no longer read or search the topic it
  writes: reading it takes an identity of its own.
- Every query request is 18 bytes longer, and the query CLI takes the
  topic's id on each call.
- The query front shares the worker between topics, then between
  identities within a topic, so an identity querying several topics gets
  a share in each.
- A write identity whose topic is deleted stays live and is denied; its
  name stays taken among live identities until it is revoked.

## Invariants

- A query request runs only on the topic its client named, and only if
  its identity is allowed that topic with the request's capability.
- An ingest request runs only on its identity's write topic.
- An identity has at most one topic it holds `write` on.
- An identity that holds `write` holds nothing else.

## Update, 2026-12-07

A list names no topic. A search's or a show's `QueryRequest` carries the
topic's id, 16 bytes; a list's leaves the field empty, and a list whose
topic field is not empty, or whose `after` is neither empty nor 16
bytes, is refused as invalid. The query CLI takes the topic's id for a
search or a show, and none for a list.

A page lists only the live topics the identity is allowed. An allowance
of an archived or deleted topic is left off, and counts toward neither
the topics of a page nor whether more follow: such a topic is denied
alike with one the registry does not hold, so listing it would tell the
client what a denial does not.

## Update, 2026-12-21

A search or a show may name no topic, leaving the topic field empty as a
list does, so that a query CLI whose identity is allowed one topic runs
without `--topic`. The ACL server then takes the identity's only allowed
topic: the one live topic it holds an allowance of, when exactly one of
the topics it holds an allowance of is live. An identity allowed no live
topic or several is denied as for a topic it may not use, with the same
message, and, as for a list, an allowance of an archived or deleted
topic counts for nothing. A client still learns what the threat model's
"Holder of a credential" states: whether its identity is allowed exactly
one live topic and, if it can name one, whether it is allowed another.
A field neither empty nor 16 bytes is authorized as naming no topic, and
refused as invalid in place of running or being denied; vouched for to
run, it can expire first and be answered unavailable, as any vouched
request can. The query CLI takes the topic from `--topic`, else from its
configuration's `topic`, and else names none. Names still never go on
the wire.

The ACL server, not the CLI, picks the topic: the CLI could find it only
by a list, which needs `list`, and only the operator gives that.

The voucher gains a byte saying whether the front named the topic. The
worker runs a request naming no topic only under a voucher saying the
front named none, so a front that names a topic to its ACL server for
such a request still gets no answer the worker MACs. A front learns,
from the voucher of a request naming no topic, the id of the identity's
only allowed topic, and from a denial voucher naming no topic that there
is none it may use for the request. A compromised ACL server, which
could already vouch for a search or a show on the topic its client
named even if the identity may not use it, can vouch for one naming no
topic on any topic it picks. That reaches only a client that names no
topic: one that names its topic, by `--topic` or its configuration's
`topic`, is still served only that topic.

The invariant "a query request runs only on the topic its client named"
now reads: a query request runs only on the topic its client named or,
if it named none, on its identity's only allowed topic, and only if its
identity is allowed that topic with the request's capability.

This amends the following; ADR 0001, ADR 0016 and ADR 0034 each carry
an update saying so.

- This record's "The voucher keeps its layout", and ADR 0034's: the
  voucher gains the byte above.
- This record's "An entry reference resolves only in the topic named":
  it resolves only in the topic the request runs on, the one named or,
  if none is, the identity's only allowed topic.
- This record's "a query request runs only on the topic its client
  named", in Invariants, as above, and ADR 0016's and ADR 0034's
  statements that a request runs only on the topic its client named.
- ADR 0001's "every search or show names the one topic it runs on by its
  id".
- ADR 0034's statement that a search or a show whose topic field is not
  16 bytes goes under a denial voucher naming no topic, and its invariant
  on what a worker MACs under one: `DENIED` also to a search or a show
  whose topic field is empty, and `INVALID` only to one whose topic
  field is neither empty nor 16 bytes.
