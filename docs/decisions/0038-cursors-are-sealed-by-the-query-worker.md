# Cursors are sealed by the query worker

A cursor was the server's position in the clear, which the query CLI
wrapped with a fingerprint of the search and the first page's time range.
A client could read it and edit it, and agents build on whatever the CLI
prints. The query worker now seals each cursor with XChaCha20-Poly1305
under a key it draws when it starts and holds in memory alone, with a
hash of the search the cursor pages as the associated data, so that only
the server reads a cursor and it pages only the search that made it. The
plaintext holds the first page's time range, so later pages keep it.
[spec/wire.md](../spec/wire.md#cursors) gives the bytes, and
[spec/search.md](../spec/search.md#pages-and-cursors) the rules.

## Considered options

- The CLI's fingerprint, as before. Not done: a client can rewrite it.
- A plaintext cursor under a MAC. Not done: a client can still read it
  and come to depend on its layout.
- A key the starter draws and hands the worker, as it hands the voucher
  key. Not done: the starter would hold the key too, where the worker
  needs no other process to have it.
- Resolving the search's sessions in the worker before the search runs,
  to build the associated data there. Not done: resolving and searching
  would then read the index in two transactions, where `Search` now
  resolves, opens the cursor and plans in one, through a seal it is given.

## Consequences

- A cursor holds only the first 8 bytes of the topic chain at its LSN,
  which is enough to tell that the index was rewound past it: the seal
  already refuses a cursor that was changed.
- Every sealed cursor has one length, 94 bytes, whatever its order and
  whether its first page had a time range.
- Any restart of the query group draws a new key, and makes every cursor
  sealed before it stale. There is no version byte: no cursor outlives the
  build that sealed it.
- The associated data takes the terms as a multiset and every other list
  as a set, and the sessions as the handles they resolve to. So a cursor
  pages on under another limit, terms or a list in another order, or a
  longer start of the same session; terms in any order rank the same.
- A request carries a cursor or a time range, not both, and the CLI
  refuses `--cursor` with `--since` or `--until`, exit 2. Its next-page
  command carries no time flags.
- Exit statuses keep their rule, and these cases move under it:
  - a cursor from another search is refused by the server as stale, exit
    1, where the CLI refused it, exit 2;
  - a cursor edited while it is still base64url of 1 to 128 bytes is
    refused as stale, exit 1, where it exited 2 for an edit of the CLI's
    own bytes, 1 for one the server refused, and 0 for one that paged from
    the edited place or time range;
  - a cursor from before a worker restart, which paged on, is stale, exit
    1;
  - terms, excluded terms, sessions, excluded sessions or tools given in
    another order, an item other than a term or a kind given twice, and
    another start of the same session page on, where the CLI refused them,
    exit 2;
  - `--cursor` with `--since` or `--until` is refused, exit 2, where it
    paged if the flags were the first page's and was refused, exit 2, if
    not.
- A search refused as ambiguous on the start of one session handle,
  while it carries a cursor, marks the sessions offered under which the
  cursor pages on, so the agent can keep its first page's time range.
- The query service still keeps nothing between requests
  ([ADR 0011](0011-stateless-query-service-with-checked-references.md)):
  the key is the worker's, not a request's.
