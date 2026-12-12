# Search is substring match, and the index only proposes

Agents search for partial identifiers, the middle of camelCase names, paths
and phrases with spaces, so a term matches as `grep -F -i` does: a
case-insensitive substring of a doc's text. The SQLite index is one FTS5
`trigram` table with `detail=none`, used only to propose candidates; Rust
takes candidates and checks each that passes the filters for the terms
themselves, ranks and cuts snippets.
The index then costs a fifth of a positional one, and the SQLite
implementation returns exactly the pages the index-free reference,
`GrepSearch`, does. [spec/search.md](../spec/search.md) states the rules.

## Considered options

- A word index (`unicode61`) ranked by FTS5's `bm25()`. Not built. It is
  not ruled out as another kind of term beside substrings, should
  substring ranking prove weak.
- A trigram index with positions. FTS5 could then take whole terms and
  rank, but the index grows with each doc's length rather than with its
  distinct trigrams: on the local transcripts, 26.2 MB against 5.3 MB for
  9.8 MB of text.
- A content table with FTS5's `snippet()`. The table is contentless-delete,
  with the text in the docs table, and `snippet()` returns NULL on a
  contentless table, which is why Lobsters' search shows no snippets.
  Snippets come from one Rust function that both implementations share.
- Passing terms to FTS5 as query syntax. Agents search for `error: ENOENT`,
  `/etc/hosts` and `--no-verify`: unquoted, FTS5 reads the first as a
  column filter and rejects the other two as syntax errors, and a lowercase
  `and` is matched as a word.
- Folding case with `char::to_lowercase`. It folds differently from FTS5's
  trigram tokenizer, so Rust would find docs that the index never proposed.
- Sorting the time orders by arrival. A collector that first starts on a
  host with weeks of transcripts sends every old entry at once, so
  `Newest` and `Oldest` sort by when the event happened.

## Consequences

- FTS5 can neither take a term longer than a trigram nor rank: `bm25()`
  reads term frequencies that a contentless table without positions does
  not have. Search splits terms into trigrams and computes BM25 in Rust,
  over the candidates that matched.
- A term under three characters cannot use the index. It only narrows what
  longer terms found, and a query whose terms are all that short is
  refused.
- Every candidate a search takes that passes its filters has its text
  read, and checked if it reads back. On the local transcripts the
  candidates for `error` were 774 docs, of which 773 matched, so checking
  costs about as much as the result.
- A doc's text is not capped beyond the line ceiling: the index costs
  about half the text it covers.
- On a contentless table FTS5's `integrity-check` checks only the index's
  own structure, so tests compare the FTS5 table with the docs directly.

## Invariants

- The FTS5 table is updated in the same transaction as the docs rows it
  covers, by the one code path that writes them. Lobsters' index sync lived
  in application hooks that their bulk load skipped.

## References

- SQLite FTS5: https://sqlite.org/fts5.html
- Regular expression matching with a trigram index (Google Code Search):
  https://swtch.com/~rsc/regexp/regexp4.html
- Lobsters on SQLite:
  https://lobste.rs/s/ko1ji1/lobste_rs_is_now_running_on_sqlite
