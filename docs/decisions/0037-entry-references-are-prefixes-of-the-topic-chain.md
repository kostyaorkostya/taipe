# An entry reference is a prefix of the topic chain at its entry

The query CLI named an entry by its LSN and the topic chain at it, 64 hex
digits, and agents build on whatever the CLI prints, so every agent could
come to depend on the server's LSNs. An entry reference is now a
prefix of the topic chain at its entry alone, written in the letters `z`
to `k` for the hex digits 0 to f, as jj writes change ids. The server
prints the shortest prefix that names one entry the index holds docs for,
at least 8 letters, and takes any prefix of it back, resolving it in the
index; `show` then checks the entry against the log's topic chain at its
LSN, as before.
[spec/search.md](../spec/search.md#entry-references) states how a
reference is printed and resolves, and [spec/index.md](../spec/index.md)
what the index keeps for it.

## Considered options

- The LSN with the topic chain, as before. Not done: it prints the LSN,
  which only the server needs, and 64 digits where a few name the entry.
- Hex digits. Not done: session handles are hex digits, and a reference
  in letters of its own cannot be taken for a handle, nor a handle for a
  reference.
- An index on the whole topic chain. Not done: the operator chose an
  index on its first 4 bytes, the 8 letters printed at least, which takes
  about a third of the bytes per entry that an index on the whole chain
  takes.

## Consequences

- A reference is a name for the present, as a short jj change id is. A
  prefix that names one entry can come to name more as the topic
  grows, and is then refused as ambiguous, with some of the entries it
  names; a reference may print longer later than earlier.
- A reference no longer carries an LSN to check, so "never another entry"
  becomes a bound
  ([ADR 0003](0003-rolled-back-commits-and-the-topic-chain.md)): `show`
  answers only with an entry the log holds with a topic chain that begins
  with the reference; after a rollback, a reference to a rolled-back entry
  is stale unless the topic chain of an entry stored after the rollback
  begins with the same letters, and then names that entry once the index
  has folded it.
- The seed and the entries without docs never match a reference: there is
  nothing of them to show, and counting them would make a reference
  ambiguous for no reason an agent could see.
- A reference the index does not resolve is refused as not indexed when
  the log holds, past the index's position, an entry whose topic chain
  begins with it or more entries than `show` reads there, as during a
  rebuild, and as stale otherwise. Telling the two apart reads the log
  past the position, a bounded number of entries.
- What a reference encodes is not secret from a reader of its topic:
  references are about dependence, not secrecy.
- `read` lets an identity list its topic's entries by reference prefix,
  the entries an ambiguous prefix names included, without `search`: a
  reference no longer has to come from a search. The operator chose to
  state this rather than make `show` of a prefix need `search`
  ([threat-model.md](../threat-model.md)).
