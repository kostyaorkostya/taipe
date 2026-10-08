---
name: code-comments
description: Rules for writing code comments and doc comments in this repo (Rust, protobuf, shell, TOML). Use before adding, editing, or reviewing any comment or doc comment.
---

# Code comments

The governing rule, from Ousterhout, *A Philosophy of Software Design*, ch. 13:
**comments should describe things that aren't obvious from the code.**
Kernighan & Pike, *The Practice of Programming* §1.6, give the short form:
don't belabor the obvious; don't comment bad code, rewrite it; don't
contradict the code; clarity, don't confuse.

## Default: don't write one

A comment costs every future reader, drifts from the code without failing a
build, and has to be maintained. Deleting one costs nothing. So the bar for
adding a comment is high and the bar for removing one is low.

Before writing a comment, try in order:

1. A better name for the item, variable, or parameter.
2. A type that encodes the invariant.
3. A smaller function whose name says what the block does.
4. An assertion or test that states the constraint executably.

Write a comment only when one of these holds:

- It is a doc comment on a public item, and the signature alone is not enough
  to use it correctly.
- It records a non-obvious *why*: a workaround, an invariant, an ordering
  constraint, a reference to an external spec or bug, something the next
  reader will break if they don't know it.

When editing existing code, remove comments that restate the code or have gone
stale. Never add comments describing the change itself ("now uses X",
"previously Y", "fixed Z"); that belongs in the commit message.

## Content

- **BLUF.** The first sentence carries the whole point. A reader who stops
  after it should be able to use the item or avoid the footgun. Detail, if any,
  follows.
- **Don't re-explain the implementation.** The code says *how*. A doc comment
  says what the item is and the contract for using it; an inline comment says
  why the code is not the obvious thing.
- **Don't enumerate callers.** No "used by X and Y", "called from the Z
  handler", or descriptions of how clients use it. That rots the moment a
  caller changes and is answerable by find-references.
- **Brief.** For a type or function, say just enough for someone to use it:
  what it represents or does, plus preconditions, failure modes, and side
  effects that aren't obvious from the signature. Don't restate parameter or
  return types the signature already shows.
- **Use existing terminology; don't coin new terms.** Name things the way
  the code, the protos, and `docs/design.md` already name them. Don't add
  synonyms for an existing concept (e.g. "message" vs "envelope" vs "packet"
  for the same thing), and don't invent a new term, abbreviation, or metaphor
  for a concept. If no term exists and one is needed, stop and ask the
  operator instead of introducing one in a comment.

## Prose: no Claude-isms

Write like a terse senior engineer, not an assistant. Avoid:

- Filler openers: "This function...", "This struct represents...", "Note
  that", "It's important to note", "Basically", "Simply".
- Inflated vocabulary: "robust", "comprehensive", "seamlessly", "leverages",
  "ensures", "facilitates", "powerful", "elegant", "crucial".
- Narration and first person: "Here we...", "We need to...", "Let's...".
- Hedging: "should probably", "might potentially", "in most cases" without
  saying which cases.
- Decorative structure: bold, emoji, rule-of-three lists, em-dash chains,
  headings inside short comments.
- Restating the obvious: `// increment counter` above `counter += 1`.

## Language style

Follow the language's own doc conventions for form. They govern *how* a
comment is written, not *whether*: where a guide says every item must have a
comment, the "don't write one" rule above still wins.

### Rust

Sources: [rustdoc: How to write documentation][rustdoc],
[RFC 1574][rfc1574], [API Guidelines: Documentation][api-doc].

- `///` for items, `//!` only for crate and module docs. No `/* */` or
  `/** */`.
- First paragraph is a one-line summary; rustdoc shows it in module listings
  and search. Third person present: "Returns the...", not "Return the..." or
  "This function returns...".
- Standard section headings, only when they apply: `# Errors` for functions
  returning `Result`, `# Panics` for reachable panics, `# Safety` for every
  `unsafe fn` and unsafe trait (required, not optional).
- `// SAFETY:` comment on every `unsafe` block, stating why the invariants
  hold.
- Link items with intra-doc links: ``[`Foo`]``, ``[`Foo::bar`]``.
- Backtick code identifiers and literals.

[rustdoc]: https://doc.rust-lang.org/rustdoc/how-to-write-documentation.html
[rfc1574]: https://rust-lang.github.io/rfcs/1574-more-api-documentation-conventions.html
[api-doc]: https://rust-lang.github.io/api-guidelines/documentation.html

### Protobuf

Source: [AIP-192][aip192]; buf attaches leading comments to descriptors and
generated code.

- Leading `//` comments only. No trailing or detached comments.
- First sentence omits the subject, third person present: "Identifies the
  peer that...", not "This field identifies...".
- Backtick field names, method names, and literals. Absolute `https` URLs.
- No headings, tables, raw HTML, or ASCII diagrams.
- Document wire-level semantics callers can't infer: units, ranges, what an
  unset field means, compatibility constraints.

[aip192]: https://google.aip.dev/192

### Shell

Source: [Google Shell Style Guide: Comments][shell].

- `#` comments. A file header is one line under the shebang saying what the
  script does, only if the filename doesn't already say it.
- Function header comments only for non-obvious functions. When present, use
  the guide's form: description, then `Globals:`, `Arguments:`, `Outputs:`,
  `Returns:` as applicable.

[shell]: https://google.github.io/styleguide/shellguide.html#comments

### TOML / config

- `#` comments, only for values whose reason isn't obvious: a pinned version,
  a disabled lint, a workaround. Say why, and link the issue if there is one.

## Examples

Bad:

```rust
/// This function is used to parse the envelope. It takes a byte slice and
/// returns a Result. It's called by the server handler and the CLI.
/// First it checks the header, then it decodes the body using prost.
pub fn parse(buf: &[u8]) -> Result<Envelope, Error>
```

Good:

```rust
/// Decodes a length-prefixed [`Envelope`] from the front of `buf`.
///
/// # Errors
///
/// Returns [`Error::Truncated`] if `buf` holds less than one full frame.
pub fn parse(buf: &[u8]) -> Result<Envelope, Error>
```

Inline, good (a *why* the code can't express):

```rust
// SAFETY: `fd` came from `listenfd` and is owned by this process for its lifetime.
let sock = unsafe { TcpListener::from_raw_fd(fd) };
```
