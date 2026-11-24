---
name: design-docs
description: Where taipe's design is written down and when a change must touch it - GLOSSARY.md, docs/overview.md, docs/spec/, docs/decisions/ (ADRs), docs/threat-model.md, docs/operations.md. Use before a change that alters an invariant, a wire or storage format, a term, or a design decision, and before writing or editing any of those files.
---

# Design docs

Each kind of statement has one home. Put it there and link it from
elsewhere; a statement made twice is one of them going stale.

| Question | File |
|---|---|
| What is this thing called? | `GLOSSARY.md` |
| What are the parts, and what must never break? | `docs/overview.md` |
| What must an implementation do? | `docs/spec/<contract>.md` |
| Why this way and not the obvious other way? | `docs/decisions/NNNN-slug.md` |
| Who attacks what, and what is not defended? | `docs/threat-model.md` |
| What does the operator configure and see? | `docs/operations.md` |
| What does a third-party log format look like? | `docs/harnesses/<harness>.md` |
| How does the code do it, and how is it tuned? | the code and its commit messages |

## Before a change

Read the glossary, the spec file of the contract being changed, and the
decision records it links. A change that contradicts a record says so in
its report ("contradicts ADR 0007, because ...") and amends the record; it
does not override it silently.

## What a change touches

- An invariant, a byte layout, a protocol constant, an error outcome or a
  rule of a contract changes: the spec file, in the same change. Message
  fields and their rules belong to the `.proto` comments, tables and
  columns to the schema; the spec defers to them by path.
- A decision is made or reversed: a decision record, if it passes the bar
  below.
- A new term, or a term used in a new sense: `GLOSSARY.md`.
- A configuration key, default, report or exit status changes:
  `docs/operations.md`.
- Tuning, a measured cost, a cache size, scheduling detail, a refactor: no
  doc. The reason goes in the commit message, or in a comment when it is a
  footgun (see the `code-comments` skill).

## Spec files

State the rule, precisely, in the glossary's terms. No rationale beyond a
clause: link the record. No Rust or SQL quoted from the code: name the
item and its file. Where the code and a spec file disagree, one of them
has a bug; find out which before editing either.

## Decision records

Write one only when all three hold:

1. Hard to reverse: changing it later costs real work.
2. Surprising without context: a reader would ask why it is this way.
3. A real trade-off: there was an alternative, and it lost for a reason.

Format, in `docs/decisions/NNNN-slug.md`, numbered after the highest
existing one:

```md
# {Short title of the decision}

{1-3 sentences: the context, what was decided, and why.}

## Considered options
## Consequences
## Invariants
## References
```

Every section but the first paragraph is optional; one paragraph is a
valid record. Give a rejected option only with the reason it lost, and
only a reason the operator or the evidence gave: do not invent one. A
decision not to do something is a record like any other.

Records are not rewritten when a decision changes. Append a section
`## Update, YYYY-MM-DD` saying what changed and why, so the earlier
reasoning stays readable. Fixing an error of fact or a term is an edit.

## Glossary

One or two sentences saying what the term is, with no implementation
detail, constants or rationale. List rejected synonyms under `_Avoid_`;
a naming conflict is settled there and in the definitions, not recorded
as history. Record one under "Flagged ambiguities" only where a competing
meaning is still live outside the glossary, such as a word a command
line, a crate or a third party spells differently, and ask the operator
before adding it. Do not coin a term in passing: if a concept has no
name, ask the operator.

A spec that defines a format may define terms scoped to it, in a section
of its own that says where they hold. Such a term may reuse a glossary
word in another sense only if that word's glossary entry points to the
spec. A term used across specs, or by the operator outside the format,
belongs to the glossary.

## Writing

Plain declarative sentences in the glossary's vocabulary. Before adding a
sentence, apply the no-op test: if removing it would change no reader's
behaviour, leave it out.
