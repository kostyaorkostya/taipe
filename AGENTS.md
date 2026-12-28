# Agents

taipe's wire protocols and on-disk storage formats are live v1 contracts,
with deployed wire peers and on-disk databases. Do not break them without
explicit operator approval.

- Wire protocols (Noise handshake, framing, MACs, sealed cursors, and the
  protobuf messages under `proto/`), the data directory layout
  (`FORMAT = 1`), SQLite schemas (`control.db`, `log.db`, `index.db`), and
  backup and archive file formats are v1. Breaking changes to any of them
  are disallowed without explicit operator approval, a version bump, and a
  migration plan.
- Backward-compatible protobuf additions are allowed and must pass
  `buf breaking --against proto/v1.binpb` (`buf.yaml`, `WIRE_JSON`).
- Internal Rust APIs, the conformance suites, and non-persisted channel
  and metrics page layouts remain free to change in place.
- `docs/overview.md` and `docs/spec/` are the contract. When a change alters
  an invariant, a format or a protocol rule they state, update them in the
  same change. A change of tuning or of how the code does something touches
  no doc.
- Name things as `GLOSSARY.md` does. Before a change that makes or reverses
  a design decision, adds a term, or contradicts a record in
  `docs/decisions/`, load the `design-docs` skill.

## Writing code

- A new free function or constant belongs to the type or trait whose
  concept it is, unless it truly stands alone.
- Use `dyn` at contract boundaries, such as a role and its storage or the
  channel client it calls through; use generics where a call is hot or the
  type stays local. Containers, `Fn` and `impl Iterator` parameters are
  fine anywhere.
- Protocols and file formats are sans-io: a state machine takes bytes and
  returns what to send or what a frame means, and a thin driver does the
  I/O and the waiting.
- Take the time and randomness as inputs, a clock and a source of random
  bytes, rather than reading them where they are used.
- No accidental complexity and no hedging. Do not build for a future the
  design does not name, and do not write code for the case where an
  invariant the design states is broken: rely on the invariant, and test
  that it holds.

## Checking a change's tests

Before reporting a change that touches Rust code, check it against its base,
the revision it was started from (`@-` for a single change):

- `scripts/diff-coverage.sh -r BASE` lists the changed lines holding code no
  test runs, as `path:line:column`; most are the `Err` side of a `?` or a
  `match`. It exits 1 when it lists any.
- `jj diff --git --from BASE > /tmp/change.diff`, then
  `cargo mutants --in-diff /tmp/change.diff` lists in
  `mutants.out/missed.txt` the mutants of the changed code that no test
  catches: code that runs, but whose result no test checks.

  Each mutant runs the whole workspace's tests, about a minute. Count them
  first with `--list`, start the run as a background job and keep working
  rather than wait on it. When a run would take more than a couple of
  minutes, narrow it with `--file` or `-F` to the code that changed
  meaningfully, and name in the report what was left out.

For each line or mutant listed, add a test, or give the reason it needs none
in the report: an equivalent mutant, or an error path no test can reach
without faking the platform. A test that runs the code without asserting
what it does is not an answer.
