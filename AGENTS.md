# Agents

taipe is pre-release: no database, wire peer or API consumer exists outside
this repository. Make breaking changes directly.

- Edit the SQLite schema in place, keeping its version at 1. No migrations,
  no compatibility shims, no fallbacks for old data.
- The same goes for protobuf messages, Rust APIs and the conformance suites.
- `docs/overview.md` and `docs/spec/` are the contract. When a change alters
  an invariant, a format or a protocol rule they state, update them in the
  same change. A change of tuning or of how the code does something touches
  no doc.
- Name things as `GLOSSARY.md` does. Before a change that makes or reverses
  a design decision, adds a term, or contradicts a record in
  `docs/decisions/`, load the `design-docs` skill.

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
