# Agents

taipe is pre-release: no database, wire peer or API consumer exists outside
this repository. Make breaking changes directly.

- Edit the SQLite schema in place, keeping its version at 1. No migrations,
  no compatibility shims, no fallbacks for old data.
- The same goes for protobuf messages, Rust APIs and the conformance suites.
- `docs/design.md` is the contract. When a change alters it, update it in
  the same change.
