# Roots name their files by pattern

The collector knows no harness. A root's configuration names its harness
as a free string and gives the patterns of the files it collects, so that
onboarding a harness, or following one that moves its files, is an edit
of the collector's configuration and not a new collector on every agent
host. [spec/collector.md](../spec/collector.md#roots-and-streams) states
the rules, and each note under [harnesses/](../harnesses/claude-code.md)
gives the root to configure for its harness.

## Considered options

- A harness built into the collector that decides which files of a root
  it reads, and how. Each new harness, and each harness that changes its
  layout, would need a new collector on every agent host.

## Consequences

- A harness's files can be collected before the server has a parser for
  it: its entries are stored and yield no docs until one exists
  ([spec/index.md](../spec/index.md)).
- A pattern that does not suit its harness is the operator's mistake.
  The collector checks only that patterns parse, not that they suit the
  harness.
