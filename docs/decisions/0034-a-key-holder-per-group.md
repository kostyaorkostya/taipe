# A key holder per group

Each group has a key holder: a process that holds the server's private
keys, serves its front alone and calls no process. It is a process of its
own, not a part of the ACL server, because the keys must not sit in a
process that a front reaches through `Authorize` and that reads SQLite.

[spec/processes.md](../spec/processes.md) states what the key holder holds
and how it starts and stops, and [the threat model](../threat-model.md)
what a compromised one gives.

## Considered options

- The keys in the ACL server, which is such a process.
- One key holder for both groups. As with the ACL servers
  ([ADR 0016](0016-authorize-every-request-and-fail-closed.md)), the two
  groups' restarts would be coupled, and one service would reach the
  other.
- The key holder calling the ACL server. It would need channels to more
  than one process, a blocking client and a rule that keeps calls between
  processes acyclic.

## Consequences

- Outside restore mode a group is four processes, and they restart
  together ([ADR 0023](0023-front-worker-split.md)).
- The fronts still hold the server's keys too and run the handshake; the
  key holder answers no request.

## Invariants

- The key holder has no channel but its control channel and the one to
  its front, and on that one it answers and never calls.
