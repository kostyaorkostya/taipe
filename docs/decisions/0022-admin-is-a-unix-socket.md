# Admin is a Unix socket

Topics and identities are managed only through the admin socket, a Unix
socket on the server host. Whoever can open it holds every capability:
access to that host is the root of trust, and the socket's file
permissions are the access control. The socket carries the same messages
and RPC layer as the listeners, without Noise.

The socket manages the registry and nothing else. Reading or writing a
topic takes an identity, as for any other client.
[spec/registry.md](../spec/registry.md) states the changes it accepts.

## Considered options

- Network identities holding `admin`, for example for a web UI. Deferred,
  not refused: the `admin` capability exists for them. What else `admin`
  would allow, such as reading every topic, is decided then, and so is a
  capability to remove entries from a topic.
- Noise on the admin socket. The file permissions already decide who can
  connect.

## Consequences

- Managing topics and identities takes access to the server host.
- The admin CLI is the server's own binary, so it speaks the server's
  version of the protocol.
- The audit log names who made a change by the Unix user the socket's
  peer credentials give, not by an identity.

## Invariants

- Only the admin server serves the admin socket, and only it writes the
  control database
  ([ADR 0015](0015-one-writer-per-tree-coordinating-through-the-databases.md)).
- The admin server never holds the server's private key: the starter
  hands it the public half, for the credentials it issues.
- The server stores public keys only. `issue` prints the credential and
  does not keep the private key.
- A socket the starter binds is left to the starter's user alone.
