---
name: taipe
description: Searches and reads the session logs of AI coding agents that taipe keeps (prompts, responses, tool calls, tool output and thinking) with the taipe command. Use to find how an earlier session solved a problem, an error or a command's output seen before, or what was said about a subject, and to read a past session back.
compatibility: Requires the taipe binary, with the configuration and credential the operator gives this host.
---

# Searching session logs with taipe

taipe keeps the session logs that AI coding agents write, in topics. The
`taipe` command searches a topic and reads it back. A search returns hits:
each is a doc (a prompt, a response, a tool call, a tool output, thinking
or other) with a reference to the entry of the log it came from.

## Topics

Commands need no topic when you may use one topic alone, or when the
configuration names one. Otherwise, before the command, give `--topic` and
the id the operator gave you:

```sh
taipe --topic 00112233445566778899aabbccddeeff search 'connection refused'
```

Here `00112233445566778899aabbccddeeff` stands for that id.

## Searching

A doc is a hit when it holds every term, ignoring case, as `grep -F -i`
would find it. A term is searched as written, with no syntax: quote one
that holds spaces. `search` requires at least one term (use `sessions` or
`session` to browse without terms); a term under three characters only
narrows what longer terms found, and `search` with no terms or only short
terms is refused locally on the command line (exit 2). A term that starts
with a dash goes after `-e`.

```sh
taipe search 'connection refused' zigbuild
taipe search -e --no-verify commit
taipe search panic --not test --since 7d
taipe search timeout --kind tool_output --tool Bash --until 2026-11-09
taipe search migration --order newest --collapse --limit 10
```

- `--not` leaves out docs that hold a term.
- `--since` and `--until` take a while ago, such as `90m`, `2h` or `7d`, or
  a time such as `2026-11-09` or `2026-11-09T14:30Z`, in UTC unless it
  names an offset.
- `--kind` takes `prompt`, `response`, `tool_call`, `tool_output`,
  `thinking` or `other`; `--tool` a tool's name, such as `Bash`.
- `--order` takes `relevance`, the default, `newest` or `oldest`.
- `--collapse` gives one hit per main session, and keeps each doc that has
  no session as a hit of its own.
- `--limit` gives the hits per page: 20 unless given, at most 40.

Each command takes `--help`, which lists all its flags:

```sh
taipe search --help
```

## Reading what a hit names

Each hit of a search prints its number and its entry reference (under
`session`, the reference alone), then a line with the doc's kind, its tool,
its session handle and its time, then its text with each match between
`[[` and `]]`. Pass the reference to `show`, and the
handle to `session`, as printed or shortened to any start of it:

```sh
taipe show zyxwvuts
taipe show zyxwvuts -C 10
taipe show zyxwvuts -B 1 -A 5
taipe session 0d54d8fc
taipe session 0d54d8fc --kind prompt
taipe sessions --since 2d
taipe search deploy --session 0d54d8fc
```

Here `zyxwvuts` stands for a reference and `0d54d8fc` for a handle that a
hit printed.

- `show` prints the entry with the entries around it in its file. It asks
  for 3 on each side unless given, at most 10, and may print fewer. `-B`
  gives those before, `-A` those after, `-C` both.
- `session` lists the docs of a session and of the sessions started within
  it, oldest first.
- `sessions` lists main sessions, newest first, each by its handle with
  its newest doc. It lists each doc that has no session on its own, by its
  entry reference in place of a handle: pass that to `show`.
- `--session` keeps a search to a session and the sessions started within
  it.

A start of a reference or a handle that more than one begins with is
refused by the server (exit 1) with commands that each name one of them:
run the one you want, or give a longer start.

## Pages

A page that has a next one ends with `-- next: ` and the command that gives
it. Every command taipe prints, outside `--help`, starts with the name you
ran taipe by, without its directory, and runs as printed where the shell
finds taipe by that name. If you ran it by a path, such as `./taipe`, put
that path in place of the first word. `--json` prints JSON Lines, one JSON
object on each line:

```sh
taipe search 'connection refused' --json
```

## Your own session

taipe may keep the session logs of this very session, so its docs can show
among your hits. To leave a session out, pass the handle one of its hits
printed to `--not-session`:

```sh
taipe search 'connection refused' --not-session 0d54d8fc
```

## When a command fails

taipe exits 0 with an answer, even one without hits, 2 for a command-line
error, and 1 when a request gets no answer.

- Command-line errors (exit 2) are refused locally before reading
  configuration or connecting: for example, `search` with no terms or only
  short terms, an invalid flag, or a value in the wrong form. They always
  print plain text on standard error, even under `--json`.
- Server refusals and connection failures (exit 1) carry a reason, such as
  `ambiguous`, `stale`, `not_indexed`, `denied`, `deadline` (a search past
  its search budget, or another request past its deadline), `busy`,
  `unavailable`, or `connection`. They print a message on standard error
  saying what happened and what to do next, ending with the command to run
  when there is one, or with the commands offered for an ambiguous start.
  Under `--json` they print instead a JSON object on standard output, with
  the reason in `refused` and the message in `message`.
- Local failures to read the configuration or credential, resolve the
  server's name, narrow itself, or write the answer also exit 1 and print
  plain text on standard error, even under `--json`. When taipe cannot read
  its configuration or its credential, or says to report a failure, tell
  the operator.
