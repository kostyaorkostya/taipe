# pi session-log fixtures

Synthetic session logs written by the real `pi` coding agent talking to a
scripted fake model. No real model, no secrets.

## Harness

- Package: `@earendil-works/pi-coding-agent` **1.7.0** (repo
  `github.com/earendil-works/pi`, formerly `badlogic/pi-mono` /
  `@mariozechner/pi-coding-agent`, which is deprecated on npm).
- Install: `npm install --prefix DIR @earendil-works/pi-coding-agent@1.7.0`;
  the executable is `DIR/node_modules/.bin/pi`.
- 1.7.0 was the newest version the npm proxy served on 2026-12-15; the newest
  GitHub tag was v1.10.0. `session-manager.ts` and `session-format.md` do not
  differ between the two tags in anything that touches the file format.

## Run

    ./generate.sh PATH_TO_PI OUT_DIR

Needs `bash`, `python3` and `node` (for pi). It

1. starts `fake_model.py` on a free 127.0.0.1 port (OpenAI chat-completions,
   SSE streaming),
2. creates `OUT_DIR/agent` and points pi at it with `PI_CODING_AGENT_DIR`
   (`models.json` with the loopback provider `taipe-fake`, `settings.json`
   with `compaction.keepRecentTokens: 1` so a tiny session can be compacted,
   `agents/worker.md` for the subagent example extension),
3. runs every scenario, each in its own working directory under
   `/tmp/taipe-sample-work` (override with `TAIPE_SAMPLE_WORK`), and
4. stops the server.

`OUT_DIR/agent/sessions/` is the session store exactly as pi wrote it.
`auth.json` and `models-store.json` are empty files pi creates itself.

Files: `fake_model.py` (the model), `rpc_drive.py` (drives `pi --mode rpc`
over stdin/stdout), `taipe_branch_ext.ts` (a pi extension with the command
`/taipe-branch`, which calls `ctx.navigateTree()`; pi has no RPC command for
in-file tree navigation).

## Scenarios

One session directory per scenario, named after the scenario's cwd
(`--<work-dir>-<scenario>--`).

| Marker | cwd | How | What it shows |
| --- | --- | --- | --- |
| `TAIPE_PLAIN` | `plain` | `pi -p` | header, `model_change`, `thinking_level_change`, system message, user prompt, one assistant message with a thinking block and a text block |
| `TAIPE_TOOLS` | `tools` | `pi -p` | one assistant message with thinking, text and two `toolCall` blocks (`bash` `echo taipe-tool-output`, `read` of a missing file), two `toolResult` messages (the second `isError: true`), final assistant prose |
| `TAIPE_RESUME` | `tools` | `pi --continue -p` | a second user prompt and assistant reply appended to the TAIPE_TOOLS file |
| `TAIPE_SUBAGENT` | `subagent` | `pi -p -e <pkg>/examples/extensions/subagent/index.ts` | the example subagent extension: a `subagent` tool call; the child runs as `pi --mode json -p --no-session`, so it has no file of its own, and its whole transcript is in the parent's `toolResult.details.results[0].messages` |
| `TAIPE_BRANCH` | `branch` | `pi --mode rpc -e taipe_branch_ext.ts` | three branches in one file from the first assistant entry: A (linear), B (plain navigation: only the `parentId` of the new prompt shows it), C (navigation with a summary: a `branch_summary` entry) |
| `TAIPE_EXTRAS` | `extras` | `pi --mode rpc` | `session_info` (name), a `bashExecution` message (user shell command), a `thinking_level_change`, a `compaction` entry, then `clone`: a second file whose header has `parentSession` and which repeats the first file's entries with the same ids |

The fake model answers the compaction and branch-summary requests (their user
message starts with `<conversation>`) with a fixed summary.

## What varies per run

- Session ids (UUIDv7) and the file names built from them and from the start
  time; entry ids (8 hex characters); `parentId`, `firstKeptEntryId`, `fromId`
  and `targetId`, which refer to them.
- Every timestamp: the ISO `timestamp` of each entry, the millisecond
  `message.timestamp`, and `durationMs`.
- Paths: the work dir appears in the session directory names, in the header
  `cwd`, in the system message's `cwd` section, in the failed `read` result,
  and (with OUT_DIR) in the clone's `parentSession`. The system message also
  names the install path of pi's docs.
- No hostname or user name is written. Tool-call ids
  (`call_taipe_<tool>_<n>`), `responseId` (`chatcmpl-taipe`) and usage numbers
  come from the fake model and are fixed.

`root/` here was generated on Linux with pi 1.7.0 and Node from the dev VM.

## What is committed

`root/` is the `sessions` directory of pi's agent directory of one run,
whole: one directory per working directory, one file per session.

## Upstream text and licence

The files hold text of pi itself, such as its system prompt and tool
descriptions. That text is the upstream's, under the MIT licence (Copyright (c) 2026 Earendil Inc.), and
not under taipe's licence. The licence text is `../licenses/pi-LICENSE`.
