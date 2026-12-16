# Codex CLI session fixture

Session store written by the OpenAI Codex CLI talking to a scripted fake model.
All content is synthetic; no real model, account or credential was involved.

## Harness

- `codex-cli 0.177.4` (tag `rust-v0.177.4` of github.com/openai/codex, released 2026-12-12).
- Binary: `bin/codex` from the release asset
  `https://github.com/openai/codex/releases/download/rust-v0.177.4/codex-package-x86_64-unknown-linux-musl.tar.gz`
  (sha256 of the archive `5723c51c71532ed4b14f842a1378b1662ec893164613f639aa61a6bdb13248e9`,
  of `bin/codex` `3a06dba71debee8e224a2456767df20081b94478eae5341af05a8ba5f132885f`).

## Regenerating

    ./generate.sh /path/to/codex /path/to/empty/out

`generate.sh` starts `fake_model.py` on a free loopback port, sets `CODEX_HOME` to the
output directory, points a custom model provider (`wire_api = "responses"`) at the fake
server with `-c` overrides, runs the scenarios with `codex exec`, and stops the server.
It needs `python3` and `bash`. Environment knobs: `TAIPE_CODEX_SANDBOX` (default
`read-only`), `TAIPE_SAMPLE_WORK` (default `/tmp/taipe-sample-work`), `TAIPE_REQUEST_LOG`.

`fake_model.py` answers `POST …/responses` with a Responses API SSE stream. It keeps no
state: the scenario is the marker in the latest user message that carries one (the first
user message of a fresh session), the turn is the number of tool outputs after it.

## Scenarios

| Marker | Run | What the model does |
| --- | --- | --- |
| `TAIPE_PLAIN` | `codex exec` | one model turn: reasoning summary, final prose; no tools |
| `TAIPE_TOOLS` | `codex exec` | turn 0: reasoning, commentary prose, `exec_command` `echo taipe-tool-output`, and a call to the nonexistent function `taipe_missing_tool` (fails with `unsupported call`); turn 1: final prose |
| `TAIPE_SUBAGENT` | `codex exec` | parent: reasoning, `multi_agent_v1.spawn_agent`, then `wait_agent`, then final prose. The child (marker `TAIPE_CHILD` in its prompt) gets its own rollout file: reasoning, `exec_command` `echo taipe-child-output`, final prose |
| `TAIPE_RESUME` | `codex exec resume <TAIPE_TOOLS id>` | a second prompt answered by prose; appended to the `TAIPE_TOOLS` rollout file |

All four worked. One caveat about the committed `root/`: it was generated on a host
without unprivileged user namespaces, so Codex's bubblewrap sandbox could not start and
the output of both `echo` commands is the bwrap error text (`Process exited with code 1`),
not `taipe-tool-output` / `taipe-child-output`. On a host where bubblewrap works the same
script yields the echoed text and exit code 0.

## What is committed

`root/` is `CODEX_HOME/sessions` of one run: four rollout files under
`YYYY/MM/DD/`, one per session (plain, tools then resumed, the subagent's
parent, the subagent). Nothing else of `CODEX_HOME` is kept: the SQLite
files beside the sessions are projections, and the rest is installation
state.

The shell tool's outputs in these rollouts are `bwrap: No permissions…`
errors: the machine that made them has no user namespaces. Regenerating on
a normal host gives real outputs.

## Upstream text and licence

The files hold text of Codex itself, such as its system prompt and tool
descriptions. That text is the upstream's, under Apache-2.0 (Copyright 2025 OpenAI), and
not under taipe's licence. The licence text is `../licenses/codex-LICENSE` and `../licenses/codex-NOTICE`.

## Values that vary per run

- Thread, session, turn, window and item ids minted by the harness (UUIDv7, and
  `msg_<uuid>` / `fco_<uuid>` / `retained_<uuid>`); the file names, which embed the local
  start time and the thread id; the date directories.
- Every `timestamp`, `started_at`, `completed_at`, `*_at_ms`, `create_time`, `duration_ms`,
  `time_to_first_token_ms`, `duration`.
- `process_id` and the `Chunk ID: xxxxxx` prefix and `Wall time` of shell tool output.
- The subagent's `agent_nickname` (picked at random).
- Paths: the session `cwd` (the work directory) and the `CODEX_HOME` path, which appears
  in the developer message's skill roots and in `state_5.sqlite` (`rollout_path`).
- `current_date` and `timezone` in the environment context message; the shell name.
- `installation_id`; the bytes of every SQLite file.
- `cli_version` and the size of `base_instructions`, with the harness version.

Stable across runs: ids the fake model assigns (`rs_…`, `msg_taipe_…`, `fc_…`,
`call_taipe_tools_0_2`, `resp_taipe_tools_0`), all prompt and answer text, the token
counts. No hostname or user name is recorded.
