# OpenCode session-store fixture

Fake session data written by the real OpenCode harness talking to a scripted fake model
on loopback. Synthetic content only.

## Harness

- OpenCode **v2.5.1** (`opencode --version` prints `opencode v2.5.1`), GitHub
  `anomalyco/opencode` (the old `sst/opencode` redirects there), tag `v2.5.1`,
  released 2026-12-09.
- Install used here (release binary, checksum verified against the release's `SHA256SUMS`):

      curl -sL -o opencode-linux-x64.tar.gz \
        https://github.com/anomalyco/opencode/releases/download/v2.5.1/opencode-linux-x64.tar.gz
      tar xzf opencode-linux-x64.tar.gz      # yields ./opencode

  The npm package of OpenCode 2 is `@opencode/cli` (`npm install -g @opencode/cli`).
  The old npm name `opencode-ai` still installs OpenCode 1 (1.19.6), whose config format
  and store differ; `generate.sh` targets OpenCode 2 only.

## Run

    ./generate.sh <path-to-opencode> <empty-output-dir>

Needs bash, python3, sqlite3. It starts `fake_model.py` on a free 127.0.0.1 port, writes
`xdg/config/opencode/opencode.json` (a custom provider `taipe` with
`package: @opencode/ai/providers/openai-compatible` and `settings.baseURL` on loopback),
points `XDG_DATA_HOME`, `XDG_CONFIG_HOME`, `XDG_STATE_HOME`, `XDG_CACHE_HOME` under the
output dir, and runs each scenario with
`opencode run --standalone --auto --format json "<prompt>"` from `<out>/project`.
`--standalone` makes each invocation use a private server instead of the per-user
background service. Environment set: `OPENCODE_DISABLE_MODELS_FETCH=1`,
`OPENCODE_DISABLE_AUTOUPDATE=1`, `OPENCODE_DISABLE_CLAUDE_CODE=1`,
`OPENCODE_DISABLE_PROJECT_CONFIG=1`, `TAIPE_FAKE_API_KEY` (a dummy credential).

## Fake model

`fake_model.py` (stdlib only) serves `POST /v1/chat/completions` (SSE) and is stateless:
the scenario is the `TAIPE_*` marker in the last user message that has one, the turn is
the number of `tool` messages after it. A request without tools is the title request and
gets `Taipe fixture <SCENARIO>`. Reasoning is streamed as `delta.reasoning_content`.
`--chunk-delay SECONDS` slows the stream down (to watch rows change in the live database);
`--log-dir DIR` records every request.

## Scenarios

| Marker | Run | What it exercises |
| --- | --- | --- |
| `TAIPE_PLAIN` | `plain` | one step: reasoning part, then text part; no tools |
| `TAIPE_TOOLS` | `tools` | step 1: reasoning, text, tool `shell` (`echo taipe-tool-output`, completed) and tool `read` of a missing file (error); step 2: final text |
| `TAIPE_SUBAGENT` | `subagent` | parent calls tool `subagent` (the v2 name of v1's `task`); the child session (`parent_id` set) runs `shell` `echo taipe-child-output` and answers; the tool returns at once ("working in the background"), the parent answers "waiting", then a `synthetic` message carrying `<background-result>` arrives and the parent gives its final text |
| `TAIPE_RESUME` | `resume` | `run --session <tools session>`: a second user message and a text answer appended to the TAIPE_TOOLS session |

All four work on v2.5.1.

## What is committed

OpenCode keeps sessions in a SQLite database, which is not committed: it
also holds a `credential` table.

- `dump/schema.sql`, `dump/rows.sql`, `dump/row-counts.tsv`: the schema,
  and the rows of the session tables only.
- `dump/session_v2.json`, `dump/session_message.json`,
  `dump/session_part.json`: the same rows as JSON.
- `export/*.json`: what `opencode session export` printed for each
  session.

## Upstream text and licence

The files hold text of OpenCode itself, such as its system prompt and tool
descriptions. That text is the upstream's, under the MIT licence (Copyright (c) 2025 opencode), and
not under taipe's licence. The licence text is `../licenses/opencode-LICENSE`.

## What varies per run

- Every id: `ses_…` (time-descending prefix + random), `msg_…` (time-ascending prefix +
  random), shell ids `sh_…`, the project id (a hash; this project dir is not a git repo),
  the session `slug`.
- Every timestamp (epoch milliseconds), and the log file.
- Absolute paths: `session_v2.directory`, `project.worktree`, `info.location.directory`.
- The loopback port in `opencode.json`.
- `migration.time_completed`, `space` row ids.

Stable: message/part types and order, `seq` values, texts, tool-call ids
(`call_taipe_*`, chosen by the fake model), tool inputs and outputs, token counts
(100 in / 20 out per model request), titles.
