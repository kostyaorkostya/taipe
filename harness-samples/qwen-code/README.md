# Qwen Code session-log fixture

Session store written by a real Qwen Code CLI talking to a scripted fake
model. All content is synthetic.

- Harness: Qwen Code CLI `0.29.1` (npm `@qwen-code/qwen-code@0.29.1`, the
  npm `latest` dist-tag on 2026-12-15; GitHub's newest tag that day was
  `v0.30.1`, not yet on npm).
- Install: `npm install --prefix DIR @qwen-code/qwen-code@0.29.1`; the
  executable is `DIR/node_modules/.bin/qwen`. Node 20+.
- Regenerate: `./generate.sh DIR/node_modules/.bin/qwen OUT_DIR` with
  `OUT_DIR` empty or absent. Needs `python3` and `bash`.

## How it works

`generate.sh` starts `fake_model.py` on a free loopback port and runs the
harness headless (`--yolo -p PROMPT`) with `OPENAI_API_KEY`,
`OPENAI_BASE_URL` and `OPENAI_MODEL` pointing at it. `QWEN_HOME` is set to
the output directory, so the output directory is what `~/.qwen` would be. The harness runs
in `/tmp/taipe-sample-work` (override with `TAIPE_SAMPLE_WORK`); that path
names the project directory (`projects/-tmp-taipe-sample-work`) and is the
`cwd` of every record. Session ids are fixed with `--session-id`.

`fake_model.py` answers `POST /v1/chat/completions` (SSE when the request
says `stream`) from the request body alone: a marker in the user messages
picks the scenario and the number of `role: tool` messages picks the turn.
A request without `tools` (a side query such as title generation) gets a
fixed one-line answer.

## Scenarios

| Marker | Session id | What it exercises |
| --- | --- | --- |
| `TAIPE_PLAIN` | `11111111-1111-4111-8111-111111111111` | One model turn: reasoning, then prose. No tools. |
| `TAIPE_TOOLS` | `22222222-2222-4222-8222-222222222222` | One model turn with reasoning, prose and two tool calls: `run_shell_command` `echo taipe-tool-output` (succeeds) and `read_file` of a missing path (fails), then final prose. |
| `TAIPE_SUBAGENT` | `33333333-3333-4333-8333-333333333333` | The parent calls the `agent` tool (foreground, `general-purpose`); the child runs `echo taipe-child-output` and reports; the parent ends with prose. The child's log is `projects/*/subagents/<session id>/agent-general-purpose-call_taipe_agent_1.jsonl` with its `.meta.json`. |
| `TAIPE_RESUME` | same as `TAIPE_TOOLS` | `--resume` of the `TAIPE_TOOLS` session with a second prompt answered by prose. The records are appended to the same file. |

All four ran as intended on 0.29.1.

After each main turn the harness also runs its own background memory
extractor against the model; it leaves `ui_telemetry` records with a
`managed-auto-memory-extractor-*` subagent id in the session file and no
subagent file.

## What is committed

`root/` is `QWEN_HOME/projects` of one run, cut to the session logs:
`-tmp-taipe-sample-work/chats/<session id>.jsonl` for the three sessions,
and `-tmp-taipe-sample-work/subagents/<session id>/agent-*.jsonl` with its
`.meta.json` for the subagent. The `.meta.json` records the fake model's
port, which differs per run.

## Upstream text and licence

The files hold text of Qwen Code itself, such as its system prompt and tool
descriptions. That text is the upstream's, under Apache-2.0 (Copyright 2025 Qwen, Copyright 2025 Google LLC), and
not under taipe's licence. The licence text is `../licenses/qwen-code-LICENSE`.

## What varies per run

- Record `uuid` and `parentUuid`, `timestamp`, `agentRunId`, and inside
  `ui_telemetry` payloads `executionId`, `startedAt`, `endedAt`,
  `durationMs`, `duration_ms`, `event.timestamp`.
- `toolCallResult.durationMs` and the durations in the subagent's
  `executionSummary`.
- `installation_id` (a random UUID).
- `*.prompt-time.json`: `fileIdentity` (device and inode), `lastUpdated`,
  `leafUuid`, `prefixSha256`, `prefixUuidBloom`.
- `*.title.json`, `meta.json`, `extract-cursor.json`, the subagent
  `.meta.json`: timestamps; the last also holds the fake server's port in
  `persistedCliFlags.baseUrl`.
- `usage_record.jsonl`, `usage/token-usage-YYYY-MM.jsonl`: ids, timestamps,
  durations, and the month in the file name.
- `.openai-logs-cleanup-<hex>`: name and content.
- The CLI `version` in every record, if another harness version is used.

Fixed by the script: session ids, tool-call ids, prompts, model output, the
model name `taipe-fake-model`, and the working directory, hence the project
directory name and `tmp/<sha256 of the working directory>`. No home path,
user name or hostname appears in the output. The fake API key
`taipe-fake-key` is not written to the output.
