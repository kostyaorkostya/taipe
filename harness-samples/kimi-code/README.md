# Kimi Code CLI session-store fixture

Session store written by Moonshot AI's Kimi Code CLI against a scripted fake
model. Synthetic content only: no real model, account or key was involved.

## Harness

- Kimi Code CLI 2.10.0 (`kimi --version` prints `2.10.0`), repository
  `MoonshotAI/kimi-code`, tag `@moonshot-ai/kimi-code@2.10.0`, commit
  `1597e9c3553f7e1cebbf534717275237f39da741`.
- Wire protocol of the files in `root/`: `protocol_version` 1.5.
- Install, as used here (standalone Linux x64 binary from the GitHub release;
  the `.sha256` asset next to it is
  `13befcae7118ea8a76e0164b2cbd9eb77264b0770587c3970d5101af0364fce3`):

  ```sh
  curl -sLO "https://github.com/MoonshotAI/kimi-code/releases/download/%40moonshot-ai/kimi-code%402.10.0/kimi-code-linux-x64.tar.gz"
  tar xzf kimi-code-linux-x64.tar.gz    # yields ./kimi
  ```

  The npm package is `@moonshot-ai/kimi-code` (`npm install @moonshot-ai/kimi-code@2.10.0`,
  executable `node_modules/.bin/kimi`, Node.js >= 22.19).

## Regenerating

```sh
./generate.sh /path/to/kimi /path/to/empty-output-dir [work-dir]
```

`generate.sh` starts `fake_model.py` on a free loopback port, points the
harness at it with `KIMI_MODEL_*` environment variables (provider type `kimi`,
OpenAI-style streaming chat completions with `reasoning_content`), sets
`KIMI_CODE_HOME` to the output dir so the harness writes its whole data root
there, runs the scenarios in print mode (`kimi -p`, which approves tools
without asking), prints the session id of each scenario and stops the server.
The work dir is the harness's cwd; it defaults to `work/` next to the output
dir. Needs `python3` and `bash`.

`fake_model.py` is stateless and deterministic: the marker in the first user
message of a request picks the scenario, the number of tool-result messages
picks the turn. For TAIPE_RESUME the first user message is still the
TAIPE_TOOLS prompt, so the resume answer is picked by a later user message
holding `TAIPE_RESUME`.

## Scenarios

| Marker | Session in `root/` | What it exercises |
| --- | --- | --- |
| `TAIPE_PLAIN` | `session_367221e7-22b4-458f-ba65-1ba36425869e` | One turn: reasoning, then prose, no tools. |
| `TAIPE_TOOLS` | `session_128d1c6a-e53b-457e-a8e7-3ba2af0d0530` | One model step with reasoning, prose and two tool calls (`Bash` `echo taipe-tool-output`, which succeeds, and `Read` of `taipe-missing-file.txt`, which fails with `isError: true`), then final prose. |
| `TAIPE_SUBAGENT` | `session_06e057c8-918c-4d94-a91d-557220e3269b` | The parent calls the `Agent` tool; the subagent (`agents/agent-0/wire.jsonl`) reasons, runs `echo taipe-child-output` and reports; the parent ends with prose. |
| `TAIPE_RESUME` | same session as `TAIPE_TOOLS` | `kimi -S <id> -p ...` appends a second prompt and its prose answer to the same `wire.jsonl`. |

All four scenarios worked.

## What varies per run

- Session ids (`session_<uuid>`), in directory names, `state.json`,
  `session_index.jsonl`, the SQLite index, `sessions/.index-dirty/*` names and
  `sessions/.index-cache/scan.json`.
- Record ids: `uuid`, `stepUuid`, `parentUuid` (UUIDs), `promptId` and message
  `id` (`msg_<ULID>`), task ids (`bash-<8 chars>`, `agent-<8 chars>`, also
  directory names under `agents/*/tasks/`).
- Timestamps: `time`, `created_at`, `startedAt`, `createdAt`, `updatedAt`
  (epoch milliseconds), `finishedAt` and log lines (ISO 8601), and every
  duration and latency field (`durationMs`, `llm*Ms`).
- Absolute paths of the output dir and the work dir: `state.json`
  (`cwd`, `agents.*.homedir`), `session_index.jsonl`, `projects.json`,
  `experimental-migrations.json`, the logs, the SQLite index, and in
  `wire.jsonl` the `changeNotifier.snapshot` record, the `display.cwd` /
  `display.path` of tool calls and the system prompt in `profile.bind`.
- The workspace bucket `wd_<slug>_<12 hex>`: derived from the work dir path.
- `device_id`: a random UUID created with the data root.
- The date in the injected `<system-reminder>` and the time zone.
- `skillsHash`, `agentsMdHash` and the tool list (`tools.settled`,
  `tool_select.initialized`, `llm.tools_snapshot`), the system prompt: depend
  on the harness version and on skills or `AGENTS.md` files found under the
  real home directory (`~/.agents`) and the work dir.
- Order of the two `tool.result` records of TAIPE_TOOLS: the tools run
  concurrently.
- `database/session-index-v5.sqlite`: a derived binary index.

The machine's host name does not appear in the output; the harness sends it to the
model endpoint in a request header only. The fake key is not stored either.

The output dir is created by `generate.sh` before the harness runs, so its own
mode is the creator's umask; the harness creates a missing data root as 0700.

## What is committed

`root/` is `KIMI_CODE_HOME/sessions` of one run, cut to what holds the
sessions: each agent's `wire.jsonl`, each session's `state.json`, and the
`tasks/*/output.log` files of tool outputs.

## Upstream text and licence

The files hold text of Kimi Code CLI itself, such as its system prompt and tool
descriptions. That text is the upstream's, under the MIT licence (Copyright (c) 2026 Moonshot AI), and
not under taipe's licence. The licence text is `../licenses/kimi-code-LICENSE`.
