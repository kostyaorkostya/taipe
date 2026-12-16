# ZCode (Z.ai's GLM harness) session-store fixture

Session store written by the ZCode Agent CLI running four scripted scenarios
against a fake OpenAI Chat Completions server on loopback. Synthetic content
only; the API key in the generated provider config is the string
`taipe-not-a-key` and is not written into the output.

## Harness version

- Repository `https://github.com/zai-org/ZCode`, tag `v4.0.0`
  (commit `a4b4445141eb7d3b3e99eada9292775383bfc44e`), Apache-2.0.
- Agent CLI inside it: `apps/zcode-cli`, `zcode --version` prints `0.18.0`;
  `session.version` in the store is `0.18.0`, last schema migration
  `0026_dwf_run_parent_session_index`.
- Run here on Node v26.14.0, Linux x64 (the repo pins Node 24.14.0; the
  mismatch only produced an engine warning).

## Install

There is no npm package and no Linux release binary; build from source:

```sh
git clone --depth 1 --branch v4.0.0 https://github.com/zai-org/ZCode zcode-src
cd zcode-src
npm install --prefix ../pnpm-tool pnpm@10.33.2
../pnpm-tool/node_modules/.bin/pnpm install --filter "@zcode/cli..." --frozen-lockfile --ignore-scripts
../pnpm-tool/node_modules/.bin/pnpm --filter "@zcode/cli..." build
node apps/zcode-cli/packages/cli/dist/zcode.cjs --version
```

(behind a registry mirror add `--registry <url>` to `pnpm install`).

## Generate

```sh
./generate.sh zcode-src/apps/zcode-cli/packages/cli/dist/zcode.cjs out
```

Needs `bash`, `python3`, `node`, `mktemp`, `realpath`. The script starts
`fake_model.py` on a free loopback port, writes a personal provider config
pointing at it into a temp dir, and runs each scenario as
`zcode --prompt ... --cwd <temp work dir> --mode yolo --json`. The harness is
pointed at the output dir with `ZCODE_DATA_BASE_DIR`, `ZCODE_STORAGE_DIR` and
`ZCODE_SESSION_DB_PATH`; its diagnostic log (`ZCODE_LOG_DIR`) goes to the temp
dir. Afterwards the script deletes what is not session data
(`.zcode/cli/plugins`, `.zcode/cli/exec`, `.zcode/v2`: about 34 MB of seeded
plugin cache and provider runtime cache) and writes `db.dump.sql`.

The harness tries to refresh its built-in provider config from Z.ai on the
first run and prints a refresh failure when offline; that is harmless.

## Scenarios

| Marker | What the fake model does | What it exercises |
| --- | --- | --- |
| `TAIPE_PLAIN` | reasoning, then prose | `reasoning` and `text` parts, no tools |
| `TAIPE_TOOLS` | one turn with reasoning, prose, `Bash` `echo taipe-tool-output` and a `Read` of a missing file; then final prose | two `tool` parts in one assistant message, one `completed`, one `error` |
| `TAIPE_SUBAGENT` | reasoning, prose, an `Agent` call; the child (`TAIPE_CHILD`) runs `echo taipe-child-output` and reports; then the parent's final prose | child session row with `parent_id`, `task_type = subagent_child`; `agents/<parent>/<agent>/` files |
| `TAIPE_RESUME` | prose | `--resume <TAIPE_TOOLS session id>`: a second user prompt and reply appended to the same session |

`TAIPE_SUBAGENT` is run with `--agent-always-background off`, so the subagent
runs in the foreground and its report is the `Agent` tool's output. With the
default (`on`) the tool returns at once and the report arrives in a later turn.

## What is committed

ZCode keeps sessions in a SQLite database, which is not committed.
`dump/db.dump.sql` is its `.dump`, and `dump/agents/` the subagent's
`metadata.json` and output files as written.

## Upstream text and licence

The files hold text of ZCode itself, such as its system prompt and tool
descriptions. That text is the upstream's, under Apache-2.0 (Copyright 2026 Z.AI Co., Ltd), and
not under taipe's licence. The licence text is `../licenses/zcode-LICENSE`.

## What varies per run

- Every id: session (`sess_<uuid>`, `sess_subagent_agent_<uuid>`), message
  (`msg_<base36 ms>_<uuid>`), part (`part_...`), turn, trace, query, request,
  input and agent ids. Only the tool call ids (`call_taipe_*`) come from the
  fake model and are stable.
- Every timestamp (epoch milliseconds in the database, ISO-8601 in the JSONL
  and `metadata.json`), durations, and the `Today's date` reminder text.
- Paths: the temp work dir (`session.directory`, `project_id`, environment
  reminders, tool error text) and the absolute output dir (`outputFile` in the
  `Agent` tool part and in `metadata.json`).
- Host facts recorded by the harness: OS version, Node version, shell,
  timezone and locale headers in the model-io log, the fake server's port.
- The physical row order of parts written concurrently (a tool part can be
  inserted before the reasoning/text parts of the same message; `blockIndex`
  carries the stream order).
