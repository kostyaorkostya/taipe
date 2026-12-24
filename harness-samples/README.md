# Harness samples

Session logs as real harnesses write them, made without any model account:
each harness ran against a scripted model server on loopback. They show
what a format looks like on disk, and are the input of parser tests once a
harness has a parser.

| Directory | Harness | Version | Store |
|---|---|---|---|
| `antigravity-cli/` | Google Antigravity CLI | 1.5.31 | JSONL, one directory per conversation |
| `claude-code/` | Anthropic Claude Code | 2.1.332 | JSONL, one file per session and per subagent |
| `codex/` | OpenAI Codex CLI | 0.177.4 | JSONL rollouts |
| `qwen-code/` | Qwen Code | 0.29.1 | JSONL |
| `kimi-code/` | Kimi Code CLI | 2.10.0 | JSONL, one file per agent |
| `pi/` | pi | 1.7.0 | JSONL |
| `zcode/` | ZCode, Z.ai's harness for GLM | 0.18.0 | SQLite, committed as a dump |
| `opencode/` | OpenCode | 2.5.1 | SQLite, committed as a dump |

A directory is named after the product. The name a collector's root gives
a harness is settled when the harness gets a parser: `antigravity-cli` for
Antigravity CLI, `claude-code-cli` for Claude Code.

## What a directory holds

- `README.md`: the harness's version and where to get it, the scenarios,
  what the sample does not cover, and whose the embedded text is.
- `generate.sh` and `fake_model.py`: the script that drives the harness
  and the model server it talks to. The server uses only Python's standard
  library and keeps no state: a marker in the prompt picks the scenario,
  and the number of tool results so far picks the turn.
- `root/`: the files as they sit under the directory a collector's root
  would point at, exactly as the harness wrote them. Only files that hold
  the sessions are kept.
- `dump/` and `export/`, for a harness that keeps sessions in SQLite: a
  text dump of the session tables and the harness's own export. The
  database file is not committed.
- `docs.txt`, for a harness with a parser: the docs and parent links its
  test expects from folding the files of `root/` that the harness's root
  collects, one line each in fold order. The test rewrites it when
  `TAIPE_BLESS` is set.

## Scenarios

Every harness runs the same four, and some add their own:

| Marker | What happens |
|---|---|
| `TAIPE_PLAIN` | one turn: reasoning, then prose, no tools |
| `TAIPE_TOOLS` | one turn with reasoning, prose and parallel tool calls, one succeeding and at least one failing, then prose |
| `TAIPE_SUBAGENT` | the agent starts a subagent, which runs a command and reports back |
| `TAIPE_RESUME` | the `TAIPE_TOOLS` session is resumed with a second prompt |

## Regenerating

    <harness>/generate.sh /path/to/harness-executable /path/to/empty-dir

Then copy into `root/` the files that harness's README lists: the files
a collector would read, and any others it names. A sample is a snapshot:
session ids and times differ on every run, so regenerate one on purpose,
for a new version of the harness, and review the result as a diff.

- Every generator runs the harness in `/tmp/taipe-sample-work`
  (`TAIPE_SAMPLE_WORK` overrides it), so that no path of the machine is
  recorded.
- The only keys involved are the literals `fake-key`, `taipe-fake-key`
  and `taipe-not-a-key`.
- Do not commit what else a harness leaves in its data directory:
  installation and device ids, auth files, databases, caches, its own
  logs.

## Whose text this is

A session log embeds text of the harness that wrote it, such as system
prompts and tool descriptions. That text belongs to the harness's authors
and is not under taipe's licence. Each README names the licence, and
`licenses/` holds the licence files of the open-source harnesses.
Antigravity CLI is proprietary; its logs hold no system prompt, only the
short framing it puts around prompts.
Claude Code is proprietary too, and its logs hold its system prompt and
tool descriptions.
