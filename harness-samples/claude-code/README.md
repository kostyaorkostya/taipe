# Claude Code session sample

Sessions written by Anthropic's Claude Code talking to a scripted fake
Messages API server. All content is synthetic; no Anthropic account was
involved.

## Harness

- Claude Code 2.1.332, the Debian package `claude-code` 2.1.332-1 of
  Anthropic's apt repository `https://downloads.claude.ai/claude-code/apt/stable`.
  The executable, `/usr/bin/claude`, has the sha256
  `a2df1f41bb00250992926420d0063f89b127cb81abdd284dbefb80c50ff1d026`.
- Generated on 2026-12-24, on a machine with managed settings
  (`/etc/claude-code/managed-settings.json`), which apply under
  `--safe-mode` too. Their hooks ran on every hook event, and their `env`
  was added to the run's environment. Two of them shape the records: the
  `Stop` hook, which each turn's `stop_hook_summary` record names, and
  `CLAUDE_CODE_DISABLE_AGENT_PROGRESS_SUMMARIES=1`, without which the
  subagent's run may write progress summaries. Their
  `CLAUDE_CODE_PLUGIN_CACHE_DIR=/tmp/claude-plugins` made the run write
  there, outside the output directory.

## Regenerating

    ./generate.sh /path/to/claude /path/to/empty-dir

Needs `bash` and `python3`. The script starts `fake_model.py` on a free
loopback port and runs the scenarios with `claude --safe-mode -p` in an
empty environment: `CLAUDE_CONFIG_DIR` is the output directory, so it is
what `~/.claude` would be, `HOME` is a scratch directory,
`ANTHROPIC_API_KEY=taipe-fake-key`, `ANTHROPIC_BASE_URL` points at the
server, and the HTTP proxy is a closed loopback port, so the harness
reaches nothing else. `--safe-mode` leaves out the user's and the
machine's `CLAUDE.md`, skills, plugins and hooks, but not the hooks of
managed settings. `--allowedTools Bash,Read,Agent` lets the tools run
without a prompt, and `--model claude-opus-5-5` fixes the model the
records name. Session ids are fixed with `--session-id`.

`fake_model.py` answers `POST /v1/messages`, streamed when the request
says `stream`. It picks the scenario from a marker in the first user
message, or `TAIPE_RESUME` in any user message, and the turn from the number of `tool_result` blocks so far. A
request without `tools` gets a fixed one-line answer.

## Scenarios

| Marker | Session id | What happens |
|---|---|---|
| `TAIPE_PLAIN` | `11111111-…` | thinking, then prose |
| `TAIPE_TOOLS` | `22222222-…` | thinking, prose and three calls in one turn: `Bash` `echo taipe-tool-output`, `Bash` `cat` of a missing file (exit 1) and `Read` of a missing file, then prose |
| `TAIPE_RESUME` | the same session | `--resume` with a second prompt, appended to the same transcript |
| `TAIPE_SUBAGENT` | `33333333-…` | prose and an `Agent` call in the foreground; the subagent runs `echo taipe-child-output` and reports, and the parent ends with prose |

## What is committed

`root/` is `projects/` of the output directory, which is what a
collector's root at `~/.claude/projects` would hold:

- `-tmp-taipe-sample-work/<session id>.jsonl`, the three transcripts;
- `-tmp-taipe-sample-work/33333333-…/subagents/agent-<id>.jsonl` and
  `agent-<id>.meta.json`, the subagent's transcript and metadata.

Left out: `.claude.json` and `backups/`, the harness's own state.

## What varies per run

Record `uuid`, `parentUuid`, `promptId`, `timestamp` and other times, the
subagent's id, hashes of request shapes, durations, the order in which
the results of the three parallel calls are written, which follows the
order they finish in, and where the harness's metadata records
(`last-prompt`, `atis-latch`, `tools-used`) fall between the others,
which moves the line numbers in `docs.txt`. Fixed by the script: session ids, tool call ids,
message ids, prompts, model output, the model and the working directory.
The records hold the kernel version and the path of the managed `Stop`
hook, `/etc/claude-code/hooks/jj-snapshot`.

## Not covered

- A large tool output, which Claude Code writes to
  `<session id>/tool-results/` and keeps a preview of in the transcript.
- Interactive sessions, `/compact`, `/rewind`, forks, and `CLAUDE.md`,
  skill or hook attachments of a configured user.
- Thinking as current Claude Code models send it, without text: the fake
  model sends its thinking as text.

## Upstream text

The transcripts hold text of Claude Code itself: its system prompt, in
`prompt_snapshot` attachments and `api-request-*` records, tool
descriptions, and the agent and skill listings. Claude Code is
proprietary: "© Anthropic PBC. All rights reserved. Use is subject to
Anthropic's Commercial Terms of Service" (`LICENSE.md` of
`github.com/anthropics/claude-code`). That text is not under taipe's
licence.
