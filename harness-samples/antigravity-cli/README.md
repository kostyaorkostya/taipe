# Antigravity CLI session sample

Conversations written by Google's Antigravity CLI (`agy`) talking to a
scripted fake Gemini server. All content is synthetic; no Google account
was involved.

## Harness

- Antigravity CLI 1.5.31, the release asset `agy_cli_linux_x64.tar.gz` of
  `github.com/google-antigravity/antigravity-cli` (sha256 of the archive
  begins `5aa8b7ef`). The archive holds one executable, `antigravity`.
- Generated on 2026-12-16.

## Regenerating

    ./generate.sh /path/to/antigravity /path/to/empty-dir

Needs `bash` and `python3`. The script starts `fake_model.py` on a free
loopback port and runs the scenarios with `antigravity -p`, with
`GEMINI_API_KEY=fake-key`, `GOOGLE_GEMINI_BASE_URL` pointing at the server
and `--settings '{"modelProvider":"gemini"}'`, without which the harness
insists on signing in.

The harness has no option for its data directory. It writes to
`~/.gemini/antigravity-cli/brain`, and the script copies the conversations
the run made from there. They stay in that directory afterwards, so run it
as a user whose Antigravity history you do not mind adding to.

`fake_model.py` answers `streamGenerateContent` with one event. It picks
the scenario from a marker in the first message and the turn from the
number of function responses so far.

## Scenarios

| Marker | Conversation in `root/` | What happens |
|---|---|---|
| `TAIPE_PLAIN` | `516c5e9e-…` | thinking, then prose |
| `TAIPE_TOOLS` | `51f12220-…` | thinking, prose and three calls in one turn: an `echo`, a `cat` of a missing file (exit 1) and a tool that does not exist (status `INVALID`) |
| `TAIPE_RESUME` | the same conversation | `--conversation <id>` with a second prompt, appended to the same transcript |
| `TAIPE_SUBAGENT` | `7ffe010b-…`, child `8cb3ae93-…` | prose, an `echo` and `invoke_subagent` in one turn; the child runs an `echo` and reports with `send_message` |
| `TAIPE_BACKGROUND` | `f25e7575-…` | a command that outlives its wait: the result row stays `RUNNING`, and the result arrives later as a `SYSTEM_MESSAGE` |
| `TAIPE_BIG` | `6b20551e-…` | a command printing 29 KB: the transcript row keeps 10 KB of it, `steps/2/output.txt` all of it |

## What is committed

`root/` is `brain/` cut to these files of each conversation, under
`<conversation>/.system_generated/`:

- `logs/transcript_full.jsonl`, the transcript;
- `steps/<n>/output.txt`, a tool's whole output;
- `subagents/<child>.json`, in the parent's directory;
- `messages/*.json` and `tasks/task-<n>.log`, which the root in
  [docs/harnesses/antigravity-cli.md](../../docs/harnesses/antigravity-cli.md)
  does not collect. The parser's test folds only the files that root
  collects, and compares the docs and links with `docs.txt`.

Left out: `logs/transcript.jsonl`, a shorter rendering of the transcript,
and `logs/chunks/`, the same bytes again.

The files hold `/home/ai-agent/.gemini/…`, the home directory of the
sandbox user that ran the generator, because the harness writes absolute
paths of its data directory into its rows.

## What the sample shows

- A tool's result row sits at `step_index` = its planner row's step + 1 +
  the call's index: three calls at step 1 give results at steps 2, 3
  and 4.
- `spawnStepIndex` in `subagents/<child>.json` is the step of the
  `invoke_subagent` result row: 3, for the second call of the planner row
  at step 1.
- No row holds a conversation id, a record id or a call id as a key.

## Not covered

`/rewind`, `/fork` and `/compact` exist only in the interactive UI and
were not run. Every transcript here fits one chunk.

## Upstream text

Antigravity CLI is proprietary. The files hold no system prompt; they
hold the short framing the harness puts around prompts and tool results,
which is Google's.
