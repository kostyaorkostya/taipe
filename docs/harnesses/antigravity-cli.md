# Antigravity CLI

Notes on the session logs Google's Antigravity CLI (`agy`) writes, a
format taipe does not own. Observed on Antigravity CLI 1.5.31, run
non-interactively against a scripted model server on 2026-12-15 and
2026-12-16, unless a note says "third party" (read in others' notes, not
seen) or "not exercised". The committed sample is
[harness-samples/antigravity-cli/](../../harness-samples/antigravity-cli/README.md).
The format is undocumented and changes between versions, so these are
observations, not a contract. What the parser does with them is in
[spec/index.md](../spec/index.md#antigravity-cli), and why it reads the
harness's own keys in
[ADR 0009](../decisions/0009-parsers-anchor-on-the-documented-api-format.md).

## Files

- Under `~/.gemini/antigravity-cli/brain/<conversation>/.system_generated/`:
  - `logs/transcript_full.jsonl`, the transcript. It is append-only: after
    a resume it had the same inode and an identical prefix.
  - `logs/chunks/transcript_full/`, the same bytes in chunks. Only one
    chunk was ever seen, so whether `transcript_full.jsonl` stays whole
    past the first chunk is not known.
  - `logs/transcript.jsonl`, a shorter rendering, not a copy: tool
    arguments as strings, long outputs cut further.
  - `steps/<n>/output.txt`, a tool's whole output, for the result row at
    step `<n>`. The row holds it too when it is short; a long one is cut
    there to about 10 KB: a notice naming the file, then the output's
    start and end around a `<truncated … bytes>` marker. A rejected call
    has no file.
  - `tasks/task-<n>.log`, a background task's output.
  - `subagents/<child>.json`, in the parent's directory: `conversationId`,
    `subagentDescriptor {typeName, role}`, `state`, `spawnStepIndex` and
    `workspaceUris`. `state` changes, so the file is rewritten.
  - `messages/<id>.json`, a message to the conversation, with `sender`,
    `recipient` and, unless the harness itself sent it,
    `rootConversationId`; and `messages/read.json`, a map of message ids
    to `true`.
- Files are 0644 and directories 0755.
- The harness has no option for its data directory.

A collector's root points at `~/.gemini/antigravity-cli/brain`. The
collector reads each conversation's `transcript_full.jsonl` line by line,
and its subagents' metadata files and tool output files as write-once
files ([operations.md](../operations.md#running-the-collector)):

```toml
[[root]]
name = "agy"
path = "/home/agent/.gemini/antigravity-cli/brain"
harness = "antigravity-cli"
transcripts = ["*/.system_generated/logs/transcript_full.jsonl"]
write_once = [
  "*/.system_generated/subagents/*.json",
  "*/.system_generated/steps/*/output.txt",
]
```

Each tool call that has an output file is a stream of its own. Leaving the
`output.txt` pattern out drops those streams, and with them the only whole
copy of a long output.

## Records

- The harness's records are the rows of its transcript, one per line.
- A row has `step_index`, `source`, `type`, `status` and `created_at`, an
  RFC 3339 time to the second, and by type `content`, `thinking`,
  `tool_calls: [{name, args}]`, `model`, token counts, `exit_code` and
  `error`.
- No row holds a conversation id, a record id or a call id as a key;
  conversation ids appear only in prose and in tool arguments. A call id
  the model supplied was dropped.
- Rows seen, as `source` / `type`:
  - `USER_EXPLICIT` / `USER_INPUT`: the prompt, wrapped in
    `<USER_REQUEST>`, with metadata blocks after it.
  - `MODEL` / `PLANNER_RESPONSE`: the prose, thinking and tool calls of one
    model turn.
  - `MODEL` / `GENERIC`: one tool's result, at `step_index` = the planner
    row's step + 1 + the call's index: three calls at step 1 gave results
    at steps 2, 3 and 4. `status` is `DONE`, `INVALID` for an unknown tool,
    with `error`, or `RUNNING` for a background task, whose row is not
    written again; its `output.txt` holds the finished output, so it is
    written after the row.
  - `SYSTEM` / `SYSTEM_MESSAGE`: a message from another agent, with
    `sender=<conversation>` in its prose, a background task's result, or
    a notice from the harness itself, with `sender=system`.
- A subagent is a conversation of its own under `brain/`. Its transcript
  names its parent in the prose of its step 0, and as the `Recipient` of
  a `send_message` call to it and in that call's result; no key names it
  as the parent. The parent's result
  row for `invoke_subagent` holds the child's `conversationId` in its
  prose, and `spawnStepIndex` in the child's metadata file is the step of
  that row.
- Third party (rimio-ai/rimz notes), not exercised: `/rewind` reuses
  `step_index`; a fork's transcript holds only the steps after the fork;
  `/compact` appends a `CHECKPOINT` row. These exist only in the
  interactive UI.
- Not exercised, and of no named source: the survey that preceded this
  note records that 1.3.x described the transcript's keys in its system
  prompt; 1.3.x was not run. 1.5.31 does not, and its logs hold no
  system prompt.

## What the parser reads

`AntigravityCli` in `crates/taipe-parsers/src/antigravity_cli.rs`, by the
rules of [spec/index.md](../spec/index.md#antigravity-cli):

- From an entry's stream path: whether it is a transcript's row, a tool
  output file or a subagent's metadata file, the session, which is the
  conversation's directory, and a tool output file's step. Text in both a
  tool output file and its result row is found twice.
- From a row: `step_index`, `source`, `type` and `created_at`; `content`,
  `thinking`, `tool_calls` (`name`, `args`) and `error`, by the row's
  `source` and `type`. A row of another `source` and `type`, such as the
  third party's `CHECKPOINT`, is read for its strings.
- From a subagent's metadata file: `conversationId`.
- A tool's output finds its call by position, by the step pairing above.
  The pairing is observed, not documented. If it breaks, an output shows
  no tool or the wrong one, and its text stays searchable.
- Of the rows it lists, never `status`, `model`, token counts or
  `exit_code`. The root above collects neither the `tasks/` logs nor the
  `messages/` files.
