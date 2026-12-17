# Claude Code

Notes on the session logs Claude Code writes, a format taipe does not own.
Observed on Claude Code 2.1.285 unless a note says otherwise; counts come
from the local transcripts of that time (9,607 lines) and from
claude-code-log's test data (164 transcripts). The format is undocumented
and changes between versions, so these are observations, not a contract.
What the parser does with them is in [spec/index.md](../spec/index.md), and
why it reads so little of the record in
[ADR 0009](../decisions/0009-parsers-anchor-on-the-documented-api-format.md).

## Files

- Under `~/.claude/projects/<project-key>/`:
  - `<session-id>.jsonl`, a transcript;
  - `<session-id>/subagents/agent-<id>.jsonl`, a subagent's transcript,
    with `agent-<id>.meta.json`;
  - `<session-id>/tool-results/b<8 characters>.txt`, holding a large tool
    output of which the transcript keeps only a preview. A subagent's
    files sit under its main session's directory too. The file's name
    does not name its call: only the transcript's record of the result
    ties them, by the file's path in `toolUseResult.persistedOutputPath`.
- Files are created 0600 and directories 0700, regardless of umask, so
  group permissions and ACLs cannot give a collector access.
- Claude Code deletes local transcripts after `cleanupPeriodDays`, 30 by
  default.
- Transcripts are append-only in normal operation: a 2.39 MB prefix stayed
  byte-identical while the file kept growing. The first lines are a
  metadata block (`last-prompt`, `mode`, `permission-mode`,
  `worktree-state`) written together with the first message; the same
  block is appended again later.
- Per-session boilerplate (prompt snapshot, instructions, skill listing)
  makes up most of a short transcript.

A collector's root points at `~/.claude/projects`. The collector reads
every `*.jsonl` beneath the root line by line, and
`subagents/*.meta.json` and `tool-results/*.txt` as write-once files
([operations.md](../operations.md#running-the-collector)):

```toml
[[root]]
name = "claude"
path = "/home/agent/.claude/projects"
harness = "claude-code-cli"
transcripts = ["**/*.jsonl"]
write_once = ["**/subagents/*.meta.json", "**/tool-results/*.txt"]
```

## Records

- Record types seen: `user`, `assistant`, `attachment`, `ai-title`,
  `summary` (the title older versions wrote), `system`, `progress`,
  `last-prompt`, `file-history-snapshot`, `file-history-delta`, `mode`,
  `permission-mode`, `worktree-state`, `atis-latch`, `queue-operation`,
  `cost-state` and `relocated`. Most are written once per turn and carry
  no conversation.
- Each content block of an assistant turn is its own line. Records link
  through `uuid` and `parentUuid`.
- `message` is an Anthropic Messages API message. Around it the wrapper
  carries ids, `cwd`, `version`, `gitBranch` and classifier state on every
  line, and `toolUseResult` repeats a tool's result in Claude Code's own
  shape, including the whole file before an edit (`originalFile`).
- Message records (`user`, `assistant`, `system`, `attachment`,
  `progress`) carry the `version` of Claude Code that wrote them; metadata
  records (`summary`, `last-prompt`, `file-history-snapshot`,
  `permission-mode`, `queue-operation`) do not. Of claude-code-log's 164
  transcripts, only a hand-made edge case mixes versions within one file.
- A `tool_result` carries only `tool_use_id`, not the tool's name.
- Thinking blocks carry no plaintext: all 1,023 on the local transcripts
  have an empty `thinking` and an opaque `signature`. Older versions wrote
  the text: 407 of 421 in claude-code-log's test data.
- `queue-operation` holds text that reaches the transcript again as a user
  turn.
- Attachments carry the user's email (`userEmail`) and organisation
  (`organizationUuid`).
- A `system` record's `content` is text such as a recap of the session
  (`away_summary`) or a warning; its other fields are hook paths and
  timings.
- Text that Claude Code injects into the user's turn, such as
  `<system-reminder>`, is not marked apart from the prompt in the API
  message.

## Where the bytes go

On the local transcripts the conversation is about a quarter of the string
bytes, thinking signatures a fifth, `toolUseResult` a fifth, injected
context in attachments a tenth, and ids and metadata the rest. Values nest
at most 14 deep.

## What the parser reads

`ClaudeCode` in `crates/taipe-parsers/src/claude_code.rs`:

- From an entry's stream path: whether it is a transcript's line, a tool
  output file or a subagent's metadata file, and a tool output file's
  session, the `<session-id>` directory it sits in. Text in both a tool
  output file and its transcript's `tool_result` is found twice.
- From the wrapper: `type`, `uuid`, `sessionId`, `agentId` and
  `timestamp`, when present.
- From `message`: `role`, and content blocks of type `text`, `thinking`,
  `tool_use` (`id`, `name`, `input`) and `tool_result` (`tool_use_id`,
  `content`). `image`, `document` and `redacted_thinking` blocks yield no
  doc. Fields Claude Code adds to a block, such as `caller`, stay out.
- Of records without a `message`: `ai-title`, `summary` and `attachment`
  whole, without the wrapper keys listed in `WRAPPER` there, and the
  `content` of `system`. The rest are metadata and yield nothing.
- Never: `signature`, image data, `toolUseResult`, `persistedOutputPath`
  included, and a whole record that parses and carries `userEmail` or
  `organizationUuid`. A line that does not parse is indexed as its raw
  text, those keys included
  ([spec/index.md](../spec/index.md#parsers)).

## Related

The Agent SDK's `SessionStore` contract describes the same model: entries
keyed by project key, session id and subpath, opaque and ordered, and
deduplicated by `uuid`.

## References

- Anthropic Messages API: https://platform.claude.com/docs/en/api/messages
- Claude Code data retention: https://code.claude.com/docs/en/data-usage
- Agent SDK session storage:
  https://code.claude.com/docs/en/agent-sdk/session-storage
