#!/usr/bin/env bash
# Usage: generate.sh PATH_TO_PI OUT_DIR
# Runs every TAIPE_* scenario of pi against fake_model.py and leaves pi's
# agent dir (session store included) in OUT_DIR/agent.
set -euo pipefail

if [ $# -ne 2 ]; then
	echo "usage: $0 PATH_TO_PI OUT_DIR" >&2
	exit 2
fi

HERE=$(cd "$(dirname "$0")" && pwd)
PI=$(realpath "$1")
mkdir -p "$2"
OUT=$(cd "$2" && pwd)
AGENT_DIR=$OUT/agent
WORK=${TAIPE_SAMPLE_WORK:-/tmp/taipe-sample-work}
PKG_DIR=$(cd "$(dirname "$PI")/../.." && pwd)
SUBAGENT_EXT=$PKG_DIR/examples/extensions/subagent/index.ts

rm -rf "$AGENT_DIR"
mkdir -p "$AGENT_DIR/agents" "$WORK"

PORT_FILE=$WORK/port
rm -f "$PORT_FILE"
python3 -I "$HERE/fake_model.py" --port-file "$PORT_FILE" --log "$WORK/requests.jsonl" &
SERVER_PID=$!
trap 'kill "$SERVER_PID" 2>/dev/null || true' EXIT
for _ in $(seq 100); do
	[ -s "$PORT_FILE" ] && break
	sleep 0.1
done
PORT=$(cat "$PORT_FILE")

cat >"$AGENT_DIR/models.json" <<EOF
{
  "providers": {
    "taipe-fake": {
      "baseUrl": "http://127.0.0.1:$PORT/v1",
      "api": "openai-completions",
      "apiKey": "taipe-not-a-key",
      "models": [{ "id": "taipe-fake-model", "reasoning": true }]
    }
  }
}
EOF

cat >"$AGENT_DIR/settings.json" <<'EOF'
{ "compaction": { "keepRecentTokens": 1 } }
EOF

cat >"$AGENT_DIR/agents/worker.md" <<'EOF'
---
name: worker
description: Synthetic worker subagent for taipe fixtures
---

You are a worker subagent. Do the task and report back.
EOF

export PI_CODING_AGENT_DIR=$AGENT_DIR
export PI_OFFLINE=1
export PI_SKIP_VERSION_CHECK=1
unset PI_CODING_AGENT_SESSION_DIR

COMMON=(--offline --no-skills --no-prompt-templates --no-themes --no-context-files
	--model taipe-fake/taipe-fake-model --thinking low)

run() {
	local dir=$WORK/$1
	shift
	mkdir -p "$dir"
	(cd "$dir" && "$PI" "${COMMON[@]}" "$@" </dev/null)
}

rpc() {
	local dir=$WORK/$1
	shift
	mkdir -p "$dir"
	(cd "$dir" && python3 -I "$HERE/rpc_drive.py" "$@")
}

echo "== TAIPE_PLAIN"
run plain --no-extensions -p "TAIPE_PLAIN answer in prose"

echo "== TAIPE_TOOLS"
run tools --no-extensions -p "TAIPE_TOOLS run two tools"

echo "== TAIPE_SUBAGENT"
run subagent --no-extensions -e "$SUBAGENT_EXT" -p "TAIPE_SUBAGENT delegate to a subagent"

echo "== TAIPE_RESUME"
run tools --no-extensions --continue -p "TAIPE_RESUME second prompt"

echo "== TAIPE_BRANCH"
rpc branch \
	"prompt:TAIPE_BRANCH root prompt" \
	"prompt:TAIPE_BRANCH_A first continuation" \
	"slash:/taipe-branch" \
	"prompt:TAIPE_BRANCH_B second continuation" \
	"slash:/taipe-branch summarize" \
	"prompt:TAIPE_BRANCH_C third continuation" \
	-- "$PI" "${COMMON[@]}" --no-extensions -e "$HERE/taipe_branch_ext.ts" --mode rpc

echo "== TAIPE_EXTRAS"
rpc extras \
	"prompt:TAIPE_EXTRAS root prompt" \
	"prompt:TAIPE_AFTER nothing yet" \
	'cmd:{"type":"set_session_name","name":"taipe-extras"}' \
	'cmd:{"type":"bash","command":"echo taipe-user-bash"}' \
	'cmd:{"type":"set_thinking_level","level":"medium"}' \
	'cmd:{"type":"compact"}' \
	"prompt:TAIPE_AFTER compaction" \
	'cmd:{"type":"clone"}' \
	"prompt:TAIPE_AFTER clone" \
	-- "$PI" "${COMMON[@]}" --no-extensions --mode rpc

kill "$SERVER_PID" 2>/dev/null || true
wait "$SERVER_PID" 2>/dev/null || true
trap - EXIT

echo "work dir (scenario cwds, request log): $WORK"
echo "agent dir: $AGENT_DIR"
find "$AGENT_DIR" -type f | sort
