#!/usr/bin/env bash
# Generate an OpenCode session-store fixture against the fake model server.
#
#   generate.sh <path-to-opencode-executable> <output-dir>
#
# Needs: bash, python3, sqlite3, the opencode executable. No network beyond loopback.
set -euo pipefail

if [ $# -ne 2 ]; then
	echo "usage: $0 <opencode-executable> <output-dir>" >&2
	exit 2
fi

OC=$(realpath "$1")
mkdir -p "$2"
OUT=$(realpath "$2")
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)

if [ -n "$(ls -A "$OUT")" ]; then
	echo "output dir $OUT is not empty" >&2
	exit 2
fi

mkdir -p "$OUT/xdg/data" "$OUT/xdg/config/opencode" "$OUT/xdg/state" "$OUT/xdg/cache" \
	"$OUT/run" "$OUT/dump" "$OUT/export"
WORK=${TAIPE_SAMPLE_WORK:-/tmp/taipe-sample-work}
mkdir -p "$WORK"

PORT_FILE=$(mktemp)
rm -f "$PORT_FILE"
python3 -I "$HERE/fake_model.py" --port 0 --port-file "$PORT_FILE" 2>"$OUT/run/fake_model.log" &
SERVER_PID=$!
cleanup() {
	kill "$SERVER_PID" 2>/dev/null || true
	wait "$SERVER_PID" 2>/dev/null || true
	rm -f "$PORT_FILE"
}
trap cleanup EXIT

for _ in $(seq 100); do
	[ -s "$PORT_FILE" ] && break
	sleep 0.1
done
PORT=$(cat "$PORT_FILE")

cat >"$OUT/xdg/config/opencode/opencode.json" <<EOF
{
  "model": "taipe/taipe-model",
  "providers": {
    "taipe": {
      "name": "Taipe fake",
      "env": ["TAIPE_FAKE_API_KEY"],
      "package": "@opencode/ai/providers/openai-compatible",
      "settings": { "baseURL": "http://127.0.0.1:$PORT/v1" },
      "compatibility": { "reasoningField": "reasoning_content" },
      "models": { "taipe-model": { "name": "Taipe Model" } }
    }
  }
}
EOF

export XDG_DATA_HOME="$OUT/xdg/data" XDG_CONFIG_HOME="$OUT/xdg/config"
export XDG_STATE_HOME="$OUT/xdg/state" XDG_CACHE_HOME="$OUT/xdg/cache"
export TAIPE_FAKE_API_KEY=taipe-fake-key
export OPENCODE_DISABLE_MODELS_FETCH=1 OPENCODE_DISABLE_AUTOUPDATE=1
export OPENCODE_DISABLE_CLAUDE_CODE=1 OPENCODE_DISABLE_PROJECT_CONFIG=1
unset OPENCODE_DB OPENCODE_CONFIG OPENCODE_CONFIG_DIR OPENCODE_CONFIG_CONTENT OPENCODE_SERVER_PASSWORD

cd "$WORK"

# --standalone: a private in-process server instead of the per-user background service.
# --auto: approve tool permissions. --format json: the run's event stream on stdout.
oc_run() {
	local name=$1
	shift
	timeout 300 "$OC" run --standalone --auto --format json "$@" \
		>"$OUT/run/$name.stdout.jsonl" 2>"$OUT/run/$name.stderr.txt"
}

session_of() {
	python3 -I -c 'import json,sys; print(json.loads(open(sys.argv[1]).readline())["sessionID"])' \
		"$OUT/run/$1.stdout.jsonl"
}

oc_run plain "TAIPE_PLAIN Answer plainly without tools."
oc_run tools "TAIPE_TOOLS Run one shell command and read one missing file."
oc_run subagent "TAIPE_SUBAGENT Delegate the echo to a subagent."
TOOLS_SESSION=$(session_of tools)
oc_run resume --session "$TOOLS_SESSION" "TAIPE_RESUME Answer the second prompt."

DB="$OUT/xdg/data/opencode/opencode.db"
sql() {
	sqlite3 "file:$DB?immutable=1" "$@"
}

sql .schema >"$OUT/dump/schema.sql"
{
	for t in project session_v2 session_message session_part event_sequence event session_inbox blob blob_ref; do
		sql ".mode insert $t" "select * from $t order by rowid"
	done
} >"$OUT/dump/rows.sql"
{
	for t in $(sql "select name from sqlite_master where type='table' and name not like 'sqlite_%' order by name"); do
		printf '%s\t%s\n' "$t" "$(sql "select count(*) from \"$t\"")"
	done
} >"$OUT/dump/row-counts.tsv"
sql ".mode json" "select * from session_v2 order by time_created" >"$OUT/dump/session_v2.json"
sql ".mode json" "select * from session_message order by session_id, seq" >"$OUT/dump/session_message.json"
sql ".mode json" "select * from session_part order by session_id, message_id, ordinal" >"$OUT/dump/session_part.json"

# One export per session, named by scenario; the child session is found through parent_id.
export_session() {
	timeout 120 "$OC" session export --standalone "$2" >"$OUT/export/$1.json" 2>"$OUT/export/$1.stderr.txt"
}
PLAIN_SESSION=$(session_of plain)
SUBAGENT_SESSION=$(session_of subagent)
CHILD_SESSION=$(sql "select id from session_v2 where parent_id = '$SUBAGENT_SESSION'")
export_session plain "$PLAIN_SESSION"
export_session tools-resume "$TOOLS_SESSION"
export_session subagent-parent "$SUBAGENT_SESSION"
export_session subagent-child "$CHILD_SESSION"
timeout 120 "$OC" session export --standalone --sanitize "$TOOLS_SESSION" \
	>"$OUT/export/tools-resume.sanitized.json" 2>"$OUT/export/tools-resume.sanitized.stderr.txt"

{
	printf 'opencode\t%s\n' "$("$OC" --version)"
	printf 'plain\t%s\n' "$PLAIN_SESSION"
	printf 'tools+resume\t%s\n' "$TOOLS_SESSION"
	printf 'subagent-parent\t%s\n' "$SUBAGENT_SESSION"
	printf 'subagent-child\t%s\n' "$CHILD_SESSION"
} >"$OUT/run/sessions.tsv"

find "$OUT/xdg" -printf '%M %s %P\n' | sort -k3 >"$OUT/dump/tree.txt"
# The cache holds only a helper binary the harness unpacks (opencode-pty); it is listed in
# tree.txt and dropped from the fixture.
rm -rf "$OUT/xdg/cache/opencode/bin"
echo "fixture written to $OUT"
