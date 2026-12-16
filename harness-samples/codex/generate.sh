#!/usr/bin/env bash
# usage: generate.sh /path/to/codex OUT_DIR
#
# Runs the Codex CLI against fake_model.py and leaves its whole CODEX_HOME in OUT_DIR.
# Optional environment:
#   TAIPE_CODEX_SANDBOX  sandbox mode for model-issued shell commands (default: read-only)
#   TAIPE_SAMPLE_WORK    working directory of the sessions (default: /tmp/taipe-sample-work)
#   TAIPE_REQUEST_LOG    file that receives every request body the harness sent
set -euo pipefail

if [ "$#" -ne 2 ]; then
	echo "usage: $0 /path/to/codex OUT_DIR" >&2
	exit 2
fi

here=$(cd "$(dirname "$0")" && pwd)
codex=$(cd "$(dirname "$1")" && pwd)/$(basename "$1")
mkdir -p "$2"
out=$(cd "$2" && pwd)
sandbox=${TAIPE_CODEX_SANDBOX:-read-only}
work=${TAIPE_SAMPLE_WORK:-/tmp/taipe-sample-work}
mkdir -p "$work"

if [ -n "$(ls -A "$out")" ]; then
	echo "$out is not empty" >&2
	exit 2
fi

scratch=$(mktemp -d)
port_file=$scratch/port
server_args=(--port-file "$port_file")
if [ -n "${TAIPE_REQUEST_LOG:-}" ]; then
	server_args+=(--request-log "$TAIPE_REQUEST_LOG")
fi
python3 -I "$here/fake_model.py" "${server_args[@]}" &
server_pid=$!
cleanup() {
	kill "$server_pid" 2>/dev/null || true
	rm -rf "$scratch"
}
trap cleanup EXIT

for _ in $(seq 100); do
	[ -s "$port_file" ] && break
	sleep 0.1
done
port=$(cat "$port_file")

export CODEX_HOME=$out
export TAIPE_FAKE_API_KEY=synthetic-not-a-secret
export NO_PROXY=127.0.0.1,localhost
export no_proxy=127.0.0.1,localhost
unset OPENAI_API_KEY OPENAI_BASE_URL CODEX_API_KEY

provider=(
	-c 'model="taipe-fake-model"'
	-c 'model_provider="taipe-fake"'
	-c 'model_providers.taipe-fake.name="taipe-fake"'
	-c "model_providers.taipe-fake.base_url=\"http://127.0.0.1:$port/v1\""
	-c 'model_providers.taipe-fake.wire_api="responses"'
	-c 'model_providers.taipe-fake.env_key="TAIPE_FAKE_API_KEY"'
)

run() {
	(cd "$work" && "$codex" exec "${provider[@]}" --skip-git-repo-check --sandbox "$sandbox" "$@" </dev/null)
}

session_id_of() {
	local file
	file=$(grep -rl --include='rollout-*.jsonl' "$1" "$out/sessions" | head -n 1)
	basename "$file" .jsonl | grep -oE '[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$'
}

run "TAIPE_PLAIN answer without tools"
run "TAIPE_TOOLS run two tools"
run "TAIPE_SUBAGENT delegate to a subagent"
run resume "$(session_id_of 'TAIPE_TOOLS run two tools')" "TAIPE_RESUME answer the second prompt"

rm -rf "$out/.tmp"
find "$out/sessions" -type f | sort
