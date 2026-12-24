#!/bin/bash
set -euo pipefail

if [ $# -ne 2 ]; then
	echo "usage: $0 CLAUDE_EXECUTABLE OUT_DIR" >&2
	exit 2
fi

harness=$(realpath "$1")
mkdir -p "$2"
out=$(realpath "$2")
here=$(cd "$(dirname "$0")" && pwd)

if [ -n "$(ls -A "$out")" ]; then
	echo "$out is not empty" >&2
	exit 2
fi

work=${TAIPE_SAMPLE_WORK:-/tmp/taipe-sample-work}
mkdir -p "$work"

scratch=$(mktemp -d)
mkdir "$scratch/home"
python3 -I "$here/fake_model.py" "$scratch/port" &
server=$!
trap 'kill "$server" 2>/dev/null || true; rm -rf "$scratch"' EXIT

for _ in $(seq 100); do
	[ -s "$scratch/port" ] && break
	sleep 0.1
done
port=$(cat "$scratch/port")

plain=11111111-1111-4111-8111-111111111111
tools=22222222-2222-4222-8222-222222222222
subagent=33333333-3333-4333-8333-333333333333

run() {
	(cd "$work" && env -i \
		PATH="$PATH" \
		HOME="$scratch/home" \
		TERM=dumb \
		CLAUDE_CONFIG_DIR="$out" \
		CLAUDE_CODE_PLUGIN_CACHE_DIR="$scratch/plugins" \
		CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1 \
		ANTHROPIC_API_KEY=taipe-fake-key \
		ANTHROPIC_BASE_URL="http://127.0.0.1:$port" \
		HTTPS_PROXY=http://127.0.0.1:9 \
		HTTP_PROXY=http://127.0.0.1:9 \
		NO_PROXY=127.0.0.1 \
		timeout 120 "$harness" --safe-mode --model claude-opus-5-5 \
		--allowedTools Bash,Read,Agent "$@") >/dev/null
}

run --session-id "$plain" -p "TAIPE_PLAIN say something"
run --session-id "$tools" -p "TAIPE_TOOLS run the tools"
run --session-id "$subagent" -p "TAIPE_SUBAGENT start a subagent"
run --resume "$tools" -p "TAIPE_RESUME what happened before?"
