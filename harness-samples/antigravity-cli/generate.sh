#!/usr/bin/env bash
# usage: generate.sh /path/to/antigravity OUT_DIR
#
# Runs Antigravity CLI against fake_model.py and copies the conversations it
# made into OUT_DIR. The harness has no option for its data directory: it
# writes to ~/.gemini/antigravity-cli/brain, and the conversations stay there.
set -euo pipefail

if [ $# -ne 2 ]; then
	echo "usage: $0 /path/to/antigravity OUT_DIR" >&2
	exit 2
fi

here=$(cd "$(dirname "$0")" && pwd)
agy=$(realpath "$1")
mkdir -p "$2"
out=$(realpath "$2")
if [ -n "$(ls -A "$out")" ]; then
	echo "$out is not empty" >&2
	exit 2
fi

brain=$HOME/.gemini/antigravity-cli/brain
work=${TAIPE_SAMPLE_WORK:-/tmp/taipe-sample-work}
mkdir -p "$work" "$brain"

scratch=$(mktemp -d)
python3 -I "$here/fake_model.py" "$scratch/port" &
server=$!
trap 'kill "$server" 2>/dev/null || true; rm -rf "$scratch"' EXIT
for _ in $(seq 100); do
	[ -s "$scratch/port" ] && break
	sleep 0.1
done

export GEMINI_API_KEY=fake-key
GOOGLE_GEMINI_BASE_URL=http://127.0.0.1:$(cat "$scratch/port")
export GOOGLE_GEMINI_BASE_URL

find "$brain" -mindepth 1 -maxdepth 1 -printf '%f\n' | sort >"$scratch/before"

run() {
	(cd "$work" && timeout 120 "$agy" --settings '{"modelProvider":"gemini"}' \
		--dangerously-skip-permissions --output-format stream-json "$@") \
		>"$scratch/last"
}

run -p "TAIPE_PLAIN say something"
run -p "TAIPE_TOOLS run the tools"
tools=$(grep -o '"conversation_id":"[^"]*"' "$scratch/last" | tail -1 | cut -d'"' -f4)
run -p "TAIPE_SUBAGENT start a subagent"
run --conversation "$tools" -p "TAIPE_RESUME what happened before?"
run -p "TAIPE_BACKGROUND start a slow command"
run -p "TAIPE_BIG print a long output"

find "$brain" -mindepth 1 -maxdepth 1 -printf '%f\n' | sort >"$scratch/after"
comm -13 "$scratch/before" "$scratch/after" | while read -r conversation; do
	cp -R "$brain/$conversation" "$out/"
done
