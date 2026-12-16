#!/bin/bash
set -euo pipefail

if [ $# -ne 2 ]; then
	echo "usage: $0 QWEN_EXECUTABLE OUT_DIR" >&2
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
python3 -I "$here/fake_model.py" "$scratch/port" &
server=$!
trap 'kill "$server" 2>/dev/null || true; rm -rf "$scratch"' EXIT

for _ in $(seq 100); do
	[ -s "$scratch/port" ] && break
	sleep 0.1
done
port=$(cat "$scratch/port")

export QWEN_HOME="$out"
export OPENAI_API_KEY=taipe-fake-key
export OPENAI_BASE_URL="http://127.0.0.1:$port/v1"
export OPENAI_MODEL=taipe-fake-model
export NO_PROXY=127.0.0.1,localhost
export no_proxy=127.0.0.1,localhost
export QWEN_CODE_SUPPRESS_YOLO_WARNING=1

plain=11111111-1111-4111-8111-111111111111
tools=22222222-2222-4222-8222-222222222222
subagent=33333333-3333-4333-8333-333333333333

cd "$work"
"$harness" --yolo --session-id "$plain" -p "TAIPE_PLAIN say hello"
"$harness" --yolo --session-id "$tools" -p "TAIPE_TOOLS run two tools"
"$harness" --yolo --session-id "$subagent" -p "TAIPE_SUBAGENT delegate the echo"
"$harness" --yolo --resume "$tools" -p "TAIPE_RESUME answer a second prompt"
