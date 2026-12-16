#!/bin/bash
set -euo pipefail

if [ $# -lt 2 ]; then
	echo "usage: $0 <path-to-kimi-executable> <output-dir> [work-dir]" >&2
	exit 2
fi

here=$(cd "$(dirname "$0")" && pwd)
kimi=$(realpath "$1")
mkdir -p "$2"
out=$(realpath "$2")
work=${3:-${TAIPE_SAMPLE_WORK:-/tmp/taipe-sample-work}}
mkdir -p "$work"
work=$(realpath "$work")

if [ -n "$(ls -A "$out")" ]; then
	echo "output dir $out is not empty" >&2
	exit 2
fi

scratch=$(mktemp -d)
port_file=$scratch/port
python3 -I "$here/fake_model.py" "$port_file" &
server=$!
trap 'kill "$server" 2>/dev/null || true; rm -rf "$scratch"' EXIT

for _ in $(seq 100); do
	[ -s "$port_file" ] && break
	sleep 0.1
done
port=$(cat "$port_file")

export KIMI_CODE_HOME=$out
export KIMI_MODEL_NAME=taipe-fake-model
export KIMI_MODEL_API_KEY=taipe-fake-key
export KIMI_MODEL_PROVIDER_TYPE=kimi
export KIMI_MODEL_BASE_URL=http://127.0.0.1:$port/v1
export KIMI_MODEL_CAPABILITIES=thinking,tool_use
export KIMI_DISABLE_TELEMETRY=1
export NO_PROXY=127.0.0.1,localhost
export no_proxy=127.0.0.1,localhost

cd "$work"

run() {
	"$kimi" --output-format stream-json "$@" </dev/null
}

session_of() {
	sed -n 's/.*"type":"session.resume_hint","session_id":"\([^"]*\)".*/\1/p'
}

run -p "TAIPE_PLAIN say hello" >"$scratch/plain.out"
run -p "TAIPE_TOOLS run two tools" >"$scratch/tools.out"
run -p "TAIPE_SUBAGENT delegate to a subagent" >"$scratch/subagent.out"
tools_session=$(session_of <"$scratch/tools.out")
run -S "$tools_session" -p "TAIPE_RESUME answer the second prompt" >"$scratch/resume.out"

echo "TAIPE_PLAIN    $(session_of <"$scratch/plain.out")"
echo "TAIPE_TOOLS    $tools_session"
echo "TAIPE_SUBAGENT $(session_of <"$scratch/subagent.out")"
echo "TAIPE_RESUME   $(session_of <"$scratch/resume.out")"
