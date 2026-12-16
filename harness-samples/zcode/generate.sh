#!/usr/bin/env bash
# usage: generate.sh <path to zcode.cjs or a zcode executable> <output dir>
set -euo pipefail

harness=$(realpath "$1")
mkdir -p "$2"
out=$(realpath "$2")
here=$(cd "$(dirname "$0")" && pwd)

scratch=$(mktemp -d)
work=${TAIPE_SAMPLE_WORK:-/tmp/taipe-sample-work}
mkdir -p "$work"

python3 -I "$here/fake_model.py" "$scratch/port" "$scratch/requests.jsonl" &
server=$!
trap 'kill "$server" 2>/dev/null || true; rm -rf "$scratch"' EXIT
for _ in $(seq 50); do
	[ -s "$scratch/port" ] && break
	sleep 0.1
done
port=$(cat "$scratch/port")

cat >"$scratch/provider_config.json" <<EOF
{
  "schemaVersion": 1,
  "config": {
    "providerConfigRules": {
      "providerRules": [
        {
          "providerId": "taipe-fake",
          "providerName": "Taipe fake",
          "config": {
            "group": "standard-personal",
            "access": { "type": "api-key", "apiKey": "taipe-not-a-key" },
            "api": {
              "type": "openai-chat-completions",
              "baseUrl": "http://127.0.0.1:$port/v1"
            },
            "personalModelIds": ["glm-fake"]
          }
        }
      ]
    },
    "modelConfigRules": { "providerModelRules": [], "manualProviderModelRules": [] },
    "defaultModelSelection": { "providerId": "taipe-fake", "modelId": "glm-fake" }
  }
}
EOF

export ZCODE_DATA_BASE_DIR="$out"
export ZCODE_STORAGE_DIR="$out/.zcode"
export ZCODE_SESSION_DB_PATH="$out/.zcode/cli/db/db.sqlite"
export ZCODE_LOG_DIR="$scratch/log"
export ZCODE_PERSONAL_PROVIDER_CONFIG_FILE="$scratch/provider_config.json"
export NO_PROXY=127.0.0.1 no_proxy=127.0.0.1

case "$harness" in
*.cjs | *.mjs | *.js) run=(node "$harness") ;;
*) run=("$harness") ;;
esac

zcode() {
	(cd "$work" && "${run[@]}" "$@" --cwd "$work" --mode yolo \
		--disallowed-tools "AskUserQuestion EnterPlanMode ExitPlanMode" --json --no-color)
}

zcode --prompt "TAIPE_PLAIN answer without tools" >"$scratch/plain.json"
zcode --prompt "TAIPE_TOOLS run echo and read a missing file" >"$scratch/tools.json"
zcode --prompt "TAIPE_SUBAGENT spawn a subagent" --agent-always-background off >"$scratch/subagent.json"
session=$(python3 -I -c 'import json,sys; print(json.load(open(sys.argv[1]))["sessionId"])' "$scratch/tools.json")
zcode --prompt "TAIPE_RESUME say something more" --resume "$session" >"$scratch/resume.json"

kill "$server"
rm -rf "$out/.zcode/cli/plugins" "$out/.zcode/cli/exec" "$out/.zcode/v2"
python3 -I - "$ZCODE_SESSION_DB_PATH" >"$out/db.dump.sql" <<'PY'
import sqlite3
import sys

db = sqlite3.connect(f"file:{sys.argv[1]}?mode=ro&immutable=1", uri=True)
for line in db.iterdump():
    print(line)
PY
