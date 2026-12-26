#!/usr/bin/env bash
# Runs a scenario of perf/scenarios on the binaries release-build.sh makes:
# makes its corpus and query set, runs it on the stripped binaries, then
# again on those with symbols under --profile, leaving both run directories
# in RUNS.
set -euo pipefail

usage() {
  echo "usage: ${0##*/} smoke|large DIST TARGET CGROUP RUNS" >&2
  exit 2
}

[[ $# -eq 5 ]] || usage
scenario=$1 dist=$2 target=$3 cgroup=$4 runs=$5
case $scenario in
smoke) bytes=20000000 ;;
large) bytes=200000000 ;;
*) usage ;;
esac

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
perf=$repo/perf/.venv/bin/taipe-perf
corpus=$repo/perf/corpora/$scenario
bench=$dist/taipe-bench-$target

binaries() {
  local suffix=$1
  printf '%s\n' --server "$dist/taipe-server-$target$suffix" \
    --collector "$dist/taipe-collector-$target$suffix" \
    --bench "$bench"
}

mkdir -p "$repo/perf/corpora" "$runs"
"$bench" corpus generate "$corpus" --seed 1 --bytes "$bytes"
mapfile -t stripped < <(binaries "")
mapfile -t symbols < <(binaries .symbols)
"$perf" run "$repo/perf/scenarios/$scenario-index.toml" --run-dir "$runs/$scenario-index" \
  --cgroup "$cgroup" "${stripped[@]}" --keep-data
data=$(jq -r .data.path "$runs/$scenario-index/manifest.json")
"$bench" queries "$data"/data/indexes/*/index.db "$corpus/queries.jsonl" --seed 1 --per-cell 8
rm -r "$data"

status=0
"$perf" run "$repo/perf/scenarios/$scenario.toml" --run-dir "$runs/$scenario" \
  --cgroup "$cgroup" "${stripped[@]}" || status=$?
"$perf" run "$repo/perf/scenarios/$scenario.toml" --run-dir "$runs/$scenario-profiled" \
  --cgroup "$cgroup" "${symbols[@]}" --profile || status=$?
exit "$status"
