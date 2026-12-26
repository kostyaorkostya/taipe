#!/usr/bin/env bash
# Checks that the fuzz workflow restores each fuzz target's corpus once before
# the run and saves it once after, even when the run failed, under that
# target's keys; prints the steps that differ and exits 1 if any do.
set -euo pipefail

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$repo"

run_key='${{ github.run_id }}-${{ github.run_attempt }}'

expected() {
  local target
  for source in fuzz/fuzz_targets/*.rs; do
    target=$(basename "$source" .rs)
    echo "before actions/cache/restore - fuzz/corpus/$target fuzz-corpus-$target-$run_key fuzz-corpus-$target-"
    echo "after actions/cache/save always() fuzz/corpus/$target fuzz-corpus-$target-$run_key -"
  done
}

steps() {
  yq --output-format json .github/workflows/fuzz.yml | jq --raw-output '
    .jobs.fuzz.steps
    | (map(.run // "" | test("scripts/fuzz-explore\\.sh")) | index(true)) as $run
    | to_entries[]
    | select(.value.uses // "" | startswith("actions/cache"))
    | [
      (if .key < $run then "before" else "after" end),
      (.value.uses | sub("@.*"; "")),
      (.value.if // "-"),
      (.value.with.path // "-"),
      (.value.with.key // "-"),
      (.value.with["restore-keys"] // "-")
    ] | join(" ")'
}

diff <(expected | sort) <(steps | sort)
