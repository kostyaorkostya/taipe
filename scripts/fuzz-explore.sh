#!/usr/bin/env bash
# Runs every fuzz target for a fixed time from the given seed, keeping the inputs
# it finds in fuzz/corpus and a failing input in fuzz/artifacts; exits 1 if any
# target fails, after running them all.
set -euo pipefail

seconds_per_target=900
seconds_per_input=60

usage() {
  echo "usage: ${0##*/} SEED" >&2
  exit 2
}

[[ $# -eq 1 && $1 =~ ^[1-9][0-9]{0,9}$ ]] && (($1 <= 4294967295)) || usage
seed=$1

fuzz=$(cd "$(dirname "${BASH_SOURCE[0]}")/../fuzz" && pwd)
cd "$fuzz"

host=$(rustc --print host-tuple)

echo "seed $seed"
failed=()
for source in fuzz_targets/*.rs; do
  target=$(basename "$source" .rs)
  seeds=()
  if [[ -d seeds/$target ]]; then
    seeds=("seeds/$target")
  fi
  mkdir -p "corpus/$target"
  if ! cargo fuzz run --target "$host" "$target" "corpus/$target" "${seeds[@]}" -- -max_total_time="$seconds_per_target" -timeout="$seconds_per_input" -seed="$seed"; then
    failed+=("$target")
  fi
done

for target in "${failed[@]}"; do
  echo "FAIL  $target, seed $seed"
done
[[ ${#failed[@]} -eq 0 ]]
