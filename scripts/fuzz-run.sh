#!/usr/bin/env bash
# Runs every fuzz target for a fixed number of inputs, failing on the first crash.
set -euo pipefail

runs=20000
seed=1

fuzz=$(cd "$(dirname "${BASH_SOURCE[0]}")/../fuzz" && pwd)
cd "$fuzz"

host=$(rustc --print host-tuple)

corpus=$(mktemp -d)
trap 'rm -rf "$corpus"' EXIT

for source in fuzz_targets/*.rs; do
  target=$(basename "$source" .rs)
  seeds=()
  if [[ -d seeds/$target ]]; then
    seeds=("seeds/$target")
  fi
  mkdir "$corpus/$target"
  cargo fuzz run --target "$host" "$target" "$corpus/$target" "${seeds[@]}" -- -runs="$runs" -seed="$seed"
done
