#!/usr/bin/env bash
# Runs every fuzz target for a fixed number of inputs from a fixed seed, failing on the first crash.
set -euo pipefail

runs=20000
seed=1

fuzz=$(cd "$(dirname "${BASH_SOURCE[0]}")/../fuzz" && pwd)
cd "$fuzz"

corpus=$(mktemp -d)
trap 'rm -rf "$corpus"' EXIT

for source in fuzz_targets/*.rs; do
	target=$(basename "$source" .rs)
	seeds=()
	if [[ -d seeds/$target ]]; then
		seeds=("seeds/$target")
	fi
	mkdir "$corpus/$target"
	cargo fuzz run "$target" "$corpus/$target" "${seeds[@]}" -- -runs="$runs" -seed="$seed"
done
