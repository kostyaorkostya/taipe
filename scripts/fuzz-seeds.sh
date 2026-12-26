#!/usr/bin/env bash
# Fills each parser fuzz target's corpus with its fuzz/seeds directory and JSONTestSuite's parsing cases.
set -euo pipefail

suite=https://github.com/nst/JSONTestSuite
commit=1ef36fa01286573e846ac449e8683f8833c5b26a

root=$(cd "$(dirname "$0")/.." && pwd)

checkout=$(mktemp -d)
trap 'rm -rf "$checkout"' EXIT
git -C "$checkout" init --quiet
git -C "$checkout" fetch --quiet --depth 1 "$suite" "$commit"
git -C "$checkout" checkout --quiet FETCH_HEAD

for target in parse_claude_code parse_antigravity_cli; do
  corpus=$root/fuzz/corpus/$target
  mkdir -p "$corpus"
  cp "$checkout"/test_parsing/*.json "$corpus"/
  cp "$root"/fuzz/seeds/"$target"/* "$corpus"/
  echo "$(find "$corpus" -type f | wc -l) seeds in $corpus"
done
