#!/usr/bin/env bash
# Fills the parser fuzz target's corpus with fuzz/seeds and JSONTestSuite's parsing cases.
set -euo pipefail

suite=https://github.com/nst/JSONTestSuite
commit=1ef36fa01286573e846ac449e8683f8833c5b26a

root=$(cd "$(dirname "$0")/.." && pwd)
corpus=$root/fuzz/corpus/parse_claude_code
mkdir -p "$corpus"

checkout=$(mktemp -d)
trap 'rm -rf "$checkout"' EXIT
git -C "$checkout" init --quiet
git -C "$checkout" fetch --quiet --depth 1 "$suite" "$commit"
git -C "$checkout" checkout --quiet FETCH_HEAD

cp "$checkout"/test_parsing/*.json "$corpus"/
cp "$root"/fuzz/seeds/* "$corpus"/
echo "$(find "$corpus" -type f | wc -l) seeds in $corpus"
