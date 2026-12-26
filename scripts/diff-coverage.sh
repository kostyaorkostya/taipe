#!/usr/bin/env bash
# Lists the lines changed since a jj revision that hold code no test runs.
set -euo pipefail

usage() {
  echo "usage: ${0##*/} [-r BASE] [CARGO-LLVM-COV-REPORT-ARG...]" >&2
  exit 2
}

base=@-
while getopts r: opt; do
  case $opt in
  r) base=$OPTARG ;;
  *) usage ;;
  esac
done
shift $((OPTIND - 1))

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$repo"

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

jj diff --git --from "$base" >"$work/diff"
awk '
  /^\+\+\+ / { file = substr($2, 3); next }
  /^@@ / { split($3, to, ","); line = substr(to[1], 2); next }
  file !~ /\.rs$/ { next }
  /^\+/ { print file "\t" line++; next }
  /^ / { line++ }
' "$work/diff" >"$work/changed"
if [[ ! -s $work/changed ]]; then
  echo "${0##*/}: no Rust lines changed since $base" >&2
  exit 0
fi

"$repo/scripts/coverage.sh" --json --output-path "$work/coverage.json" "$@" >&2

jq -r --arg root "$repo/" --rawfile changed "$work/changed" '
  ($changed | split("\n") | map(select(. != "") | split("\t"))
    | group_by(.[0]) | map({key: .[0][0], value: map(.[1] | tonumber)})
    | from_entries) as $lines
  | .data[0]
  | ([.files[].filename] | map({key: ., value: true}) | from_entries) as $reported
  | [.functions[] | .filenames as $names | .regions[]
    | {file: $names[.[5]], start: [.[0], .[1]], end: [.[2], .[3]], count: .[4]}
    | select($reported[.file])
    | .file |= ltrimstr($root)
    | select($lines[.file])]
  | group_by([.file, .start, .end])
  | map(select(all(.[]; .count == 0)) | .[0])
  | map(. as $region | $lines[.file][]
    | select(. >= $region.start[0] and . <= $region.end[0])
    | {file: $region.file, line: .,
      column: (if . == $region.start[0] then $region.start[1] else 0 end)})
  | group_by([.file, .line])
  | map(.[0] + {column: (map(.column) | map(select(. > 0)) | min // 0)})
  | .[] | [.file, .line, .column] | @tsv
' "$work/coverage.json" >"$work/uncovered"

awk -F '\t' '
  {
    if (!(($1, $2) in text)) {
      while ((getline source < $1) > 0) text[$1, ++n[$1]] = source
      close($1)
    }
    source = text[$1, $2]
    if (source ~ /^[[:space:]]*[]});,]*[[:space:]]*(\/\/.*)?$/) next
    column = $3 ? $3 : match(source, /[^[:space:]]/)
    sub(/^[[:space:]]+/, "", source)
    printf "%s:%d:%d: %s\n", $1, $2, column, source
    found = 1
  }
  END { exit found }
' "$work/uncovered"
