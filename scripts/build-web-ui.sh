#!/usr/bin/env bash
# Builds the taipe-web-ui WebAssembly bundle deterministically into OUTDIR,
# writing manifest.json, the uncompressed and zstd-compressed content-hashed
# assets, and taipe-web-assets.sha256.
set -euo pipefail

usage() {
  echo "usage: ${0##*/} OUTDIR" >&2
  exit 2
}

[[ $# -eq 1 && -n $1 && $1 != -* ]] || usage
outdir=$1
case $outdir in
/*) ;;
*) outdir=$PWD/$outdir ;;
esac

for tool in cargo rustc wasm-bindgen zstd jq sha256sum; do
  command -v "$tool" >/dev/null || {
    echo "${0##*/}: $tool not on PATH" >&2
    exit 1
  }
done

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$repo"

umask 022
export LC_ALL=C

expected_wb=$(awk '
  $0 == "name = \"wasm-bindgen\"" { found = 1; next }
  found && $1 == "version" { gsub(/"/, "", $3); print $3; exit }
' Cargo.lock)
actual_wb=$(wasm-bindgen --version | awk '{ print $2 }')
if [[ -z $expected_wb || $actual_wb != "$expected_wb" ]]; then
  echo "${0##*/}: wasm-bindgen $actual_wb does not match Cargo.lock ($expected_wb)" >&2
  exit 1
fi

cargo_home=${CARGO_HOME:-$HOME/.cargo}
sysroot=$(rustc --print sysroot)
rustc_commit=$(rustc -vV | sed -n 's/^commit-hash: //p')

cargo fetch --locked
target_dir=$(cargo metadata --locked --offline --format-version 1 --no-deps | jq -r .target_directory)

# rustc applies the last matching --remap-path-prefix, so the general
# prefixes come before the ones nested inside them.
remaps=(
  "$cargo_home/=cargo/"
  "$sysroot/lib/rustlib/src/rust/=/rustc/$rustc_commit/"
)
for index in "$cargo_home"/registry/src/index.crates.io-*; do
  [[ -e $index ]] || continue
  remaps+=("$index/=cr/")
done
remaps+=(
  "$repo/=./"
  "$target_dir/=target/"
)

rustflags=(--remap-path-scope=all)
for remap in "${remaps[@]}"; do
  rustflags+=("--remap-path-prefix=$remap")
done
unset RUSTFLAGS CARGO_BUILD_RUSTFLAGS
CARGO_ENCODED_RUSTFLAGS=$(
  IFS=$'\x1f'
  printf '%s' "${rustflags[*]}"
)
export CARGO_ENCODED_RUSTFLAGS

cargo build -p taipe-web-ui --profile release-small --target wasm32-unknown-unknown --locked

stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
mkdir -p "$stage/bind" "$stage/out/assets"

wasm_in=$target_dir/wasm32-unknown-unknown/release-small/taipe_web_ui.wasm
wasm-bindgen \
  --target web \
  --no-typescript \
  --remove-name-section \
  --remove-producers-section \
  --out-name app \
  --out-dir "$stage/bind" \
  "$wasm_in"

sha256_prefix() {
  sha256sum "$1" | cut -c1-16
}

rewrite_once() {
  local src=$1 dst=$2 needle=$3 replacement=$4
  grep -Fq "$needle" "$src" || {
    echo "${0##*/}: expected $needle in $src" >&2
    exit 1
  }
  local content
  content=$(<"$src")
  printf '%s\n' "${content//"$needle"/"$replacement"}" >"$dst"
}

favicon_hash=$(sha256_prefix crates/taipe-web-ui/assets/favicon.svg)
favicon_rel=assets/favicon.$favicon_hash.svg
cp crates/taipe-web-ui/assets/favicon.svg "$stage/out/$favicon_rel"

css_hash=$(sha256_prefix crates/taipe-web-ui/assets/app.css)
css_rel=assets/app.$css_hash.css
cp crates/taipe-web-ui/assets/app.css "$stage/out/$css_rel"

wasm_hash=$(sha256_prefix "$stage/bind/app_bg.wasm")
wasm_rel=assets/app.$wasm_hash.wasm
cp "$stage/bind/app_bg.wasm" "$stage/out/$wasm_rel"

rewrite_once \
  "$stage/bind/app.js" \
  "$stage/app.js" \
  "'app_bg.wasm'" \
  "'app.$wasm_hash.wasm'"
if grep -Fq 'app_bg.wasm' "$stage/app.js"; then
  echo "${0##*/}: leftover app_bg.wasm reference in rewritten app.js" >&2
  exit 1
fi
js_hash=$(sha256_prefix "$stage/app.js")
js_rel=assets/app.$js_hash.js
cp "$stage/app.js" "$stage/out/$js_rel"

rewrite_once \
  crates/taipe-web-ui/assets/boot.js \
  "$stage/boot.js" \
  '"./app.js"' \
  "\"./app.$js_hash.js\""
boot_hash=$(sha256_prefix "$stage/boot.js")
boot_rel=assets/boot.$boot_hash.js
cp "$stage/boot.js" "$stage/out/$boot_rel"

rewrite_once \
  crates/taipe-web-ui/assets/index.html \
  "$stage/index.step1.html" \
  '"/assets/favicon.svg"' \
  "\"/$favicon_rel\""
rewrite_once \
  "$stage/index.step1.html" \
  "$stage/index.step2.html" \
  '"/assets/app.css"' \
  "\"/$css_rel\""
rewrite_once \
  "$stage/index.step2.html" \
  "$stage/out/index.html" \
  '"/assets/boot.js"' \
  "\"/$boot_rel\""
index_hash=$(sha256_prefix "$stage/out/index.html")

for rel in index.html "$favicon_rel" "$css_rel" "$js_rel" "$wasm_rel" "$boot_rel"; do
  zstd -19 -T1 -f -q -o "$stage/out/$rel.zst" "$stage/out/$rel"
done

jq -n \
  --arg index_hash "$index_hash" \
  --argjson index_len "$(stat -c%s "$stage/out/index.html")" \
  --arg favicon_rel "$favicon_rel" \
  --arg favicon_hash "$favicon_hash" \
  --argjson favicon_len "$(stat -c%s "$stage/out/$favicon_rel")" \
  --arg css_rel "$css_rel" \
  --arg css_hash "$css_hash" \
  --argjson css_len "$(stat -c%s "$stage/out/$css_rel")" \
  --arg js_rel "$js_rel" \
  --arg js_hash "$js_hash" \
  --argjson js_len "$(stat -c%s "$stage/out/$js_rel")" \
  --arg wasm_rel "$wasm_rel" \
  --arg wasm_hash "$wasm_hash" \
  --argjson wasm_len "$(stat -c%s "$stage/out/$wasm_rel")" \
  --arg boot_rel "$boot_rel" \
  --arg boot_hash "$boot_hash" \
  --argjson boot_len "$(stat -c%s "$stage/out/$boot_rel")" \
  '{
    version: 1,
    assets: ([
      {
        path: "/",
        file: "index.html.zst",
        content_type: "text/html; charset=utf-8",
        cache_control: "no-cache",
        etag_zstd: ("\"" + $index_hash + "-zstd\""),
        etag_identity: ("\"" + $index_hash + "\""),
        uncompressed_len: $index_len
      },
      {
        path: ("/" + $favicon_rel),
        file: ($favicon_rel + ".zst"),
        content_type: "image/svg+xml",
        cache_control: "public, max-age=31536000, immutable",
        etag_zstd: ("\"" + $favicon_hash + "-zstd\""),
        etag_identity: ("\"" + $favicon_hash + "\""),
        uncompressed_len: $favicon_len
      },
      {
        path: ("/" + $css_rel),
        file: ($css_rel + ".zst"),
        content_type: "text/css; charset=utf-8",
        cache_control: "public, max-age=31536000, immutable",
        etag_zstd: ("\"" + $css_hash + "-zstd\""),
        etag_identity: ("\"" + $css_hash + "\""),
        uncompressed_len: $css_len
      },
      {
        path: ("/" + $js_rel),
        file: ($js_rel + ".zst"),
        content_type: "text/javascript; charset=utf-8",
        cache_control: "public, max-age=31536000, immutable",
        etag_zstd: ("\"" + $js_hash + "-zstd\""),
        etag_identity: ("\"" + $js_hash + "\""),
        uncompressed_len: $js_len
      },
      {
        path: ("/" + $wasm_rel),
        file: ($wasm_rel + ".zst"),
        content_type: "application/wasm",
        cache_control: "public, max-age=31536000, immutable",
        etag_zstd: ("\"" + $wasm_hash + "-zstd\""),
        etag_identity: ("\"" + $wasm_hash + "\""),
        uncompressed_len: $wasm_len
      },
      {
        path: ("/" + $boot_rel),
        file: ($boot_rel + ".zst"),
        content_type: "text/javascript; charset=utf-8",
        cache_control: "public, max-age=31536000, immutable",
        etag_zstd: ("\"" + $boot_hash + "-zstd\""),
        etag_identity: ("\"" + $boot_hash + "\""),
        uncompressed_len: $boot_len
      }
    ] | sort_by(.path))
  }' >"$stage/out/manifest.json"

(
  cd "$stage/out"
  mapfile -t files < <(find . -type f ! -name 'taipe-web-assets.sha256' -printf '%P\n' | LC_ALL=C sort)
  sha256sum -- "${files[@]}" >taipe-web-assets.sha256
  sha256sum --check --quiet taipe-web-assets.sha256
)

mkdir -p "$outdir"
rm -rf \
  "$outdir/assets" \
  "$outdir/index.html" \
  "$outdir/index.html.zst" \
  "$outdir/manifest.json" \
  "$outdir/taipe-web-assets.sha256"
cp -R "$stage/out/." "$outdir/"
