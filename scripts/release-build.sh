#!/usr/bin/env bash
set -euo pipefail

usage() {
  echo "usage: ${0##*/} [TARGET...]" >&2
  exit 2
}

[[ ${1-} != -* ]] || usage

declare -A profiles=(
  ["taipe-server"]=release
  ["taipe-bench"]=release
  ["taipe"]=release-small
  ["taipe-collector"]=release-small
)
targets=("$@")
[[ ${#targets[@]} -gt 0 ]] || targets=(x86_64-unknown-linux-musl aarch64-unknown-linux-musl)
declare -A debian_arches
for target in "${targets[@]}"; do
  case $target in
  x86_64-*) debian_arches[$target]=amd64 ;;
  aarch64-*) debian_arches[$target]=arm64 ;;
  *)
    echo "${0##*/}: no Debian architecture for $target" >&2
    exit 1
    ;;
  esac
done

find_llvm_tool() {
  local name=$1 versioned
  if command -v "$name" >/dev/null; then
    printf '%s\n' "$name"
    return
  fi
  versioned=$(compgen -c "$name-" | grep -E "^$name-[0-9]+$" | sort -V | tail -n1 || true)
  if [[ -z $versioned ]]; then
    echo "${0##*/}: no $name or $name-N on PATH; install LLVM" >&2
    exit 1
  fi
  printf '%s\n' "$versioned"
}

llvm_readelf=$(find_llvm_tool llvm-readelf)
llvm_objcopy=$(find_llvm_tool llvm-objcopy)
for tool in cargo-zigbuild zig jq dpkg-deb wasm-bindgen zstd; do
  command -v "$tool" >/dev/null || {
    echo "${0##*/}: $tool not on PATH" >&2
    exit 1
  }
done

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$repo"

cargo_home=${CARGO_HOME:-$HOME/.cargo}
sysroot=$(rustc --print sysroot)
rustc_commit=$(rustc -vV | sed -n 's/^commit-hash: //p')

cargo fetch --locked
target_dir=$(cargo metadata --locked --offline --format-version 1 --no-deps | jq -r .target_directory)

web_assets=$target_dir/web-assets
scripts/build-web-ui.sh "$web_assets"
export TAIPE_WEB_ASSETS_DIR=$web_assets
index_etag=$(jq -er '.assets[] | select(.path == "/") | .etag_zstd | strings' "$web_assets/manifest.json")
[[ $index_etag == \"*-zstd\" ]] || {
  echo "${0##*/}: web assets manifest has invalid index etag: $index_etag" >&2
  exit 1
}

# rustc applies the last matching --remap-path-prefix, so the general
# prefixes come before the ones nested inside them. With rust-src
# installed, rustc resolves std's /rustc/<commit> paths into the sysroot;
# mapping them back keeps the output independent of that component.
remaps=(
  "$cargo_home/=cargo/"
  "$sysroot/lib/rustlib/src/rust/=/rustc/$rustc_commit/"
)
for index in "$cargo_home"/registry/src/index.crates.io-*; do
  remaps+=("$index/=cr/")
done
remaps+=(
  "$repo/=./"
  "$target_dir/=target/"
)

# zig cc ignores the -static-pie rustc passes for musl targets and links
# a fixed-address executable; -pie makes it link a static PIE.
rustflags=(
  -Clink-arg=-pie
  -Cforce-unwind-tables=no
  -Cforce-frame-pointers=yes
  --remap-path-scope=all
)
for remap in "${remaps[@]}"; do
  rustflags+=("--remap-path-prefix=$remap")
done
# zig cc drops the symbol table too when asked to strip debug info, so the
# link strips nothing and each binary's two copies are stripped below.
rustflags+=(-Cstrip=none)
unset RUSTFLAGS CARGO_BUILD_RUSTFLAGS
CARGO_ENCODED_RUSTFLAGS=$(
  IFS=$'\x1f'
  printf '%s' "${rustflags[*]}"
)
export CARGO_ENCODED_RUSTFLAGS
export TARGET_CFLAGS="-fno-asynchronous-unwind-tables -fno-unwind-tables"

target_args=()
for target in "${targets[@]}"; do
  target_args+=(--target "$target")
done
for profile in release release-small; do
  bin_args=()
  for bin in "${!profiles[@]}"; do
    if [[ ${profiles[$bin]} == "$profile" ]]; then
      bin_args+=(--bin "$bin")
    fi
  done
  cargo zigbuild --profile "$profile" --locked "${target_args[@]}" "${bin_args[@]}"
done

dist=$target_dir/dist
rm -rf "$dist"
mkdir -p "$dist"

for target in "${targets[@]}"; do
  for bin in "${!profiles[@]}"; do
    built=$target_dir/$target/${profiles[$bin]}/$bin
    out=$dist/$bin-$target
    "$llvm_objcopy" --strip-all "$built" "$out"
    "$llvm_objcopy" --strip-debug "$built" "$out.symbols"
    for file in "$out" "$out.symbols"; do
      headers=$("$llvm_readelf" --file-header --program-headers "$file")
      if ! grep -qE '^ *Type: +DYN' <<<"$headers" || grep -q INTERP <<<"$headers"; then
        echo "${0##*/}: $file is not a static PIE" >&2
        exit 1
      fi
      printf '%s: %d bytes\n' "${file##*/}" "$(stat -c%s "$file")"
    done
    if ! cmp -s <("$llvm_objcopy" -O binary "$out" -) <("$llvm_objcopy" -O binary "$out.symbols" -); then
      echo "${0##*/}: $out and $out.symbols load different bytes" >&2
      exit 1
    fi
    if ! grep -q ' main$' < <("$llvm_readelf" --symbols "$out.symbols"); then
      echo "${0##*/}: $out.symbols has no symbol table" >&2
      exit 1
    fi
    if [[ $bin == taipe-server ]] && ! grep -aFq "$index_etag" "$out"; then
      echo "${0##*/}: $out does not embed web UI assets" >&2
      exit 1
    fi
  done
  bindir=$target_dir/deb/$target
  rm -rf "$bindir"
  mkdir -p "$bindir"
  for bin in taipe taipe-server taipe-collector; do
    cp "$dist/$bin-$target" "$bindir/$bin"
  done
  scripts/package-deb.sh "$bindir" "${debian_arches[$target]}" "$dist"
done

cp "$web_assets/taipe-web-assets.sha256" "$dist/taipe-web-assets.sha256"
(cd "$dist" && sha256sum -- * >SHA256SUMS)
cat "$dist/SHA256SUMS"
