#!/usr/bin/env bash
set -euo pipefail

usage() {
	echo "usage: ${0##*/} [--keep-symbols] [TARGET...]" >&2
	exit 2
}

keep_symbols=false
if [[ ${1-} == --keep-symbols ]]; then
	keep_symbols=true
	shift
fi
[[ ${1-} != -* ]] || usage

declare -A profiles=(
	["taipe-server"]=release
	["taipe"]=release-small
	["taipe-collector"]=release-small
)
targets=("$@")
[[ ${#targets[@]} -gt 0 ]] || targets=(x86_64-unknown-linux-musl aarch64-unknown-linux-musl)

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
for tool in cargo-zigbuild zig jq; do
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
# zig cc drops the symbol table too when asked to strip debug info, so a
# build that keeps symbols strips nothing here and its debug info below.
if $keep_symbols; then
	rustflags+=(-Cstrip=none)
fi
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
		out=$dist/$bin-$target
		if $keep_symbols; then
			"$llvm_objcopy" --strip-debug "$target_dir/$target/${profiles[$bin]}/$bin" "$out"
		else
			cp "$target_dir/$target/${profiles[$bin]}/$bin" "$out"
		fi
		headers=$("$llvm_readelf" --file-header --program-headers "$out")
		if ! grep -qE '^ *Type: +DYN' <<<"$headers" || grep -q INTERP <<<"$headers"; then
			echo "${0##*/}: $out is not a static PIE" >&2
			exit 1
		fi
		printf '%s: %d bytes\n' "${out##*/}" "$(stat -c%s "$out")"
	done
done

(cd "$dist" && sha256sum -- * >SHA256SUMS)
cat "$dist/SHA256SUMS"
