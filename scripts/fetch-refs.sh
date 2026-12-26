#!/usr/bin/env bash
set -euo pipefail

usage() {
  echo "usage: ${0##*/} [JOBS]" >&2
  exit 2
}

[[ $# -le 1 ]] || usage
jobs=${1:-4}
[[ $jobs =~ ^[1-9][0-9]*$ ]] || usage

repos=(
  linux https://github.com/torvalds/linux
  systemd https://github.com/systemd/systemd
  util-linux https://github.com/util-linux/util-linux
  systemfd https://github.com/mitsuhiko/systemfd
  listenfd https://github.com/mitsuhiko/listenfd
  rust-landlock https://github.com/landlock-lsm/rust-landlock
  seccompiler https://github.com/rust-vmm/seccompiler
  rust-vmm https://github.com/rust-vmm/rust-vmm

  compio https://github.com/compio-rs/compio
  compio-website https://github.com/compio-rs/compio-website
  synchrony https://github.com/compio-rs/synchrony
  thin-cell https://github.com/compio-rs/thin-cell
  see https://github.com/compio-rs/see
  io-uring https://github.com/tokio-rs/io-uring
  liburing https://github.com/axboe/liburing
  polling https://github.com/smol-rs/polling
  rustix https://github.com/bytecodealliance/rustix
  socket2 https://github.com/rust-lang/socket2
  flume https://github.com/zesterer/flume

  snow https://github.com/mcginty/snow
  noise_spec https://github.com/noiseprotocol/noise_spec
  wireguard-go https://github.com/WireGuard/wireguard-go
  tailscale https://github.com/tailscale/tailscale
  wireguard-linux https://git.zx2c4.com/wireguard-linux
  amneziawg-go https://github.com/amnezia-vpn/amneziawg-go
  amneziawg-linux-kernel-module https://github.com/amnezia-vpn/amneziawg-linux-kernel-module
  amnezia-client https://github.com/amnezia-vpn/amnezia-client
  amnezia-xray-core https://github.com/amnezia-vpn/amnezia-xray-core
  libagw https://github.com/amnezia-vpn/libagw
  tproxy https://github.com/amnezia-vpn/tproxy
  REALITY https://github.com/XTLS/REALITY
  obfs4 https://github.com/Yawning/obfs4
  mtg https://github.com/9seconds/mtg
  tdesktop https://github.com/telegramdesktop/tdesktop
  monogram https://github.com/monogram-android/monogram

  curve25519-dalek https://github.com/dalek-cryptography/curve25519-dalek
  curve25519-dalek-elligator https://github.com/jmwample/curve25519-dalek
  elligator2 https://github.com/adezdev/elligator2
  fiat-crypto https://github.com/mit-plv/fiat-crypto
  libcrux https://github.com/cryspen/libcrux
  C2SP https://github.com/C2SP/C2SP

  protobuf https://github.com/protocolbuffers/protobuf
  prost https://github.com/tokio-rs/prost
  protox https://github.com/andrewhickman/protox

  rusqlite https://github.com/rusqlite/rusqlite
  sqlite https://github.com/sqlite/sqlite
  sqlite-zstd https://github.com/phiresky/sqlite-zstd
  zstd-rs https://github.com/gyscos/zstd-rs
  libzstd-rs-sys https://github.com/trifectatechfoundation/libzstd-rs-sys

  notify https://github.com/notify-rs/notify

  gitleaks https://github.com/gitleaks/gitleaks
  styleguide https://github.com/google/styleguide

  claude-agent-sdk-python https://github.com/anthropics/claude-agent-sdk-python
  claude-agent-sdk-typescript https://github.com/anthropics/claude-agent-sdk-typescript
  claude-code https://github.com/anthropics/claude-code
  claude-code-log https://github.com/daaain/claude-code-log
  codex https://github.com/openai/codex
  pi https://github.com/earendil-works/pi
)

fetch_repo() {
  local name=$1 url=$2 out
  if [[ -e $name && ! -d $name/.git ]]; then
    printf 'FAIL %s: %s exists and is not a git checkout\n' "$name" "$PWD/$name"
    return 1
  fi
  if out=$(
    if [[ -d $name/.git ]]; then
      git -C "$name" fetch --quiet --depth 1 --no-tags origin HEAD &&
        git -C "$name" checkout --quiet --detach FETCH_HEAD
    else
      git clone --quiet --depth 1 --no-tags "$url" "$name"
    fi 2>&1
  ); then
    printf 'ok   %s %s\n' "$name" "$(git -C "$name" rev-parse --short HEAD)"
  else
    printf 'FAIL %s\n%s\n' "$name" "$out"
    return 1
  fi
}
export -f fetch_repo
export GIT_TERMINAL_PROMPT=0

printf 'fetching %d repos into %s with %d jobs\n' $((${#repos[@]} / 2)) "$PWD" "$jobs" >&2
if ! printf '%s\0' "${repos[@]}" | xargs -0 -n 2 -P "$jobs" bash -c 'fetch_repo "$@"' _; then
  echo "some repos failed to fetch" >&2
  exit 1
fi
