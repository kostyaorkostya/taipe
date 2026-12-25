#!/usr/bin/env bash
# Runs the workspace tests under cargo-llvm-cov and reports their coverage,
# forwarding arguments to `cargo llvm-cov report`.
set -euo pipefail

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$repo"

# Sandboxed processes cannot write a profile at exit: seccomp kills them on
# the runtime's prctl and openat. Continuous mode (%c) maps the profile at
# startup, before the sandbox, and ELF needs counter relocation for it.
export LLVM_PROFILE_FILE_NAME='taipe-%p-%m%c.profraw'
export RUSTFLAGS="${RUSTFLAGS-} -C llvm-args=-runtime-counter-relocation"

# --no-report also keeps the profiles of earlier runs, which the report would
# merge; cargo-llvm-cov's README has `clean --workspace` come first.
cargo llvm-cov clean --workspace
cargo llvm-cov --workspace --locked --no-report

# A process run under a umask that clears the owner's read, as the backup
# tests run the CLI, writes a profile its owner cannot read, and
# llvm-profdata crashes on it rather than go on past it.
target=$(cargo metadata --format-version 1 --no-deps | jq -r .target_directory)
find "$target/llvm-cov-target" -maxdepth 1 -name '*.profraw' -exec chmod u+r {} +

# A process killed while the runtime writes its profile, before main, leaves
# it cut short; the starter kills processes as it stops. Such a profile holds
# no counts that matter, so the merge goes on past it, warning on stderr.
cargo llvm-cov report --failure-mode=all "$@"
