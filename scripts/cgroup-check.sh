#!/usr/bin/env bash
# Checks the server's cgroups, limits and OOM report on this host's kernel: as
# root under systemd, or else in a cgroup beside the caller's, whose parent is
# delegated to the caller.
set -euo pipefail

usage() {
  echo "usage: ${0##*/} TAIPE-SERVER" >&2
  exit 2
}

[[ $# -eq 1 && -x $1 ]] || usage

roles=(ingest-front ingest-worker ingest-acl ingest-key-holder query-front query-worker query-acl query-key-holder indexer verifier admin backup metrics)
unit=taipe-cgroup-check-$$
failed=0

if [[ $EUID -eq 0 && -d /run/systemd/system ]]; then
  systemd=1
  dir=$(mktemp -d /var/lib/taipe-cgroup-check.XXXXXX)
  state=/var/lib/$unit
  sockets=/run/$unit
else
  systemd=0
  own=/sys/fs/cgroup$(sed -n 's/^0:://p' /proc/self/cgroup)
  parent=${own%/*}
  [[ -w $parent/cgroup.procs && -w $parent/cgroup.subtree_control ]] || {
    echo "${0##*/}: run as root under systemd, or where the parent of your cgroup, $parent, is delegated to you" >&2
    exit 2
  }
  root=$parent/$unit
  dir=$(mktemp -d)
  state=$dir/state
  sockets=$dir
  added=()
fi

cleanup() {
  if ((systemd)); then
    systemctl stop "$unit" 2>/dev/null || true
  elif [[ -d $root ]]; then
    echo 1 >"$root/cgroup.kill" || true
    wait 2>/dev/null || true
    for _ in $(seq 50); do
      find "$root" -depth -type d -exec rmdir {} + 2>/dev/null && break
      sleep 0.1
    done
    for controller in "${added[@]}"; do
      echo "-$controller" >"$parent/cgroup.subtree_control" || true
    done
  fi
  rm -rf "$dir"
}
trap cleanup EXIT

check() {
  local what=$1
  shift
  if "$@"; then
    echo "ok    $what"
  else
    echo "FAIL  $what"
    failed=1
  fi
}

chmod 755 "$dir"
install -m 755 "$1" "$dir/taipe-server"
head -c32 /dev/urandom >"$dir/server.key"
chmod 600 "$dir/server.key"
cat >"$dir/server.toml" <<EOF
data = "$state"
key = "server.key"
[log]
format = "json"
[listen]
ingest = "127.0.0.1:0"
query = "127.0.0.1:0"
admin = "$sockets/admin.sock"
backup = "$sockets/backup.sock"
metrics = "$sockets/metrics.sock"
[ingest.worker]
rules = []
[chaos]
mode = "on"
interval = "1s"
settle = "2s"
[chaos.slow]
duration = "3s"
query-acl = 1
[chaos.squeeze]
duration = "3s"
admin = 1
EOF
chmod 644 "$dir/server.toml"

journal() {
  if ((systemd)); then
    journalctl --unit="$unit" --output=cat --no-pager
  else
    cat "$dir/server.log"
  fi
}

unit_failed() {
  echo "FAIL  the unit runs"
  journal || true
  exit 1
}

if ((systemd)); then
  starter_adj=-500
  systemd-run --unit="$unit" \
    --property=Type=notify \
    --property=NotifyAccess=main \
    --property=DynamicUser=yes \
    --property=StateDirectory="$unit" \
    --property=RuntimeDirectory="$unit" \
    --property=LoadCredential="server.key:$dir/server.key" \
    --property="Delegate=cpu memory pids" \
    --property=ProtectControlGroupsEx=private \
    --property=TasksMax=2048 \
    --property=LimitNOFILE=65536 \
    --property=KillMode=mixed \
    --property=OOMScoreAdjust="$starter_adj" \
    "$dir/taipe-server" run --config "$dir/server.toml" || unit_failed

  cgroup=$(systemctl show --property=ControlGroup --value "$unit")
  main=$(systemctl show --property=MainPID --value "$unit")
  [[ -n $cgroup && $main != 0 ]] || unit_failed
  root=/sys/fs/cgroup$cgroup
else
  for controller in cpu memory pids; do
    if grep -qw "$controller" "$parent/cgroup.controllers" && ! grep -qw "$controller" "$parent/cgroup.subtree_control"; then
      echo "+$controller" >"$parent/cgroup.subtree_control"
      added+=("$controller")
    fi
  done
  mkdir "$root"
  python3 -c 'import os, sys; os.setxattr(sys.argv[1], "user.delegate", b"1")' "$root"
  starter_adj=$(</proc/self/oom_score_adj)
  (
    echo 0 >"$root/cgroup.procs"
    exec "$dir/taipe-server" run --config "$dir/server.toml"
  ) >"$dir/server.log" 2>&1 &
  main=$!
fi

leaf_pid() {
  head -n1 "$root/server/$1/cgroup.procs" 2>/dev/null || true
}

logged() {
  grep -q -- "$1" <<<"$(journal)"
}

not_logged() {
  ! logged "$1"
}

eventually() {
  for _ in $(seq 150); do
    "$@" && return 0
    sleep 0.2
  done
  return 1
}

holds() {
  [[ $(cat "$1" 2>/dev/null) == "$2" ]]
}

lifted() {
  holds "$1" max
}

set_below_max() {
  local value
  value=$(cat "$1" 2>/dev/null) || return 1
  [[ -n $value && $value != max ]]
}

scrape_metrics() {
  python3 - "$sockets/metrics.sock" <<'PY'
import socket, sys
with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
    s.settimeout(5)
    s.connect(sys.argv[1])
    s.sendall(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
    chunks = []
    while True:
        chunk = s.recv(65536)
        if not chunk:
            break
        chunks.append(chunk)
raw = b"".join(chunks).decode("utf-8")
head, body = raw.split("\r\n\r\n", 1)
if not head.startswith("HTTP/1.1 200 "):
    sys.exit(1)
sys.stdout.write(body)
PY
}

metric_value() {
  local body
  body=$(scrape_metrics 2>/dev/null) || return 1
  awk -v s="$1" '$1 == s { print $2; found = 1; exit } END { exit !found }' <<<"$body"
}

metric_eq() {
  local value
  value=$(metric_value "$1") || return 1
  [[ $value == "$2" ]]
}

metric_gt_zero() {
  local value
  value=$(metric_value "$1") || return 1
  [[ $value =~ ^[0-9]+$ && $value -gt 0 ]]
}

metric_seconds_gt_zero() {
  local value
  value=$(metric_value "$1") || return 1
  [[ $value =~ ^[0-9]+\.[0-9]{6}$ && $value != 0.000000 ]]
}

for _ in $(seq 100); do
  started=1
  for role in "${roles[@]}"; do
    [[ -n $(leaf_pid "$role") ]] || started=0
  done
  ((started)) && break
  sleep 0.2
done

check "the starter took over its cgroup" not_logged 'running the processes without cgroups'
if [[ -e /proc/pressure/memory ]]; then
  check "the starter watches its cgroup's memory pressure" logged 'watching memory pressure'
else
  echo "skip  memory pressure: the kernel has no PSI"
fi
check "the starter runs in supervisor" \
  grep -qx "$main" "$root/supervisor/cgroup.procs"

for role in "${roles[@]}"; do
  pid=$(leaf_pid "$role")
  check "$role runs alone in its cgroup" \
    test -n "$pid" -a "$(wc -l <"$root/server/$role/cgroup.procs")" -eq 1
  [[ -n $pid ]] || continue
  read -r -a args < <(tr '\0' ' ' <"/proc/$pid/cmdline") || true
  check "the process in $role's cgroup is $role" test "${args[2]-}" = "$role"
done

controllers=$(cat "$root/cgroup.controllers" 2>/dev/null || true)
check "cpu is enabled for the processes" grep -qw cpu "$root/server/cgroup.subtree_control"
check "the indexer's cpu.weight is 50" grep -qx 50 "$root/server/indexer/cpu.weight"
if [[ -e $root/server/verifier/cpu.idle ]]; then
  check "the verifier gets only idle CPU" grep -qx 1 "$root/server/verifier/cpu.idle"
else
  echo "skip  cpu.idle: the kernel is older than 5.15"
fi
check "chaos slows the query ACL server's CPU" \
  eventually holds "$root/server/query-acl/cpu.max" "10000 100000"
check "and lifts the cap after its duration" eventually holds "$root/server/query-acl/cpu.max" "max 100000"
check "/metrics exports non-zero server cpu_usage_seconds_total" \
  eventually metric_seconds_gt_zero 'taipe_starter_cgroup_cpu_usage_seconds_total{process="starter",cgroup="server"}'
check "/metrics exports non-zero indexer cpu_usage_seconds_total" \
  eventually metric_seconds_gt_zero 'taipe_starter_cgroup_cpu_usage_seconds_total{process="starter",cgroup="indexer"}'

if grep -qw pids <<<"$controllers"; then
  check "pids is enabled for the processes" grep -qw pids "$root/server/cgroup.subtree_control"
  check "the indexer's pids.max is 7" grep -qx 7 "$root/server/indexer/pids.max"
  check "the query worker's pids.max is 7" grep -qx 7 "$root/server/query-worker/pids.max"
  check "the ingest front's pids.max is 518" grep -qx 518 "$root/server/ingest-front/pids.max"
  check "the admin server's pids.max is 5" grep -qx 5 "$root/server/admin/pids.max"
  check "the starter reports the fronts' pids.max" logged '"pids_max":518'
else
  echo "skip  pids: the unit's cgroup has no pids controller"
  check "the starter reports no pids.max" not_logged '"pids_max"'
fi
if ((systemd)); then
  check "the unit's pids.max is its TasksMax=" grep -qx 2048 "$root/pids.max"
  check "the starter's descriptor limit is the unit's LimitNOFILE=" \
    grep -q '^Max open files  *65536  *65536 ' "/proc/$main/limits"
fi

rank() {
  cat "/proc/$1/oom_score_adj" 2>/dev/null || echo 0
}
check "the starter keeps the unit's oom_score_adj" test "$(rank "$main")" -eq "$starter_adj"
check "the indexer ranks before the ingest worker for the OOM killer" \
  test "$(rank "$(leaf_pid indexer)")" -gt "$(rank "$(leaf_pid ingest-worker)")"
check "the ingest worker ranks before the starter" \
  test "$(rank "$(leaf_pid ingest-worker)")" -gt "$starter_adj"

if ! grep -qw memory <<<"$controllers"; then
  echo "skip  memory: the unit's cgroup has no memory controller"
  check "the processes' private memory is capped instead" logged '"private":true'
  exit "$failed"
fi

check "memory is enabled for the processes" grep -qw memory "$root/server/cgroup.subtree_control"
check "the indexer has a memory.max" grep -qx '[0-9]*' "$root/server/indexer/memory.max"
check "the ingest worker has a memory.low" \
  test "$(cat "$root/server/ingest-worker/memory.low" 2>/dev/null || echo 0)" -gt 0
indexer_max=$(cat "$root/server/indexer/memory.max" 2>/dev/null || echo 0)
server_max=$(cat "$root/memory.max" 2>/dev/null || echo max)
[[ $server_max == max ]] && server_max=0
check "/metrics exports non-zero server memory_current_bytes" \
  eventually metric_gt_zero 'taipe_starter_cgroup_memory_current_bytes{process="starter",cgroup="server"}'
check "/metrics exports non-zero indexer memory_current_bytes" \
  eventually metric_gt_zero 'taipe_starter_cgroup_memory_current_bytes{process="starter",cgroup="indexer"}'
check "/metrics exports matching indexer memory_max_bytes" \
  eventually metric_eq 'taipe_starter_cgroup_memory_max_bytes{process="starter",cgroup="indexer"}' "$indexer_max"
check "/metrics exports matching server memory_max_bytes" \
  eventually metric_eq 'taipe_starter_cgroup_memory_max_bytes{process="starter",cgroup="server"}' "$server_max"
check "chaos squeezes the admin server's memory" \
  eventually set_below_max "$root/server/admin/memory.high"
check "and lifts the squeeze after its duration" eventually lifted "$root/server/admin/memory.high"
check "the admin server ran on through its squeeze" test -n "$(leaf_pid admin)"

limit=$(cat "$root/server/indexer/memory.max" 2>/dev/null || echo max)
echo 0 >"$root/server/indexer/memory.max" || true
for _ in $(seq 50); do
  logged 'killed by the out-of-memory killer' && break
  sleep 0.2
done
echo "$limit" >"$root/server/indexer/memory.max" || true
check "an indexer past its memory.max is reported killed by the OOM killer" \
  logged '"role":"indexer".*killed by the out-of-memory killer\|killed by the out-of-memory killer.*"role":"indexer"'
check "the others kept running" test -n "$(leaf_pid ingest-worker)"

exit "$failed"
