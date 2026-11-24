#!/usr/bin/env bash
# Checks the server's cgroups, limits and OOM report under systemd on this host's kernel.
set -euo pipefail

usage() {
	echo "usage: ${0##*/} TAIPE-SERVER" >&2
	exit 2
}

[[ $# -eq 1 && -x $1 ]] || usage
[[ $EUID -eq 0 ]] || {
	echo "${0##*/}: run as root" >&2
	exit 2
}

roles=(ingest-front ingest-worker ingest-acl ingest-key-holder query-front query-worker query-acl query-key-holder indexer verifier admin backup)
unit=taipe-cgroup-check-$$
dir=$(mktemp -d /var/lib/taipe-cgroup-check.XXXXXX)
failed=0

cleanup() {
	systemctl stop "$unit" 2>/dev/null || true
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
data = "/var/lib/$unit"
key = "server.key"
[log]
format = "json"
[listen]
ingest = "127.0.0.1:0"
query = "127.0.0.1:0"
admin = "/var/lib/$unit/admin.sock"
backup = "/var/lib/$unit/backup.sock"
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

unit_failed() {
	echo "FAIL  the unit runs"
	journalctl --unit="$unit" --output=cat --no-pager || true
	exit 1
}

starter_adj=-500
systemd-run --unit="$unit" \
	--property=DynamicUser=yes \
	--property=StateDirectory="$unit" \
	--property=LoadCredential="server.key:$dir/server.key" \
	--property="Delegate=cpu memory" \
	--property=ProtectControlGroupsEx=private \
	--property=KillMode=mixed \
	--property=OOMScoreAdjust="$starter_adj" \
	"$dir/taipe-server" run --config "$dir/server.toml" || unit_failed

cgroup=$(systemctl show --property=ControlGroup --value "$unit")
main=$(systemctl show --property=MainPID --value "$unit")
[[ -n $cgroup && $main != 0 ]] || unit_failed
root=/sys/fs/cgroup$cgroup

leaf_pid() {
	head -n1 "$root/server/$1/cgroup.procs" 2>/dev/null || true
}

logged() {
	grep -q -- "$1" <<<"$(journalctl --unit="$unit" --output=cat --no-pager)"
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
