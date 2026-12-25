#!/usr/bin/env bash
# Installs the example units of packaging/systemd with the given executables,
# runs a server, a collector reading an agent's transcripts and a query CLI
# against them, and checks the sandbox the units ask for is in force. It adds
# users, units and files to this machine, so run it as root on a disposable one.
set -euo pipefail

usage() {
	echo "usage: ${0##*/} TAIPE TAIPE-SERVER TAIPE-COLLECTOR" >&2
	exit 2
}

[[ $# -eq 3 && -x $1 && -x $2 && -x $3 ]] || usage
[[ $EUID -eq 0 && -d /run/systemd/system ]] || {
	echo "${0##*/}: run as root under systemd" >&2
	exit 2
}

units=$(cd "$(dirname "${BASH_SOURCE[0]}")/../packaging/systemd" && pwd)
server_units=(taipe-ingest.socket taipe-query.socket taipe-admin.socket taipe-backup.socket taipe-metrics.socket taipe-server.service)
restore_units=(taipe-restore-admin.socket taipe-restore-backup.socket taipe-server-restore.service)
collector_units=(srv-taipe-roots-claude.mount taipe-collector.service)
address=127.0.0.1
failed=0

ok() {
	echo "ok    $1"
}

fail() {
	echo "FAIL  $1"
	failed=1
}

check() {
	local what=$1
	shift
	if "$@"; then ok "$what"; else fail "$what"; fi
}

eventually() {
	for _ in $(seq 150); do
		"$@" && return 0
		sleep 0.2
	done
	return 1
}

journal() {
	journalctl --unit=taipe-server.service --unit=taipe-collector.service \
		--unit=srv-taipe-roots-claude.mount --output=short-precise --no-pager || true
}

trap 'if ((failed)); then journal; fi' EXIT

install -m 0755 "$1" /usr/local/bin/taipe
install -m 0755 "$2" /usr/local/bin/taipe-server
install -m 0755 "$3" /usr/local/bin/taipe-collector

useradd --create-home agent
useradd --create-home reader
agent_uid=$(id -u agent)
agent_gid=$(id -g agent)
collector_id=990
while getent passwd "$collector_id" >/dev/null || getent group "$collector_id" >/dev/null; do
	collector_id=$((collector_id - 1))
done

install -d -m 0755 /etc/taipe /etc/sysusers.d /etc/tmpfiles.d
sed "s/ 990 / $collector_id /" "$units/sysusers.d/taipe-collector.conf" >/etc/sysusers.d/taipe-collector.conf
install -m 0644 "$units/tmpfiles.d/taipe-collector.conf" /etc/tmpfiles.d/taipe-collector.conf
systemd-sysusers /etc/sysusers.d/taipe-collector.conf
systemd-tmpfiles --create /etc/tmpfiles.d/taipe-collector.conf

head -c32 /dev/urandom >/etc/taipe/server.key
chmod 0600 /etc/taipe/server.key
install -m 0644 "$units/server.toml" /etc/taipe/server.toml
sed "s/192\.0\.2\.10/$address/" "$units/collector.toml" >/etc/taipe/collector.toml
for unit in "${server_units[@]}" "${restore_units[@]}"; do
	install -m 0644 "$units/$unit" "/etc/systemd/system/$unit"
done
sed "s/u:1000:990:1 g:1000:990:1/u:$agent_uid:$collector_id:1 g:$agent_gid:$collector_id:1/" \
	"$units/srv-taipe-roots-claude.mount" >/etc/systemd/system/srv-taipe-roots-claude.mount
sed "s/192\.0\.2\.10/$address/" "$units/taipe-collector.service" >/etc/systemd/system/taipe-collector.service
systemctl daemon-reload

verifies() {
	local out
	out=$(systemd-analyze verify --man=no "/etc/systemd/system/$1" 2>&1 | grep taipe || true)
	[[ -z $out ]] || {
		printf '%s\n' "$out"
		return 1
	}
}
for unit in "${server_units[@]}" "${restore_units[@]}" "${collector_units[@]}"; do
	check "$unit verifies without a warning" verifies "$unit"
done
exposed_at_most() {
	systemd-analyze security --offline=yes --threshold="$2" --no-pager "/etc/systemd/system/$1" | grep -v '^✓' || true
	systemd-analyze security --offline=yes --threshold="$2" --no-pager "/etc/systemd/system/$1" >/dev/null
}
check "taipe-server.service exposure at most 0.4" exposed_at_most taipe-server.service 4
check "taipe-collector.service exposure at most 1.0" exposed_at_most taipe-collector.service 10

if systemctl start "${server_units[@]}"; then
	ok "systemd counts the server started once every process served"
else
	fail "systemd counts the server started once every process served"
	exit 1
fi
check "the server's status says every process serves" \
	test "$(systemctl show --property=StatusText --value taipe-server.service)" = "every process serves"
admin=(taipe-server admin --socket /run/taipe/admin.sock)
topic_created() {
	topic=$("${admin[@]}" topic create agents 2>/dev/null | jq -r .id)
}
check "the server answers on its admin socket" eventually topic_created
"${admin[@]}" identity issue collector --write agents >/etc/taipe/collector.credential
chmod 0600 /etc/taipe/collector.credential
query=~reader/.config/taipe
install -d -m 0700 -o reader -g reader ~reader/.config "$query"
"${admin[@]}" identity issue reader --allow agents=read,search |
	install -m 0600 -o reader -g reader /dev/stdin "$query/reader.credential"
printf 'server = "%s:4434"\ncredential = "reader.credential"\n' "$address" |
	install -m 0600 -o reader -g reader /dev/stdin "$query/query.toml"

marker=m$(od -An -N12 -tx1 /dev/urandom | tr -d ' \n')
install -d -m 0700 -o agent -g agent ~agent/.claude ~agent/.claude/projects ~agent/.claude/projects/proj
printf '{"type":"user","sessionId":"s1","uuid":"u1","timestamp":"2026-12-19T10:00:00.000Z","message":{"role":"user","content":"find %s please"}}\n' "$marker" |
	install -m 0600 -o agent -g agent /dev/stdin ~agent/.claude/projects/proj/s1.jsonl

systemctl start taipe-collector.service

found() {
	grep -q "$marker" < <(runuser -u reader -- taipe --config "$query/query.toml" --topic "$topic" search "$marker" 2>/dev/null)
}
check "the reader finds what the collector uploaded" eventually found

processes_up() {
	local processes
	processes=$(taipe-server status --config /etc/taipe/server.toml --metrics-socket /run/taipe/metrics.sock | jq -c 'select(.kind == "process")')
	jq -se 'length > 1 and all(.running and .starts == 1 and .last_exit == null)' <<<"$processes" >/dev/null || {
		printf '%s\n' "$processes"
		return 1
	}
}
check "every process of the server runs, started once" processes_up

sandboxed() {
	local status
	status=$(<"/proc/$1/status")
	grep -q $'^NoNewPrivs:\t1$' <<<"$status" &&
		grep -q $'^Seccomp:\t2$' <<<"$status" &&
		grep -q $'^CapEff:\t0000000000000000$' <<<"$status" &&
		grep -q $'^CapBnd:\t0000000000000000$' <<<"$status"
}

cgroup=/sys/fs/cgroup$(systemctl show --property=ControlGroup --value taipe-server.service)
mapfile -t server_pids < <(find "$cgroup" -name cgroup.procs -exec cat {} + | sort -n)
starter=$(systemctl show --property=MainPID --value taipe-server.service)
collector=$(systemctl show --property=MainPID --value taipe-collector.service)
check "the server runs its processes" test "${#server_pids[@]}" -gt 1
for pid in "${server_pids[@]}" "$collector"; do
	check "$(tr '\0' ' ' <"/proc/$pid/cmdline" | cut -c1-60) has no capability and a seccomp filter" sandboxed "$pid"
done

in_ns() {
	local pid=$1
	shift
	nsenter --target "$pid" --mount "$@"
}
as_collector() {
	in_ns "$collector" setpriv --reuid="$collector_id" --regid="$collector_id" --clear-groups "$@"
}
cannot_write() {
	! as_collector touch /srv/taipe/roots/claude/proj/written 2>/dev/null
}
reader_cannot_reach() {
	! runuser -u reader -- ls /srv/taipe >/dev/null 2>&1
}

check "the server sees no home directory" test -z "$(in_ns "$starter" ls -A /home)"
check "the server has no network but loopback" test "$(nsenter --target "$starter" --net ip -o link | wc -l)" -eq 1
check "the collector sees no home directory" test -z "$(in_ns "$collector" ls -A /home)"
check "the collector sees only its root under /srv" test "$(in_ns "$collector" find /srv -mindepth 1 -maxdepth 3 | sort | tr '\n' ' ')" = "/srv/taipe /srv/taipe/roots /srv/taipe/roots/claude "
check "the collector reads the agent's transcript as its own" test "$(as_collector cat /srv/taipe/roots/claude/proj/s1.jsonl)" != ""
check "the collector cannot write into its root" cannot_write
check "the transcript shows as the collector's in the mount" test "$(stat -c %u /srv/taipe/roots/claude/proj/s1.jsonl)" = "$collector_id"
check "another user cannot reach the mount" reader_cannot_reach
check "the agent's own file is still the agent's" test "$(stat -c %u ~agent/.claude/projects/proj/s1.jsonl)" = "$agent_uid"

exit "$failed"
