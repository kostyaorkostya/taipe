#!/usr/bin/env bash
# Installs the example units of packaging/systemd with the given executables,
# runs a server, a collector reading an agent's transcripts and a query CLI
# against them, checks the sandbox the units ask for is in force, and takes a
# backup, an archiving, an unarchiving and a restore through the units. It adds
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
	journalctl --unit=taipe-server.service --unit=taipe-server-restore.service \
		--unit=taipe-collector.service --unit=srv-taipe-roots-claude.mount \
		--output=short-precise --no-pager || true
}

trap 'if (($? || failed)); then journal; fi' EXIT

install -m 0755 "$1" /usr/bin/taipe
install -m 0755 "$2" /usr/bin/taipe-server
install -m 0755 "$3" /usr/bin/taipe-collector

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
install -D -m 0644 "$units/../../crates/taipe-redact/rules.toml" /usr/share/taipe/rules.toml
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

search() {
	runuser -u reader -- taipe --config "$query/query.toml" --topic "$topic" search "$@"
}
finds() {
	grep -q "$1" < <(search "$1" 2>/dev/null)
}
check "the reader finds what the collector uploaded" eventually finds "$marker"

server_status() {
	taipe-server status --config /etc/taipe/server.toml --metrics-socket /run/taipe/metrics.sock
}
processes_up() {
	local processes
	processes=$(server_status | jq -c 'select(.kind == "process")')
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

files=$(mktemp -d)
archive_file=$files/agents.archive
backs_up() {
	"${admin[@]}" backup "$files/$1" >/dev/null
}
prints() {
	local records
	records=$(taipe-server print "$1") && grep -q "$marker" <<<"$records"
}
check "a first backup is taken" backs_up 1
check "a second backup is taken" backs_up 2
check "two backups of storage that has not changed are the same bytes" cmp "$files/1" "$files/2"
check "print reads the first backup without --salvage" prints "$files/1"

archives() {
	"${admin[@]}" topic archive --yes agents "$archive_file" >/dev/null
}
lists_archived() {
	"${admin[@]}" topic list | jq -e --arg id "$topic" 'any(.[]; .id == $id and .state == "archived")' >/dev/null
}
search_denied() {
	local refusal
	if refusal=$(search --json "$marker" 2>/dev/null); then return 1; fi
	jq -e '.refused == "denied"' <<<"$refusal" >/dev/null
}
status_shows_archived() {
	server_status | jq -se --arg id "$topic" 'any(.[]; .kind == "topic" and .id == $id and .state == "archived")' >/dev/null
}
log=/var/lib/private/taipe/logs/$topic/log.db
log_removed() {
	[[ ! -e $log ]]
}
collector_gave_up() {
	[[ $(systemctl show --property=ActiveState --value taipe-collector.service) == failed &&
		$(systemctl show --property=ExecMainStatus --value taipe-collector.service) == "$1" &&
		$(systemctl show --property=NRestarts --value taipe-collector.service) == 0 ]]
}
check "the topic's log is in place before the archiving" test -e "$log"
check "the topic archives with the collector running" archives
check "the topic lists as archived" lists_archived
check "the reader's search of the archived topic is denied" search_denied
check "status shows the topic archived" status_shows_archived
check "the archived topic's log is removed" eventually log_removed
second=m$(od -An -N12 -tx1 /dev/urandom | tr -d ' \n')
printf '{"type":"user","sessionId":"s1","uuid":"u2","timestamp":"2026-12-19T10:01:00.000Z","message":{"role":"user","content":"find %s please"}}\n' "$second" >>~agent/.claude/projects/proj/s1.jsonl
check "the collector is denied and exits with status 3, not restarted" eventually collector_gave_up 3
sleep 1
check "the collector's unit stays down" collector_gave_up 3

unarchives() {
	"${admin[@]}" topic unarchive agents "$archive_file" >/dev/null
}
finds_none() {
	local hits
	hits=$(search "$1" 2>/dev/null) && ! grep -q "$1" <<<"$hits"
}
check "the topic unarchives" unarchives
check "the reader finds the first marker again" eventually finds "$marker"
check "the reader does not find the second marker" finds_none "$second"
check "the collector starts again" systemctl start taipe-collector.service
check "the reader finds the second marker, written to the unarchived topic" eventually finds "$second"

restore_admin=(taipe-server admin --socket /run/taipe-restore/admin.sock --backup-socket /run/taipe-restore/backup.sock)
restore_unit_failed() {
	[[ $(systemctl show --property=ActiveState --value taipe-server-restore.service) == failed &&
		$(systemctl show --property=SubState --value taipe-server-restore.service) == failed ]]
}
server_units_stopped() {
	local unit state
	for unit in "${server_units[@]}"; do
		state=$(systemctl show --property=ActiveState --value "$unit")
		[[ $state == inactive ]] || {
			echo "$unit is $state"
			return 1
		}
	done
}
server_restarted() {
	local now
	now=$(systemctl show --property=MainPID --value taipe-server.service)
	[[ $now != 0 && $now != "$1" ]]
}
restore_refused() {
	! systemctl start taipe-server-restore.service 2>/dev/null && eventually restore_unit_failed
}
restores() {
	"${restore_admin[@]}" restore "$files/3" >/dev/null
}
finds_both() {
	finds "$marker" && finds "$second"
}
log_ends_at() {
	server_status | jq -se --arg id "$topic" --argjson end "$1" \
		'$end > 0 and any(.[]; .kind == "topic" and .id == $id and .log_end == $end)' >/dev/null
}
log_end=$(server_status | jq -r --arg id "$topic" 'select(.kind == "topic" and .id == $id) | .log_end')
check "a third backup is taken" backs_up 3
systemctl stop taipe-collector.service
server_before=$(systemctl show --property=MainPID --value taipe-server.service)
check "the restore unit refuses a data directory that holds something" restore_refused
check "the refused restore unit leaves the server and its sockets stopped" server_units_stopped
find /var/lib/private/taipe -mindepth 1 -delete
systemctl reset-failed taipe-server-restore.service
check "the restore unit starts on an empty data directory" systemctl start taipe-server-restore.service
check "the server and its sockets stay stopped while the restore unit runs" server_units_stopped
check "taipe-server-restore.service exposure at most 0.4" exposed_at_most taipe-server-restore.service 4
check "the third backup restores through the restore unit's sockets" restores
systemctl stop "${restore_units[@]}"
check "the server starts again after the restore" systemctl start "${server_units[@]}"
check "the server runs as a new process after the restore" server_restarted "$server_before"
check "the collector starts again after the restore" systemctl start taipe-collector.service
check "the reader finds both markers with the credentials issued before" eventually finds_both
check "status shows the log at the end it had" eventually log_ends_at "$log_end"
check "a fourth backup is taken" backs_up 4
check "a backup of what a backup restored is the same bytes" cmp "$files/3" "$files/4"

check "every process of the restarted server runs, started once" processes_up

exit "$failed"
