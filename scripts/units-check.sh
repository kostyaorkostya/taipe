#!/usr/bin/env bash
# Installs the Debian packages of the server, the collector and the query CLI
# by the install steps of docs/operations.md, runs a server and a collector
# reading an agent's transcripts under the packages' units and a query CLI
# against them, checks the sandbox the units ask for is in force, and takes a
# backup, an archiving, an unarchiving, a reinstall and an upgrade with a
# restore through the units. It adds users, packages and files to this
# machine, so run it as root on a disposable one.
set -euo pipefail

usage() {
  echo "usage: ${0##*/} TAIPE.deb TAIPE-SERVER.deb TAIPE-COLLECTOR.deb" >&2
  exit 2
}

[[ $# -eq 3 && -f $1 && -f $2 && -f $3 ]] || usage
[[ $EUID -eq 0 && -d /run/systemd/system ]] || {
  echo "${0##*/}: run as root under systemd" >&2
  exit 2
}

server_sockets=(taipe-ingest.socket taipe-query.socket taipe-admin.socket taipe-backup.socket taipe-metrics.socket)
server_units=("${server_sockets[@]}" taipe-server.service)
restore_units=(taipe-restore-admin.socket taipe-restore-backup.socket taipe-server-restore.service)
collector_units=(srv-taipe-roots-claude.mount taipe-collector.service)
server_package=$2
collector_package=$3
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
    --unit=taipe-web.socket --unit=taipe-collector.service \
    --unit=srv-taipe-roots-claude.mount --output=short-precise --no-pager || true
}

trap 'if (($? || failed)); then journal; fi' EXIT

useradd --create-home agent
useradd --create-home reader
agent_uid=$(id -u agent)

dpkg -i "$@"

collector_uid=$(id -u taipe-collector)
collector_gid=$(id -g taipe-collector)
key_made() {
  [[ $(stat -c '%s %a %U' /etc/taipe/server.key) == "32 600 root" ]]
}
each_unit() {
  local test=$1 unit
  shift
  for unit in "$@"; do
    systemctl --quiet "$test" "$unit" || {
      echo "$unit is $(systemctl "$test" "$unit")"
      return 1
    }
  done
}
check "installing taipe-server made the server's key, root's alone" key_made
check "installing taipe-server enabled the server's sockets and unit" each_unit is-enabled "${server_units[@]}"
check "installing taipe-server started the server's sockets" each_unit is-active "${server_sockets[@]}"
check "installing taipe-server left taipe-web.socket disabled" test "$(systemctl is-enabled taipe-web.socket)" = disabled
check "installing taipe-server left taipe-web.socket inactive" test "$(systemctl is-active taipe-web.socket)" = inactive
check "installing taipe-collector enabled nothing" test "$(systemctl is-enabled taipe-collector.service)" = disabled

unit_file() {
  systemctl show --property=FragmentPath --value "$1"
}
verifies() {
  local out
  out=$(systemd-analyze verify --man=no "$(unit_file "$1")" 2>&1 | grep taipe || true)
  [[ -z $out ]] || {
    printf '%s\n' "$out"
    return 1
  }
}
exposed_at_most() {
  systemd-analyze security --offline=yes --threshold="$2" --no-pager "$(unit_file "$1")" | grep -v '^✓' || true
  systemd-analyze security --offline=yes --threshold="$2" --no-pager "$(unit_file "$1")" >/dev/null
}
for unit in "${server_units[@]}" taipe-web.socket "${restore_units[@]}"; do
  check "$unit verifies without a warning" verifies "$unit"
done
check "taipe-server.service exposure at most 0.4" exposed_at_most taipe-server.service 4

check "the server's unit is inactive before the first admin command" \
  test "$(systemctl is-active taipe-server.service)" = inactive
set +e
topic=$(taipe-server admin topic create agents | jq -r .id)
topic_status=$?
set -e
topic_made() {
  [[ $topic_status -eq 0 && $topic =~ ^[0-9a-f]+$ ]]
}
if topic_made; then
  ok "the first admin command makes the topic through the admin socket"
else
  fail "the first admin command makes the topic through the admin socket"
  exit 1
fi
server_activated() {
  [[ $(systemctl show --property=ActiveState --value taipe-server.service) =~ ^(active|activating)$ ]]
}
check "the admin socket started the server's unit" server_activated
if systemctl start "${server_units[@]}"; then
  ok "systemd counts the server started once every process served"
else
  fail "systemd counts the server started once every process served"
  exit 1
fi
check "the server's status says every process serves" \
  test "$(systemctl show --property=StatusText --value taipe-server.service)" = "every process serves"
taipe-server admin identity issue collector --write agents |
  install -m 0600 /dev/stdin /etc/taipe/collector.credential
sed -i "s/192\.0\.2\.10/$address/" /etc/taipe/collector.toml
printf '[Service]\nIPAddressAllow=\nIPAddressAllow=%s\n' "$address" |
  systemctl edit --stdin --drop-in=address.conf taipe-collector.service
sed "s/u:1000:990:1 g:1000:990:1/u:$(id -u agent):$(id -u taipe-collector):1 g:$(id -g agent):$(id -g taipe-collector):1/" \
  /usr/share/doc/taipe-collector/examples/srv-taipe-roots-claude.mount >/etc/systemd/system/srv-taipe-roots-claude.mount
systemctl daemon-reload

for unit in "${collector_units[@]}"; do
  check "$unit verifies without a warning" verifies "$unit"
done
check "taipe-collector.service exposure at most 1.0" exposed_at_most taipe-collector.service 10
check "the collector's unit allows the server's address alone" \
  test "$(systemctl show --property=IPAddressAllow --value taipe-collector.service)" = "$address/32"

marker=m$(od -An -N12 -tx1 /dev/urandom | tr -d ' \n')
install -d -m 0700 -o agent -g agent ~agent/.claude ~agent/.claude/projects ~agent/.claude/projects/proj
printf '{"type":"user","sessionId":"s1","uuid":"u1","timestamp":"2026-12-19T10:00:00.000Z","message":{"role":"user","content":"find %s please"}}\n' "$marker" |
  install -m 0600 -o agent -g agent /dev/stdin ~agent/.claude/projects/proj/s1.jsonl

systemctl enable --now taipe-collector.service

install -d -m 0700 -o reader -g reader ~reader/.config ~reader/.config/taipe
taipe-server admin identity issue reader --allow agents=read,search |
  install -m 0600 -o reader -g reader /dev/stdin ~reader/.config/taipe/reader.credential
printf 'server = "%s:4434"\ncredential = "reader.credential"\n' "$address" |
  install -m 0600 -o reader -g reader /dev/stdin ~reader/.config/taipe/query.toml

search() {
  runuser -u reader -- taipe --config ~reader/.config/taipe/query.toml --topic "$topic" search "$@"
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
  jq -se '
    length > 1
    and any(.[]; .name == "web")
    and all(.[]; if .name == "web" then (.running | not) and .starts == 0 and .last_exit == null else .running and .starts == 1 and .last_exit == null end)
  ' <<<"$processes" >/dev/null || {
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
  in_ns "$collector" setpriv --reuid="$collector_uid" --regid="$collector_gid" --clear-groups "$@"
}
cannot_write() {
  ! as_collector touch /srv/taipe/roots/claude/proj/written 2>/dev/null
}
mount_is_read_only() {
  findmnt --noheadings --output OPTIONS --mountpoint /srv/taipe/roots/claude | tr , '\n' | grep -x ro >/dev/null
}
reader_cannot_reach() {
  ! runuser -u reader -- ls /srv/taipe >/dev/null 2>&1
}

check "the server sees no home directory" test -z "$(in_ns "$starter" ls -A /home)"
check "the server has no network but loopback" test "$(nsenter --target "$starter" --net ip -o link | wc -l)" -eq 1
check "the collector sees no home directory" test -z "$(in_ns "$collector" ls -A /home)"
check "the collector sees only its root under /srv" test "$(in_ns "$collector" find /srv -mindepth 1 -maxdepth 3 | sort | tr '\n' ' ')" = "/srv/taipe /srv/taipe/roots /srv/taipe/roots/claude "
check "the collector reads the agent's transcript as its own" test "$(as_collector cat /srv/taipe/roots/claude/proj/s1.jsonl)" != ""
check "the root's mount is read-only" mount_is_read_only
check "the collector cannot write into its root" cannot_write
check "the transcript shows as the collector's in the mount" test "$(stat -c %u /srv/taipe/roots/claude/proj/s1.jsonl)" = "$collector_uid"
check "another user cannot reach the mount" reader_cannot_reach
check "the agent's own file is still the agent's" test "$(stat -c %u ~agent/.claude/projects/proj/s1.jsonl)" = "$agent_uid"

restarted() {
  local now
  now=$(systemctl show --property=MainPID --value "$1")
  [[ $now != 0 && $now != "$2" ]]
}
server_before=$(systemctl show --property=MainPID --value taipe-server.service)
dpkg -i "$server_package"
check "reinstalling taipe-server restarts the running server" restarted taipe-server.service "$server_before"
check "every process of the reinstalled server runs, started once" processes_up
collector_before=$(systemctl show --property=MainPID --value taipe-collector.service)
dpkg -i "$collector_package"
check "reinstalling taipe-collector restarts the running collector" restarted taipe-collector.service "$collector_before"

files=$(mktemp -d)
archive_file=$files/agents.archive
backs_up() {
  taipe-server admin backup "$files/$1" >/dev/null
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
  taipe-server admin topic archive --yes agents "$archive_file" >/dev/null
}
lists_archived() {
  taipe-server admin topic list | jq -e --arg id "$topic" 'any(.[]; .id == $id and .state == "archived")' >/dev/null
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
  taipe-server admin topic unarchive agents "$archive_file" >/dev/null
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
systemctl reset-failed taipe-server-restore.service
systemctl disable --now taipe-ingest.socket taipe-query.socket taipe-admin.socket taipe-backup.socket taipe-metrics.socket taipe-server.service
dpkg -i "$server_package"
check "an upgrade starts none of the server's disabled units" server_units_stopped
find /var/lib/private/taipe -mindepth 1 -delete
check "the restore unit starts on an empty data directory" systemctl start taipe-server-restore.service
check "the server and its sockets stay stopped while the restore unit runs" server_units_stopped
check "taipe-server-restore.service exposure at most 0.4" exposed_at_most taipe-server-restore.service 4
check "the third backup restores through the restore unit's sockets" restores
systemctl stop "${restore_units[@]}"
check "the server starts again after the restore" systemctl enable --now "${server_units[@]}"
check "the server runs as a new process after the restore" restarted taipe-server.service "$server_before"
check "the collector starts again after the restore" systemctl start taipe-collector.service
check "the reader finds both markers with the credentials issued before" eventually finds_both
check "status shows the log at the end it had" eventually log_ends_at "$log_end"
check "a fourth backup is taken" backs_up 4
check "a backup of what a backup restored is the same bytes" cmp "$files/3" "$files/4"

check "every process of the restarted server runs, started once" processes_up

reader_group=$(id -gn reader)
printf '[Socket]\nSocketGroup=%s\n' "$reader_group" |
  systemctl edit --stdin --drop-in=group.conf taipe-web.socket
systemctl daemon-reload
systemctl enable taipe-web.socket

web_enabled_inactive() {
  [[ $(systemctl is-enabled taipe-web.socket) == enabled &&
    $(systemctl show --property=ActiveState --value taipe-web.socket) == inactive ]]
}
check "enabling taipe-web.socket without --now leaves it inactive while the server runs" web_enabled_inactive

systemctl stop taipe-collector.service
server_before=$(systemctl show --property=MainPID --value taipe-server.service)
dpkg -i "$server_package"
check "reinstalling taipe-server with taipe-web.socket enabled restarts the running server" \
  restarted taipe-server.service "$server_before"
check "reinstalling taipe-server starts taipe-web.socket and the server's units" \
  each_unit is-active "${server_units[@]}" taipe-web.socket

web_dir_mode() {
  local actual
  actual=$(stat -c '%a %U %G' /run/taipe-web 2>&1) && [[ -d /run/taipe-web && $actual == "755 root root" ]] || {
    printf '%s\n' "$actual"
    return 1
  }
}
web_sock_mode() {
  local actual
  actual=$(stat -c '%a %U %G' /run/taipe-web/web.sock 2>&1) && [[ -S /run/taipe-web/web.sock && $actual == "660 root $reader_group" ]] || {
    printf '%s\n' "$actual"
    return 1
  }
}
processes_up_with_web() {
  local processes
  processes=$(server_status | jq -c 'select(.kind == "process")') || return 1
  jq -se '
    length > 1
    and any(.[]; .name == "web")
    and all(.[]; .running and .starts == 1 and .last_exit == null)
  ' <<<"$processes" >/dev/null || {
    printf '%s\n' "$processes"
    return 1
  }
}
check "/run/taipe-web has mode 0755 owned by root" web_dir_mode
check "/run/taipe-web/web.sock has mode 0660 owned by root and reader's group" web_sock_mode
check "every process of the server, including web, runs, started once" processes_up_with_web

web_cgroup=$(systemctl show --property=ControlGroup --value taipe-server.service)
server_pids_with_web=()
if [[ -n $web_cgroup && -d /sys/fs/cgroup$web_cgroup ]]; then
  mapfile -t server_pids_with_web < <(find "/sys/fs/cgroup$web_cgroup" -name cgroup.procs -exec cat {} + | sort -n)
fi
web_pid_in_cgroup() {
  local pid
  for pid in "${server_pids_with_web[@]}"; do
    [[ -r /proc/$pid/cmdline && $(tr '\0' ' ' <"/proc/$pid/cmdline") == "taipe-server process web " ]] && return 0
  done
  return 1
}
check "the server's cgroup includes the web server" web_pid_in_cgroup
for pid in "${server_pids_with_web[@]}"; do
  check "$(tr '\0' ' ' 2>/dev/null <"/proc/$pid/cmdline" | cut -c1-60 || printf 'pid %s' "$pid") has no capability and a seccomp filter" sandboxed "$pid"
done

web_get() {
  runuser -u reader -- python3 -c '
import http.client, socket, sys
with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
    s.settimeout(10)
    s.connect(sys.argv[1])
    s.sendall(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
    resp = http.client.HTTPResponse(s)
    try:
        resp.begin()
        csp = resp.getheader("Content-Security-Policy")
        body = resp.read()
        if resp.status != 200 or resp.reason != "OK" or not csp or not body:
            sys.stderr.write(f"status={resp.status} {resp.reason} csp={csp!r} body={len(body)}\n")
            sys.exit(1)
    finally:
        resp.close()
' /run/taipe-web/web.sock
}
web_connect_denied() {
  runuser -u agent -- python3 -c '
import errno, socket, sys
with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
    s.settimeout(5)
    try:
        s.connect(sys.argv[1])
    except PermissionError as err:
        sys.exit(0 if err.errno in (errno.EACCES, errno.EPERM) else 1)
    sys.stderr.write("unexpectedly connected to web socket\n")
    sys.exit(1)
' /run/taipe-web/web.sock
}
check "the reader gets 200 OK with Content-Security-Policy from the web socket" web_get
check "another user cannot connect to the web socket" web_connect_denied

server_and_web_units_stopped() {
  local unit state
  for unit in "${server_units[@]}" taipe-web.socket; do
    state=$(systemctl show --property=ActiveState --value "$unit")
    [[ $state == inactive ]] || {
      echo "$unit is $state"
      return 1
    }
  done
}
check "the restore unit refuses a data directory that holds something with taipe-web.socket enabled" restore_refused
check "the refused restore unit leaves the server, its sockets and taipe-web.socket stopped" server_and_web_units_stopped

exit "$failed"
