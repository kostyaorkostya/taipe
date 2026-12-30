{ self }:
{ pkgs, ... }:

{
  name = "taipe-server-collector";

  requiredFeatures.kvm = false;

  nodes = {
    server =
      { config, ... }:
      {
        imports = [ self.nixosModules.server ];
        virtualisation.memorySize = 2048;
        system.switch.enable = true;
        environment.systemPackages = [ pkgs.jq ];
        networking.firewall.allowedTCPPorts = [ 7000 ];
        users.users.reader.isNormalUser = true;
        services.taipe-server = {
          enable = true;
          keyFile = "${pkgs.writeText "server.key" "0123456789abcdef0123456789abcdef"}";
          sockets = {
            ingest = "7000";
            query = "7001";
          };
          settings = {
            log.format = "json";
            ingest.worker.rules_file = "${config.services.taipe-server.package}/share/taipe/rules.toml";
          };
        };
      };

    collector =
      { nodes, ... }:
      {
        imports = [ self.nixosModules.collector ];
        systemd.services.taipe-collector.wantedBy = pkgs.lib.mkForce [ ];
        users.users.agent = {
          isNormalUser = true;
          uid = 1000;
        };
        users.users.agent2 = {
          isNormalUser = true;
          uid = 1001;
        };
        specialisation.owned-by-agent2.configuration.services.taipe-collector.roots.claude.owner =
          pkgs.lib.mkForce "agent2";
        services.taipe-collector = {
          enable = true;
          credentialFile = "/etc/taipe/collector.credential";
          serverAddresses = [
            nodes.server.networking.primaryIPAddress
            nodes.server.networking.primaryIPv6Address
          ];
          roots.claude = {
            directory = "/home/agent/.claude/projects";
            owner = "agent";
          };
          settings = {
            server = "server:7000";
            log.format = "json";
            root = [
              {
                name = "claude";
                path = "/srv/taipe/roots/claude";
                harness = "claude-code-cli";
                transcripts = [ "**/*.jsonl" ];
              }
            ];
          };
        };
      };
  };

  testScript =
    { nodes, ... }:
    ''
      import json
      import os.path
      import re
      import secrets
      import shlex

      server_sockets = [
          "taipe-ingest.socket",
          "taipe-query.socket",
          "taipe-admin.socket",
          "taipe-backup.socket",
          "taipe-metrics.socket",
      ]
      server_units = [*server_sockets, "taipe-server.service"]
      restore_units = [
          "taipe-restore-admin.socket",
          "taipe-restore-backup.socket",
          "taipe-server-restore.service",
      ]
      collector_units = ["srv-taipe-roots-claude.mount", "taipe-collector.service"]
      server_addresses = {
          "${nodes.server.networking.primaryIPAddress}/32",
          "${nodes.server.networking.primaryIPv6Address}/128",
      }
      agent_root = "${nodes.collector.services.taipe-collector.roots.claude.directory}"
      transcript = f"{agent_root}/proj/s1.jsonl"
      query_config = "/home/reader/.config/taipe/query.toml"
      status = (
          "taipe-server status --config /etc/taipe/server.toml"
          " --metrics-socket /run/taipe/metrics.sock"
      )
      restore_admin = (
          "taipe-server admin --socket /run/taipe-restore/admin.sock"
          " --backup-socket /run/taipe-restore/backup.sock"
      )


      def verifies(machine: BaseMachine, unit: str) -> None:
          path = machine.get_unit_property(unit, "FragmentPath")
          out = machine.succeed(
              f"systemd-analyze verify --man=no {path} 2>&1 | grep taipe || true"
          )
          assert out == "", out


      def exposed_at_most(machine: BaseMachine, unit: str, threshold: int) -> None:
          path = machine.get_unit_property(unit, "FragmentPath")
          machine.succeed(
              f"systemd-analyze security --offline=yes --threshold={threshold}"
              f" --no-pager {path}"
          )


      def stopped(machine: BaseMachine, units: list[str]) -> None:
          for unit in units:
              state = machine.get_unit_property(unit, "ActiveState")
              assert state == "inactive", f"{unit} is {state}"


      def sandboxed(machine: BaseMachine, pid: str) -> None:
          fields = {
              name: value.strip()
              for name, _, value in (
                  line.partition(":")
                  for line in machine.succeed(f"cat /proc/{pid}/status").splitlines()
              )
          }
          assert fields["NoNewPrivs"] == "1", fields["NoNewPrivs"]
          assert fields["Seccomp"] == "2", fields["Seccomp"]
          assert fields["CapEff"] == "0000000000000000", fields["CapEff"]
          assert fields["CapBnd"] == "0000000000000000", fields["CapBnd"]


      def transcript_line(uuid: str, timestamp: str, marker: str) -> str:
          return json.dumps(
              {
                  "type": "user",
                  "sessionId": "s1",
                  "uuid": uuid,
                  "timestamp": timestamp,
                  "message": {"role": "user", "content": f"find {marker} please"},
              },
              separators=(",", ":"),
          )


      start_all()
      server.wait_for_unit("taipe-server.service")
      collector.wait_for_unit("multi-user.target")

      with subtest("the server module started the server's sockets and unit at boot"):
          for unit in server_units:
              server.require_unit_state(unit)

      for unit in server_units + restore_units:
          with subtest(f"{unit} verifies without a warning"):
              verifies(server, unit)
      with subtest("taipe-server.service exposure at most 0.4"):
          exposed_at_most(server, "taipe-server.service", 4)

      server.succeed("systemctl stop taipe-server.service")
      with subtest("the server's unit is inactive before the first admin command"):
          stopped(server, ["taipe-server.service"])
      with subtest("the first admin command makes the topic through the admin socket"):
          topic = json.loads(server.succeed("taipe-server admin topic create agents"))[
              "id"
          ]
          assert re.fullmatch("[0-9a-f]+", topic), topic
      with subtest("the admin socket started the server's unit"):
          state = server.get_unit_property("taipe-server.service", "ActiveState")
          assert state in ("active", "activating"), state
      with subtest("systemd counts the server started once every process served"):
          server.succeed(f"systemctl start {' '.join(server_units)}")
      with subtest("the server's status says every process serves"):
          status_text = server.get_unit_property("taipe-server.service", "StatusText")
          assert status_text == "every process serves", status_text

      credential = server.succeed("taipe-server admin identity issue collector --write agents")
      collector.succeed(
          f"printf %s {shlex.quote(credential)}"
          " | install -m 0600 /dev/stdin /etc/taipe/collector.credential"
      )

      for unit in collector_units:
          with subtest(f"{unit} verifies without a warning"):
              verifies(collector, unit)
      with subtest("taipe-collector.service exposure at most 1.0"):
          exposed_at_most(collector, "taipe-collector.service", 10)
      with subtest("the collector's unit allows the server's addresses alone"):
          allowed = set(collector.get_unit_property("taipe-collector.service", "IPAddressAllow").split())
          assert allowed == server_addresses, allowed

      marker = "m" + secrets.token_hex(12)
      collector.succeed(
          f"runuser -u agent -- install -d -m 0700 {os.path.dirname(agent_root)}"
          f" {agent_root} {agent_root}/proj",
          f"printf '%s\\n' {shlex.quote(transcript_line('u1', '2026-12-19T10:00:00.000Z', marker))}"
          f" | install -m 0600 -o agent -g users /dev/stdin {transcript}",
      )

      collector.succeed("systemctl start taipe-collector.service")

      query_toml = (
          'server = "127.0.0.1:${nodes.server.services.taipe-server.sockets.query}"\n'
          'credential = "reader.credential"\n'
      )
      server.succeed(
          "install -d -m 0700 -o reader -g users /home/reader/.config /home/reader/.config/taipe",
          "taipe-server admin identity issue reader --allow agents=read,search"
          " | install -m 0600 -o reader -g users /dev/stdin /home/reader/.config/taipe/reader.credential",
          f"printf %s {shlex.quote(query_toml)}"
          f" | install -m 0600 -o reader -g users /dev/stdin {query_config}",
      )


      def search(*args: str) -> str:
          return (
              f"runuser -u reader -- taipe --config {query_config} --topic {topic}"
              f" search {shlex.join(args)}"
          )


      def finds(marker: str) -> str:
          return f"grep -q {marker} < <({search(marker)} 2>/dev/null)"


      processes_up = (
          f"{status} | jq -c 'select(.kind == \"process\")'"
          " | jq -se 'length > 1 and any(.[]; .name == \"web\")"
          " and all(.[]; if .name == \"web\" then (.running | not) and .starts == 0 and .last_exit == null"
          " else .running and .starts == 1 and .last_exit == null end)'"
      )

      with subtest("the reader finds what the collector uploaded"):
          server.wait_until_succeeds(finds(marker))
      with subtest("every process of the server runs, started once"):
          server.succeed(processes_up)

      cgroup = server.get_unit_property("taipe-server.service", "ControlGroup")
      server_pids = server.succeed(
          f"find /sys/fs/cgroup{cgroup} -name cgroup.procs -exec cat {{}} + | sort -n"
      ).split()
      starter = server.get_unit_property("taipe-server.service", "MainPID")
      collector_pid = collector.get_unit_property("taipe-collector.service", "MainPID")
      with subtest("the server runs its processes"):
          assert len(server_pids) > 1, server_pids
      for pid in server_pids:
          with subtest(f"server process {pid} has no capability and a seccomp filter"):
              sandboxed(server, pid)
      with subtest("the collector has no capability and a seccomp filter"):
          sandboxed(collector, collector_pid)

      collector_uid = collector.succeed("id -u taipe-collector").strip()
      collector_gid = collector.succeed("id -g taipe-collector").strip()
      agent_uid = collector.succeed("id -u agent").strip()
      in_collector = f"nsenter --target {collector_pid} --mount"
      as_collector = (
          f"{in_collector} setpriv --reuid={collector_uid} --regid={collector_gid}"
          " --clear-groups"
      )
      with subtest("the server sees no home directory"):
          assert server.succeed(f"nsenter --target {starter} --mount ls -A /home") == ""
      with subtest("the server has no network but loopback"):
          links = server.succeed(f"nsenter --target {starter} --net ip -o link | wc -l")
          assert links.strip() == "1", links
      with subtest("the collector sees no home directory"):
          assert collector.succeed(f"{in_collector} ls -A /home") == ""
      with subtest("the collector sees only its root under /srv"):
          seen = collector.succeed(f"{in_collector} find /srv -mindepth 1 -maxdepth 3 | sort")
          assert seen.split() == [
              "/srv/taipe",
              "/srv/taipe/roots",
              "/srv/taipe/roots/claude",
          ], seen
      with subtest("the collector reads the agent's transcript as its own"):
          assert collector.succeed(
              f"{as_collector} cat /srv/taipe/roots/claude/proj/s1.jsonl"
          ) != ""
      with subtest("the root's mount is read-only"):
          options = collector.succeed(
              "findmnt --noheadings --output OPTIONS --mountpoint /srv/taipe/roots/claude"
          )
          assert "ro" in options.strip().split(","), options
      with subtest("the collector cannot write into its root"):
          collector.fail(f"{as_collector} touch /srv/taipe/roots/claude/proj/written")
      with subtest("the transcript shows as the collector's in the mount"):
          owner = collector.succeed("stat -c %u /srv/taipe/roots/claude/proj/s1.jsonl")
          assert owner.strip() == collector_uid, owner
      with subtest("another user cannot reach the mount"):
          collector.fail("runuser -u agent -- ls /srv/taipe")
      with subtest("the agent's own file is still the agent's"):
          owner = collector.succeed(f"stat -c %u {transcript}")
          assert owner.strip() == agent_uid, owner

      files = server.succeed("mktemp -d").strip()
      archive_file = f"{files}/agents.archive"


      def backs_up(name: str) -> None:
          server.succeed(f"taipe-server admin backup {files}/{name} >/dev/null")


      with subtest("a first backup is taken"):
          backs_up("1")
      with subtest("a second backup is taken"):
          backs_up("2")
      with subtest("two backups of storage that has not changed are the same bytes"):
          server.succeed(f"cmp {files}/1 {files}/2")
      with subtest("print reads the first backup without --salvage"):
          server.succeed(
              f"records=$(taipe-server print {files}/1) && grep -q {marker} <<<\"$records\""
          )

      log_db = f"/var/lib/private/taipe/logs/{topic}/log.db"
      collector_gave_up = (
          'test "$(systemctl show --property=ActiveState --value taipe-collector.service)" = failed'
          ' && test "$(systemctl show --property=ExecMainStatus --value taipe-collector.service)" = 3'
          ' && test "$(systemctl show --property=NRestarts --value taipe-collector.service)" = 0'
      )
      with subtest("the topic's log is in place before the archiving"):
          server.succeed(f"test -e {log_db}")
      with subtest("the topic archives with the collector running"):
          server.succeed(f"taipe-server admin topic archive --yes agents {archive_file} >/dev/null")
      with subtest("the topic lists as archived"):
          server.succeed(
              f"taipe-server admin topic list | jq -e --arg id {topic}"
              " 'any(.[]; .id == $id and .state == \"archived\")' >/dev/null"
          )
      with subtest("the reader's search of the archived topic is denied"):
          code, refusal = server.execute(search("--json", marker))
          assert code != 0 and json.loads(refusal)["refused"] == "denied", refusal
      with subtest("status shows the topic archived"):
          server.succeed(
              f"{status} | jq -se --arg id {topic}"
              " 'any(.[]; .kind == \"topic\" and .id == $id and .state == \"archived\")' >/dev/null"
          )
      with subtest("the archived topic's log is removed"):
          server.wait_until_succeeds(f"test ! -e {log_db}")
      second = "m" + secrets.token_hex(12)
      collector.succeed(
          f"printf '%s\\n' {shlex.quote(transcript_line('u2', '2026-12-19T10:01:00.000Z', second))}"
          f" | runuser -u agent -- tee -a {transcript} >/dev/null"
      )
      with subtest("the collector is denied and exits with status 3, not restarted"):
          collector.wait_until_succeeds(collector_gave_up)
      collector.succeed("sleep 1")
      with subtest("the collector's unit stays down"):
          collector.succeed(collector_gave_up)

      with subtest("the topic unarchives"):
          server.succeed(f"taipe-server admin topic unarchive agents {archive_file} >/dev/null")
      with subtest("the reader finds the first marker again"):
          server.wait_until_succeeds(finds(marker))
      with subtest("the reader does not find the second marker"):
          server.succeed(f"hits=$({search(second)} 2>/dev/null) && ! grep -q {second} <<<\"$hits\"")
      with subtest("the collector starts again"):
          collector.succeed("systemctl start taipe-collector.service")
      with subtest("the reader finds the second marker, written to the unarchived topic"):
          server.wait_until_succeeds(finds(second))

      restore_unit_failed = (
          'test "$(systemctl show --property=ActiveState --value taipe-server-restore.service)" = failed'
          ' && test "$(systemctl show --property=SubState --value taipe-server-restore.service)" = failed'
      )
      log_end = server.succeed(
          f"{status} | jq -r --arg id {topic}"
          " 'select(.kind == \"topic\" and .id == $id) | .log_end'"
      ).strip()
      log_ends_at = (
          f"{status} | jq -se --arg id {topic} --argjson end {log_end}"
          " '$end > 0 and any(.[]; .kind == \"topic\" and .id == $id and .log_end == $end)'"
          " >/dev/null"
      )
      with subtest("a third backup is taken"):
          backs_up("3")
      collector.succeed("systemctl stop taipe-collector.service")
      server_before = server.get_unit_property("taipe-server.service", "MainPID")
      with subtest("the restore unit refuses a data directory that holds something"):
          server.fail("systemctl start taipe-server-restore.service")
          server.wait_until_succeeds(restore_unit_failed)
      with subtest("the refused restore unit leaves the server and its sockets stopped"):
          stopped(server, server_units)
      server.succeed("systemctl reset-failed taipe-server-restore.service")
      server.succeed("find /var/lib/private/taipe -mindepth 1 -delete")
      with subtest("the restore unit starts on an empty data directory"):
          server.succeed("systemctl start taipe-server-restore.service")
      with subtest("the server and its sockets stay stopped while the restore unit runs"):
          stopped(server, server_units)
      with subtest("taipe-server-restore.service exposure at most 0.4"):
          exposed_at_most(server, "taipe-server-restore.service", 4)
      switch = "/run/current-system/bin/switch-to-configuration"
      owner_switch = "/run/current-system/specialisation/owned-by-agent2/bin/switch-to-configuration"
      restore_pid = server.get_unit_property("taipe-server-restore.service", "MainPID")
      with subtest("a dry-activate while the restore unit runs goes ahead"):
          server.succeed(f"{switch} dry-activate")
      with subtest("a switch while the restore unit runs is refused, naming the unit"):
          refusal = server.fail(f"{switch} test 2>&1")
          assert "taipe-server-restore.service is running" in refusal, refusal
      with subtest("the dry-activate and the refused switch leave the restore unit running and the server stopped"):
          server.require_unit_state("taipe-server-restore.service")
          pid = server.get_unit_property("taipe-server-restore.service", "MainPID")
          assert pid == restore_pid != "0", pid
          stopped(server, server_units)
      with subtest("the third backup restores through the restore unit's sockets"):
          server.succeed(f"{restore_admin} restore {files}/3 >/dev/null")
      server.succeed(f"systemctl stop {' '.join(restore_units)}")
      with subtest("the server starts again after the restore"):
          server.succeed(f"systemctl start {' '.join(server_units)}")
      with subtest("the server runs as a new process after the restore"):
          now = server.get_unit_property("taipe-server.service", "MainPID")
          assert now not in ("0", server_before), now
      with subtest("a switch after the restore unit stops goes ahead and leaves the server running as it was"):
          server.succeed(f"{switch} test")
          for unit in server_units:
              server.require_unit_state(unit)
          pid = server.get_unit_property("taipe-server.service", "MainPID")
          assert pid == now, pid
      with subtest("the collector starts again after the restore"):
          collector.succeed("systemctl start taipe-collector.service")
      with subtest("the reader finds both markers with the credentials issued before"):
          server.wait_until_succeeds(f"{finds(marker)} && {finds(second)}")
      with subtest("status shows the log at the end it had"):
          server.wait_until_succeeds(log_ends_at)
      with subtest("a fourth backup is taken"):
          backs_up("4")
      with subtest("a backup of what a backup restored is the same bytes"):
          server.succeed(f"cmp {files}/3 {files}/4")

      with subtest("every process of the restarted server runs, started once"):
          server.succeed(processes_up)

      mount_unit = "srv-taipe-roots-claude.mount"
      mounted_at = "ActiveEnterTimestampMonotonic"
      mount_before = collector.get_unit_property(mount_unit, mounted_at)
      collector_before = collector.get_unit_property("taipe-collector.service", "MainPID")
      with subtest("a switch to the running configuration leaves the root's mount and the collector as they were"):
          collector.succeed(f"{switch} test")
          mounted = collector.get_unit_property(mount_unit, mounted_at)
          assert mounted == mount_before, mounted
          pid = collector.get_unit_property("taipe-collector.service", "MainPID")
          assert pid == collector_before != "0", pid

      overflow_uid = collector.succeed("cat /proc/sys/fs/overflowuid").strip()
      agent_file = f"{agent_root}/agent"
      collector.succeed(
          f"chown -R agent2:users {agent_root}",
          f"install -o agent -g users -m 0600 /dev/null {agent_file}",
      )
      with subtest("a switch that changes the root's owner goes ahead"):
          collector.succeed(f"{owner_switch} test")
      with subtest("the switch mounted the root again"):
          mounted = collector.get_unit_property(mount_unit, mounted_at)
          assert mounted != mount_before, mounted
      with subtest("the new owner's transcript shows as the collector's in the mount"):
          owner = collector.succeed("stat -c %u /srv/taipe/roots/claude/proj/s1.jsonl")
          assert owner.strip() == collector_uid, owner
      with subtest("the old owner's file shows as the overflow uid in the mount"):
          owner = collector.succeed("stat -c %u /srv/taipe/roots/claude/agent")
          assert owner.strip() == overflow_uid, owner
      with subtest("the switch restarted the collector"):
          collector.wait_for_unit("taipe-collector.service")
          restarted_pid = collector.get_unit_property("taipe-collector.service", "MainPID")
          assert restarted_pid not in ("0", collector_before), restarted_pid
      with subtest("the restarted collector reads the new owner's transcript as its own"):
          collector.succeed(
              f"nsenter --target {restarted_pid} --mount"
              f" setpriv --reuid={collector_uid} --regid={collector_gid} --clear-groups"
              " cat /srv/taipe/roots/claude/proj/s1.jsonl"
          )
    '';
}
