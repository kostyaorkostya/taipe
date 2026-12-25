{ self }:
{ pkgs, ... }:

{
  name = "taipe-server-collector";

  nodes = {
    server = {
      imports = [ self.nixosModules.server ];
      virtualisation.memorySize = 2048;
      environment.systemPackages = [ pkgs.jq ];
      networking.firewall.allowedTCPPorts = [ 7000 ];
      services.taipe-server = {
        enable = true;
        keyFile = "${pkgs.writeText "server.key" "0123456789abcdef0123456789abcdef"}";
        sockets = {
          ingest = "7000";
          query = "7001";
        };
        settings = {
          log.format = "json";
          ingest.worker.rules = [ ];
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
        services.taipe-collector = {
          enable = true;
          credentialFile = "/etc/taipe/collector.credential";
          serverAddresses = [
            nodes.server.networking.primaryIPAddress
            nodes.server.networking.primaryIPv6Address
          ];
          roots.agent = {
            directory = "/srv/agent";
            owner = "agent";
          };
          settings = {
            server = "server:7000";
            log.format = "json";
            root = [
              {
                name = "agent";
                path = "/srv/taipe/roots/agent";
                harness = "claude-code-cli";
                transcripts = [ "**/*.jsonl" ];
              }
            ];
          };
        };
      };
  };

  testScript = ''
    import datetime as dt
    import shlex

    admin = "taipe-server admin --socket /run/taipe/admin.sock"
    status = "taipe-server status --config /etc/taipe/server.toml --metrics-socket /run/taipe/metrics.sock"

    start_all()

    server.wait_for_unit("taipe-server.service")
    server.succeed(
        "test \"$(systemctl show --property=StatusText --value taipe-server.service)\""
        " = 'every process serves'"
    )
    server.wait_for_open_port(7000)
    server.wait_for_file("/run/taipe/admin.sock")
    server.succeed(f"{admin} topic create agents")
    credential = server.succeed(f"{admin} identity issue collector --write agents")

    collector.succeed("install -d -m 700 /etc/taipe")
    collector.succeed(f"printf %s {shlex.quote(credential)} > /etc/taipe/collector.credential")
    collector.succeed("chmod 600 /etc/taipe/collector.credential")
    collector.succeed("install -d -m 755 /srv/agent/proj")
    collector.succeed(
        "echo '{\"type\":\"user\",\"message\":{\"role\":\"user\",\"content\":\"hello\"}}'"
        " > /srv/agent/proj/session.jsonl"
    )
    collector.succeed("chown -R agent:users /srv/agent")
    collector.systemctl("start taipe-collector.service")
    collector.wait_for_unit("taipe-collector.service")

    server.wait_until_succeeds(
        f"{status} | jq -e 'select(.kind == \"stream\" and .path == \"agent/proj/session.jsonl\")'",
        timeout=dt.timedelta(minutes=1),
    )
    server.wait_until_succeeds(
        f"{status} | jq -e 'select(.kind == \"topic\" and .name == \"agents\""
        " and .log_end > 0 and .entries_behind == 0)'",
        timeout=dt.timedelta(minutes=1),
    )
  '';
}
