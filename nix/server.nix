self:
{
  config,
  lib,
  pkgs,
  ...
}:

let
  cfg = config.services.taipe-server;
  toml = pkgs.formats.toml { };
  configFile = toml.generate "taipe-server.toml" cfg.settings;
in
{
  options.services.taipe-server = {
    enable = lib.mkEnableOption "the taipe server";

    package = lib.mkOption {
      type = lib.types.package;
      default = self.packages.${pkgs.stdenv.hostPlatform.system}.default;
      defaultText = lib.literalExpression "taipe.packages.\${system}.default";
    };

    keyFile = lib.mkOption {
      type = lib.types.str;
      description = "Absolute path of the server's key, handed to the unit with LoadCredential=.";
    };

    settings = lib.mkOption {
      type = toml.type;
      default = { };
      description = "The server's configuration file, as docs/operations.md describes it.";
    };
  };

  config = lib.mkIf cfg.enable {
    services.taipe-server.settings = {
      data = lib.mkDefault "/var/lib/taipe";
      key = "server.key";
      listen = {
        admin = lib.mkDefault "/run/taipe/admin.sock";
        metrics = lib.mkDefault "/run/taipe/metrics.sock";
      };
    };

    environment.etc."taipe/server.toml".source = configFile;
    environment.systemPackages = [ cfg.package ];

    systemd.services.taipe-server = {
      description = "taipe server";
      after = [ "network.target" ];
      wantedBy = [ "multi-user.target" ];
      restartTriggers = [ configFile ];
      serviceConfig = {
        Type = "notify";
        NotifyAccess = "main";
        ExecStart = "${lib.getExe' cfg.package "taipe-server"} run --config ${configFile}";
        DynamicUser = true;
        StateDirectory = "taipe";
        RuntimeDirectory = "taipe";
        LoadCredential = "server.key:${cfg.keyFile}";
        KillMode = "mixed";
        Restart = "on-failure";
        Delegate = "cpu memory pids";
        TasksMax = 1024;
        LimitNOFILE = 65536;
        ProtectControlGroups = "private";
        OOMScoreAdjust = -500;
      };
    };
  };
}
