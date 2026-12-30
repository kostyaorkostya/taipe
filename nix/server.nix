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
  keyCredential = "server.key:${cfg.keyFile}";
  querySocketEnabled = cfg.sockets.query != false;
  optionalSockets =
    lib.optional querySocketEnabled "taipe-query.socket"
    ++ lib.optional cfg.web.enable "taipe-web.socket";
  socketState = pkgs.writeText "taipe-server-sockets.json" (
    builtins.toJSON {
      inherit (cfg.sockets) ingest query;
      web = {
        inherit (cfg.web) enable socketGroup;
      };
    }
  );
  listenOn = address: lib.optionals (address != null) [ "" address ];
  units = pkgs.linkFarm "taipe-server-units" (
    map
      (unit: {
        name = "lib/systemd/system/${unit}";
        path = "${cfg.package}/lib/systemd/system/${unit}";
      })
      (
        [
          "taipe-server.service"
          "taipe-server-restore.service"
          "taipe-ingest.socket"
          "taipe-admin.socket"
          "taipe-backup.socket"
          "taipe-metrics.socket"
          "taipe-restore-admin.socket"
          "taipe-restore-backup.socket"
        ]
        ++ optionalSockets
      )
  );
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
      description = "Absolute path of the server's key, handed to the units with LoadCredential=.";
    };

    sockets = {
      ingest = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        default = null;
        description = "Address taipe-ingest.socket listens on, as ListenStream= takes it. Null keeps the unit's own.";
      };

      query = lib.mkOption {
        type = lib.types.either (lib.types.enum [ false ]) (lib.types.nullOr lib.types.str);
        default = null;
        description = "Address taipe-query.socket listens on, as ListenStream= takes it. Null keeps the unit's own; false disables taipe-query.socket for web-only query mode.";
      };
    };

    web = {
      enable = lib.mkEnableOption "the taipe web server socket";

      socketGroup = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        default = null;
        description = "Group set as SocketGroup= on taipe-web.socket when web.enable is true (such as \"caddy\"). Null keeps the unit's own.";
      };
    };

    settings = lib.mkOption {
      type = toml.type;
      default = { };
      description = "The server's configuration file, as docs/operations.md describes it. The package's starting rules are at `<package>/share/taipe/rules.toml`, for `ingest.worker.rules_file`.";
    };
  };

  config = lib.mkMerge [
    {
      # Unconditional: a switch runs the new configuration's checks, and one
      # that disables the server would stop a running restore.
      system.preSwitchChecks.taipe-server-restore = ''
        case "''${2-}" in
        switch | test | check)
          case $(${config.systemd.package}/bin/systemctl is-active taipe-server-restore.service || true) in
          active | activating | reloading | refreshing)
            echo "taipe-server-restore.service is running: a switch would stop it. Stop it first, or set NIXOS_NO_CHECK=1."
            exit 1
            ;;
          esac
          ;;
        esac
      '';
    }
    (lib.mkIf cfg.enable {
      assertions = [
        {
          assertion =
            querySocketEnabled
            || cfg.web.enable
            || (cfg.settings.listen.query or null != null)
            || (cfg.settings.listen.web or null != null);
          message = "services.taipe-server: disabling sockets.query requires services.taipe-server.web.enable, settings.listen.query, or settings.listen.web";
        }
      ];

      services.taipe-server.settings = {
        data = lib.mkDefault "/var/lib/taipe";
        key = "server.key";
        listen.admin = lib.mkDefault "/run/taipe/admin.sock";
      };

      environment.etc."taipe/server.toml".source = configFile;
      environment.systemPackages = [ cfg.package ];
      systemd.packages = [ units ];

      systemd.services.taipe-server = {
        wantedBy = [ "multi-user.target" ];
        restartTriggers = [
          configFile
          socketState
        ];
        serviceConfig =
          {
            LoadCredential = keyCredential;
          }
          // lib.optionalAttrs (optionalSockets != [ ]) {
            Sockets = lib.concatStringsSep " " optionalSockets;
          };
      };
      systemd.services.taipe-server-restore.serviceConfig.LoadCredential = keyCredential;

      systemd.sockets =
        {
          taipe-ingest = {
            wantedBy = [ "sockets.target" ];
            listenStreams = listenOn cfg.sockets.ingest;
          };
          taipe-admin.wantedBy = [ "sockets.target" ];
          taipe-backup.wantedBy = [ "sockets.target" ];
          taipe-metrics.wantedBy = [ "sockets.target" ];
        }
        // lib.optionalAttrs querySocketEnabled {
          taipe-query = {
            wantedBy = [ "sockets.target" ];
            listenStreams = listenOn cfg.sockets.query;
          };
        }
        // lib.optionalAttrs cfg.web.enable {
          taipe-web = {
            wantedBy = [ "sockets.target" ];
            socketConfig = lib.optionalAttrs (cfg.web.socketGroup != null) {
              SocketGroup = cfg.web.socketGroup;
            };
          };
        };
    })
  ];
}
