self:
{
  config,
  lib,
  pkgs,
  ...
}:

let
  cfg = config.services.taipe-collector;
  toml = pkgs.formats.toml { };
  configFile = toml.generate "taipe-collector.toml" cfg.settings;
  collectorId = 399;
  units = pkgs.linkFarm "taipe-collector-units" {
    "lib/systemd/system/taipe-collector.service" = "${cfg.package}/lib/systemd/system/taipe-collector.service";
    "lib/tmpfiles.d/taipe-collector.conf" = "${cfg.package}/lib/tmpfiles.d/taipe-collector.conf";
  };
  rootPath = name: "/srv/taipe/roots/${name}";
  rootPaths = map rootPath (lib.attrNames cfg.roots);
  ownerOf = root: config.users.users.${root.owner} or null;
  gidOf = user: config.users.groups.${user.group}.gid or null;
  idmap =
    root:
    let
      owner = ownerOf root;
    in
    "u:${toString owner.uid}:${toString collectorId}:1 g:${toString (gidOf owner)}:${toString collectorId}:1";
in
{
  options.services.taipe-collector = {
    enable = lib.mkEnableOption "the taipe collector";

    package = lib.mkOption {
      type = lib.types.package;
      default = self.packages.${pkgs.stdenv.hostPlatform.system}.default;
      defaultText = lib.literalExpression "taipe.packages.\${system}.default";
    };

    credentialFile = lib.mkOption {
      type = lib.types.str;
      description = "Absolute path of the credential `identity issue` printed, handed to the unit with LoadCredential=.";
    };

    serverAddresses = lib.mkOption {
      type = lib.types.nonEmptyListOf lib.types.str;
      description = "The server's addresses, the only ones the collector's unit allows, each as IPAddressAllow= takes it.";
    };

    roots = lib.mkOption {
      type = lib.types.attrsOf (
        lib.types.submodule {
          options = {
            directory = lib.mkOption {
              type = lib.types.str;
              description = "Absolute path of the agent's directory.";
            };
            owner = lib.mkOption {
              type = lib.types.str;
              description = "The user in users.users who owns the directory. Its uid and its group's gid must be set.";
            };
          };
        }
      );
      default = { };
      description = "The agents' directories, each mounted read-only at /srv/taipe/roots/<name>, its owner shown as the collector's user. A root in settings takes that path.";
    };

    settings = lib.mkOption {
      type = toml.type;
      default = { };
      description = "The collector's configuration file, as docs/operations.md describes it.";
    };
  };

  config = lib.mkIf cfg.enable {
    assertions = lib.mapAttrsToList (
      name: root:
      let
        owner = ownerOf root;
      in
      {
        assertion = owner != null && owner.uid != null && gidOf owner != null;
        message = "services.taipe-collector.roots.${name}.owner: ${root.owner} needs a uid in users.users and its group a gid in users.groups, which the root's idmapped mount names.";
      }
    ) cfg.roots;

    services.taipe-collector.settings.credential = "collector.credential";

    environment.etc."taipe/collector.toml".source = configFile;

    users.users.taipe-collector = {
      isSystemUser = true;
      uid = collectorId;
      group = "taipe-collector";
      description = "taipe collector";
    };
    users.groups.taipe-collector.gid = collectorId;

    systemd.packages = [ units ];
    systemd.tmpfiles.packages = [ units ];

    systemd.mounts = lib.mapAttrsToList (name: root: {
      what = root.directory;
      where = rootPath name;
      options = "bind,ro,X-mount.idmap=${idmap root}";
      mountConfig.DirectoryMode = "0700";
      # Makes a switch restart, not reload, the mount when its idmap changes:
      # a remount cannot change an idmap. restartTriggers would name its store
      # file after the list entry, "[definition N-entry M]", which no store
      # path name allows.
      unitConfig.X-Restart-Triggers = "${root.directory} ${idmap root}";
    }) cfg.roots;

    systemd.services.taipe-collector = {
      wantedBy = [ "multi-user.target" ];
      restartTriggers = [ configFile ];
      unitConfig.RequiresMountsFor = rootPaths;
      serviceConfig = {
        LoadCredential = "collector.credential:${cfg.credentialFile}";
        BindReadOnlyPaths = [ "" ] ++ rootPaths;
        IPAddressAllow = [ "" ] ++ cfg.serverAddresses;
      };
    };
  };
}
