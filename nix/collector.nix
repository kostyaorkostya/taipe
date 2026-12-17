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

    settings = lib.mkOption {
      type = toml.type;
      default = { };
      description = "The collector's configuration file, as docs/operations.md describes it.";
    };
  };

  config = lib.mkIf cfg.enable {
    services.taipe-collector.settings.credential = "collector.credential";

    systemd.services.taipe-collector = {
      description = "taipe collector";
      after = [ "network-online.target" ];
      wants = [ "network-online.target" ];
      wantedBy = [ "multi-user.target" ];
      restartTriggers = [ configFile ];
      serviceConfig = {
        ExecStart = "${lib.getExe' cfg.package "taipe-collector"} --config ${configFile}";
        DynamicUser = true;
        LoadCredential = "collector.credential:${cfg.credentialFile}";
        Restart = "on-failure";
        RestartPreventExitStatus = "2 3 4";
      };
    };
  };
}
