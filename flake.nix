{
  description = "taipe";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-26.11";

  outputs =
    { self, nixpkgs }:
    let
      lib = nixpkgs.lib;
      forSystems = systems: f: lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
    in
    {
      packages = forSystems [ "x86_64-linux" "aarch64-linux" ] (pkgs: {
        default = pkgs.callPackage ./nix/package.nix {
          inherit (pkgs.rustPackages_1_100) rustPlatform;
        };
      });

      nixosModules = {
        server = import ./nix/server.nix self;
        collector = import ./nix/collector.nix self;
      };

      checks = forSystems [ "x86_64-linux" "aarch64-linux" ] (pkgs: {
        server-collector = pkgs.testers.runNixOSTest (import ./nix/tests/server-collector.nix { inherit self; });
      });
    };
}
