{ lib, rustPlatform }:

let
  root = ../.;
in
rustPlatform.buildRustPackage {
  pname = "taipe";
  version = (lib.importTOML ../Cargo.toml).workspace.package.version;

  src = lib.fileset.toSource {
    inherit root;
    fileset = lib.fileset.unions [
      ../.cargo
      ../Cargo.lock
      ../Cargo.toml
      ../VERSION
      ../crates
      ../proto
    ];
  };

  cargoLock.lockFile = ../Cargo.lock;
  cargoBuildFlags = [
    "--package=taipe"
    "--package=taipe-collector"
    "--package=taipe-server"
  ];
  dontCargoUseSystemLibs = true;
  doCheck = false;

  meta = {
    description = "Keeps the session logs AI coding agents write and lets agents search them";
    license = with lib.licenses; [
      mit
      asl20
    ];
    platforms = lib.platforms.linux;
    mainProgram = "taipe";
  };
}
