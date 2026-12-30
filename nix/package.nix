{
  lib,
  rustPlatform,
  webAssets ? null,
}:

let
  root = ../.;
in
rustPlatform.buildRustPackage (
  {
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
        (lib.fileset.fileFilter (file: file.hasExt "socket" || file.hasExt "service") ../packaging/systemd)
        ../packaging/systemd/tmpfiles.d/taipe-collector.conf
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

    postInstall = ''
      install -D -m 0644 -t $out/share/taipe crates/taipe-redact/rules.toml
      install -D -m 0644 -t $out/lib/systemd/system packaging/systemd/*.socket packaging/systemd/*.service
      substituteInPlace $out/lib/systemd/system/*.service --replace-fail /usr/bin/ $out/bin/
      install -D -m 0644 -t $out/lib/tmpfiles.d packaging/systemd/tmpfiles.d/taipe-collector.conf
    '';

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
  // lib.optionalAttrs (webAssets != null) {
    TAIPE_WEB_ASSETS_DIR = webAssets;
  }
)
