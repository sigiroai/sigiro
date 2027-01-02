{
  lib,
  stdenvNoCC,
  bash,
  fetchPnpmDeps,
  pnpmConfigHook,
  pnpm_10,
  nodejs_24,
  writableTmpDirAsHomeHook,
  zstd,
}:
{
  pname,
  version,
  root,
  hash,
}:
let
  pnpm = pnpm_10;
  depsSrc = lib.fileset.toSource {
    inherit root;
    fileset = lib.fileset.unions (
      [
        (root + "/package.json")
        (root + "/pnpm-lock.yaml")
      ]
      ++ lib.optional (builtins.pathExists (root + "/pnpm-workspace.yaml")) (
        root + "/pnpm-workspace.yaml"
      )
      ++ lib.optional (builtins.pathExists (root + "/patches")) (root + "/patches")
    );
  };
  pnpmDeps = fetchPnpmDeps {
    inherit
      pname
      version
      pnpm
      hash
      ;
    src = depsSrc;
    fetcherVersion = 5;
  };
  # The installed node_modules, in one archive. Installing takes longer than any
  # of the builds that use it, and changes only with the lockfile.
  nodeModules = stdenvNoCC.mkDerivation {
    name = "${pname}-node-modules";
    src = depsSrc;
    inherit pnpmDeps;
    nativeBuildInputs = [
      pnpm
      nodejs_24
      pnpmConfigHook
      zstd
    ];
    dontBuild = true;
    installPhase = ''
      runHook preInstall
      mkdir "$out"
      # Nix cannot see into the archive, so name the interpreters its scripts use.
      echo ${nodejs_24} ${bash} > "$out/interpreters"
      tar --sort=name --mtime=@1 --owner=0 --group=0 --numeric-owner -cf - node_modules |
        zstd -T0 -3 -o "$out/node_modules.tar.zst"
      runHook postInstall
    '';
    dontFixup = true;
  };
in
{
  # Shell that puts node_modules into `dir`, the project's directory in the build.
  install = dir: "tar --zstd -xf ${nodeModules}/node_modules.tar.zst -C ${dir}";

  nativeBuildInputs = [
    pnpm
    nodejs_24
    writableTmpDirAsHomeHook
    zstd
  ];
}
