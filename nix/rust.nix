# The Rust side, built with crane: the sigiro binary and its checks.
#
# Everything targets nixpkgs' static platform (`pkgsStatic`): musl on Linux,
# so the binary is fully static and runs on any Linux kernel; on macOS, static
# libraries everywhere except the system's libSystem and libc++. DuckDB comes
# from the duckdb-static flake input, with all extensions compiled in.
#
# Dependency artifacts are built once (`cargoArtifacts`) and reused by every
# derivation that compiles the workspace, so a source edit recompiles only the
# sigiro crates.
{
  lib,
  stdenv,
  craneLib,
  pkgsStatic,
  duckdb,
  cacert,
  sops,
  age,
  file,
  nukeReferences,
  darwin,
  writeShellScript,
  wasm-bindgen-cli,
  version,
}:
let
  root = ../.;

  target = pkgsStatic.stdenv.hostPlatform.rust.rustcTarget;
  targetUpper = lib.toUpper (builtins.replaceStrings [ "-" ] [ "_" ] target);
  targetLower = builtins.replaceStrings [ "-" ] [ "_" ] target;
  cc = pkgsStatic.stdenv.cc;
  # Rust's standard library links iconv on Apple targets. Darwin build scripts
  # share the application's target triple and so this linker, whose search
  # path has no iconv: give it the static archive (in libiconv's dev output).
  linker =
    if stdenv.hostPlatform.isDarwin then
      writeShellScript "sigiro-darwin-linker" ''
        exec ${cc}/bin/${cc.targetPrefix}cc "$@" -L${lib.getDev pkgsStatic.libiconv}/lib
      ''
    else
      "${cc}/bin/${cc.targetPrefix}cc";

  # Point cargo, cc-rs and the linker at the static toolchain for the target.
  # Linux build scripts target the build machine's own triple and keep its
  # compiler; Darwin build scripts share the target triple (see `linker`).
  targetEnv = {
    CARGO_BUILD_TARGET = target;
    "CARGO_TARGET_${targetUpper}_LINKER" = "${linker}";
    "CC_${targetLower}" = "${cc}/bin/${cc.targetPrefix}cc";
    "CXX_${targetLower}" = "${cc}/bin/${cc.targetPrefix}c++";
    "AR_${targetLower}" = "${cc.bintools.bintools}/bin/${cc.targetPrefix}ar";
    # libduckdb-sys links duckdb-static's archive; nothing compiles DuckDB.
    DUCKDB_STATIC = "1";
    DUCKDB_LIB_DIR = "${duckdb}/lib";
    DUCKDB_INCLUDE_DIR = "${duckdb}/include";
  }
  // lib.optionalAttrs pkgsStatic.stdenv.hostPlatform.isLinux {
    # A plain static executable rather than Rust's default static-pie: the
    # static libstdc++ is not position-independent, so a PIE cannot link it.
    "CARGO_TARGET_${targetUpper}_RUSTFLAGS" = "-C relocation-model=static";
  };

  # What cargo reads. Not the frontend trees: dashboard/ and www/ reach the
  # binary as the separately built exports copied in by `bundle` below.
  src = lib.fileset.toSource {
    inherit root;
    fileset = lib.fileset.unions [
      ../Cargo.toml
      ../Cargo.lock
      ../build.rs
      ../clippy.toml
      ../.cargo
      ../src
      ../crates
      # Integration tests and the fixtures unit tests embed.
      (lib.fileset.fileFilter (f: f.hasExt "rs") ../tests)
      ../tests/fixtures
    ];
  };

  commonArgs = {
    inherit src version;
    pname = "sigiro";
    strictDeps = true;
    env = targetEnv;
  };

  # The binary target only: what `nix build` needs.
  binArgs = commonArgs // {
    cargoExtraArgs = "--locked --package sigiro --bin sigiro";
    doCheck = false;
    nativeBuildInputs = [
      nukeReferences
    ]
    ++ lib.optionals stdenv.hostPlatform.isDarwin [
      darwin.sigtool
    ];
    # The binary runs outside Nix, so any store path left in it is dead: debug
    # info naming the static libraries' sources, mostly. Scrub them all, and
    # let `allowedReferences = [ ]` (on the bundle) catch a real dependency.
    postFixup =
      if stdenv.hostPlatform.isDarwin then
        # Scrubbing cannot make a dynamic dependency portable: it corrupts the
        # loader path. Reject those first, and re-sign the edited Mach-O.
        # buildDepsOnly reuses these arguments but builds no binary.
        ''
          if [ -e "$out/bin/sigiro" ]; then
            otool -L "$out/bin/sigiro" > runtime-libraries.txt
            if tail -n +2 runtime-libraries.txt | grep -q '/nix/store/'; then
              cat runtime-libraries.txt >&2
              echo "sigiro still links a Nix runtime library" >&2
              exit 1
            fi
            nuke-refs "$out/bin/sigiro"
            codesign --force --sign - "$out/bin/sigiro"
          fi
        ''
      else
        ''
          nuke-refs "$out/bin/sigiro"
        '';
    # Cargo.toml keeps line tables (`debug = "line-tables-only"`,
    # `strip = false`) for in-process symbolization of self-profiles. Nix's
    # default `strip -S` would remove them.
    dontStrip = true;
  };
  binArtifacts = craneLib.buildDepsOnly binArgs;

  # The edit/build loop: the debug profile, without release's thin LTO and
  # single codegen unit, over its own dependency artifacts.
  devArgs = binArgs // {
    pname = "sigiro-dev";
    CARGO_PROFILE = "dev";
  };
  devArtifacts = craneLib.buildDepsOnly devArgs;
  dev = craneLib.buildPackage (devArgs // { cargoArtifacts = devArtifacts; });

  # The whole workspace, all targets: what clippy and the tests need. Except
  # crates/segments-wasm, a WebAssembly-only cdylib (`wasmArgs`).
  workspaceArgs = commonArgs // {
    # Not what ships, so without release's LTO: compiling the tests with it took longer than running them.
    CARGO_PROFILE = "dev";
    cargoExtraArgs = "--locked --workspace --exclude sigiro-segments-wasm";
  };
  workspaceArtifacts = craneLib.buildDepsOnly workspaceArgs;

  # crates/segments-wasm, for the target it exists for (cloud/ loads it).
  wasmArgs = {
    inherit src version;
    pname = "sigiro-segments-wasm";
    strictDeps = true;
    cargoExtraArgs = "--locked --package sigiro-segments-wasm";
    CARGO_BUILD_TARGET = "wasm32-unknown-unknown";
    doCheck = false;
  };

  wasmArtifacts = craneLib.buildDepsOnly wasmArgs;

  # The module cloud/ imports: the release cdylib plus wasm-bindgen's web
  # glue. `scripts/build-segments-wasm.sh` copies it to cloud/vendor/.
  segmentsWasm = craneLib.mkCargoDerivation (
    wasmArgs
    // {
      cargoArtifacts = wasmArtifacts;
      nativeBuildInputs = [ wasm-bindgen-cli ];
      buildPhaseCargoCommand = "cargoWithProfile build --locked --package sigiro-segments-wasm";
      doInstallCargoArtifacts = false;
      # The CLI and the wasm-bindgen crate must be the same version, or the
      # glue does not match the module.
      installPhaseCommand = ''
        locked=$(awk '/^name = "wasm-bindgen"$/ { getline; gsub(/"/, "", $3); print $3 }' Cargo.lock)
        cli=$(wasm-bindgen --version | awk '{ print $2 }')
        if [ "$cli" != "$locked" ]; then
          echo "wasm-bindgen $cli does not match Cargo.lock $locked; update flake.lock or Cargo.lock" >&2
          exit 1
        fi
        wasm-bindgen --target web --out-dir "$out" \
          target/wasm32-unknown-unknown/release/sigiro_segments_wasm.wasm
      '';
    }
  );

  # What `bundle` says its commit is. `stamp` writes the real one over it.
  revisionPlaceholder = "@sigiro-rev@@";

  # `unstamped`, a `bundle` for any system, with its commit filled in. The binary depends on the
  # sources alone, and only this copy of it on the commit, which takes a second to make.
  stamp =
    { unstamped, revision }:
    if revision == null then
      unstamped
    else
      assert lib.stringLength revision == lib.stringLength revisionPlaceholder;
      stdenv.mkDerivation {
        inherit (unstamped) pname version meta;
        dontUnpack = true;
        dontStrip = true;
        nativeBuildInputs = lib.optionals stdenv.hostPlatform.isDarwin [ darwin.sigtool ];
        installPhase = ''
          mkdir -p "$out"
          cp -r --no-preserve=mode ${unstamped}/. "$out"
          chmod +x "$out/bin/sigiro"
          LC_ALL=C sed -i 's/${revisionPlaceholder}/${revision}/g' "$out/bin/sigiro"
          LC_ALL=C grep -qa '(${revision})' "$out/bin/sigiro"
          ${lib.optionalString stdenv.hostPlatform.isDarwin ''codesign --force --sign - "$out/bin/sigiro"''}
        '';
        allowedReferences = [ ];
      };

  # sigiro without the dashboard or docs. Used to print the OpenAPI spec the
  # docs render, which breaks the cycle "binary embeds docs, docs describe the
  # binary's API".
  unbundled = craneLib.buildPackage (
    binArgs
    // {
      pname = "sigiro-unbundled";
      cargoArtifacts = binArtifacts;
    }
  );

  bundle =
    {
      dashboard,
      docs,
    }:
    craneLib.buildPackage (
      binArgs
      // {
        cargoArtifacts = binArtifacts;
        preBuild = ''
          mkdir -p dashboard/dist www
          cp -r ${dashboard} dashboard/dist/dashboard
          cp -r ${docs}/dist-binary www/dist-binary
          cp -r ${docs}/dist-mcp www/dist-mcp
          chmod -R u+w dashboard www
        '';
        env = binArgs.env // {
          # build.rs fails rather than ship a binary without its UI or manual.
          SIGIRO_REQUIRE_DASHBOARD = "1";
          SIGIRO_REQUIRE_DOCS = "1";
          SIGIRO_BUILD_COMMIT = revisionPlaceholder;
        };

        # A portable binary must not need anything from the store at run
        # time. Nix records a runtime dependency for every store path found in
        # the output; there must be none.
        allowedReferences = [ ];

        meta = {
          description = "Single-binary OpenTelemetry backend: traces, logs, metrics and profiles over OTLP";
          homepage = "https://sigiro.com";
          license = {
            fullName = "Functional Source License, Version 1.1, ALv2 Future License";
            url = "https://fsl.software/FSL-1.1-ALv2.template.md";
            free = false;
            redistributable = true;
          };
          mainProgram = "sigiro";
          platforms = lib.platforms.linux ++ lib.platforms.darwin;
        };
      }
    );
in
{
  inherit
    src
    unbundled
    bundle
    stamp
    binArtifacts
    workspaceArtifacts
    wasmArtifacts
    segmentsWasm
    dev
    devArtifacts
    target
    targetEnv
    ;

  openapi = stdenv.mkDerivation {
    pname = "sigiro-openapi";
    inherit version;
    dontUnpack = true;
    # Any build prints the same API. The release build would be a second one, minutes before the first.
    nativeBuildInputs = [ dev ];
    buildPhase = ''
      mkdir -p "$out"
      sigiro openapi > "$out/openapi.json"
      test -s "$out/openapi.json"
    '';
    dontInstall = true;
  };

  # Fails unless `sigiro` links nothing but the operating system.
  portable =
    sigiro:
    stdenv.mkDerivation {
      name = "sigiro-portable";
      dontUnpack = true;
      nativeBuildInputs = [ file ];
      buildPhase = ''
        bin=${sigiro}/bin/sigiro
        file -L "$bin"
        ${
          if stdenv.hostPlatform.isLinux then
            ''
              file -L "$bin" | grep -q 'static-pie linked\|statically linked' || {
                echo "sigiro is dynamically linked" >&2; exit 1; }
            ''
          else
            ''
              /usr/bin/otool -L "$bin" | tail -n +2 | awk '{print $1}' | while read -r lib; do
                case "$lib" in
                  /usr/lib/*|/System/Library/*) ;;
                  *) echo "sigiro links $lib, which is not part of macOS" >&2; exit 1 ;;
                esac
              done
            ''
        }
        "$bin" --version
        touch "$out"
      '';
      dontInstall = true;
    };

  checks = {
    clippy = craneLib.cargoClippy (
      workspaceArgs
      // {
        cargoArtifacts = workspaceArtifacts;
        cargoClippyExtraArgs = "--all-targets --all-features -- -D warnings";
      }
    );

    clippy-wasm = craneLib.cargoClippy (
      wasmArgs
      // {
        cargoArtifacts = wasmArtifacts;
        cargoClippyExtraArgs = "--all-targets -- -D warnings";
      }
    );

    fmt = craneLib.cargoFmt { inherit src; };

    test = craneLib.cargoTest (
      workspaceArgs
      // {
        cargoArtifacts = workspaceArtifacts;
        # reqwest's rustls client refuses to build without a CA store, which
        # the sandbox lacks; the tests talk to loopback servers only. sops and
        # age let the credential-store test encrypt a login for real.
        nativeCheckInputs = [
          cacert
          sops
          age
        ];
      }
    );
  };
}
