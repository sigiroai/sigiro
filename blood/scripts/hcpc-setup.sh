#!/bin/sh
# Prepare a NixOS x86_64 host for scripts/hcpc.sh. Run there: ssh HOST sh -s < scripts/hcpc-setup.sh
# Everything stays in ~/scratch/blood-port; delete that directory to undo it.
set -eu
blood=0.0.25
sigiro=cd7ae2b93                                       # the flake whose DuckDB archive we link
nixpkgs=github:NixOS/nixpkgs/a349d4b3ce421fa2a68b233bf13609665ebf0884   # that flake's nixpkgs
root=$HOME/scratch/blood-port
mkdir -p "$root/tc" "$root/bin" "$root/sysroot/lib" "$root/sysroot/include" "$root/src/vendor/lib"
cd "$root"

if [ ! -x tc/blood ]; then
  url=https://github.com/anomalyco/blood/releases/download/v$blood
  file=blood-$blood-linux-x86_64.tar.gz
  curl -fsSLO "$url/SHA256SUMS.txt"
  curl -fsSLO "$url/$file"
  grep " .*$file\$" SHA256SUMS.txt | sha256sum -c -
  tar xzf "$file" -C tc
  rm "$file"
fi

out() { nix build --no-link --print-out-paths "$1"; }
duckdb=$(out "github:akshatagarwl/sigiro/$sigiro#duckdb")
clang=$(out "$nixpkgs#llvmPackages.clang-unwrapped.out")
lld=$(out "$nixpkgs#llvmPackages.lld.out")
musl=$(out "$nixpkgs#pkgsStatic.musl.out")
musldev=$(out "$nixpkgs#pkgsStatic.musl.dev")
gcc=$(out "$nixpkgs#pkgsStatic.stdenv.cc.cc.out")
gcclib=$(out "$nixpkgs#pkgsStatic.stdenv.cc.cc.lib")
crt=$(dirname "$(find "$gcc" -name crtbeginT.o | head -1)")

ln -sfn "$musl"/lib/* sysroot/lib/
ln -sfn "$musldev"/include/* sysroot/include/
ln -sfn "$crt/libgcc.a" sysroot/lib/libgcc.a
# This GCC keeps the unwinder in libgcc.a, but clang -static asks for libgcc_eh.
echo 'INPUT(-lgcc)' > sysroot/lib/libgcc_eh.a
ln -sfn "$duckdb/lib/libduckdb_static.a" src/vendor/lib/
ln -sfn "$gcclib/x86_64-unknown-linux-musl/lib/libstdc++.a" src/vendor/lib/

cat > bin/clang <<END
#!/bin/sh
exec $clang/bin/clang --sysroot=$root/sysroot -B$crt -B$lld/bin -L$crt -L$root/sysroot/lib "\$@"
END
chmod +x bin/clang
cat > env.sh <<END
export PATH=$root/tc:$root/bin:$lld/bin:\$PATH
export BLOOD_CC=$root/bin/clang BLOOD_MUSL_SYSROOT=$root/sysroot
END
# Rust, for bench/: the version rust-toolchain.toml pins, without sigiro's whole dev shell.
nix build --impure --out-link rust --expr '
  let pkgs = import (builtins.getFlake "'"$nixpkgs"'") {
    system = "x86_64-linux";
    overlays = [ (builtins.getFlake "github:oxalica/rust-overlay/6b05b928a40211beecaaa294e6f719aa2145a2a8").overlays.default ];
  };
  in pkgs.rust-bin.stable."1.99.1".minimal.override { targets = [ "x86_64-unknown-linux-musl" ]; }'
echo "ready: $root"
