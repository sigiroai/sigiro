#!/bin/sh
# Build, check and time every variant. Runs on the build host; start it with bench/hcpc.sh.
set -eu
root=$HOME/scratch/blood-port
nixpkgs=github:NixOS/nixpkgs/a349d4b3ce421fa2a68b233bf13609665ebf0884
triple=x86_64-unknown-linux-musl
rounds=${ROUNDS:-7}
passes=20
. "$root/env.sh"

tool() {
  nix build --no-link --print-out-paths "$nixpkgs#$1" | while read -r p; do
    if [ -d "$p/bin" ]; then echo "$p/bin"; fi
  done | head -1
}
musl=$(tool pkgsStatic.stdenv.cc.out)
PATH=$root/rust/bin:$(tool gnumake.out):$(tool stdenv.cc.out):$PATH
export PATH CARGO_BUILD_TARGET=$triple
export CARGO_TARGET_X86_64_UNKNOWN_LINUX_MUSL_LINKER=$musl/$triple-cc
export CC_x86_64_unknown_linux_musl=$musl/$triple-cc AR_x86_64_unknown_linux_musl=$musl/$triple-ar

cd "$root/repo/blood/bench/rust"
rust() { # NAME RUSTFLAGS [CARGO ARGS]
  name=$1 flags=$2
  shift 2
  RUSTFLAGS="-C relocation-model=static $flags" \
    cargo build --quiet --release --target-dir "target/$name" "$@"
}
rust base ""
rust avx2 "-C target-cpu=x86-64-v3"
rust muslmalloc "" --features musl-malloc
bin() { echo "$PWD/target/$1/$triple/release/ingest-bench"; }
base=$(bin base) avx2=$(bin avx2) muslmalloc=$(bin muslmalloc)
blood=$root/src/out/bench
(cd "$root/src" && blood build sigiro.bench.main --target $triple -o out/bench)

corpus=$root/corpus
mkdir -p "$corpus"
"$base" gen "$corpus"
for set in web genai odd; do
  "$base" dump today "$corpus/$set.bin" > "$corpus/today"
  "$base" dump fast "$corpus/$set.bin" > "$corpus/fast"
  "$blood" dump "$corpus/$set.bin" | cmp - "$corpus/fast"
  changed=$(diff --text "$corpus/today" "$corpus/fast" | grep -c '^>' || true)
  echo "$set: Blood = redesigned Rust; $changed lines differ from today's Rust"
done

times=$corpus/times
: > "$times"
run() { # SET LABEL COMMAND...
  set_=$1 label=$2
  shift 2
  taskset -c 4 "$@" "$corpus/$set_.bin" $passes | tail -n +6 |
    awk -v s="$set_" -v l="$label" '{ print s "\t" l "\t" $1 }' >> "$times"
}
i=0
while [ $i -lt "$rounds" ]; do
  for s in web genai; do
    run $s "Rust today" "$base" time today
    run $s "Rust today, AVX2" "$avx2" time today
    run $s "Rust redesigned" "$base" time fast
    run $s "Rust redesigned, AVX2" "$avx2" time fast
    run $s "Rust redesigned, musl malloc" "$muslmalloc" time fast
    run $s "Blood redesigned" "$blood" time fresh
    run $s "Blood redesigned, reused columns" "$blood" time reuse
  done
  i=$((i + 1))
done
printf 'set\tvariant\tmedian ms\tbest ms\tMB/s\n'
for s in web genai; do
  size=$(stat -c %s "$corpus/$s.bin")
  cut -f1,2 "$times" | awk -F'\t' -v s=$s '$1 == s && !seen[$2]++ { print $2 }' | while read -r label; do
    awk -F'\t' -v s=$s -v l="$label" '$1 == s && $2 == l { print $3 }' "$times" | sort -n |
      awk -v s=$s -v l="$label" -v size="$size" '{ t[NR] = $1 } END {
        m = t[int((NR + 1) / 2)]
        printf "%s\t%s\t%.1f\t%.1f\t%.0f\n", s, l, m / 1e6, t[1] / 1e6, size / m * 1e3 }'
  done
done
