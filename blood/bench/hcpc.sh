#!/bin/sh
# Run the trace-ingest comparison on hcpc, after scripts/hcpc-setup.sh has run there.
set -eu
repo=$(cd "$(dirname "$0")/../.." && pwd)
host=${SIGIRO_BLOOD_HOST:-nixos-hcpc}
work=scratch/blood-port
ssh -o BatchMode=yes "$host" "mkdir -p $work/repo/blood"
rsync -a --delete --exclude vendor --exclude out --exclude .blood --exclude target "$repo/blood/" "$host:$work/src/"
rsync -a --delete --exclude target "$repo/blood/bench" "$host:$work/repo/blood/"
# The benchmark links crates/segments, which inherits from the root manifest.
rsync -a --delete "$repo/crates" "$repo/src" "$repo/build.rs" "$repo/Cargo.toml" "$repo/Cargo.lock" "$host:$work/repo/"
exec ssh -o BatchMode=yes "$host" "ROUNDS=${ROUNDS:-7} sh $work/src/bench/on-host.sh"
