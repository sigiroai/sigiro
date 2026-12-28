#!/bin/sh
# Build and test this package on hcpc, after scripts/hcpc-setup.sh has run there.
#   scripts/hcpc.sh          check, lint, test, build both programs, run the selftest
#   scripts/hcpc.sh CMD...   run CMD there instead
# Only this directory is sent. SIGIRO_BLOOD_HOST picks another host.
set -eu
here=$(cd "$(dirname "$0")/.." && pwd)
host=${SIGIRO_BLOOD_HOST:-nixos-hcpc}
musl='--target x86_64-unknown-linux-musl'
all="blood check && blood lint && blood test --engine vm && blood build sigiro.main $musl -o out/sigiro \
&& blood build sigiro.selftest.main $musl -o out/selftest && ./out/selftest"
rsync -a --delete --exclude vendor --exclude out --exclude .blood "$here/" "$host:scratch/blood-port/src/"
exec ssh -o BatchMode=yes "$host" "cd ~/scratch/blood-port && . ./env.sh && cd src && ${*:-$all}"
