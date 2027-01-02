#!/usr/bin/env bash
# Print the checks whose results are not in the binary cache, as `<system> <check>` lines.
#
# A check's output exists only if its build, tests included, succeeded, and its path is a hash of
# everything that went into it. So a commit whose outputs are all cached has passed, and finding
# that out takes an evaluation and one small request per check: nothing is downloaded or built.
#
# Usage: [FLAKE=REF] ci-missing.sh [SYSTEM...]
set -euo pipefail
cache=https://akshat-sigiro-builds.cachix.org
[ $# -gt 0 ] || set -- x86_64-linux aarch64-linux aarch64-darwin
dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT

# These two evaluate a nixpkgs or a NixOS of their own, so they get a process of their own.
slow='[ "kani" "nixos-module" ]'
# Everything is locked, so do not ask GitHub again whether it changed.
export NIX_CONFIG="tarball-ttl = 31536000"
pids=()
for system in "$@"; do
  for part in "removeAttrs checks $slow" "builtins.intersectAttrs (builtins.listToAttrs (map (name: { inherit name; value = null; }) $slow)) checks"; do
    nix eval --json --no-eval-cache "${FLAKE:-.}#checks.$system" \
      --apply "checks: builtins.mapAttrs (_: check: check.outPath) ($part)" \
      > "$dir/$system.${#pids[@]}.json" &
    pids+=($!)
  done
done
for pid in "${pids[@]}"; do wait "$pid"; done

for system in "$@"; do
  jq -r --arg system "$system" --arg cache "$cache" \
    'to_entries[] | "\($system) \(.key) \($cache)/\(.value | split("/")[-1] | split("-")[0]).narinfo"' \
    "$dir/$system".*.json
done > "$dir/checks"
[ -s "$dir/checks" ] || { echo "no checks found" >&2; exit 1; }
# One curl for all of them, over shared connections.
awk '{ print "url = \"" $3 "\"\noutput = \"/dev/null\"" }' "$dir/checks" |
  curl --silent --show-error --head --parallel --retry 3 --write-out '%{http_code} %{url}\n' --config - \
    > "$dir/codes"
# A request without an answer is not a cached result.
[ "$(wc -l < "$dir/codes")" -eq "$(wc -l < "$dir/checks")" ] || { echo "the cache did not answer for every check" >&2; exit 1; }
awk 'NR == FNR { code[$2] = $1; next }
  code[$3] == 404 { print $1, $2; next }
  code[$3] != 200 { print "cache answered " code[$3] " for " $2 > "/dev/stderr"; bad = 1 }
  END { exit bad }' "$dir/codes" "$dir/checks"
