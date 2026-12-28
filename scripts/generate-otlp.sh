#!/bin/sh
# Compile crates/otlp/proto into crates/otlp/otlp.binpb, the schema crates/otlp/build.rs reads.
# Run it after changing or updating the protos, which are copies of
# https://github.com/open-telemetry/opentelemetry-proto (see crates/otlp/proto/README.md).
set -eu
cd "$(dirname "$0")/../crates/otlp"
# shellcheck disable=SC2046 # the paths have no spaces
nix shell --inputs-from ../.. nixpkgs#protobuf -c \
  protoc -I proto --include_imports --descriptor_set_out=otlp.binpb $(cd proto && find . -name '*.proto' | sed 's|^\./||' | sort)
