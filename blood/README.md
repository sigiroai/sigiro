# sigiro in Blood (experiment)

A port of the self-hosted binary to [Blood](https://github.com/anomalyco/blood), beside the Rust one. The Rust binary is still the product. Do not expose this one to a network or give it real telemetry: Blood is pre-alpha, its ownership checker has known gaps, and its TLS, JWT and crypto are unaudited.

| Part | State |
|---|---|
| DuckDB 2.0.1, the same static archive, extensions included | works (Linux x86_64, musl) |
| Schema: 9 tables, 144 columns | works, generated from `src/schema.rs` |
| Trace ingest, protobuf to columns | works, not yet written to DuckDB; [compared with Rust](bench/README.md) |
| Query results | scalars as text; nested values are an error |
| Everything else | not started |

    ssh nixos-hcpc sh -s < blood/scripts/hcpc-setup.sh    # once
    blood/scripts/hcpc.sh                                 # check, lint, test, build, selftest

`blood test` cannot target musl, which the DuckDB archive needs. Pure code is tested on Blood's VM; tests that use DuckDB are the program `sigiro.selftest`.
