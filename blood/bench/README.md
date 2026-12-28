# Trace ingest: Rust and Blood

Decoding an OTLP request into the columns of `sigiro_spans` and `sigiro_span_values`. Not measured: HTTP, authentication, secret redaction and the DuckDB write.

    bench/hcpc.sh    # build, compare outputs, time; about 4 minutes

Medians of 105 passes (7 interleaved rounds) on one core of a Ryzen 9 5900X, 2026-12-28, Blood 0.0.25, Rust 1.99.1, static musl builds:

| Variant | HTTP and database spans | Spans with large prompts |
|---|--:|--:|
| Rust today (`transform_traces_split`) | 182.8 ms | 53.6 ms |
| Rust today, AVX2 | 183.3 ms | 51.6 ms |
| **Rust redesigned** | **42.7 ms** | **38.0 ms** |
| Rust redesigned, AVX2 | 42.2 ms | 37.6 ms |
| Rust redesigned, musl `malloc` instead of jemalloc | 73.3 ms | 64.9 ms |
| Blood redesigned | 71.2 ms | 61.8 ms |
| **Blood redesigned, columns reused between requests** | **41.9 ms** | **42.3 ms** |

The design is what matters; the language does not. With the same design and allocator (musl `malloc`, new columns each time) Blood is 3 to 5% faster. Rust with jemalloc and Blood with reused columns are level on ordinary spans, and Rust is 10% faster on large prompts.

## The design

`rust/src/fast.rs` and `../src/ingest.blood` are the same program in two languages:

1. Borrow strings from the request instead of decoding into owned messages.
2. Write JSON straight into one reused buffer instead of building a tree.
3. Encode each resource and scope once, not once per span.
4. Sort attribute keys only when they arrive unsorted.
5. Find characters to escape with SIMD.

## Checks

The corpora are made up (`rust/src/corpus.rs`), and no real telemetry is used. Both redesigns print byte-identical columns for all 200,128 requests; 200,000 of them are deliberately strange, and a third of those are damaged.

Differences from today's Rust:

- Six floats differ in their last digit. Today's code sends event and link attributes through JSON text twice, and `serde_json` does not parse every float exactly unless its `float_roundtrip` feature is on. The redesigns keep the exact value.
- A repeated singular field that protobuf says to merge (an attribute's `value`, or an array or map inside it) is refused. No known exporter sends one.
- Only protobuf is handled, not OTLP/JSON.

## What reached sigiro

The Rust decoder in `crates/segments` took the parts of the design that pay for themselves in three commits: encode shared attributes once and without a JSON tree, hex-encode IDs without allocating, and escape large text eight bytes at a time. It still decodes with prost. Medians of 55 passes on the same core, before and after (`ingest-bench time today|logs|metrics`):

| Request | Before | After |
|---|--:|--:|
| HTTP and database spans | 185.7 ms | 69.2 ms |
| Spans with large prompts | 57.0 ms | 42.9 ms |
| Logs | 102.6 ms | 28.8 ms |
| Metrics | 117.9 ms | 49.4 ms |

Decoding in place, as `fast.rs` does, would take ordinary spans from 69 to about 42 ms. That saves under 1 µs per span for some 600 lines of hand-written protobuf parsing, so it stays an experiment.

The table at the top measures the decoder as it was at `cd7ae2b93`.
