/// Generate the types from `otlp.binpb`, which `scripts/generate-otlp.sh` compiles from `proto/`,
/// so a build needs no `protoc`.
fn main() {
    println!("cargo:rerun-if-changed=otlp.binpb");
    let files = [
        "google/rpc/status.proto",
        "opentelemetry/proto/common/v1/common.proto",
        "opentelemetry/proto/resource/v1/resource.proto",
        "opentelemetry/proto/trace/v1/trace.proto",
        "opentelemetry/proto/logs/v1/logs.proto",
        "opentelemetry/proto/metrics/v1/metrics.proto",
        "opentelemetry/proto/profiles/v1development/profiles.proto",
        "opentelemetry/proto/collector/trace/v1/trace_service.proto",
        "opentelemetry/proto/collector/logs/v1/logs_service.proto",
        "opentelemetry/proto/collector/metrics/v1/metrics_service.proto",
        "opentelemetry/proto/collector/profiles/v1development/profiles_service.proto",
    ];
    buffa_build::Config::new()
        .descriptor_set("otlp.binpb")
        .files(&files)
        .include_file("otlp.rs")
        .generate_json(true)
        .lazy_views(true)
        .preserve_unknown_fields(false)
        .reject_wire_type_mismatch(true)
        .compile()
        .expect("otlp.binpb generates");
}
