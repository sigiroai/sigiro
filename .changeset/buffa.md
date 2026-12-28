---
"sigiro": patch
---

sigiro now reads and writes OpenTelemetry protobuf with buffa instead of prost. gRPC requests are no longer decoded twice, and OTLP/JSON also accepts enum names such as `SPAN_KIND_SERVER`.
