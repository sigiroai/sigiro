---
"sigiro": patch
---

Decoding OTLP traces, logs and metrics takes less than half the CPU time it did, and spans that carry large prompts a quarter less. Resource and scope attributes are encoded once per batch instead of once per row, and attributes are written as JSON without building a tree first. Floating-point attributes of span events and links are now stored exactly; the last digit could be wrong before.
