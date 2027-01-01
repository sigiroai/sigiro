---
"sigiro": patch
---

Log templates now come from drain3 0.4, which groups lines as the original Drain3 does. Some template IDs change. sigiro keeps the 1,000 most recently used templates per project, so logs that never repeat no longer make ingest slower over time.
