---
"sigiro": patch
---

On Linux, DuckDB's threads now have 8 MiB stacks instead of musl's 128 KiB. Planning a DuckLake query on one of them could overflow its stack and crash `sigiro serve`.
