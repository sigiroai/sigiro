---
"sigiro": patch
---

Fix maintenance that failed forever once one table's recent rows no longer fit in memory, which left every table uncompacted and made queries up to 12 times slower. Each table is now written out on its own, with more memory if it needs it, and early when its recent rows are large. An affected installation recovers at its next checkpoint.
