---
"sigiro": patch
---

Decoding protobuf logs takes about 45% less CPU time again, by reading records straight from the request as spans already are. Metrics with exemplars take about 15% less.
