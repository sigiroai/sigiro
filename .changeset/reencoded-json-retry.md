---
"sigiro": patch
---

A retried OTLP/JSON request whose whitespace differs from the first attempt is now stored once, like a retry with identical bytes. Before, its rows were stored again if the first attempt was committed but never acknowledged.
