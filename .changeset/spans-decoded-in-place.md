---
"sigiro": patch
---

Decoding protobuf traces takes about 40% less CPU time again: spans and their attributes are read straight from the request instead of being copied into structs first. Unusual or invalid requests are still decoded, or refused with a reason, as before.
