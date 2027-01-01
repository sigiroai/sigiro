---
"sigiro": patch
---

Long log bodies are no longer stored twice. The template of a body over 1 KB or 64 words is now its masked start, so such logs group by how they begin; before, each was its own template, in full. Finding templates takes a quarter of the time.
