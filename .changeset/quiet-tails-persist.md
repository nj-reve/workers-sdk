---
"miniflare": patch
---

Keep local observability writes in their originating invocation

Overlapping tail invocations now batch and drain their own writes, avoiding cross-request I/O errors and stalled capture. The collector retains a shared bound on buffered rows and coordinates clearing the store with pending writes.
