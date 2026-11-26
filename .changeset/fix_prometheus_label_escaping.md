---
default: patch
---

# Fixed Prometheus label escaping

Prometheus label values containing backslashes, newlines, or double quotes are now escaped so the metrics can be scraped correctly.
