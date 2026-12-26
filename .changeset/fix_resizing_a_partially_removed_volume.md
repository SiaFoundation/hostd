---
default: patch
---

# Fix resizing a partially removed volume

A volume whose removal was interrupted could not be grown, failing with a database error. Shrinking one could leave its `total_sectors` counter above the number of sectors it could store, so the host reported capacity it could not use.

Hosts already affected are repaired automatically by a database migration on the next startup.
