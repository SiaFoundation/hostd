---
default: minor
---

# Add a volume distribution setting

Adds the `volumeDistribution` host setting to control how new sectors are distributed between storage volumes.

- `distribute` (default): distributes new sectors between writable volumes in proportion to their free space
- `fill`: fills one volume before moving to the next, in the order the volumes were added

Previously new sectors were written to the least used location across all volumes, which filled new volumes one at a time. Existing hosts will start distributing sectors after upgrading.

A sector whose write fails is now retried on the remaining writable volumes before the upload fails.
