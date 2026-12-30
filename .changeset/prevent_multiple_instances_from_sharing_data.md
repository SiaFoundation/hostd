---
default: patch
---

# Prevent multiple instances from sharing a data directory or volume

`hostd` now locks its data directory on startup. Starting a second instance with the same data directory exits immediately with an error. Previously, the second instance would open the host database, clearing the running host's sector locks, and then wait indefinitely for the consensus database.

The `recalculate` and `consensus prune` commands also lock the data directory and fail if the host is running.

Volume files are also locked while they are open. `hostd` fails to start if any of its volumes are in use by another instance.

A volume that is in use by another instance can't be removed. A volume whose file exists but can't be opened, such as on a failed disk, can only be removed by force and its file is not deleted.
