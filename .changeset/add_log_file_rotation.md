---
default: minor
---

# Added log file rotation

The log file is now rotated once it reaches `log.file.maxSize` MB (default 100). Up to `log.file.maxBackups` (default 10) compressed backups are kept. Set `maxSize` to 0 to disable rotation.
