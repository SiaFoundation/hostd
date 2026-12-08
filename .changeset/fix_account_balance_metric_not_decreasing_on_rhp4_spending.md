---
default: patch
---

# Fixed the account balance metric not decreasing when RHP4 accounts are spent from.

Accounts created by attaching to a funding pool now count toward the active accounts metric. A database migration corrects existing account balance and count metrics.
