---
default: patch
---

# `hostd recalculate` now also rebuilds contract counts, contract and temporary sector metrics, wallet balances, account metrics, and pricing gauges.

Wallet balance metrics now stay current when syncing older blocks after recalculation. A database migration refreshes the wallet balance metrics for existing hosts.
