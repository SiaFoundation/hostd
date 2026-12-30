hostd is a storage provider daemon for the Sia network. It holds a wallet, signs contracts that lock and pay out Siacoin, and stores renters' data.

Rate this change by what the code does, not by what the title, description or comments say about it.

- sensitive: any of the following.
  - Wallet: seeds, keys, addresses, balances, UTXO selection, or building, funding, signing or broadcasting transactions.
  - Database migrations: any change to the SQLite schema, a migration, or stored data that existing hosts must be upgraded to.
  - Security: authentication, API access, TLS certificates, cryptography, secrets, validation of input from renters or peers, or CI and release workflows.
  - Funds or data loss: contract formation, renewal, revision, resolution or payouts, account balances, storage proofs, or code that deletes or overwrites sector data.
- low: not sensitive, and either cannot change how a running host behaves, or changes one behavior in one place, where the diff alone shows the full effect and reverting the commit fully undoes it. Examples: docs, comments, changelog and changeset entries, version bumps made by the release workflow, test-only changes, log messages, and simple fixes confined to one place.
- standard: everything else. A change to a dependency's version is at least standard.

Rate the whole change by its riskiest part. When two ratings fit, pick the higher. If you cannot tell from the diff what the change does or affects, rate it sensitive.
