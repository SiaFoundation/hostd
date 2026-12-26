package sqlite

import (
	"database/sql"
	"errors"
	"fmt"
	"net"
	"time"

	proto4 "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/hostd/v2/host/contracts"
	"go.uber.org/zap"
)

// migrateVersion59 replaces the empty sector index with one keyed by volume,
// removes the redundant volume sector indices and adds the volume
// distribution setting.
func migrateVersion59(tx *txn, _ *zap.Logger) error {
	_, err := tx.Exec(`DROP INDEX volume_sectors_sector_writes_volume_id_sector_id_volume_index_compound;
DROP INDEX volume_sectors_volume_id;
DROP INDEX volume_sectors_volume_index;
DROP INDEX volume_sectors_sector_id;
CREATE INDEX volume_sectors_free ON volume_sectors(volume_id, sector_writes, volume_index) WHERE sector_id IS NULL;
ALTER TABLE host_settings ADD COLUMN volume_distribution TEXT NOT NULL DEFAULT 'distribute';`)
	return err
}

// migrateVersion58 restores the locations missing below the highest index of
// each volume and repairs volume sizes that drifted from them.
func migrateVersion58(tx *txn, log *zap.Logger) error {
	_, err := tx.Exec(`
WITH RECURSIVE missing(volume_id, volume_index) AS (
	SELECT volume_id, MAX(volume_index) FROM volume_sectors GROUP BY volume_id HAVING COUNT(*) <= MAX(volume_index)
	UNION ALL
	SELECT volume_id, volume_index-1 FROM missing WHERE volume_index > 0
)
INSERT OR IGNORE INTO volume_sectors (volume_id, volume_index) SELECT volume_id, volume_index FROM missing;`)
	if err != nil {
		return fmt.Errorf("failed to restore volume locations: %w", err)
	}
	return recalcVolumeMetrics(tx, log)
}

// migrateVersion57 repairs wallet balances and account metrics. RHP4
// spending did not decrement the account balance metric, and accounts
// created by pool attachments were not counted.
func migrateVersion57(tx *txn, _ *zap.Logger) error {
	if err := recalcWalletMetrics(tx); err != nil {
		return err
	}
	return recalcAccountMetrics(tx, time.Now())
}

// migrateVersion56 adds the last status update index to contracts_v2. Resolved
// contracts are set to their resolution index, all other contracts to the last
// scanned index.
func migrateVersion56(tx *txn, _ *zap.Logger) error {
	var index types.ChainIndex
	if err := tx.QueryRow(`SELECT last_scanned_index FROM global_settings`).Scan(decodeNullable(&index)); err != nil {
		return fmt.Errorf("failed to get last scanned index: %w", err)
	}
	_, err := tx.Exec(`
ALTER TABLE contracts_v2 ADD COLUMN last_status_update_height INTEGER NOT NULL DEFAULT 0;
ALTER TABLE contracts_v2 ADD COLUMN last_status_update_block_id BLOB NOT NULL DEFAULT x'0000000000000000000000000000000000000000000000000000000000000000';
UPDATE contracts_v2 SET last_status_update_height=resolution_height, last_status_update_block_id=resolution_block_id WHERE resolution_height IS NOT NULL;
UPDATE contracts_v2 SET last_status_update_height=$1, last_status_update_block_id=$2 WHERE resolution_height IS NULL;
CREATE INDEX contracts_v2_contract_status_last_status_update_height ON contracts_v2(contract_status, last_status_update_height);`, index.Height, encode(index.ID))
	return err
}

// migrateVersion55 adds a reference count to stored_sectors maintained by
// triggers on the contract and temp storage root tables, replaces the last
// access timestamp with volume_sector_locks and indexes unreferenced sectors.
func migrateVersion55(tx *txn, _ *zap.Logger) error {
	_, err := tx.Exec(`
ALTER TABLE stored_sectors DROP COLUMN last_access_timestamp;
ALTER TABLE stored_sectors ADD COLUMN ref_count INTEGER NOT NULL DEFAULT 0 CHECK (ref_count >= 0);
CREATE TABLE volume_sector_locks (
	volume_sector_id INTEGER PRIMARY KEY REFERENCES volume_sectors(id) ON DELETE CASCADE
);
CREATE INDEX stored_sectors_unreferenced ON stored_sectors(id) WHERE ref_count=0;
CREATE TRIGGER contract_sector_roots_ref_count_insert AFTER INSERT ON contract_sector_roots
BEGIN
	UPDATE stored_sectors SET ref_count=ref_count+1 WHERE id=NEW.sector_id;
END;
CREATE TRIGGER contract_sector_roots_ref_count_delete AFTER DELETE ON contract_sector_roots
BEGIN
	UPDATE stored_sectors SET ref_count=ref_count-1 WHERE id=OLD.sector_id;
END;
CREATE TRIGGER contract_sector_roots_ref_count_update AFTER UPDATE OF sector_id ON contract_sector_roots
WHEN OLD.sector_id != NEW.sector_id
BEGIN
	UPDATE stored_sectors SET ref_count=ref_count-1 WHERE id=OLD.sector_id;
	UPDATE stored_sectors SET ref_count=ref_count+1 WHERE id=NEW.sector_id;
END;
CREATE TRIGGER contract_v2_sector_roots_ref_count_insert AFTER INSERT ON contract_v2_sector_roots
BEGIN
	UPDATE stored_sectors SET ref_count=ref_count+1 WHERE id=NEW.sector_id;
END;
CREATE TRIGGER contract_v2_sector_roots_ref_count_delete AFTER DELETE ON contract_v2_sector_roots
BEGIN
	UPDATE stored_sectors SET ref_count=ref_count-1 WHERE id=OLD.sector_id;
END;
CREATE TRIGGER contract_v2_sector_roots_ref_count_update AFTER UPDATE OF sector_id ON contract_v2_sector_roots
WHEN OLD.sector_id != NEW.sector_id
BEGIN
	UPDATE stored_sectors SET ref_count=ref_count-1 WHERE id=OLD.sector_id;
	UPDATE stored_sectors SET ref_count=ref_count+1 WHERE id=NEW.sector_id;
END;
CREATE TRIGGER temp_storage_sector_roots_ref_count_insert AFTER INSERT ON temp_storage_sector_roots
BEGIN
	UPDATE stored_sectors SET ref_count=ref_count+1 WHERE id=NEW.sector_id;
END;
CREATE TRIGGER temp_storage_sector_roots_ref_count_delete AFTER DELETE ON temp_storage_sector_roots
BEGIN
	UPDATE stored_sectors SET ref_count=ref_count-1 WHERE id=OLD.sector_id;
END;
CREATE TRIGGER temp_storage_sector_roots_ref_count_update AFTER UPDATE OF sector_id ON temp_storage_sector_roots
WHEN OLD.sector_id != NEW.sector_id
BEGIN
	UPDATE stored_sectors SET ref_count=ref_count-1 WHERE id=OLD.sector_id;
	UPDATE stored_sectors SET ref_count=ref_count+1 WHERE id=NEW.sector_id;
END;`)
	if err != nil {
		return fmt.Errorf("failed to update sector schema: %w", err)
	}
	return recalcSectorReferences(tx)
}

// migrateVersion54 moves the merkle cache into its own table. The cached roots
// are not carried over, they are rebuilt on the next read.
//
// It also drops stored_sectors_id_last_access, which unreleased builds created
// to keep the pruning scan off rows made expensive by the inline cache. The
// rows are cheap to read without it, so the index only cost writes.
func migrateVersion54(tx *txn, _ *zap.Logger) error {
	_, err := tx.Exec(`
CREATE TABLE sector_subtree_cache (
	sector_id INTEGER PRIMARY KEY REFERENCES stored_sectors(id) ON DELETE CASCADE,
	subtree_roots BLOB NOT NULL
);
ALTER TABLE stored_sectors DROP COLUMN cached_subtree_roots;
DROP INDEX IF EXISTS stored_sectors_id_last_access;`)
	if err != nil {
		return fmt.Errorf("failed to move merkle cache: %w", err)
	}
	return nil
}

// migrateVersion53 drops the index on last_access_timestamp. Nothing reads that
// column except the sector pruning query, which cannot use the index since it
// orders by id.
func migrateVersion53(tx *txn, _ *zap.Logger) error {
	_, err := tx.Exec(`
DROP INDEX IF EXISTS stored_sectors_last_access;`)
	if err != nil {
		return fmt.Errorf("failed to update stored sector indices: %w", err)
	}
	return nil
}

// migrateVersion52 repairs volume usage accounting that drifted from the
// sectors actually stored in each volume.
func migrateVersion52(tx *txn, log *zap.Logger) error {
	if err := recalcVolumeMetrics(tx, log); err != nil {
		return fmt.Errorf("failed to recalculate volume metrics: %w", err)
	}
	return nil
}

// migrateVersion51 corrects v2 contracts left in active status when their
// renewal landed in the same block as a revision.
func migrateVersion51(tx *txn, log *zap.Logger) error {
	// fetch active contracts with a renewal that has been confirmed
	// on chain but the old contract was not marked as renewed
	rows, err := tx.Query(`SELECT c.id, cc.confirmation_index
FROM contracts_v2 c
INNER JOIN contracts_v2 cc ON c.renewed_to = cc.id
WHERE c.contract_status = ?
AND cc.confirmation_index IS NOT NULL`, contracts.V2ContractStatusActive)
	if err != nil {
		return fmt.Errorf("failed to query stuck contracts: %w", err)
	}
	defer rows.Close()

	affected := make(map[int64]types.ChainIndex, 0)
	for rows.Next() {
		var dbID int64
		var ci types.ChainIndex
		if err := rows.Scan(&dbID, decode(&ci)); err != nil {
			return fmt.Errorf("failed to scan stuck contract: %w", err)
		}
		affected[dbID] = ci
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("failed to iterate stuck contracts: %w", err)
	} else if err := rows.Close(); err != nil {
		return fmt.Errorf("failed to close stuck contracts rows: %w", err)
	} else if len(affected) == 0 {
		return nil
	}

	// update contract status to renewed for the affected contracts and
	// set the resolution index to the confirmation index of the renewal
	log.Info("repairing v2 contracts left active after renewal", zap.Int("count", len(affected)))
	updateStmt, err := tx.Prepare(`UPDATE contracts_v2 SET contract_status=?, resolution_block_id=?, resolution_height=? WHERE id=?`)
	if err != nil {
		return fmt.Errorf("failed to prepare update statement: %w", err)
	}
	defer updateStmt.Close()

	for dbID, ci := range affected {
		if _, err := updateStmt.Exec(contracts.V2ContractStatusRenewed, encode(ci.ID), ci.Height, dbID); err != nil {
			return fmt.Errorf("failed to repair contract %d: %w", dbID, err)
		}
	}

	// historical time series points are not backfilled
	if err := recalcContractCountMetrics(tx); err != nil {
		return fmt.Errorf("failed to recalc contract count metrics: %w", err)
	} else if err := recalcContractSectorsMetrics(tx); err != nil {
		return fmt.Errorf("failed to recalc contract sectors metric: %w", err)
	} else if err := recalcContractRevenueCollateralMetrics(tx, log); err != nil {
		return fmt.Errorf("failed to recalc contract revenue and collateral metrics: %w", err)
	}
	return nil
}

func migrateVersion50(tx *txn, _ *zap.Logger) error {
	_, err := tx.Exec(`
CREATE TABLE rhp4_pools (
	id INTEGER PRIMARY KEY,
	pool_id BLOB UNIQUE NOT NULL,
	balance BLOB NOT NULL
);

CREATE TABLE contract_v2_pool_funding (
	id INTEGER PRIMARY KEY,
	contract_id INTEGER NOT NULL REFERENCES contracts_v2(id),
	pool_id INTEGER NOT NULL REFERENCES rhp4_pools(id),
	amount BLOB NOT NULL,
	UNIQUE (contract_id, pool_id)
);
CREATE INDEX contract_v2_pool_funding_pool_id ON contract_v2_pool_funding(pool_id);

CREATE TABLE rhp4_account_pool_attachments (
	id INTEGER PRIMARY KEY,
	account_id INTEGER NOT NULL REFERENCES accounts(id),
	pool_id INTEGER NOT NULL REFERENCES rhp4_pools(id),
	UNIQUE (account_id, pool_id)
);
CREATE INDEX rhp4_account_pool_attachments_account_id_id ON rhp4_account_pool_attachments(account_id, id);
CREATE INDEX rhp4_account_pool_attachments_pool_id ON rhp4_account_pool_attachments(pool_id);
`)
	return err
}

func migrateVersion49(tx *txn, log *zap.Logger) error {
	_, err := tx.Exec(`
-- drop old indices
DROP INDEX contracts_v2_contract_id;
DROP INDEX contracts_v2_renter_id;
DROP INDEX contracts_v2_renewed_to;
DROP INDEX contracts_v2_renewed_from;
DROP INDEX contracts_v2_negotiation_height;
DROP INDEX contracts_v2_contract_status;
DROP INDEX contracts_v2_proof_height;
DROP INDEX contracts_v2_expiration_height;
DROP INDEX contracts_v2_confirmation_index_resolution_block_id_proof_height;
DROP INDEX contracts_v2_confirmation_index_resolution_block_id_expiration_height;
DROP INDEX contracts_v2_resolution_height;
DROP INDEX contracts_v2_confirmation_index_proof_height;
DROP INDEX contracts_v2_confirmation_index_negotiation_height;
DROP INDEX contract_v2_sector_roots_sector_id;
DROP INDEX contract_v2_sector_roots_contract_id_root_index;
-- tables are renamed instead of updated since they will contain new NOT NULL columns
ALTER TABLE contract_v2_sector_roots RENAME TO contract_v2_sector_roots_old;
-- rename tables that reference contracts_v2 to avoid broken foreign keys
ALTER TABLE contract_v2_state_elements RENAME TO contract_v2_state_elements_old;
ALTER TABLE contract_v2_account_funding RENAME TO contract_v2_account_funding_old;
ALTER TABLE contracts_v2 RENAME TO contracts_v2_old;
CREATE TABLE contract_v2_roots_map (
	id INTEGER NOT NULL,
	revision_number INTEGER NOT NULL,
	PRIMARY KEY (id, revision_number)
);
CREATE TABLE contract_v2_sector_roots (
	id INTEGER PRIMARY KEY,
	sector_id INTEGER NOT NULL REFERENCES stored_sectors(id),
	root_index INTEGER NOT NULL,
	contract_v2_roots_map_id INTEGER NOT NULL,
	contract_v2_roots_map_revision_number INTEGER NOT NULL,
	FOREIGN KEY (contract_v2_roots_map_id, contract_v2_roots_map_revision_number) REFERENCES contract_v2_roots_map(id, revision_number),
	UNIQUE(contract_v2_roots_map_id, contract_v2_roots_map_revision_number, root_index)
);
CREATE INDEX contract_v2_sector_roots_map_id_root_index_revision_number ON contract_v2_sector_roots(contract_v2_roots_map_id, root_index, contract_v2_roots_map_revision_number);
CREATE INDEX contract_v2_sector_roots_sector_id ON contract_v2_sector_roots(sector_id);

CREATE TABLE contracts_v2 (
	id INTEGER PRIMARY KEY,
	renter_id INTEGER NOT NULL REFERENCES contract_renters(id),
	renewed_to INTEGER REFERENCES contracts_v2(id) ON DELETE SET NULL,
	renewed_from INTEGER REFERENCES contracts_v2(id) ON DELETE SET NULL,
	contract_id BLOB UNIQUE NOT NULL,
	revision_number BLOB NOT NULL, -- stored as BLOB to support uint64_max on clearing revisions
	formation_txn_set BLOB NOT NULL, -- binary serialized transaction set
	formation_txn_set_basis BLOB NOT NULL,
	locked_collateral BLOB NOT NULL,
	rpc_revenue BLOB NOT NULL,
	storage_revenue BLOB NOT NULL,
	ingress_revenue BLOB NOT NULL,
	egress_revenue BLOB NOT NULL,
	account_funding BLOB NOT NULL,
	risked_collateral BLOB NOT NULL,
	raw_revision BLOB NOT NULL, -- binary serialized contract revision
	confirmation_index BLOB, -- null if the contract has not been confirmed on the blockchain, otherwise the chain index of the block containing the confirmation transaction
	negotiation_height INTEGER NOT NULL, -- determines if the formation txn should be rebroadcast or if the contract should be deleted
	proof_height INTEGER NOT NULL,
	expiration_height INTEGER NOT NULL,
	resolution_block_id BLOB, -- null if the resolution has not been confirmed on the blockchain
	resolution_height INTEGER CHECK((resolution_height IS NULL) = (resolution_block_id IS NULL)), -- null if the resolution has not been confirmed on the blockchain
	contract_status TEXT NOT NULL,
	sector_count INTEGER NOT NULL,

	contract_v2_roots_map_id INTEGER NOT NULL,
	contract_v2_roots_map_revision_number INTEGER NOT NULL,
	FOREIGN KEY (contract_v2_roots_map_id, contract_v2_roots_map_revision_number) REFERENCES contract_v2_roots_map(id, revision_number)
);
CREATE INDEX contracts_v2_contract_id ON contracts_v2(contract_id);
CREATE INDEX contracts_v2_renter_id ON contracts_v2(renter_id);
CREATE INDEX contracts_v2_renewed_to ON contracts_v2(renewed_to);
CREATE INDEX contracts_v2_renewed_from ON contracts_v2(renewed_from);
CREATE INDEX contracts_v2_negotiation_height ON contracts_v2(negotiation_height);
CREATE INDEX contracts_v2_proof_height ON contracts_v2(proof_height);
CREATE INDEX contracts_v2_expiration_height ON contracts_v2(expiration_height);
CREATE INDEX contracts_v2_contract_status ON contracts_v2(contract_status);
CREATE INDEX contracts_v2_confirmation_index_resolution_block_id_proof_height ON contracts_v2(confirmation_index, resolution_block_id, proof_height);
CREATE INDEX contracts_v2_confirmation_index_resolution_block_id_expiration_height ON contracts_v2(confirmation_index, resolution_block_id, expiration_height);
CREATE INDEX contracts_v2_resolution_height ON contracts_v2(resolution_height);
CREATE INDEX contracts_v2_confirmation_index_proof_height ON contracts_v2(confirmation_index, proof_height);
CREATE INDEX contracts_v2_confirmation_index_negotiation_height ON contracts_v2(confirmation_index, negotiation_height);
CREATE INDEX contracts_v2_roots_map_id_contract_v2_roots_map_revision_number ON contracts_v2(contract_v2_roots_map_id, contract_v2_roots_map_revision_number);`)
	if err != nil {
		return fmt.Errorf("failed to create contract_v2_roots_map table: %w", err)
	}

	// create a roots map entry for each existing contract using the contract's id
	_, err = tx.Exec(`INSERT INTO contract_v2_roots_map (id, revision_number) SELECT id, 0 FROM contracts_v2_old;`)
	if err != nil {
		return fmt.Errorf("failed to insert contract roots maps: %w", err)
	}

	log.Info("migrating contracts to new schema")
	// uses the contract db ID as a unique root map ID to simplify migration.
	// All existing contracts have their own map. The copy-on-write logic will be correct going forward.
	_, err = tx.Exec(`INSERT INTO contracts_v2 (id, renter_id, renewed_to, renewed_from, contract_id, revision_number, formation_txn_set, formation_txn_set_basis, locked_collateral, rpc_revenue, storage_revenue, ingress_revenue, egress_revenue, account_funding, risked_collateral, raw_revision, confirmation_index, negotiation_height, proof_height, expiration_height, resolution_block_id, resolution_height, contract_status, sector_count, contract_v2_roots_map_id, contract_v2_roots_map_revision_number)
SELECT id, renter_id, renewed_to, renewed_from, contract_id, revision_number, formation_txn_set, formation_txn_set_basis, locked_collateral, rpc_revenue, storage_revenue, ingress_revenue, egress_revenue, account_funding, risked_collateral, raw_revision, confirmation_index, negotiation_height, proof_height, expiration_height, resolution_block_id, resolution_height, contract_status, 0, id, 0 FROM contracts_v2_old;`)
	if err != nil {
		return fmt.Errorf("failed to migrate contracts: %w", err)
	}

	// populate sector_count from the decoded raw_revision filesize
	rows, err := tx.Query(`SELECT id, raw_revision FROM contracts_v2`)
	if err != nil {
		return fmt.Errorf("failed to query contracts for sector_count: %w", err)
	}
	defer rows.Close()

	type contractEntry struct {
		dbID        int64
		sectorCount uint64
	}
	var entries []contractEntry
	for rows.Next() {
		var dbID int64
		var fc types.V2FileContract
		if err := rows.Scan(&dbID, decode(&fc)); err != nil {
			return fmt.Errorf("failed to scan contract: %w", err)
		}
		entries = append(entries, contractEntry{dbID, fc.Filesize / proto4.SectorSize})
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("failed to iterate contracts: %w", err)
	} else if err := rows.Close(); err != nil {
		return fmt.Errorf("failed to close rows: %w", err)
	}

	updateStmt, err := tx.Prepare(`UPDATE contracts_v2 SET sector_count=? WHERE id=?`)
	if err != nil {
		return fmt.Errorf("failed to prepare sector_count update: %w", err)
	}
	defer updateStmt.Close()

	for _, e := range entries {
		if _, err := updateStmt.Exec(e.sectorCount, e.dbID); err != nil {
			return fmt.Errorf("failed to update sector_count: %w", err)
		}
	}

	log.Info("migrating sector roots to new schema")
	_, err = tx.Exec(`INSERT INTO contract_v2_sector_roots (sector_id, root_index, contract_v2_roots_map_id, contract_v2_roots_map_revision_number)
SELECT sector_id, root_index, contract_id, 0 FROM contract_v2_sector_roots_old;`)
	if err != nil {
		return fmt.Errorf("failed to migrate contract sector roots: %w", err)
	}

	log.Info("cleaning up old tables and creating indexes")
	_, err = tx.Exec(`
-- recreate tables that reference contracts_v2
CREATE TABLE contract_v2_state_elements (
	contract_id INTEGER PRIMARY KEY REFERENCES contracts_v2(id),
	leaf_index BLOB NOT NULL,
	merkle_proof BLOB NOT NULL,
	raw_contract BLOB NOT NULL, -- binary serialized contract
	revision_number BLOB NOT NULL -- for comparison
);
INSERT INTO contract_v2_state_elements (contract_id, leaf_index, merkle_proof, raw_contract, revision_number)
SELECT contract_id, leaf_index, merkle_proof, raw_contract, revision_number FROM contract_v2_state_elements_old;

CREATE TABLE contract_v2_account_funding (
	id INTEGER PRIMARY KEY,
	contract_id INTEGER NOT NULL REFERENCES contracts_v2(id),
	account_id INTEGER NOT NULL REFERENCES accounts(id),
	amount BLOB NOT NULL,
	UNIQUE (contract_id, account_id)
);
INSERT INTO contract_v2_account_funding (id, contract_id, account_id, amount)
SELECT id, contract_id, account_id, amount FROM contract_v2_account_funding_old;

-- drop old tables
DROP TABLE contract_v2_state_elements_old;
DROP TABLE contract_v2_account_funding_old;
DROP TABLE contract_v2_sector_roots_old;
DROP TABLE contracts_v2_old;`)
	if err != nil {
		return fmt.Errorf("failed to drop old tables and create indexes: %w", err)
	}

	return recalcContractSectorsMetrics(tx)
}

// migrateVersion48 deletes stored_sectors that are no longer referenced by any
// volume_sectors, contracts, or temp storage.
func migrateVersion48(tx *txn, _ *zap.Logger) error {
	_, err := tx.Exec(`
DELETE FROM stored_sectors WHERE
	NOT EXISTS (SELECT 1 FROM volume_sectors vs WHERE vs.sector_id = stored_sectors.id)
	AND NOT EXISTS (SELECT 1 FROM contract_sector_roots csr WHERE csr.sector_id = stored_sectors.id)
	AND NOT EXISTS (SELECT 1 FROM contract_v2_sector_roots csr2 WHERE csr2.sector_id = stored_sectors.id)
	AND NOT EXISTS (SELECT 1 FROM temp_storage_sector_roots tsr WHERE tsr.sector_id = stored_sectors.id);`)
	return err
}

// migrateVersion47 adds the syncer_ingress_limit and syncer_egress_limit
// columns to the host_settings table.
func migrateVersion47(tx *txn, _ *zap.Logger) error {
	const query = `CREATE TABLE host_settings_new (
	id INTEGER PRIMARY KEY NOT NULL DEFAULT 0 CHECK (id = 0), -- enforce a single row
	settings_revision INTEGER NOT NULL,
	accepting_contracts BOOLEAN NOT NULL,
	net_address TEXT NOT NULL,
	contract_price BLOB NOT NULL,
	base_rpc_price BLOB NOT NULL,
	sector_access_price BLOB NOT NULL,
	max_collateral BLOB NOT NULL,
	storage_price BLOB NOT NULL,
	egress_price BLOB NOT NULL,
	ingress_price BLOB NOT NULL,
	max_account_balance BLOB NOT NULL,
	collateral_multiplier REAL NOT NULL,
	max_account_age INTEGER NOT NULL,
	price_table_validity INTEGER NOT NULL,
	max_contract_duration INTEGER NOT NULL,
	window_size INTEGER NOT NULL,
	ingress_limit INTEGER NOT NULL,
	egress_limit INTEGER NOT NULL,
	syncer_ingress_limit INTEGER NOT NULL,
	syncer_egress_limit INTEGER NOT NULL,
	ddns_provider TEXT NOT NULL,
	ddns_update_v4 BOOLEAN NOT NULL,
	ddns_update_v6 BOOLEAN NOT NULL,
	ddns_opts BLOB,
	registry_limit INTEGER NOT NULL,
	sector_cache_size INTEGER NOT NULL DEFAULT 0
);

INSERT INTO host_settings_new (id, settings_revision, accepting_contracts, net_address,
	contract_price, base_rpc_price, sector_access_price, max_collateral, storage_price, egress_price,
	ingress_price, max_account_balance, collateral_multiplier, max_account_age, price_table_validity,
	max_contract_duration, window_size, ingress_limit, egress_limit, syncer_ingress_limit, syncer_egress_limit,
	ddns_provider, ddns_update_v4, ddns_update_v6, ddns_opts, registry_limit, sector_cache_size)
SELECT id, settings_revision, accepting_contracts, net_address, contract_price, base_rpc_price,
	sector_access_price, max_collateral, storage_price, egress_price, ingress_price, max_account_balance,
	collateral_multiplier, max_account_age, price_table_validity, max_contract_duration, window_size,
	ingress_limit, egress_limit, 0, 0, ddns_provider, ddns_update_v4, ddns_update_v6, ddns_opts,
	registry_limit, sector_cache_size FROM host_settings;

DROP TABLE host_settings;
ALTER TABLE host_settings_new RENAME TO host_settings;`

	_, err := tx.Exec(query)
	return err
}

func migrateVersion46(tx *txn, _ *zap.Logger) error {
	_, err := tx.Exec(`
ALTER TABLE stored_sectors ADD COLUMN cached_subtree_roots BLOB;`)
	return err
}

// migrateVersion45 cleans up unresolved v1 contracts since they will never complete
// and v1 support has been removed.
func migrateVersion45(tx *txn, log *zap.Logger) error {
	_, err := tx.Exec(`DELETE FROM contract_sector_roots`) // this table only stores v1 roots, clearing it is fine
	if err != nil {
		return fmt.Errorf("failed to clear contract sector roots: %w", err)
	}

	_, err = tx.Exec(`DELETE FROM contract_account_funding`) // this table only stores v1 funding, clearing it is fine
	if err != nil {
		return fmt.Errorf("failed to clear contract account funding: %w", err)
	}

	_, err = tx.Exec(`DELETE FROM contracts WHERE contract_status IN ($1, $2)`, contracts.ContractStatusActive, contracts.ContractStatusPending)
	if err != nil {
		return fmt.Errorf("failed to clear active and pending contracts: %w", err)
	}

	if err := recalcContractAccountFunding(tx, log); err != nil {
		return fmt.Errorf("failed to recalculate contract account funding: %w", err)
	} else if err := recalcContractRevenueCollateralMetrics(tx, log); err != nil {
		return fmt.Errorf("failed to recalculate contract metrics: %w", err)
	} else if err := recalcContractCountMetrics(tx); err != nil {
		return fmt.Errorf("failed to recalculate contract count metrics: %w", err)
	} else if err := recalcContractSectorsMetrics(tx); err != nil {
		return fmt.Errorf("failed to recalculate contract sectors metrics: %w", err)
	} else if err := recalcVolumeMetrics(tx, log); err != nil {
		return fmt.Errorf("failed to recalculate volume metrics: %w", err)
	}
	return nil
}

func migrateVersion44(tx *txn, log *zap.Logger) error {
	_, err := tx.Exec(`
ALTER TABLE contracts_v2 ADD COLUMN resolution_block_id BLOB;
ALTER TABLE contracts_v2 ADD COLUMN resolution_height INTEGER CHECK((resolution_height IS NULL) = (resolution_block_id IS NULL));
DROP INDEX contracts_v2_confirmation_index_resolution_index_proof_height;
DROP INDEX contracts_v2_confirmation_index_resolution_index_expiration_height;
CREATE INDEX contracts_v2_confirmation_index_resolution_block_id_proof_height ON contracts_v2(confirmation_index, resolution_block_id, proof_height);
CREATE INDEX contracts_v2_confirmation_index_resolution_block_id_expiration_height ON contracts_v2(confirmation_index, resolution_block_id, expiration_height);
CREATE INDEX contracts_v2_resolution_height ON contracts_v2(resolution_height);`)
	if err != nil {
		return fmt.Errorf("failed to add resolution columns: %w", err)
	}

	// migrate the existing resolved contracts
	rows, err := tx.Query(`SELECT id, resolution_index FROM contracts_v2 WHERE resolution_index IS NOT NULL`)
	if err != nil {
		return fmt.Errorf("failed to query contract resolution indices: %w", err)
	}
	defer rows.Close()

	type contractResolutionIndex struct {
		dbID            int64
		resolutionIndex types.ChainIndex
	}
	var contractResolutionIndices []contractResolutionIndex
	for rows.Next() {
		var idx contractResolutionIndex
		if err := rows.Scan(&idx.dbID, decode(&idx.resolutionIndex)); err != nil {
			return fmt.Errorf("failed to scan contract resolution index: %w", err)
		}
		contractResolutionIndices = append(contractResolutionIndices, idx)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("failed to iterate contract resolution indices: %w", err)
	} else if err := rows.Close(); err != nil {
		return fmt.Errorf("failed to close rows: %w", err)
	}

	updateStmt, err := tx.Prepare(`UPDATE contracts_v2 SET resolution_height = ?, resolution_block_id = ? WHERE id = ?`)
	if err != nil {
		return fmt.Errorf("failed to prepare update statement: %w", err)
	}
	defer updateStmt.Close()

	for _, idx := range contractResolutionIndices {
		if _, err := updateStmt.Exec(idx.resolutionIndex.Height, encode(idx.resolutionIndex.ID), idx.dbID); err != nil {
			return fmt.Errorf("failed to update contract resolution index: %w", err)
		}
	}

	// drop the old column
	_, err = tx.Exec(`ALTER TABLE contracts_v2 DROP COLUMN resolution_index`)
	return err
}

func migrateVersion43(tx *txn, log *zap.Logger) error {
	return recalcContractRevenueCollateralMetrics(tx, log)
}

func migrateVersion42(tx *txn, _ *zap.Logger) error {
	_, err := tx.Exec(`
DROP TABLE wallet_locked_utxos;
CREATE TABLE wallet_broadcasted_txnsets (
	id BLOB PRIMARY KEY,
	basis BLOB NOT NULL, -- binary serialized chain index
	raw_transactions BLOB NOT NULL, -- binary serialized transaction set
	date_created INTEGER NOT NULL
);
CREATE INDEX wallet_broadcasted_txnsets_date_created ON wallet_broadcasted_txnsets(date_created);`)
	return err
}

func migrateVersion41(tx *txn, _ *zap.Logger) error {
	_, err := tx.Exec(`UPDATE accounts SET expiration_timestamp = ?`, encode(time.Now().Add(30*24*time.Hour)))
	return err
}

func migrateVersion40(tx *txn, _ *zap.Logger) error {
	_, err := tx.Exec(`
CREATE TABLE wallet_locked_utxos (
	id BLOB PRIMARY KEY,
	unlock_timestamp INTEGER NOT NULL
);
CREATE INDEX wallet_locked_utxos_unlock_timestamp ON wallet_locked_utxos(unlock_timestamp);`)
	return err
}

func migrateVersion39(tx *txn, _ *zap.Logger) error {
	_, err := tx.Exec(`CREATE INDEX IF NOT EXISTS contracts_v2_chain_index_elements_height ON contracts_v2_chain_index_elements(height);`)
	return err
}

// migrateVersion38 recalculates the contract metrics to fix an issue where metrics
// were being mishandled during rescan
func migrateVersion38(tx *txn, log *zap.Logger) error {
	return recalcContractRevenueCollateralMetrics(tx, log)
}

// migrateVersion37 recalculates the contract metrics to remove the pending contract
// values from the metrics.
func migrateVersion37(tx *txn, log *zap.Logger) error {
	return recalcContractRevenueCollateralMetrics(tx, log)
}

// migrateVersion36 recalculates the contract metrics to remove the pending contract
// values from the metrics.
func migrateVersion36(tx *txn, log *zap.Logger) error {
	return recalcContractRevenueCollateralMetrics(tx, log)
}

// migrateVersion35 trims the port from the net_address in the host settings
// table.
func migrateVersion35(tx *txn, _ *zap.Logger) error {
	var netaddress string
	err := tx.QueryRow(`SELECT net_address FROM host_settings`).Scan(&netaddress)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	} else if err != nil {
		return fmt.Errorf("failed to query host settings: %w", err)
	}
	// if parsing fails, return nil
	host, _, err := net.SplitHostPort(netaddress)
	if err != nil {
		return nil
	}
	_, err = tx.Exec(`UPDATE host_settings SET net_address = ?`, host)
	return err
}

// migrateVersion34 removes the lock tables
func migrateVersion34(tx *txn, log *zap.Logger) error {
	_, err := tx.Exec(`DROP TABLE locked_sectors;
DROP TABLE locked_volume_sectors;`)
	if err != nil {
		return fmt.Errorf("failed to remove lock tables: %w", err)
	} else if err := recalcVolumeMetrics(tx, log); err != nil {
		return fmt.Errorf("failed to recalculate volume metrics: %w", err)
	}
	return nil
}

// migrateVersion33 adds the contract_v2_account_funding table.
func migrateVersion33(tx *txn, _ *zap.Logger) error {
	_, err := tx.Exec(`CREATE TABLE contract_v2_account_funding (
	id INTEGER PRIMARY KEY,
	contract_id INTEGER NOT NULL REFERENCES contracts_v2(id),
	account_id INTEGER NOT NULL REFERENCES accounts(id),
	amount BLOB NOT NULL,
	UNIQUE (contract_id, account_id)
);`)
	return err
}

// migrateVersion32 adds the proof height and expiration_height columns to the contracts_v2 table.
func migrateVersion32(tx *txn, _ *zap.Logger) error {
	_, err := tx.Exec(`
DROP INDEX contracts_v2_window_start;
DROP INDEX contracts_v2_window_end;
DROP INDEX contracts_v2_confirmation_index_resolution_index_window_start;
DROP INDEX contracts_v2_confirmation_index_resolution_index_window_end;
DROP INDEX contracts_v2_confirmation_index_window_start;
ALTER TABLE contracts_v2 DROP COLUMN window_start;
ALTER TABLE contracts_v2 DROP COLUMN window_end;
ALTER TABLE contracts_v2 ADD COLUMN proof_height INTEGER NOT NULL;
ALTER TABLE contracts_v2 ADD COLUMN expiration_height INTEGER NOT NULL;
CREATE INDEX contracts_v2_proof_height ON contracts_v2(proof_height);
CREATE INDEX contracts_v2_expiration_height ON contracts_v2(expiration_height);
CREATE INDEX contracts_v2_confirmation_index_resolution_index_proof_height ON contracts_v2(confirmation_index, resolution_index, proof_height);
CREATE INDEX contracts_v2_confirmation_index_resolution_index_expiration_height ON contracts_v2(confirmation_index, resolution_index, expiration_height);
CREATE INDEX contracts_v2_confirmation_index_proof_height ON contracts_v2(confirmation_index, proof_height);`)
	return err
}

func migrateVersion31(tx *txn, _ *zap.Logger) error {
	_, err := tx.Exec(`
ALTER TABLE global_settings ADD COLUMN last_v2_announce_hash BLOB;
-- reset v2 contracts (should be no-op)
DELETE FROM contracts_v2_chain_index_elements;
DELETE FROM contract_v2_state_elements;
-- reset wallet
DELETE FROM wallet_siacoin_elements;
DELETE FROM wallet_events;
-- reset wallet metrics
DELETE FROM host_stats WHERE stat IN (?,?); -- reset wallet stats since they are derived from the chain
-- trigger rescan
UPDATE global_settings SET last_scanned_index=NULL;`, metricWalletBalance, metricWalletImmatureBalance)
	return err
}

func migrateVersion30(tx *txn, _ *zap.Logger) error {
	_, err := tx.Exec(`
ALTER TABLE contracts_v2 DROP COLUMN registry_read;
ALTER TABLE contracts_v2 DROP COLUMN registry_write;`)
	return err
}

// migrateVersion29 resets the chain state to trigger a full rescan of the
// wallet to calculate the new immature balance metric.
func migrateVersion29(tx *txn, _ *zap.Logger) error {
	_, err := tx.Exec(`
-- v2 contracts
DELETE FROM contracts_v2_chain_index_elements;
DELETE FROM contract_v2_state_elements;
-- wallet
DELETE FROM wallet_siacoin_elements;
DELETE FROM wallet_events;
DELETE FROM host_stats WHERE stat IN (?,?); -- reset wallet stats since they are derived from the chain
-- settings
UPDATE global_settings SET last_scanned_index=NULL, last_announce_index=NULL, last_announce_address=NULL`, metricWalletBalance, metricWalletImmatureBalance)
	return err
}

// migrateVersion28 prepares the database for version 2
func migrateVersion28(tx *txn, log *zap.Logger) error {
	_, err := tx.Exec(`
-- Drop v1 tables
DROP TABLE wallet_utxos;
DROP TABLE wallet_transactions;

-- Create v2 tables
CREATE TABLE wallet_siacoin_elements (
	id BLOB PRIMARY KEY,
	siacoin_value BLOB NOT NULL,
	sia_address BLOB NOT NULL,
	merkle_proof BLOB NOT NULL,
	leaf_index BLOB NOT NULL,
	maturity_height INTEGER NOT NULL
);

CREATE TABLE wallet_events (
	id BLOB PRIMARY KEY,
	chain_index BLOB NOT NULL,
	maturity_height INTEGER NOT NULL,
	event_type TEXT NOT NULL,
	raw_data BLOB NOT NULL
);
CREATE INDEX wallet_events_chain_index ON wallet_events(chain_index);
CREATE INDEX wallet_events_maturity_height ON wallet_events(maturity_height DESC);

CREATE TABLE contract_v2_state_elements (
	contract_id INTEGER PRIMARY KEY REFERENCES contracts_v2(id),
	leaf_index BLOB NOT NULL,
	merkle_proof BLOB NOT NULL,
	raw_contract BLOB NOT NULL, -- binary serialized contract
	revision_number BLOB NOT NULL -- for comparison
);

CREATE TABLE contracts_v2_chain_index_elements (
	id BLOB PRIMARY KEY,
	height INTEGER NOT NULL,
	leaf_index BLOB NOT NULL,
	merkle_proof BLOB NOT NULL
);

CREATE TABLE contracts_v2 (
	id INTEGER PRIMARY KEY,
	renter_id INTEGER NOT NULL REFERENCES contract_renters(id),
	renewed_to INTEGER REFERENCES contracts_v2(id) ON DELETE SET NULL,
	renewed_from INTEGER REFERENCES contracts_v2(id) ON DELETE SET NULL,
	contract_id BLOB UNIQUE NOT NULL,
	revision_number BLOB NOT NULL, -- stored as BLOB to support uint64_max on clearing revisions
	formation_txn_set BLOB NOT NULL, -- binary serialized transaction set
	formation_txn_set_basis BLOB NOT NULL,
	locked_collateral BLOB NOT NULL,
	rpc_revenue BLOB NOT NULL,
	storage_revenue BLOB NOT NULL,
	ingress_revenue BLOB NOT NULL,
	egress_revenue BLOB NOT NULL,
	account_funding BLOB NOT NULL,
	registry_read BLOB NOT NULL,
	registry_write BLOB NOT NULL,
	risked_collateral BLOB NOT NULL,
	raw_revision BLOB NOT NULL, -- binary serialized contract revision
	confirmation_index BLOB, -- null if the contract has not been confirmed on the blockchain, otherwise the chain index of the block containing the confirmation transaction
	resolution_index BLOB, -- null if the storage proof/resolution has not been confirmed on the blockchain, otherwise the chain index of the block containing the resolution transaction
	negotiation_height INTEGER NOT NULL, -- determines if the formation txn should be rebroadcast or if the contract should be deleted
	window_start INTEGER NOT NULL,
	window_end INTEGER NOT NULL,
	contract_status TEXT NOT NULL
);
CREATE INDEX contracts_v2_contract_id ON contracts_v2(contract_id);
CREATE INDEX contracts_v2_renter_id ON contracts_v2(renter_id);
CREATE INDEX contracts_v2_renewed_to ON contracts_v2(renewed_to);
CREATE INDEX contracts_v2_renewed_from ON contracts_v2(renewed_from);
CREATE INDEX contracts_v2_negotiation_height ON contracts_v2(negotiation_height);
CREATE INDEX contracts_v2_window_start ON contracts_v2(window_start);
CREATE INDEX contracts_v2_window_end ON contracts_v2(window_end);
CREATE INDEX contracts_v2_contract_status ON contracts_v2(contract_status);
CREATE INDEX contracts_v2_confirmation_index_resolution_index_window_start ON contracts_v2(confirmation_index, resolution_index, window_start);
CREATE INDEX contracts_v2_confirmation_index_resolution_index_window_end ON contracts_v2(confirmation_index, resolution_index, window_end);
CREATE INDEX contracts_v2_confirmation_index_window_start ON contracts_v2(confirmation_index, window_start);
CREATE INDEX contracts_v2_confirmation_index_negotiation_height ON contracts_v2(confirmation_index, negotiation_height);

CREATE TABLE contract_v2_sector_roots (
	id INTEGER PRIMARY KEY,
	contract_id INTEGER NOT NULl REFERENCES contracts_v2(id),
	sector_id INTEGER NOT NULL REFERENCES stored_sectors(id),
	root_index INTEGER NOT NULL,
	UNIQUE(contract_id, root_index)
);
CREATE INDEX contract_v2_sector_roots_sector_id ON contract_v2_sector_roots(sector_id);
CREATE INDEX contract_v2_sector_roots_contract_id_root_index ON contract_v2_sector_roots(contract_id, root_index);

CREATE TABLE syncer_peers (
	peer_address TEXT PRIMARY KEY NOT NULL,
	first_seen INTEGER NOT NULL
);

CREATE TABLE syncer_bans (
	net_cidr TEXT PRIMARY KEY NOT NULL,
	expiration INTEGER NOT NULL,
	reason TEXT NOT NULL
);
CREATE INDEX syncer_bans_expiration_index_idx ON syncer_bans (expiration);

-- Create the new settings table. Will trigger a rescan and reannounce

CREATE TABLE global_settings_v2 (
	id INTEGER PRIMARY KEY NOT NULL DEFAULT 0 CHECK (id = 0), -- enforce a single row
	db_version INTEGER NOT NULL, -- used for migrations
	host_key BLOB,
	wallet_hash BLOB, -- used to prevent wallet seed changes
	last_scanned_index BLOB, -- chain index of the last scanned block
	last_announce_index BLOB, -- chain index of the last host announcement
	last_announce_address TEXT -- address of the last host announcement
);

-- Migrate the existing settings table
INSERT INTO global_settings_v2 (id, db_version, host_key, wallet_hash) SELECT 0, db_version, host_key, wallet_hash FROM global_settings;

DROP TABLE global_settings;

ALTER TABLE global_settings_v2 RENAME TO global_settings;

-- drop pending contract metrics
DELETE FROM host_stats WHERE stat='pendingContracts';`)
	if err != nil {
		return fmt.Errorf("failed to migrate to version 28: %w", err)
	} else if err := recalcContractRevenueCollateralMetrics(tx, log); err != nil {
		// recalculate contract revenue to remove pending from the metrics
		return fmt.Errorf("failed to recalculate contract metrics: %w", err)
	}
	return nil
}

// migrateVersion27 adds the sector_writes column to the volume_sectors table to
// more evenly distribute sector writes across disks.
func migrateVersion27(tx *txn, _ *zap.Logger) error {
	_, err := tx.Exec(`ALTER TABLE volume_sectors ADD COLUMN sector_writes INTEGER NOT NULL DEFAULT 0;
DROP INDEX volume_sectors_volume_id_sector_id_volume_index_compound;
DROP INDEX volume_sectors_volume_id_sector_id_volume_index_set_compound;
CREATE INDEX volume_sectors_sector_writes_volume_id_sector_id_volume_index_compound ON volume_sectors(sector_writes ASC, volume_id, sector_id, volume_index) WHERE sector_id IS NULL;`)
	return err
}

// migrateVersion26 creates the host_pinned_settings table.
func migrateVersion26(tx *txn, _ *zap.Logger) error {
	_, err := tx.Exec(`CREATE TABLE host_pinned_settings (
	id INTEGER PRIMARY KEY NOT NULL DEFAULT 0 CHECK (id = 0), -- enforce a single row
	currency TEXT NOT NULL,
	threshold REAL NOT NULL,
	storage_pinned BOOLEAN NOT NULL,
	storage_price REAL NOT NULL,
	ingress_pinned BOOLEAN NOT NULL,
	ingress_price REAL NOT NULL,
	egress_pinned BOOLEAN NOT NULL,
	egress_price REAL NOT NULL,
	max_collateral_pinned BOOLEAN NOT NULL,
	max_collateral REAL NOT NULL
);`)
	return err
}

// migrateVersion25 recalculates the contract and physical sectors metrics
func migrateVersion25(tx *txn, log *zap.Logger) error {
	// recalculate the contract sectors metric
	var contractSectorCount int64
	if err := tx.QueryRow(`SELECT COUNT(*) FROM contract_sector_roots`).Scan(&contractSectorCount); err != nil {
		return fmt.Errorf("failed to query contract sector count: %w", err)
	} else if err := setNumericStat(tx, metricContractSectors, uint64(contractSectorCount), time.Now()); err != nil {
		return fmt.Errorf("failed to set contract sectors metric: %w", err)
	}

	// recalculate the physical sectors metric
	var physicalSectorsCount int64
	volumePhysicalSectorCount := make(map[int64]int64)
	rows, err := tx.Query(`SELECT volume_id, COUNT(*) FROM volume_sectors WHERE sector_id IS NOT NULL GROUP BY volume_id`)
	if err != nil && err != sql.ErrNoRows {
		return fmt.Errorf("failed to query volume sector count: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var volumeID, count int64
		if err := rows.Scan(&volumeID, &count); err != nil {
			return fmt.Errorf("failed to scan volume sector count: %w", err)
		}
		volumePhysicalSectorCount[volumeID] = count
		physicalSectorsCount += count
	}

	// update the physical sectors metric
	if err := setNumericStat(tx, metricPhysicalSectors, uint64(physicalSectorsCount), time.Now()); err != nil {
		return fmt.Errorf("failed to set contract sectors metric: %w", err)
	}

	// update the volume stats
	for volumeID, count := range volumePhysicalSectorCount {
		err := tx.QueryRow(`UPDATE storage_volumes SET used_sectors = $1 WHERE id = $2 RETURNING id`, count, volumeID).Scan(&volumeID)
		if err != nil {
			return fmt.Errorf("failed to update volume stats: %w", err)
		}
	}
	return nil
}

// migrateVersion24 combines the rhp2 and rhp3 data metrics
func migrateVersion24(tx *txn, log *zap.Logger) error {
	rows, err := tx.Query(`SELECT date_created, stat, stat_value FROM host_stats WHERE stat IN (?, ?, ?, ?) ORDER BY date_created ASC`, metricRHP2Ingress, metricRHP2Egress, metricRHP3Ingress, metricRHP3Egress)
	if err != nil {
		return fmt.Errorf("failed to query host stats: %w", err)
	}
	defer rows.Close()

	type combinedStat struct {
		timestamp time.Time
		value     uint64
	}

	var lastRHP2Ingress, lastRHP2Egress uint64
	var lastRHP3Ingress, lastRHP3Egress uint64
	var dataPointsIngress []combinedStat
	var dataPointsEgress []combinedStat

	for rows.Next() {
		var timestamp time.Time
		var stat string
		var value uint64
		if err := rows.Scan(decode(&timestamp), &stat, decode(&value)); err != nil {
			return fmt.Errorf("failed to scan host stat: %w", err)
		}

		switch stat {
		case metricRHP2Ingress:
			lastRHP2Ingress = value
			stat = metricDataRHPIngress
		case metricRHP2Egress:
			lastRHP2Egress = value
			stat = metricDataRHPEgress
		case metricRHP3Ingress:
			lastRHP3Ingress = value
			stat = metricDataRHPIngress
		case metricRHP3Egress:
			lastRHP3Egress = value
			stat = metricDataRHPEgress
		}

		switch stat {
		case metricDataRHPIngress:
			if len(dataPointsIngress) == 0 || !dataPointsIngress[len(dataPointsIngress)-1].timestamp.Equal(timestamp) {
				dataPointsIngress = append(dataPointsIngress, combinedStat{timestamp, lastRHP2Ingress + lastRHP3Ingress})
			} else {
				dataPointsIngress[len(dataPointsIngress)-1].value = lastRHP2Ingress + lastRHP3Ingress
			}
		case metricDataRHPEgress:
			if len(dataPointsEgress) == 0 || !dataPointsEgress[len(dataPointsEgress)-1].timestamp.Equal(timestamp) {
				dataPointsEgress = append(dataPointsEgress, combinedStat{timestamp, lastRHP2Egress + lastRHP3Egress})
			} else {
				dataPointsEgress[len(dataPointsEgress)-1].value = lastRHP2Egress + lastRHP3Egress
			}
		}
	}

	if err := rows.Close(); err != nil {
		return fmt.Errorf("failed to close rows: %w", err)
	}

	// add the new data points
	for _, dataPoint := range dataPointsIngress {
		if err := setNumericStat(tx, metricDataRHPIngress, dataPoint.value, dataPoint.timestamp); err != nil {
			return fmt.Errorf("failed to set data ingress metric: %w", err)
		}
		log.Debug("added ingress datapoint", zap.Time("timestamp", dataPoint.timestamp), zap.Uint64("value", dataPoint.value))
	}

	for _, dataPoint := range dataPointsEgress {
		if err := setNumericStat(tx, metricDataRHPEgress, dataPoint.value, dataPoint.timestamp); err != nil {
			return fmt.Errorf("failed to set data egress metric: %w", err)
		}
		log.Debug("added egress datapoint", zap.Time("timestamp", dataPoint.timestamp), zap.Uint64("value", dataPoint.value))
	}

	// delete the old data points
	if _, err := tx.Exec(`DELETE FROM host_stats WHERE stat IN (?, ?, ?, ?)`, metricRHP2Ingress, metricRHP2Egress, metricRHP3Ingress, metricRHP3Egress); err != nil {
		return fmt.Errorf("failed to delete old data points: %w", err)
	}
	return nil
}

// migrateVersion23 creates the webhooks table.
func migrateVersion23(tx *txn, _ *zap.Logger) error {
	const query = `CREATE TABLE webhooks (
	id INTEGER PRIMARY KEY,
	callback_url TEXT UNIQUE NOT NULL,
	scopes TEXT NOT NULL,
	secret_key TEXT UNIQUE NOT NULL
);`

	_, err := tx.Exec(query)
	return err
}

// migrateVersion22 recalculates the locked and risked collateral and the
// potential and earned revenue metrics which will be bugged if the host rescans
// the blockchain.
func migrateVersion22(tx *txn, log *zap.Logger) error {
	rows, err := tx.Query(`SELECT contract_status, locked_collateral, risked_collateral, rpc_revenue, storage_revenue, ingress_revenue, egress_revenue, account_funding, registry_read, registry_write FROM contracts WHERE contract_status IN (?, ?, ?);`, contracts.ContractStatusPending, contracts.ContractStatusActive, contracts.ContractStatusSuccessful)
	if err != nil {
		return fmt.Errorf("failed to query contracts: %w", err)
	}
	defer rows.Close()

	var totalLocked types.Currency
	var totalPending, totalEarned contracts.Usage
	for rows.Next() {
		var status contracts.ContractStatus
		var lockedCollateral types.Currency
		var usage contracts.Usage

		if err := rows.Scan(&status, decode(&lockedCollateral), decode(&usage.RiskedCollateral), decode(&usage.RPCRevenue), decode(&usage.StorageRevenue), decode(&usage.IngressRevenue), decode(&usage.EgressRevenue), decode(&usage.AccountFunding), decode(&usage.RegistryRead), decode(&usage.RegistryWrite)); err != nil {
			return fmt.Errorf("failed to scan contract: %w", err)
		}

		switch status {
		case contracts.ContractStatusPending, contracts.ContractStatusActive:
			totalLocked = totalLocked.Add(lockedCollateral)
			totalPending = totalPending.Add(usage)
		case contracts.ContractStatusSuccessful:
			totalEarned = totalEarned.Add(usage)
		}
	}

	log.Debug("resetting metrics", zap.Stringer("lockedCollateral", totalLocked), zap.Stringer("riskedCollateral", totalPending.RiskedCollateral))

	if err := setCurrencyStat(tx, metricLockedCollateral, totalLocked, time.Now()); err != nil {
		return fmt.Errorf("failed to increment locked collateral: %w", err)
	} else if err := setCurrencyStat(tx, metricRiskedCollateral, totalPending.RiskedCollateral, time.Now()); err != nil {
		return fmt.Errorf("failed to increment risked collateral: %w", err)
	} else if err := setCurrencyStat(tx, metricPotentialRPCRevenue, totalPending.RPCRevenue, time.Now()); err != nil {
		return fmt.Errorf("failed to increment rpc revenue: %w", err)
	} else if err := setCurrencyStat(tx, metricPotentialStorageRevenue, totalPending.StorageRevenue, time.Now()); err != nil {
		return fmt.Errorf("failed to increment storage revenue: %w", err)
	} else if err := setCurrencyStat(tx, metricPotentialIngressRevenue, totalPending.IngressRevenue, time.Now()); err != nil {
		return fmt.Errorf("failed to increment ingress revenue: %w", err)
	} else if err := setCurrencyStat(tx, metricPotentialEgressRevenue, totalPending.EgressRevenue, time.Now()); err != nil {
		return fmt.Errorf("failed to increment egress revenue: %w", err)
	} else if err := setCurrencyStat(tx, metricPotentialRegistryReadRevenue, totalPending.RegistryRead, time.Now()); err != nil {
		return fmt.Errorf("failed to increment read registry revenue: %w", err)
	} else if err := setCurrencyStat(tx, metricPotentialRegistryWriteRevenue, totalPending.RegistryWrite, time.Now()); err != nil {
		return fmt.Errorf("failed to increment write registry revenue: %w", err)
	} else if err := setCurrencyStat(tx, metricEarnedRPCRevenue, totalEarned.RPCRevenue, time.Now()); err != nil {
		return fmt.Errorf("failed to increment rpc revenue: %w", err)
	} else if err := setCurrencyStat(tx, metricEarnedStorageRevenue, totalEarned.StorageRevenue, time.Now()); err != nil {
		return fmt.Errorf("failed to increment storage revenue: %w", err)
	} else if err := setCurrencyStat(tx, metricEarnedIngressRevenue, totalEarned.IngressRevenue, time.Now()); err != nil {
		return fmt.Errorf("failed to increment ingress revenue: %w", err)
	} else if err := setCurrencyStat(tx, metricEarnedEgressRevenue, totalEarned.EgressRevenue, time.Now()); err != nil {
		return fmt.Errorf("failed to increment egress revenue: %w", err)
	} else if err := setCurrencyStat(tx, metricEarnedRegistryReadRevenue, totalEarned.RegistryRead, time.Now()); err != nil {
		return fmt.Errorf("failed to increment read registry revenue: %w", err)
	} else if err := setCurrencyStat(tx, metricEarnedRegistryWriteRevenue, totalEarned.RegistryWrite, time.Now()); err != nil {
		return fmt.Errorf("failed to increment write registry revenue: %w", err)
	}
	return nil
}

func migrateVersion21(tx *txn, _ *zap.Logger) error {
	const query = `
ALTER TABLE global_settings ADD COLUMN last_announce_key BLOB;
ALTER TABLE global_settings ADD COLUMN settings_last_processed_change BLOB;
ALTER TABLE global_settings ADD COLUMN last_announce_id BLOB;
ALTER TABLE global_settings ADD COLUMN last_announce_height INTEGER;
ALTER TABLE global_settings ADD COLUMN settings_height INTEGER;
ALTER TABLE global_settings ADD COLUMN last_announce_address TEXT;
`
	_, err := tx.Exec(query)
	return err
}

// migrateVersion20 adds a compound index to the volume_sectors table
func migrateVersion20(tx *txn, _ *zap.Logger) error {
	_, err := tx.Exec(`CREATE INDEX volume_sectors_volume_id_sector_id_volume_index_set_compound ON volume_sectors (volume_id, sector_id, volume_index) WHERE sector_id IS NOT NULL;`)
	return err
}

// migrateVersion19 adds a compound index to the volume_sectors table
func migrateVersion19(tx *txn, _ *zap.Logger) error {
	const query = `
DROP INDEX storage_volumes_read_only_available;
CREATE INDEX storage_volumes_id_available_read_only ON storage_volumes(id, available, read_only);
CREATE INDEX volume_sectors_volume_id_sector_id_volume_index_compound ON volume_sectors(volume_id, sector_id, volume_index) WHERE sector_id IS NULL;
`
	_, err := tx.Exec(query)
	return err
}

// migrateVersion18 adds an index to the volume_sectors table to speed up
// empty sector selection.
func migrateVersion18(tx *txn, _ *zap.Logger) error {
	const query = `CREATE INDEX volume_sectors_volume_id_sector_id ON volume_sectors(volume_id, sector_id);`
	_, err := tx.Exec(query)
	return err
}

// migrateVersion17 recalculates the indices of all contract sector roots.
// Fixes a bug where the indices were not being properly updated if more than
// one root was trimmed.
func migrateVersion17(tx *txn, _ *zap.Logger) error {
	const query = `
-- create a temp table that contains the new indices
CREATE TEMP TABLE temp_contract_sector_roots AS
SELECT * FROM (SELECT id, contract_id, root_index, ROW_NUMBER() OVER (PARTITION BY contract_id ORDER BY root_index ASC)-1 AS expected_root_index
FROM contract_sector_roots) a WHERE root_index <> expected_root_index ORDER BY contract_id, root_index ASC;
-- update the contract_sector_roots table with the new indices
UPDATE contract_sector_roots
SET root_index = (SELECT expected_root_index FROM temp_contract_sector_roots WHERE temp_contract_sector_roots.id = contract_sector_roots.id)
WHERE id IN (SELECT id FROM temp_contract_sector_roots);
-- drop the temp table
DROP TABLE temp_contract_sector_roots;`

	_, err := tx.Exec(query)
	return err
}

// migrateVersion16 recalculates the contract and physical sector metrics.
func migrateVersion16(tx *txn, _ *zap.Logger) error {
	// recalculate the contract sectors metric
	var contractSectorCount int64
	if err := tx.QueryRow(`SELECT COUNT(*) FROM contract_sector_roots`).Scan(&contractSectorCount); err != nil {
		return fmt.Errorf("failed to query contract sector count: %w", err)
	} else if err := setNumericStat(tx, metricContractSectors, uint64(contractSectorCount), time.Now()); err != nil {
		return fmt.Errorf("failed to set contract sectors metric: %w", err)
	}

	// recalculate the physical sectors metric
	var physicalSectorsCount int64
	volumePhysicalSectorCount := make(map[int64]int64)
	rows, err := tx.Query(`SELECT volume_id, COUNT(*) FROM volume_sectors WHERE sector_id IS NOT NULL GROUP BY volume_id`)
	if err != nil && err != sql.ErrNoRows {
		return fmt.Errorf("failed to query volume sector count: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var volumeID, count int64
		if err := rows.Scan(&volumeID, &count); err != nil {
			return fmt.Errorf("failed to scan volume sector count: %w", err)
		}
		volumePhysicalSectorCount[volumeID] = count
		physicalSectorsCount += count
	}

	// update the physical sectors metric
	if err := setNumericStat(tx, metricPhysicalSectors, uint64(physicalSectorsCount), time.Now()); err != nil {
		return fmt.Errorf("failed to set contract sectors metric: %w", err)
	}

	// update the volume stats
	for volumeID, count := range volumePhysicalSectorCount {
		err := tx.QueryRow(`UPDATE storage_volumes SET used_sectors = $1 WHERE id = $2 RETURNING id`, count, volumeID).Scan(&volumeID)
		if err != nil {
			return fmt.Errorf("failed to update volume stats: %w", err)
		}
	}
	return nil
}

// migrateVersion15 adds the registry usage fields to the contracts table,
// removes the usage fields from the accounts table, and refactors the
// contract_account_funding table.
func migrateVersion15(tx *txn, _ *zap.Logger) error {
	const query = `
-- drop the tables that are being removed or refactored
DROP TABLE account_financial_records;
DROP TABLE contract_financial_records;
DROP TABLE contract_account_funding;

-- create the new tables
CREATE TABLE contract_account_funding (
	id INTEGER PRIMARY KEY,
	contract_id INTEGER NOT NULL REFERENCES contracts(id),
	account_id INTEGER NOT NULL REFERENCES accounts(id),
	amount BLOB NOT NULL,
	UNIQUE (contract_id, account_id)
);

CREATE TABLE contracts_new (
	id INTEGER PRIMARY KEY,
	renter_id INTEGER NOT NULL REFERENCES contract_renters(id),
	renewed_to INTEGER REFERENCES contracts(id) ON DELETE SET NULL,
	renewed_from INTEGER REFERENCES contracts(id) ON DELETE SET NULL,
	contract_id BLOB UNIQUE NOT NULL,
	revision_number BLOB NOT NULL, -- stored as BLOB to support uint64_max on clearing revisions
	formation_txn_set BLOB NOT NULL, -- binary serialized transaction set
	locked_collateral BLOB NOT NULL,
	rpc_revenue BLOB NOT NULL,
	storage_revenue BLOB NOT NULL,
	ingress_revenue BLOB NOT NULL,
	egress_revenue BLOB NOT NULL,
	account_funding BLOB NOT NULL,
	registry_read BLOB NOT NULL,
	registry_write BLOB NOT NULL,
	risked_collateral BLOB NOT NULL,
	confirmed_revision_number BLOB, -- stored as BLOB to support uint64_max on clearing revisions
	host_sig BLOB NOT NULL,
	renter_sig BLOB NOT NULL,
	raw_revision BLOB NOT NULL, -- binary serialized contract revision
	formation_confirmed BOOLEAN NOT NULL, -- true if the contract has been confirmed on the blockchain
	resolution_height INTEGER, -- null if the storage proof/resolution has not been confirmed on the blockchain, otherwise the height of the block containing the storage proof/resolution
	negotiation_height INTEGER NOT NULL, -- determines if the formation txn should be rebroadcast or if the contract should be deleted
	window_start INTEGER NOT NULL,
	window_end INTEGER NOT NULL,
	contract_status INTEGER NOT NULL
);

-- copy the data from the old contracts table to the new contracts table
INSERT INTO contracts_new (id, renter_id, renewed_to, renewed_from, contract_id, revision_number, formation_txn_set, locked_collateral, rpc_revenue, storage_revenue, ingress_revenue, egress_revenue, account_funding, registry_read, registry_write, risked_collateral, confirmed_revision_number, host_sig, renter_sig, raw_revision, formation_confirmed, resolution_height, negotiation_height, window_start, window_end, contract_status)
	SELECT id, renter_id, renewed_to, renewed_from, contract_id, revision_number, formation_txn_set, locked_collateral, $1, $1, $1, $1, $1, $1, $1, risked_collateral, confirmed_revision_number, host_sig, renter_sig, raw_revision, formation_confirmed, resolution_height, negotiation_height, window_start, window_end, contract_status FROM contracts;

-- drop the old contracts table and rename the new contracts table
DROP TABLE contracts;
ALTER TABLE contracts_new RENAME TO contracts;

-- recreate the indexes on the contracts table
CREATE INDEX contracts_contract_id ON contracts(contract_id);
CREATE INDEX contracts_renter_id ON contracts(renter_id);
CREATE INDEX contracts_renewed_to ON contracts(renewed_to);
CREATE INDEX contracts_renewed_from ON contracts(renewed_from);
CREATE INDEX contracts_negotiation_height ON contracts(negotiation_height);
CREATE INDEX contracts_window_start ON contracts(window_start);
CREATE INDEX contracts_window_end ON contracts(window_end);
CREATE INDEX contracts_contract_status ON contracts(contract_status);
CREATE INDEX contracts_formation_confirmed_resolution_height_window_start ON contracts(formation_confirmed, resolution_height, window_start);
CREATE INDEX contracts_formation_confirmed_resolution_height_window_end ON contracts(formation_confirmed, resolution_height, window_end);
CREATE INDEX contracts_formation_confirmed_window_start ON contracts(formation_confirmed, window_start);
CREATE INDEX contracts_formation_confirmed_negotiation_height ON contracts(formation_confirmed, negotiation_height);`

	// one query parameter to reset the contract's tracked revenue to zero
	if _, err := tx.Exec(query, encode(types.ZeroCurrency)); err != nil {
		return fmt.Errorf("failed to migrate contracts table: %w", err)
	}

	// set the initial account metrics
	var accountCount int64
	if err := tx.QueryRow(`SELECT COUNT(*) FROM accounts`).Scan(&accountCount); err != nil {
		return fmt.Errorf("failed to query account count: %w", err)
	} else if err := setNumericStat(tx, metricActiveAccounts, uint64(accountCount), time.Now()); err != nil {
		return fmt.Errorf("failed to set active accounts metric: %w", err)
	}

	var accountBalance types.Currency
	rows, err := tx.Query(`SELECT balance FROM accounts`)
	if err != nil && err != sql.ErrNoRows {
		return fmt.Errorf("failed to query account balance: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var balance types.Currency
		if err := rows.Scan(decode(&balance)); err != nil {
			return fmt.Errorf("failed to scan account balance: %w", err)
		}
		accountBalance = accountBalance.Add(balance)
	}

	if err := setCurrencyStat(tx, metricAccountBalance, accountBalance, time.Now()); err != nil {
		return fmt.Errorf("failed to set account balance metric: %w", err)
	}

	return nil
}

// migrateVersion14 adds the locked_sectors table, recalculates the contract
// sectors metric, and recalculates the physical sectors metric.
func migrateVersion14(tx *txn, _ *zap.Logger) error {
	// create the new locked sectors table
	const lockedSectorsTableQuery = `CREATE TABLE locked_sectors ( -- should be cleared at startup. currently persisted for simplicity, but may be moved to memory
	id INTEGER PRIMARY KEY,
	sector_id INTEGER NOT NULL REFERENCES stored_sectors(id)
);
CREATE INDEX locked_sectors_sector_id ON locked_sectors(sector_id);`

	if _, err := tx.Exec(lockedSectorsTableQuery); err != nil {
		return fmt.Errorf("failed to create locked_sectors table: %w", err)
	}

	// recalculate the contract sectors metric
	var contractSectorCount int64
	if err := tx.QueryRow(`SELECT COUNT(*) FROM contract_sector_roots`).Scan(&contractSectorCount); err != nil {
		return fmt.Errorf("failed to query contract sector count: %w", err)
	} else if err := setNumericStat(tx, metricContractSectors, uint64(contractSectorCount), time.Now()); err != nil {
		return fmt.Errorf("failed to set contract sectors metric: %w", err)
	}

	// recalculate the physical sectors metric
	var physicalSectorsCount int64
	if err := tx.QueryRow(`SELECT COUNT(*) FROM volume_sectors WHERE sector_id IS NOT NULL`).Scan(&physicalSectorsCount); err != nil {
		return fmt.Errorf("failed to query contract sector count: %w", err)
	} else if err := setNumericStat(tx, metricPhysicalSectors, uint64(physicalSectorsCount), time.Now()); err != nil {
		return fmt.Errorf("failed to set contract sectors metric: %w", err)
	}
	return nil
}

// migrateVersion13 adds an index to the storage table to speed up location selection
func migrateVersion13(tx *txn, _ *zap.Logger) error {
	_, err := tx.Exec(`CREATE INDEX storage_volumes_read_only_available_used_sectors ON storage_volumes(available, read_only, used_sectors);`)
	return err
}

// migrateVersion12 adds an index to the contracts table to speed up sector pruning
func migrateVersion12(tx *txn, _ *zap.Logger) error {
	_, err := tx.Exec(`CREATE INDEX contracts_window_end ON contracts(window_end);`)
	return err
}

// migrateVersion11 recalculates the contract collateral metrics for existing contracts.
func migrateVersion11(tx *txn, _ *zap.Logger) error {
	rows, err := tx.Query(`SELECT locked_collateral, risked_collateral FROM contracts WHERE contract_status IN (?, ?)`, contracts.ContractStatusPending, contracts.ContractStatusActive)
	if err != nil {
		return fmt.Errorf("failed to query contracts: %w", err)
	}
	defer rows.Close()
	var totalLocked, totalRisked types.Currency
	for rows.Next() {
		var locked, risked types.Currency
		if err := rows.Scan(decode(&locked), decode(&risked)); err != nil {
			return fmt.Errorf("failed to scan contract: %w", err)
		}
		totalLocked = totalLocked.Add(locked)
		totalRisked = totalRisked.Add(risked)
	}

	if err := setCurrencyStat(tx, metricLockedCollateral, totalLocked, time.Now()); err != nil {
		return fmt.Errorf("failed to increment locked collateral: %w", err)
	} else if err := setCurrencyStat(tx, metricRiskedCollateral, totalRisked, time.Now()); err != nil {
		return fmt.Errorf("failed to increment risked collateral: %w", err)
	}
	return nil
}

// migrateVersion10 drops the log_lines table.
func migrateVersion10(tx *txn, _ *zap.Logger) error {
	_, err := tx.Exec(`DROP TABLE log_lines;`)
	return err
}

// migrateVersion9 recalculates the contract metrics for existing contracts.
func migrateVersion9(tx *txn, _ *zap.Logger) error {
	rows, err := tx.Query(`SELECT contract_status, COUNT(*) FROM contracts GROUP BY contract_status`)
	if err != nil {
		return fmt.Errorf("failed to query contracts: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var status contracts.ContractStatus
		var count int
		if err := rows.Scan(&status, &count); err != nil {
			return fmt.Errorf("failed to scan contract: %w", err)
		}

		// set the metric value
		var metric string
		switch status {
		case contracts.ContractStatusPending:
			metric = "pendingContracts"
		case contracts.ContractStatusRejected:
			metric = metricRejectedContracts
		case contracts.ContractStatusActive:
			metric = metricActiveContracts
		case contracts.ContractStatusSuccessful:
			metric = metricSuccessfulContracts
		case contracts.ContractStatusFailed:
			metric = metricFailedContracts
		}

		if err := setNumericStat(tx, metric, uint64(count), time.Now()); err != nil {
			return fmt.Errorf("failed to update %v metric: %w", metric, err)
		}
	}
	return nil
}

// migrateVersion8 sets the initial values for the locked and risked collateral
// metrics for existing hosts
func migrateVersion8(tx *txn, _ *zap.Logger) error {
	rows, err := tx.Query(`SELECT locked_collateral, risked_collateral FROM contracts WHERE contract_status IN (?, ?)`, contracts.ContractStatusPending, contracts.ContractStatusActive)
	if err != nil {
		return fmt.Errorf("failed to query contracts: %w", err)
	}
	defer rows.Close()
	var totalLocked, totalRisked types.Currency
	for rows.Next() {
		var locked, risked types.Currency
		if err := rows.Scan(decode(&locked), decode(&risked)); err != nil {
			return fmt.Errorf("failed to scan contract: %w", err)
		}
		totalLocked = totalLocked.Add(locked)
		totalRisked = totalRisked.Add(risked)
	}

	if totalLocked.IsZero() && totalRisked.IsZero() {
		return nil
	}

	if err := incrementCurrencyStat(tx, metricLockedCollateral, totalLocked, false, time.Now()); err != nil {
		return fmt.Errorf("failed to increment locked collateral: %w", err)
	} else if err := incrementCurrencyStat(tx, metricRiskedCollateral, totalRisked, false, time.Now()); err != nil {
		return fmt.Errorf("failed to increment risked collateral: %w", err)
	}
	return nil
}

// migrateVersion7 adds the sector_cache_size column to the host_settings table
func migrateVersion7(tx *txn, _ *zap.Logger) error {
	_, err := tx.Exec(`ALTER TABLE host_settings ADD COLUMN sector_cache_size INTEGER NOT NULL DEFAULT 0;`)
	return err
}

// migrateVersion6 fixes a bug where the physical sectors metric was not being
// properly decreased when a volume is force removed.
func migrateVersion6(tx *txn, _ *zap.Logger) error {
	var count int64
	if err := tx.QueryRow(`SELECT COUNT(id) FROM volume_sectors WHERE sector_id IS NOT NULL`).Scan(&count); err != nil {
		return fmt.Errorf("failed to count volume sectors: %w", err)
	}
	return setNumericStat(tx, metricPhysicalSectors, uint64(count), time.Now().Truncate(statInterval))
}

// migrateVersion5 fixes a bug where the contract sectors metric was not being
// properly increased when a contract is renewed. Unfortunately, this means that
// the contract sectors metric will drastically increase for existing hosts.
// This is unavoidable, as we have no way of knowing how many sectors were
// previously renewed.
func migrateVersion5(tx *txn, _ *zap.Logger) error {
	var count int64
	if err := tx.QueryRow(`SELECT COUNT(*) FROM contract_sector_roots`).Scan(&count); err != nil {
		return fmt.Errorf("failed to count contract sector roots: %w", err)
	}

	return setNumericStat(tx, metricContractSectors, uint64(count), time.Now().Truncate(statInterval))
}

// migrateVersion4 changes the collateral setting to collateral_multiplier
func migrateVersion4(tx *txn, _ *zap.Logger) error {
	const (
		newSettingsSchema = `CREATE TABLE host_settings (
			id INTEGER PRIMARY KEY NOT NULL DEFAULT 0 CHECK (id = 0), -- enforce a single row
			settings_revision INTEGER NOT NULL,
			accepting_contracts BOOLEAN NOT NULL,
			net_address TEXT NOT NULL,
			contract_price BLOB NOT NULL,
			base_rpc_price BLOB NOT NULL,
			sector_access_price BLOB NOT NULL,
			max_collateral BLOB NOT NULL,
			storage_price BLOB NOT NULL,
			egress_price BLOB NOT NULL,
			ingress_price BLOB NOT NULL,
			max_account_balance BLOB NOT NULL,
			collateral_multiplier REAL NOT NULL,
			max_account_age INTEGER NOT NULL,
			price_table_validity INTEGER NOT NULL,
			max_contract_duration INTEGER NOT NULL,
			window_size INTEGER NOT NULL,
			ingress_limit INTEGER NOT NULL,
			egress_limit INTEGER NOT NULL,
			ddns_provider TEXT NOT NULL,
			ddns_update_v4 BOOLEAN NOT NULL,
			ddns_update_v6 BOOLEAN NOT NULL,
			ddns_opts BLOB,
			registry_limit INTEGER NOT NULL
		);`
		migrateSettings = `INSERT INTO host_settings (id, settings_revision, accepting_contracts, net_address,
contract_price, base_rpc_price, sector_access_price, collateral_multiplier, max_collateral, storage_price, egress_price,
ingress_price, max_account_balance, max_account_age, price_table_validity, max_contract_duration, window_size,
ingress_limit, egress_limit, ddns_provider, ddns_update_v4, ddns_update_v6, ddns_opts, registry_limit)
SELECT 0, settings_revision, accepting_contracts, net_address, contract_price, base_rpc_price,
sector_access_price, 2.0, max_collateral, storage_price, egress_price, ingress_price,
max_account_balance, max_account_age, price_table_validity, max_contract_duration, window_size, ingress_limit,
egress_limit, ddns_provider, ddns_update_v4, ddns_update_v6, ddns_opts, registry_limit FROM host_settings_old;`
	)

	if _, err := tx.Exec(`ALTER TABLE host_settings RENAME TO host_settings_old`); err != nil {
		return fmt.Errorf("failed to rename host_settings table: %w", err)
	} else if _, err := tx.Exec(newSettingsSchema); err != nil {
		return fmt.Errorf("failed to create new host_settings table: %w", err)
	}

	if _, err := tx.Exec(migrateSettings); err != nil {
		return fmt.Errorf("failed to migrate host_settings: %w", err)
	} else if _, err := tx.Exec(`DROP TABLE host_settings_old`); err != nil {
		return fmt.Errorf("failed to drop old host_settings table: %w", err)
	}
	// remove old collateral metrics
	_, err := tx.Exec(`DELETE FROM host_stats WHERE stat='collateral'`)
	return err
}

// migrateVersion3 adds a wallet hash to the global settings table to detect
// when the private key has changed.
func migrateVersion3(tx *txn, _ *zap.Logger) error {
	_, err := tx.Exec(`ALTER TABLE global_settings ADD COLUMN wallet_hash BLOB;`)
	return err
}

// migrateVersion2 removes the min prefix from the price columns in host_settings
func migrateVersion2(tx *txn, _ *zap.Logger) error {
	const (
		newSettingsSchema = `CREATE TABLE host_settings (
			id INTEGER PRIMARY KEY NOT NULL DEFAULT 0 CHECK (id = 0), -- enforce a single row
			settings_revision INTEGER NOT NULL,
			accepting_contracts BOOLEAN NOT NULL,
			net_address TEXT NOT NULL,
			contract_price BLOB NOT NULL,
			base_rpc_price BLOB NOT NULL,
			sector_access_price BLOB NOT NULL,
			collateral BLOB NOT NULL,
			max_collateral BLOB NOT NULL,
			storage_price BLOB NOT NULL,
			egress_price BLOB NOT NULL,
			ingress_price BLOB NOT NULL,
			max_account_balance BLOB NOT NULL,
			max_account_age INTEGER NOT NULL,
			price_table_validity INTEGER NOT NULL,
			max_contract_duration INTEGER NOT NULL,
			window_size INTEGER NOT NULL,
			ingress_limit INTEGER NOT NULL,
			egress_limit INTEGER NOT NULL,
			ddns_provider TEXT NOT NULL,
			ddns_update_v4 BOOLEAN NOT NULL,
			ddns_update_v6 BOOLEAN NOT NULL,
			ddns_opts BLOB,
			registry_limit INTEGER NOT NULL
		);`
		migrateSettings = `INSERT INTO host_settings (id, settings_revision, accepting_contracts, net_address,
contract_price, base_rpc_price, sector_access_price, collateral, max_collateral, storage_price, egress_price,
ingress_price, max_account_balance, max_account_age, price_table_validity, max_contract_duration, window_size,
ingress_limit, egress_limit, ddns_provider, ddns_update_v4, ddns_update_v6, ddns_opts, registry_limit)
SELECT 0, settings_revision, accepting_contracts, net_address, contract_price, base_rpc_price,
sector_access_price, collateral, max_collateral, min_storage_price, min_egress_price, min_ingress_price,
max_account_balance, max_account_age, price_table_validity, max_contract_duration, window_size, ingress_limit,
egress_limit, dyn_dns_provider, dns_update_v4, dns_update_v6, dyn_dns_opts, registry_limit FROM host_settings_old;`
	)

	if _, err := tx.Exec(`ALTER TABLE host_settings RENAME TO host_settings_old`); err != nil {
		return fmt.Errorf("failed to rename host_settings table: %w", err)
	} else if _, err := tx.Exec(newSettingsSchema); err != nil {
		return fmt.Errorf("failed to create new host_settings table: %w", err)
	}

	if _, err := tx.Exec(migrateSettings); err != nil {
		return fmt.Errorf("failed to migrate host_settings: %w", err)
	} else if _, err := tx.Exec(`DROP TABLE host_settings_old`); err != nil {
		return fmt.Errorf("failed to drop old host_settings table: %w", err)
	}
	return nil
}

// migrations is a list of functions that are run to migrate the database from
// one version to the next. Migrations are used to update existing databases to
// match the schema in init.sql.
var migrations = []func(tx *txn, log *zap.Logger) error{
	migrateVersion2,
	migrateVersion3,
	migrateVersion4,
	migrateVersion5,
	migrateVersion6,
	migrateVersion7,
	migrateVersion8,
	migrateVersion9,
	migrateVersion10,
	migrateVersion11,
	migrateVersion12,
	migrateVersion13,
	migrateVersion14,
	migrateVersion15,
	migrateVersion16,
	migrateVersion17,
	migrateVersion18,
	migrateVersion19,
	migrateVersion20,
	migrateVersion21,
	migrateVersion22,
	migrateVersion23,
	migrateVersion24,
	migrateVersion25,
	migrateVersion26,
	migrateVersion27,
	migrateVersion28,
	migrateVersion29,
	migrateVersion30,
	migrateVersion31,
	migrateVersion32,
	migrateVersion33,
	migrateVersion34,
	migrateVersion35,
	migrateVersion36,
	migrateVersion37,
	migrateVersion38,
	migrateVersion39,
	migrateVersion40,
	migrateVersion41,
	migrateVersion42,
	migrateVersion43,
	migrateVersion44,
	migrateVersion45,
	migrateVersion46,
	migrateVersion47,
	migrateVersion48,
	migrateVersion49,
	migrateVersion50,
	migrateVersion51,
	migrateVersion52,
	migrateVersion53,
	migrateVersion54,
	migrateVersion55,
	migrateVersion56,
	migrateVersion57,
	migrateVersion58,
	migrateVersion59,
}
