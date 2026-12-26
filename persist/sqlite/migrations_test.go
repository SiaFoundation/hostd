package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"testing"
	"time"

	proto4 "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/hostd/v2/host/contracts"
	"go.sia.tech/hostd/v2/host/storage"
	"go.sia.tech/hostd/v2/index"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest"
	"lukechampine.com/frand"
)

// nolint:misspell
const initialSchema = `/*
	When changing the schema, the version must be incremented at the bottom of
	this file and a migration added to migrations.go
*/

CREATE TABLE wallet_utxos (
	id BLOB PRIMARY KEY,
	amount BLOB NOT NULL,
	unlock_hash BLOB NOT NULL
);

CREATE TABLE wallet_transactions (
	id INTEGER PRIMARY KEY,
	transaction_id BLOB NOT NULL,
	block_id BLOB NOT NULL,
	inflow BLOB NOT NULL,
	outflow BLOB NOT NULL,
	raw_transaction BLOB NOT NULL, -- binary serialized transaction
	source TEXT NOT NULL,
	block_height INTEGER NOT NULL,
	date_created INTEGER NOT NULL
);
CREATE INDEX wallet_transactions_date_created_index ON wallet_transactions(date_created);
CREATE INDEX wallet_transactions_block_id ON wallet_transactions(block_id);
CREATE INDEX wallet_transactions_date_created ON wallet_transactions(date_created);
CREATE INDEX wallet_transactions_block_height_id ON wallet_transactions(block_height DESC, id);

CREATE TABLE stored_sectors (
	id INTEGER PRIMARY KEY,
	sector_root BLOB UNIQUE NOT NULL,
	last_access_timestamp INTEGER NOT NULL
);
CREATE INDEX stored_sectors_sector_root ON stored_sectors(sector_root);
CREATE INDEX stored_sectors_last_access ON stored_sectors(last_access_timestamp);

CREATE TABLE storage_volumes (
	id INTEGER PRIMARY KEY,
	disk_path TEXT UNIQUE NOT NULL,
	used_sectors INTEGER NOT NULL,
	total_sectors INTEGER NOT NULL,
	read_only BOOLEAN NOT NULL,
	available BOOLEAN NOT NULL DEFAULT false
);
CREATE INDEX storage_volumes_read_only_available ON storage_volumes(read_only, available);

CREATE TABLE volume_sectors (
	id INTEGER PRIMARY KEY,
	volume_id INTEGER NOT NULL REFERENCES storage_volumes (id), -- all sectors will need to be migrated first when deleting a volume
	volume_index INTEGER NOT NULL,
	sector_id INTEGER UNIQUE REFERENCES stored_sectors (id),
	UNIQUE (volume_id, volume_index)
);
-- careful with these indices, the empty sector query is fragile and relies on
-- the volume_index indice for performance.
CREATE INDEX volume_sectors_volume_id ON volume_sectors(volume_id);
CREATE INDEX volume_sectors_volume_index ON volume_sectors(volume_index ASC);
CREATE INDEX volume_sectors_sector_id ON volume_sectors(sector_id);

CREATE TABLE locked_volume_sectors ( -- should be cleared at startup. currently persisted for simplicity, but may be moved to memory
	id INTEGER PRIMARY KEY,
	volume_sector_id INTEGER REFERENCES volume_sectors(id) ON DELETE CASCADE
);
CREATE INDEX locked_volume_sectors_sector_id ON locked_volume_sectors(volume_sector_id);

CREATE TABLE contract_renters (
	id INTEGER PRIMARY KEY,
	public_key BLOB UNIQUE NOT NULL
);

CREATE TABLE contracts (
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
CREATE INDEX contracts_contract_id ON contracts(contract_id);
CREATE INDEX contracts_renter_id ON contracts(renter_id);
CREATE INDEX contracts_renewed_to ON contracts(renewed_to);
CREATE INDEX contracts_renewed_from ON contracts(renewed_from);
CREATE INDEX contracts_negotiation_height ON contracts(negotiation_height);
CREATE INDEX contracts_window_start ON contracts(window_start);
CREATE INDEX contracts_contract_status ON contracts(contract_status);
CREATE INDEX contracts_formation_confirmed_resolution_height_window_start ON contracts(formation_confirmed, resolution_height, window_start);
CREATE INDEX contracts_formation_confirmed_resolution_height_window_end ON contracts(formation_confirmed, resolution_height, window_end);
CREATE INDEX contracts_formation_confirmed_window_start ON contracts(formation_confirmed, window_start);
CREATE INDEX contracts_formation_confirmed_negotation_height ON contracts(formation_confirmed, negotiation_height);

CREATE TABLE contract_sector_roots (
	id INTEGER PRIMARY KEY,
	contract_id INTEGER NOT NULl REFERENCES contracts(id),
	sector_id INTEGER NOT NULL REFERENCES stored_sectors(id),
	root_index INTEGER NOT NULL,
	UNIQUE(contract_id, root_index)
);
CREATE INDEX contract_sector_roots_sector_id ON contract_sector_roots(sector_id);
CREATE INDEX contract_sector_roots_contract_id_root_index ON contract_sector_roots(contract_id, root_index);

CREATE TABLE temp_storage_sector_roots (
	id INTEGER PRIMARY KEY,
	sector_id INTEGER NOT NULL REFERENCES stored_sectors(id),
	expiration_height INTEGER NOT NULL
);
CREATE INDEX temp_storage_sector_roots_sector_id ON temp_storage_sector_roots(sector_id);
CREATE INDEX temp_storage_sector_roots_expiration_height ON temp_storage_sector_roots(expiration_height);

CREATE TABLE registry_entries (
	registry_key BLOB PRIMARY KEY,
	revision_number BLOB NOT NULL, -- stored as BLOB to support uint64_max
	entry_data BLOB NOT NULL,
	entry_signature BLOB NOT NULL,
	entry_type INTEGER NOT NULL,
	expiration_height INTEGER NOT NULL
);
CREATE INDEX registry_entries_expiration_height ON registry_entries(expiration_height);

CREATE TABLE accounts (
	id INTEGER PRIMARY KEY,
	account_id BLOB UNIQUE NOT NULL,
	balance BLOB NOT NULL,
	expiration_timestamp INTEGER NOT NULL
);
CREATE INDEX accounts_expiration_timestamp ON accounts(expiration_timestamp);

CREATE TABLE account_financial_records (
	id INTEGER PRIMARY KEY,
	account_id INTEGER NOT NULL REFERENCES accounts(id),
	rpc_revenue BLOB NOT NULL,
	storage_revenue BLOB NOT NULL,
	ingress_revenue BLOB NOT NULL,
	egress_revenue BLOB NOT NULL,
	date_created INTEGER UNIQUE NOT NULL -- unique to limit growth
);
CREATE INDEX account_financial_records_account_id ON account_financial_records(account_id);
CREATE INDEX account_financial_records_date_created ON account_financial_records(date_created);

CREATE TABLE contract_financial_records (
	id INTEGER PRIMARY KEY,
	contract_id INTEGER NOT NULL REFERENCES contracts(id),
	rpc_revenue BLOB NOT NULL,
	storage_revenue BLOB NOT NULL,
	ingress_revenue BLOB NOT NULL,
	egress_revenue BLOB NOT NULL,
	date_created INTEGER UNIQUE NOT NULL -- unique to limit growth
);
CREATE INDEX contract_financial_records_contract_id ON contract_financial_records(contract_id);
CREATE INDEX contract_financial_records_date_created ON contract_financial_records(date_created);

CREATE TABLE contract_account_funding ( -- tracks the funding of accounts from contracts, necessary to reduce account revenue during reorgs
	id INTEGER PRIMARY KEY,
	contract_id INTEGER NOT NULL REFERENCES contracts(id),
	account_id INTEGER NOT NULL REFERENCES accounts(id),
	amount BLOB NOT NULL,
	date_created INTEGER NOT NULL
);

CREATE TABLE host_stats (
	date_created INTEGER NOT NULL,
	stat TEXT NOT NULL,
	stat_value BLOB NOT NULL,
	PRIMARY KEY(date_created, stat)
);
CREATE INDEX host_stats_stat_date_created ON host_stats(stat, date_created DESC);

CREATE TABLE host_settings (
	id INTEGER PRIMARY KEY NOT NULL DEFAULT 0 CHECK (id = 0), -- enforce a single row
	settings_revision INTEGER NOT NULL,
	accepting_contracts BOOLEAN NOT NULL,
	net_address TEXT NOT NULL,
	contract_price BLOB NOT NULL,
	base_rpc_price BLOB NOT NULL,
	sector_access_price BLOB NOT NULL,
	collateral BLOB NOT NULL,
	max_collateral BLOB NOT NULL,
	min_storage_price BLOB NOT NULL,
	min_egress_price BLOB NOT NULL,
	min_ingress_price BLOB NOT NULL,
	max_account_balance BLOB NOT NULL,
	max_account_age INTEGER NOT NULL,
	price_table_validity INTEGER NOT NULL,
	max_contract_duration INTEGER NOT NULL,
	window_size INTEGER NOT NULL,
	ingress_limit INTEGER NOT NULL,
	egress_limit INTEGER NOT NULL,
	dyn_dns_provider TEXT NOT NULL,
	dns_update_v4 BOOLEAN NOT NULL,
	dns_update_v6 BOOLEAN NOT NULL,
	dyn_dns_opts BLOB,
	registry_limit INTEGER NOT NULL
);

CREATE TABLE log_lines (
	id INTEGER PRIMARY KEY,
	date_created INTEGER NOT NULL,
	log_level INTEGER NOT NULL,
	log_name TEXT NOT NULL,
	log_caller TEXT NOT NULL,
	log_message TEXT NOT NULL,
	log_fields BLOB NOT NULL
);
CREATE INDEX log_lines_date_created ON log_lines(date_created DESC);
CREATE INDEX log_lines_log_level ON log_lines(log_level);
CREATE INDEX log_lines_log_name ON log_lines(log_name);
CREATE INDEX log_lines_log_caller ON log_lines(log_caller);
CREATE INDEX log_lines_log_message ON log_lines(log_message);

CREATE TABLE global_settings (
	id INTEGER PRIMARY KEY NOT NULL DEFAULT 0 CHECK (id = 0), -- enforce a single row
	db_version INTEGER NOT NULL, -- used for migrations
	host_key BLOB,
	wallet_last_processed_change BLOB, -- last processed consensus change for the wallet
	contracts_last_processed_change BLOB, -- last processed consensus change for the contract manager
	wallet_height INTEGER, -- height of the wallet as of the last processed change
	contracts_height INTEGER -- height of the contract manager as of the last processed change
);

INSERT INTO global_settings (id, db_version) VALUES (0, 1); -- version must be updated when the schema changes`

func initDBVersion(tb testing.TB, fp string, target int64, log *zap.Logger) *Store {
	writerDB, err := sql.Open("sqlite3", writerFilepath(fp))
	if err != nil {
		tb.Fatal(err)
	}
	writerDB.SetMaxOpenConns(1)
	tb.Cleanup(func() {
		if err := writerDB.Close(); err != nil {
			tb.Fatal(err)
		}
	})
	readerDB, err := sql.Open("sqlite3", readerFilepath(fp))
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		if err := readerDB.Close(); err != nil {
			tb.Fatal(err)
		}
	})
	if _, err := writerDB.Exec(initialSchema); err != nil {
		tb.Fatal(err)
	}

	store := &Store{
		path:     fp,
		readerDB: readerDB,
		writerDB: writerDB,
		log:      log,
	}
	tb.Cleanup(func() {
		if err := store.Close(); err != nil {
			tb.Fatal(err)
		}
	})

	if err := store.init(target); err != nil {
		tb.Fatal(err)
	}
	return store
}

func TestMigrationConsistency(t *testing.T) {
	log := zaptest.NewLogger(t)
	fp := filepath.Join(t.TempDir(), "hostd.sqlite3")

	// initialize the v1 database
	store := initDBVersion(t, fp, 1, log)
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	expectedVersion := int64(len(migrations) + 1)
	store, err := OpenDatabase(fp, log)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	v := getDBVersion(store.writerDB)
	if v != expectedVersion {
		t.Fatalf("expected version %d, got %d", expectedVersion, v)
	} else if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	// ensure the database does not change version when opened again
	store, err = OpenDatabase(fp, log)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	v = getDBVersion(store.writerDB)
	if v != expectedVersion {
		t.Fatalf("expected version %d, got %d", expectedVersion, v)
	}

	fp2 := filepath.Join(t.TempDir(), "hostd.sqlite3")
	baseline, err := OpenDatabase(fp2, zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	defer baseline.Close()

	getTableIndices := func(db *sql.DB) (map[string]bool, error) {
		const query = `SELECT name, tbl_name, sql FROM sqlite_schema WHERE type='index'`
		rows, err := db.Query(query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		indices := make(map[string]bool)
		for rows.Next() {
			var name, table string
			var sqlStr sql.NullString // auto indices have no sql
			if err := rows.Scan(&name, &table, &sqlStr); err != nil {
				return nil, err
			}
			indices[fmt.Sprintf("%s.%s.%s", name, table, sqlStr.String)] = true
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
		return indices, nil
	}

	// ensure the migrated database has the same indices as the baseline
	baselineIndices, err := getTableIndices(baseline.writerDB)
	if err != nil {
		t.Fatal(err)
	}

	migratedIndices, err := getTableIndices(store.writerDB)
	if err != nil {
		t.Fatal(err)
	}

	for k := range baselineIndices {
		if !migratedIndices[k] {
			t.Errorf("missing index %s", k)
		}
	}

	for k := range migratedIndices {
		if !baselineIndices[k] {
			t.Errorf("unexpected index %s", k)
		}
	}

	getTriggers := func(db *sql.DB) (map[string]bool, error) {
		const query = `SELECT name, tbl_name, sql FROM sqlite_schema WHERE type='trigger'`
		rows, err := db.Query(query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		triggers := make(map[string]bool)
		for rows.Next() {
			var name, table, sqlStr string
			if err := rows.Scan(&name, &table, &sqlStr); err != nil {
				return nil, err
			}
			triggers[fmt.Sprintf("%s.%s.%s", name, table, sqlStr)] = true
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
		return triggers, nil
	}

	// ensure the migrated database has the same triggers as the baseline
	baselineTriggers, err := getTriggers(baseline.readerDB)
	if err != nil {
		t.Fatal(err)
	}

	migratedTriggers, err := getTriggers(store.readerDB)
	if err != nil {
		t.Fatal(err)
	}

	for k := range baselineTriggers {
		if !migratedTriggers[k] {
			t.Errorf("missing trigger %s", k)
		}
	}

	for k := range migratedTriggers {
		if !baselineTriggers[k] {
			t.Errorf("unexpected trigger %s", k)
		}
	}

	getTables := func(db *sql.DB) (map[string]bool, error) {
		const query = `SELECT name FROM sqlite_schema WHERE type='table'`
		rows, err := db.Query(query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		tables := make(map[string]bool)
		for rows.Next() {
			var name string
			if err := rows.Scan(&name); err != nil {
				return nil, err
			}
			tables[name] = true
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
		return tables, nil
	}

	// ensure the migrated database has the same tables as the baseline
	baselineTables, err := getTables(baseline.writerDB)
	if err != nil {
		t.Fatal(err)
	}

	migratedTables, err := getTables(store.writerDB)
	if err != nil {
		t.Fatal(err)
	}

	for k := range baselineTables {
		if !migratedTables[k] {
			t.Errorf("missing table %s", k)
		}
	}
	for k := range migratedTables {
		if !baselineTables[k] {
			t.Errorf("unexpected table %s", k)
		}
	}

	// ensure each table has the same columns as the baseline
	getTableColumns := func(db *sql.DB, table string) (map[string]bool, error) {
		query := fmt.Sprintf(`PRAGMA table_info(%s)`, table) // cannot use parameterized query for PRAGMA statements
		rows, err := db.Query(query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		columns := make(map[string]bool)
		for rows.Next() {
			var cid int
			var name, colType string
			var defaultValue sql.NullString
			var notNull bool
			var primaryKey int // composite keys are indices
			if err := rows.Scan(&cid, &name, &colType, &notNull, &defaultValue, &primaryKey); err != nil {
				return nil, err
			}
			// column ID is ignored since it may not match between the baseline and migrated databases
			key := fmt.Sprintf("%s.%s.%s.%t.%d", name, colType, defaultValue.String, notNull, primaryKey)
			columns[key] = true
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
		return columns, nil
	}

	for k := range baselineTables {
		baselineColumns, err := getTableColumns(baseline.writerDB, k)
		if err != nil {
			t.Fatal(err)
		}
		migratedColumns, err := getTableColumns(store.writerDB, k)
		if err != nil {
			t.Fatal(err)
		}

		for c := range baselineColumns {
			if !migratedColumns[c] {
				t.Errorf("missing column %s.%s", k, c)
			}
		}

		for c := range migratedColumns {
			if !baselineColumns[c] {
				t.Errorf("unexpected column %s.%s", k, c)
			}
		}
	}
}

// TestMigrateV44 ensures that the migration from version 43 to 44
// correctly updates the resolution height and ID to the split format.
func TestMigrateV44(t *testing.T) {
	log := zaptest.NewLogger(t)
	fp := filepath.Join(t.TempDir(), "hostd.sqlite3")
	store := initDBVersion(t, fp, 43, log)

	contractID := types.FileContractID(frand.Entropy256())
	resolutionIndex := types.ChainIndex{
		ID:     frand.Entropy256(),
		Height: frand.Uint64n(math.MaxUint32), // SQLite only supports int64
	}

	err := store.writeTransaction(func(tx *txn) error {
		var renterID int64
		err := tx.QueryRow(`INSERT INTO contract_renters (public_key) VALUES ($1) RETURNING id`, encode(types.PublicKey(frand.Entropy256()))).Scan(&renterID)
		if err != nil {
			return err
		}

		_, err = tx.Exec(`INSERT INTO contracts_v2 (renter_id, contract_id, revision_number, negotiation_height, proof_height, expiration_height, formation_txn_set, formation_txn_set_basis,
locked_collateral, rpc_revenue, storage_revenue, ingress_revenue, egress_revenue, account_funding, risked_collateral, raw_revision, resolution_index, contract_status)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18)`,
			renterID,
			encode(contractID),
			encode(frand.Uint64n(math.MaxUint64)),
			frand.Uint64n(math.MaxUint32),
			frand.Uint64n(math.MaxUint32),
			frand.Uint64n(math.MaxUint32),
			encodeSlice([]types.V2Transaction{}),
			encode(types.ChainIndex{}),
			encode(types.NewCurrency64(frand.Uint64n(math.MaxUint64))),
			encode(types.NewCurrency64(frand.Uint64n(math.MaxUint64))),
			encode(types.NewCurrency64(frand.Uint64n(math.MaxUint64))),
			encode(types.NewCurrency64(frand.Uint64n(math.MaxUint64))),
			encode(types.NewCurrency64(frand.Uint64n(math.MaxUint64))),
			encode(types.NewCurrency64(frand.Uint64n(math.MaxUint64))),
			encode(types.NewCurrency64(frand.Uint64n(math.MaxUint64))),
			encode(types.V2FileContract{}),
			encode(resolutionIndex),
			contracts.V2ContractStatusActive,
		)
		if err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	} else if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	store, err = OpenDatabase(fp, log)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	contract, err := store.V2Contract(contractID)
	if err != nil {
		t.Fatal(err)
	} else if contract.ResolutionIndex != resolutionIndex {
		t.Fatalf("unexpected resolution index: got %v, want %v", contract.ResolutionIndex, resolutionIndex)
	}
}

// TestMigrateV51 ensures that v2 contracts left active when their renewal
// landed in the same block as a revision are corrected to renewed and have
// their resolution index populated from the renewed_to contract.
func TestMigrateV51(t *testing.T) {
	log := zaptest.NewLogger(t)
	fp := filepath.Join(t.TempDir(), "hostd.sqlite3")
	store := initDBVersion(t, fp, 50, log)

	// stuck case: parent active with a confirmed renewal child
	stuckParent := types.FileContractID(frand.Entropy256())
	stuckChild := types.FileContractID(frand.Entropy256())
	renewalIndex := types.ChainIndex{
		ID:     frand.Entropy256(),
		Height: frand.Uint64n(math.MaxUint32),
	}

	// pending case: parent active with a child still pending confirmation
	pendingParent := types.FileContractID(frand.Entropy256())
	pendingChild := types.FileContractID(frand.Entropy256())

	// lone case: active contract that is not part of any renewal chain
	loneActive := types.FileContractID(frand.Entropy256())

	err := store.writeTransaction(func(tx *txn) error {
		var renterID int64
		if err := tx.QueryRow(`INSERT INTO contract_renters (public_key) VALUES ($1) RETURNING id`, encode(types.PublicKey(frand.Entropy256()))).Scan(&renterID); err != nil {
			return err
		} else if _, err := tx.Exec(`INSERT INTO contract_v2_roots_map (id, revision_number) VALUES (1, 0)`); err != nil {
			return err
		}

		insertContract := func(id types.FileContractID, status contracts.V2ContractStatus, confirmation *types.ChainIndex, lockedCollateral, storageRevenue types.Currency, filesize uint64) (int64, error) {
			var confEncoded any
			if confirmation != nil {
				confEncoded = encode(*confirmation)
			}
			var dbID int64
			err := tx.QueryRow(`INSERT INTO contracts_v2 (renter_id, contract_id, revision_number, formation_txn_set, formation_txn_set_basis,
locked_collateral, rpc_revenue, storage_revenue, ingress_revenue, egress_revenue, account_funding, risked_collateral, raw_revision,
confirmation_index, negotiation_height, proof_height, expiration_height, contract_status, sector_count, contract_v2_roots_map_id, contract_v2_roots_map_revision_number)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21) RETURNING id`,
				renterID,
				encode(id),
				encode(uint64(1)),
				encodeSlice([]types.V2Transaction{}),
				encode(types.ChainIndex{}),
				encode(lockedCollateral),
				encode(types.ZeroCurrency),
				encode(storageRevenue),
				encode(types.ZeroCurrency),
				encode(types.ZeroCurrency),
				encode(types.ZeroCurrency),
				encode(types.ZeroCurrency),
				encode(types.V2FileContract{Filesize: filesize}),
				confEncoded,
				uint64(0),
				uint64(100),
				uint64(110),
				status,
				uint64(0),
				int64(1),
				int64(0),
			).Scan(&dbID)
			return dbID, err
		}

		// stuck case
		parentID, err := insertContract(stuckParent, contracts.V2ContractStatusActive, nil, types.Siacoins(100), types.Siacoins(10), 2*proto4.SectorSize)
		if err != nil {
			return err
		}
		childID, err := insertContract(stuckChild, contracts.V2ContractStatusActive, &renewalIndex, types.Siacoins(50), types.Siacoins(5), proto4.SectorSize)
		if err != nil {
			return err
		} else if _, err := tx.Exec(`UPDATE contracts_v2 SET renewed_to=$1 WHERE id=$2`, childID, parentID); err != nil {
			return err
		} else if _, err := tx.Exec(`UPDATE contracts_v2 SET renewed_from=$1 WHERE id=$2`, parentID, childID); err != nil {
			return err
		}

		// pending case
		pParentID, err := insertContract(pendingParent, contracts.V2ContractStatusActive, nil, types.ZeroCurrency, types.ZeroCurrency, 0)
		if err != nil {
			return err
		}
		pChildID, err := insertContract(pendingChild, contracts.V2ContractStatusPending, nil, types.ZeroCurrency, types.ZeroCurrency, 0)
		if err != nil {
			return err
		} else if _, err := tx.Exec(`UPDATE contracts_v2 SET renewed_to=$1 WHERE id=$2`, pChildID, pParentID); err != nil {
			return err
		} else if _, err := tx.Exec(`UPDATE contracts_v2 SET renewed_from=$1 WHERE id=$2`, pParentID, pChildID); err != nil {
			return err
		}

		// lone case
		if _, err := insertContract(loneActive, contracts.V2ContractStatusActive, nil, types.ZeroCurrency, types.ZeroCurrency, 0); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	} else if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	// reopen to trigger the migration
	store, err = OpenDatabase(fp, log)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	// assert stuck parent is now renewed with the renewal index copied over
	c, err := store.V2Contract(stuckParent)
	if err != nil {
		t.Fatal(err)
	} else if c.Status != contracts.V2ContractStatusRenewed {
		t.Fatal("unexpected", c.Status)
	} else if c.ResolutionIndex != renewalIndex {
		t.Fatal("unexpected", c.ResolutionIndex)
	}

	// assert stuck child unchanged
	c, err = store.V2Contract(stuckChild)
	if err != nil {
		t.Fatal(err)
	} else if c.Status != contracts.V2ContractStatusActive {
		t.Fatal("unexpected", c.Status)
	}

	// assert pending parent unchanged
	c, err = store.V2Contract(pendingParent)
	if err != nil {
		t.Fatal(err)
	} else if c.Status != contracts.V2ContractStatusActive {
		t.Fatal("unexpected", c.Status)
	} else if c.ResolutionIndex != (types.ChainIndex{}) {
		t.Fatal("unexpected", c.ResolutionIndex)
	}

	// assert lone active contract unchanged
	c, err = store.V2Contract(loneActive)
	if err != nil {
		t.Fatal(err)
	} else if c.Status != contracts.V2ContractStatusActive {
		t.Fatal("unexpected", c.Status)
	}

	// assert metrics were recalculated against the corrected statuses: the
	// repaired parent drops out of the active counts, its locked collateral
	// and sectors are no longer counted, and its revenue moves to earned
	m, err := store.Metrics(time.Now())
	if err != nil {
		t.Fatal(err)
	} else if m.Contracts.Active != 3 {
		t.Fatal("unexpected", m.Contracts.Active)
	} else if m.Contracts.Renewed != 1 {
		t.Fatal("unexpected", m.Contracts.Renewed)
	} else if !m.Contracts.LockedCollateral.Equals(types.Siacoins(50)) {
		t.Fatal("unexpected", m.Contracts.LockedCollateral)
	} else if !m.Revenue.Potential.Storage.Equals(types.Siacoins(5)) {
		t.Fatal("unexpected", m.Revenue.Potential.Storage)
	} else if !m.Revenue.Earned.Storage.Equals(types.Siacoins(10)) {
		t.Fatal("unexpected", m.Revenue.Earned.Storage)
	} else if m.Storage.ContractSectors != 1 {
		t.Fatal("unexpected", m.Storage.ContractSectors)
	}
}

// TestMigrateV55 ensures the migration from version 54 to 55 computes the
// reference count of existing sectors and that pruning works afterwards.
func TestMigrateV55(t *testing.T) {
	log := zaptest.NewLogger(t)
	fp := filepath.Join(t.TempDir(), "hostd.sqlite3")
	store := initDBVersion(t, fp, 54, log)

	roots := make([]types.Hash256, 4)
	for i := range roots {
		roots[i] = frand.Entropy256()
	}
	contractRoot, tempRoot, sharedRoot, unreferencedRoot := roots[0], roots[1], roots[2], roots[3]

	// populate the pre-migration schema directly
	err := store.writeTransaction(func(tx *txn) error {
		if _, err := tx.Exec(`INSERT INTO storage_volumes (id, disk_path, used_sectors, total_sectors, read_only, available) VALUES (1, 'test', 4, 4, false, true)`); err != nil {
			return err
		} else if err := incrementNumericStat(tx, metricPhysicalSectors, len(roots), time.Now()); err != nil {
			return err
		} else if _, err := tx.Exec(`INSERT INTO contract_v2_roots_map (id, revision_number) VALUES (1, 0)`); err != nil {
			return err
		}
		for i, root := range roots {
			if _, err := tx.Exec(`INSERT INTO stored_sectors (id, sector_root, last_access_timestamp) VALUES ($1, $2, $3)`, i+1, encode(root), encode(time.Now())); err != nil {
				return err
			} else if _, err := tx.Exec(`INSERT INTO volume_sectors (volume_id, volume_index, sector_id) VALUES (1, $1, $2)`, i, i+1); err != nil {
				return err
			}
		}
		// the contract holds contractRoot and sharedRoot, temp storage holds
		// tempRoot and sharedRoot
		if _, err := tx.Exec(`INSERT INTO contract_v2_sector_roots (sector_id, root_index, contract_v2_roots_map_id, contract_v2_roots_map_revision_number) VALUES (1, 0, 1, 0), (3, 1, 1, 0)`); err != nil {
			return err
		} else if _, err := tx.Exec(`INSERT INTO temp_storage_sector_roots (sector_id, expiration_height) VALUES (2, 100), (3, 100)`); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	} else if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	store, err = OpenDatabase(fp, log)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	assertRefCount := func(t *testing.T, root types.Hash256, expected int) {
		t.Helper()
		var n int
		if err := store.readerDB.QueryRow(`SELECT ref_count FROM stored_sectors WHERE sector_root=$1`, encode(root)).Scan(&n); err != nil {
			t.Fatal(err)
		} else if n != expected {
			t.Fatalf("expected ref_count %d for %v, got %d", expected, root, n)
		}
	}
	assertRefCount(t, contractRoot, 1)
	assertRefCount(t, tempRoot, 1)
	assertRefCount(t, sharedRoot, 2)

	if err := store.PruneSectors(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, root := range []types.Hash256{contractRoot, tempRoot, sharedRoot} {
		if _, err := store.SectorLocation(root); err != nil {
			t.Fatalf("expected sector %v to be retained: %s", root, err)
		}
	}
	if _, err := store.SectorLocation(unreferencedRoot); !errors.Is(err, storage.ErrSectorNotFound) {
		t.Fatalf("expected ErrSectorNotFound, got %v", err)
	}
}

func TestMigrateV56(t *testing.T) {
	log := zaptest.NewLogger(t)
	fp := filepath.Join(t.TempDir(), "hostd.sqlite3")
	store := initDBVersion(t, fp, 55, log)

	scanned := types.ChainIndex{Height: 200, ID: frand.Entropy256()}
	resolution := types.ChainIndex{Height: 150, ID: frand.Entropy256()}
	resolvedID, activeID := types.FileContractID(frand.Entropy256()), types.FileContractID(frand.Entropy256())

	// populate the pre-migration schema directly
	err := store.writeTransaction(func(tx *txn) error {
		if _, err := tx.Exec(`UPDATE global_settings SET last_scanned_index=$1`, encode(scanned)); err != nil {
			return err
		} else if _, err := tx.Exec(`INSERT INTO contract_renters (id, public_key) VALUES (1, $1)`, encode(types.GeneratePrivateKey().PublicKey())); err != nil {
			return err
		} else if _, err := tx.Exec(`INSERT INTO contract_v2_roots_map (id, revision_number) VALUES (1, 0), (2, 0)`); err != nil {
			return err
		}

		const query = `INSERT INTO contracts_v2 (contract_id, renter_id, revision_number, formation_txn_set, formation_txn_set_basis,
locked_collateral, rpc_revenue, storage_revenue, ingress_revenue, egress_revenue, account_funding, risked_collateral, raw_revision,
negotiation_height, proof_height, expiration_height, contract_status, sector_count, contract_v2_roots_map_id, contract_v2_roots_map_revision_number,
resolution_block_id, resolution_height) VALUES ($1, 1, $2, $3, $4, $5, $5, $5, $5, $5, $5, $5, $6, 100, 140, 160, $7, 0, $8, 0, $9, $10)`
		insert := func(id types.FileContractID, mapID int64, status contracts.V2ContractStatus, resolutionID, resolutionHeight any) error {
			_, err := tx.Exec(query, encode(id), encode(uint64(0)), []byte{}, encode(types.ChainIndex{}), encode(types.ZeroCurrency), encode(types.V2FileContract{}), status, mapID, resolutionID, resolutionHeight)
			return err
		}
		if err := insert(resolvedID, 1, contracts.V2ContractStatusSuccessful, encode(resolution.ID), resolution.Height); err != nil {
			return err
		}
		return insert(activeID, 2, contracts.V2ContractStatusActive, nil, nil)
	})
	if err != nil {
		t.Fatal(err)
	} else if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	store, err = OpenDatabase(fp, log)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	assertLastStatusUpdate := func(t *testing.T, id types.FileContractID, expected types.ChainIndex) {
		t.Helper()
		var index types.ChainIndex
		if err := store.readerDB.QueryRow(`SELECT last_status_update_height, last_status_update_block_id FROM contracts_v2 WHERE contract_id=$1`, encode(id)).Scan(&index.Height, decode(&index.ID)); err != nil {
			t.Fatal(err)
		} else if index != expected {
			t.Fatalf("expected last status update index %v for %v, got %v", expected, id, index)
		}
	}
	assertLastStatusUpdate(t, resolvedID, resolution)
	assertLastStatusUpdate(t, activeID, scanned)
}

func TestMigrateV57(t *testing.T) {
	log := zaptest.NewLogger(t)
	fp := filepath.Join(t.TempDir(), "hostd.sqlite3")
	store := initDBVersion(t, fp, 56, log)

	now := time.Now().Truncate(statInterval)
	historical := now.Add(-2 * statInterval)
	future := now.Add(time.Hour)
	scanned := types.ChainIndex{Height: 100, ID: frand.Entropy256()}
	outputs := []types.SiacoinElement{
		{ID: frand.Entropy256(), SiacoinOutput: types.SiacoinOutput{Value: types.Siacoins(20)}, MaturityHeight: scanned.Height},
		{ID: frand.Entropy256(), SiacoinOutput: types.SiacoinOutput{Value: types.Siacoins(30)}, MaturityHeight: scanned.Height + 1},
	}
	if err := store.UpdateChainState(func(tx index.UpdateTx) error {
		if err := tx.WalletApplyIndex(types.ChainIndex{Height: scanned.Height - 1}, outputs, nil, nil, historical.Add(-statInterval)); err != nil {
			return err
		} else if err := tx.WalletApplyIndex(scanned, nil, nil, nil, historical); err != nil {
			return err
		}
		return tx.SetLastIndex(scanned)
	}); err != nil {
		t.Fatal(err)
	}

	// Simulate stale wallet metrics, an inflated account balance metric,
	// and an uncounted zero-balance account created by a pool attachment.
	if err := store.writeTransaction(func(tx *txn) error {
		if _, err := tx.Exec(`INSERT INTO accounts (account_id, balance, expiration_timestamp) VALUES ($1, $2, $3), ($4, $5, $3)`,
			encode(types.GeneratePrivateKey().PublicKey()), encode(types.Siacoins(7)), encode(now),
			encode(types.GeneratePrivateKey().PublicKey()), encode(types.ZeroCurrency)); err != nil {
			return err
		} else if err := setCurrencyStat(tx, metricWalletBalance, types.Siacoins(1), now.Add(-statInterval)); err != nil {
			return err
		} else if err := setCurrencyStat(tx, metricWalletImmatureBalance, types.Siacoins(1), future); err != nil {
			return err
		} else if err := setCurrencyStat(tx, metricAccountBalance, types.Siacoins(10), now); err != nil {
			return err
		}
		return setNumericStat(tx, metricActiveAccounts, 1, now)
	}); err != nil {
		t.Fatal(err)
	} else if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	store, err := OpenDatabase(fp, log)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	for _, ts := range []time.Time{time.Now(), future} {
		m, err := store.Metrics(ts)
		if err != nil {
			t.Fatal(err)
		} else if m.Wallet.Balance != types.Siacoins(20) || m.Wallet.ImmatureBalance != types.Siacoins(30) {
			t.Fatalf("unexpected wallet metrics after migration: %+v", m.Wallet)
		} else if m.Accounts.Active != 2 || m.Accounts.Balance != types.Siacoins(7) {
			t.Fatalf("unexpected account metrics after migration: %+v", m.Accounts)
		}
	}
	if m, err := store.Metrics(historical); err != nil {
		t.Fatal(err)
	} else if m.Wallet.Balance != types.Siacoins(20) || m.Wallet.ImmatureBalance != types.Siacoins(30) {
		t.Fatalf("migration changed historical wallet metrics: %+v", m.Wallet)
	}
}

func TestMigrateV58(t *testing.T) {
	log := zaptest.NewLogger(t)
	fp := filepath.Join(t.TempDir(), "hostd.sqlite3")
	store := initDBVersion(t, fp, 57, log)

	const sectors = 12
	volume, err := addTestVolume(store, "test", sectors)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.writeTransaction(func(tx *txn) error {
		if _, err := tx.Exec(`DELETE FROM volume_sectors WHERE volume_id=$1 AND volume_index < 5`, volume.ID); err != nil {
			return err
		}
		_, err := tx.Exec(`UPDATE storage_volumes SET total_sectors=total_sectors-5 WHERE id=$1`, volume.ID)
		return err
	}); err != nil {
		t.Fatal(err)
	} else if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	store, err = OpenDatabase(fp, log)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	if v, err := store.Volume(volume.ID); err != nil {
		t.Fatal(err)
	} else if v.TotalSectors != sectors {
		t.Fatalf("expected %v total sectors, got %v", sectors, v.TotalSectors)
	}
}
