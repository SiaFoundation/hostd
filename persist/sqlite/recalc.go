package sqlite

import (
	"database/sql"
	"errors"
	"fmt"
	"time"

	proto4 "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/hostd/v2/host/contracts"
	"go.sia.tech/hostd/v2/host/settings"
	"go.uber.org/zap"
)

func checkContractAccountFunding(tx *txn, log *zap.Logger) error {
	rows, err := tx.Query(`SELECT contract_id, amount FROM contract_account_funding`)
	if err != nil {
		return fmt.Errorf("failed to query contract account funding: %w", err)
	}
	defer rows.Close()

	contractFunding := make(map[int64]types.Currency)
	for rows.Next() {
		var contractID int64
		var amount types.Currency
		if err := rows.Scan(&contractID, decode(&amount)); err != nil {
			return fmt.Errorf("failed to scan contract account funding: %w", err)
		}
		contractFunding[contractID] = contractFunding[contractID].Add(amount)
	}

	if err := rows.Err(); err != nil {
		return fmt.Errorf("failed to iterate contract account funding: %w", err)
	} else if err := rows.Close(); err != nil {
		return fmt.Errorf("failed to close contract account funding: %w", err)
	}

	for contractID, amount := range contractFunding {
		var actualAmount types.Currency
		err := tx.QueryRow(`SELECT account_funding FROM contracts WHERE id=$1`, contractID).Scan(decode(&actualAmount))
		if err != nil {
			return fmt.Errorf("failed to query contract account funding: %w", err)
		}

		if !actualAmount.Equals(amount) {
			log.Debug("incorrect contract account funding", zap.Int64("contractID", contractID), zap.Stringer("expected", amount), zap.Stringer("actual", actualAmount))
		}
	}
	return nil
}

func recalcContractAccountFunding(tx *txn, _ *zap.Logger) error {
	rows, err := tx.Query(`SELECT contract_id, amount FROM contract_account_funding`)
	if err != nil {
		return fmt.Errorf("failed to query contract account funding: %w", err)
	}
	defer rows.Close()

	contractFunding := make(map[int64]types.Currency)
	for rows.Next() {
		var contractID int64
		var amount types.Currency
		if err := rows.Scan(&contractID, decode(&amount)); err != nil {
			return fmt.Errorf("failed to scan contract account funding: %w", err)
		}
		contractFunding[contractID] = contractFunding[contractID].Add(amount)
	}

	if err := rows.Err(); err != nil {
		return fmt.Errorf("failed to iterate contract account funding: %w", err)
	} else if err := rows.Close(); err != nil {
		return fmt.Errorf("failed to close contract account funding: %w", err)
	}

	for contractID, amount := range contractFunding {
		res, err := tx.Exec(`UPDATE contracts SET account_funding=$1 WHERE id=$2`, encode(amount), contractID)
		if err != nil {
			return fmt.Errorf("failed to query contract account funding: %w", err)
		} else if rowsAffected, err := res.RowsAffected(); err != nil {
			return fmt.Errorf("failed to query contract account funding: %w", err)
		} else if rowsAffected != 1 {
			return fmt.Errorf("failed to update contract account funding: %w", err)
		}
	}
	return nil
}

func recalcVolumeMetrics(tx *txn, log *zap.Logger) error {
	const query = `SELECT sv.id, COUNT(vs.id) AS total_sectors, COUNT(vs.sector_id) AS used_sectors
FROM storage_volumes sv
LEFT JOIN volume_sectors vs ON vs.volume_id=sv.id
GROUP BY sv.id`

	type volCount struct {
		ID           int64
		UsedSectors  uint64
		TotalSectors uint64
	}
	rows, err := tx.Query(query)
	if err != nil {
		return fmt.Errorf("failed to query volume metrics: %w", err)
	}
	defer rows.Close()

	var totalSectors, physicalSectors uint64
	var volumes []volCount
	for rows.Next() {
		var vol volCount
		if err := rows.Scan(&vol.ID, &vol.TotalSectors, &vol.UsedSectors); err != nil {
			return fmt.Errorf("failed to scan volume: %w", err)
		}
		volumes = append(volumes, vol)
		totalSectors += vol.TotalSectors
		physicalSectors += vol.UsedSectors
		log.Debug("calculated volume metrics", zap.Int64("id", vol.ID), zap.Uint64("used", vol.UsedSectors), zap.Uint64("total", vol.TotalSectors))
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("failed to get rows: %w", err)
	}

	stmt, err := tx.Prepare(`UPDATE storage_volumes SET used_sectors=$1, total_sectors=$2 WHERE id=$3`)
	if err != nil {
		return fmt.Errorf("failed to prepare statement: %w", err)
	}
	defer stmt.Close()

	for _, vol := range volumes {
		if _, err := stmt.Exec(vol.UsedSectors, vol.TotalSectors, vol.ID); err != nil {
			return fmt.Errorf("failed to update volume: %w", err)
		}
	}

	var tempSectors uint64
	if err := tx.QueryRow(`SELECT COUNT(*) FROM temp_storage_sector_roots`).Scan(&tempSectors); err != nil {
		return fmt.Errorf("failed to count temp sectors: %w", err)
	}

	if err := setNumericStat(tx, metricTotalSectors, totalSectors, time.Now()); err != nil {
		return fmt.Errorf("failed to set total sectors: %w", err)
	} else if err := setNumericStat(tx, metricPhysicalSectors, physicalSectors, time.Now()); err != nil {
		return fmt.Errorf("failed to set physical sectors: %w", err)
	} else if err := setNumericStat(tx, metricTempSectors, tempSectors, time.Now()); err != nil {
		return fmt.Errorf("failed to set temp sectors: %w", err)
	}
	return nil
}

func recalcWalletMetrics(tx *txn) error {
	index, err := lastScannedIndex(tx)
	if err != nil {
		return fmt.Errorf("failed to get last scanned index: %w", err)
	}

	rows, err := tx.Query(`SELECT siacoin_value, maturity_height FROM wallet_siacoin_elements`)
	if err != nil {
		return fmt.Errorf("failed to query wallet elements: %w", err)
	}
	defer rows.Close()

	var mature, immature types.Currency
	for rows.Next() {
		var value types.Currency
		var maturityHeight uint64
		if err := rows.Scan(decode(&value), &maturityHeight); err != nil {
			return fmt.Errorf("failed to scan wallet element: %w", err)
		}
		if maturityHeight <= index.Height {
			mature = mature.Add(value)
		} else {
			immature = immature.Add(value)
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("failed to iterate wallet elements: %w", err)
	}

	// Discard future buckets written using block timestamps. They would
	// otherwise shadow the repaired balance. Keep all earlier history.
	timestamp := encode(time.Now().Truncate(statInterval))
	if _, err := tx.Exec(`DELETE FROM host_stats WHERE stat IN ($1, $2) AND date_created > $3`, metricWalletBalance, metricWalletImmatureBalance, timestamp); err != nil {
		return fmt.Errorf("failed to clear future wallet metrics: %w", err)
	}
	// Write both values even if unchanged so subsequent updates have a
	// snapshot to build on instead of rewriting earlier buckets.
	if _, err := tx.Exec(`INSERT INTO host_stats (stat, stat_value, date_created) VALUES ($1, $2, $3), ($4, $5, $3)
ON CONFLICT (stat, date_created) DO UPDATE SET stat_value=EXCLUDED.stat_value`, metricWalletBalance, encode(mature), timestamp, metricWalletImmatureBalance, encode(immature)); err != nil {
		return fmt.Errorf("failed to set wallet metrics: %w", err)
	}
	return nil
}

func recalcAccountMetrics(tx *txn, timestamp time.Time) error {
	rows, err := tx.Query(`SELECT balance FROM accounts`)
	if err != nil {
		return fmt.Errorf("failed to query accounts: %w", err)
	}
	defer rows.Close()

	var count uint64
	var balance types.Currency
	for rows.Next() {
		var b types.Currency
		if err := rows.Scan(decode(&b)); err != nil {
			return fmt.Errorf("failed to scan account balance: %w", err)
		}
		count++
		balance = balance.Add(b)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("failed to iterate accounts: %w", err)
	}

	if err := setNumericStat(tx, metricActiveAccounts, count, timestamp); err != nil {
		return fmt.Errorf("failed to set active accounts metric: %w", err)
	} else if err := setCurrencyStat(tx, metricAccountBalance, balance, timestamp); err != nil {
		return fmt.Errorf("failed to set account balance metric: %w", err)
	}
	return nil
}

func recalcPricingMetrics(tx *txn, timestamp time.Time) error {
	var config settings.Settings
	err := tx.QueryRow(`SELECT contract_price, base_rpc_price, sector_access_price, storage_price, egress_price, ingress_price, collateral_multiplier
FROM host_settings`).Scan(decode(&config.ContractPrice), decode(&config.BaseRPCPrice), decode(&config.SectorAccessPrice),
		decode(&config.StoragePrice), decode(&config.EgressPrice), decode(&config.IngressPrice), &config.CollateralMultiplier)
	if errors.Is(err, sql.ErrNoRows) {
		return nil // settings have not been initialized
	} else if err != nil {
		return fmt.Errorf("failed to query pricing settings: %w", err)
	}
	return setPricingMetrics(tx, config, timestamp)
}

func recalcSectorReferences(tx *txn) error {
	_, err := tx.Exec(`
CREATE TEMP TABLE sector_ref_counts (sector_id INTEGER PRIMARY KEY, n INTEGER NOT NULL);
INSERT INTO sector_ref_counts SELECT sector_id, SUM(n) FROM (
	SELECT sector_id, COUNT(*) AS n FROM contract_sector_roots GROUP BY sector_id
	UNION ALL SELECT sector_id, COUNT(*) FROM contract_v2_sector_roots GROUP BY sector_id
	UNION ALL SELECT sector_id, COUNT(*) FROM temp_storage_sector_roots GROUP BY sector_id
) GROUP BY sector_id;
UPDATE stored_sectors SET ref_count=COALESCE((SELECT n FROM sector_ref_counts WHERE sector_id=stored_sectors.id), 0)
WHERE ref_count != COALESCE((SELECT n FROM sector_ref_counts WHERE sector_id=stored_sectors.id), 0);
DROP TABLE sector_ref_counts;`)
	if err != nil {
		return fmt.Errorf("failed to recalculate sector references: %w", err)
	}
	return nil
}

func recalcContractSectorsMetrics(tx *txn) error {
	var v1Count uint64
	err := tx.QueryRow(`SELECT COUNT(*) FROM contract_sector_roots`).Scan(&v1Count)
	if err != nil {
		return fmt.Errorf("failed to query v1 contract sector count: %w", err)
	}

	var v2Count uint64
	rows, err := tx.Query(`SELECT raw_revision FROM contracts_v2 WHERE contract_status = ?`, contracts.V2ContractStatusActive)
	if err != nil {
		return fmt.Errorf("failed to query active v2 contracts: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var fc types.V2FileContract
		if err := rows.Scan(decode(&fc)); err != nil {
			return fmt.Errorf("failed to scan v2 contract: %w", err)
		}
		v2Count += fc.Filesize / proto4.SectorSize
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("failed to iterate active v2 contracts: %w", err)
	}

	if err := setNumericStat(tx, metricContractSectors, v1Count+v2Count, time.Now()); err != nil {
		return fmt.Errorf("failed to set contract sectors metric: %w", err)
	}
	return nil
}

func recalcContractCountMetrics(tx *txn) error {
	rows, err := tx.Query(`SELECT contract_status, COUNT(*) FROM contracts GROUP BY contract_status`)
	if err != nil {
		return fmt.Errorf("failed to query contract counts: %w", err)
	}
	defer rows.Close()

	statuses := make(map[contracts.ContractStatus]uint64)
	for rows.Next() {
		var status contracts.ContractStatus
		var count uint64
		if err := rows.Scan(&status, &count); err != nil {
			return fmt.Errorf("failed to scan contract count: %w", err)
		}
		statuses[status] = count
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("failed to iterate contract counts: %w", err)
	} else if err := rows.Close(); err != nil {
		return fmt.Errorf("failed to close contract counts: %w", err)
	}

	rowsV2, err := tx.Query(`SELECT contract_status, COUNT(*) FROM contracts_v2 GROUP BY contract_status`)
	if err != nil {
		return fmt.Errorf("failed to query contract counts v2: %w", err)
	}
	defer rowsV2.Close()

	statusesV2 := make(map[contracts.V2ContractStatus]uint64)
	for rowsV2.Next() {
		var status contracts.V2ContractStatus
		var count uint64
		if err := rowsV2.Scan(&status, &count); err != nil {
			return fmt.Errorf("failed to scan contract count v2: %w", err)
		}
		statusesV2[status] = count
	}
	if err := rowsV2.Err(); err != nil {
		return fmt.Errorf("failed to iterate contract counts v2: %w", err)
	}

	active := statuses[contracts.ContractStatusActive] + statusesV2[contracts.V2ContractStatusActive]
	successful := statuses[contracts.ContractStatusSuccessful] + statusesV2[contracts.V2ContractStatusSuccessful]
	failed := statuses[contracts.ContractStatusFailed] + statusesV2[contracts.V2ContractStatusFailed]
	rejected := statuses[contracts.ContractStatusRejected] + statusesV2[contracts.V2ContractStatusRejected]

	if err := setNumericStat(tx, metricActiveContracts, active, time.Now()); err != nil {
		return fmt.Errorf("failed to set active contracts metric: %w", err)
	} else if err := setNumericStat(tx, metricSuccessfulContracts, successful, time.Now()); err != nil {
		return fmt.Errorf("failed to set successful contracts metric: %w", err)
	} else if err := setNumericStat(tx, metricFailedContracts, failed, time.Now()); err != nil {
		return fmt.Errorf("failed to set failed contracts metric: %w", err)
	} else if err := setNumericStat(tx, metricRejectedContracts, rejected, time.Now()); err != nil {
		return fmt.Errorf("failed to set rejected contracts metric: %w", err)
	} else if err := setNumericStat(tx, metricRenewedContracts, statusesV2[contracts.V2ContractStatusRenewed], time.Now()); err != nil {
		return fmt.Errorf("failed to set renewed contracts metric: %w", err)
	}
	return nil
}

func recalcContractRevenueCollateralMetrics(tx *txn, log *zap.Logger) error {
	var totalLocked types.Currency
	var totalPending, totalEarned contracts.Usage

	err := func() error {
		rows, err := tx.Query(`SELECT contract_status, locked_collateral, risked_collateral, rpc_revenue, storage_revenue, ingress_revenue, egress_revenue, account_funding, registry_read, registry_write FROM contracts WHERE contract_status IN (?, ?);`, contracts.ContractStatusActive, contracts.ContractStatusSuccessful)
		if err != nil {
			return fmt.Errorf("failed to query contracts: %w", err)
		}
		defer rows.Close()
		for rows.Next() {
			var status contracts.ContractStatus
			var lockedCollateral types.Currency
			var usage contracts.Usage

			if err := rows.Scan(&status, decode(&lockedCollateral), decode(&usage.RiskedCollateral), decode(&usage.RPCRevenue), decode(&usage.StorageRevenue), decode(&usage.IngressRevenue), decode(&usage.EgressRevenue), decode(&usage.AccountFunding), decode(&usage.RegistryRead), decode(&usage.RegistryWrite)); err != nil {
				return fmt.Errorf("failed to scan contract: %w", err)
			}

			switch status {
			case contracts.ContractStatusActive:
				totalLocked = totalLocked.Add(lockedCollateral)
				totalPending = totalPending.Add(usage)
			case contracts.ContractStatusSuccessful:
				totalEarned = totalEarned.Add(usage)
			}
		}
		return rows.Err()
	}()
	if err != nil {
		return fmt.Errorf("failed to calculate v1 metrics: %w", err)
	}

	err = func() error {
		rows, err := tx.Query(`SELECT contract_status, locked_collateral, risked_collateral, rpc_revenue, storage_revenue, ingress_revenue, egress_revenue, account_funding FROM contracts_v2 WHERE contract_status IN (?, ?, ?);`, contracts.V2ContractStatusActive, contracts.V2ContractStatusSuccessful, contracts.V2ContractStatusRenewed)
		if err != nil {
			return fmt.Errorf("failed to query contracts: %w", err)
		}
		defer rows.Close()
		for rows.Next() {
			var status contracts.V2ContractStatus
			var lockedCollateral types.Currency
			var usage contracts.Usage

			if err := rows.Scan(&status, decode(&lockedCollateral), decode(&usage.RiskedCollateral), decode(&usage.RPCRevenue), decode(&usage.StorageRevenue), decode(&usage.IngressRevenue), decode(&usage.EgressRevenue), decode(&usage.AccountFunding)); err != nil {
				return fmt.Errorf("failed to scan contract: %w", err)
			}

			switch status {
			case contracts.V2ContractStatusActive:
				totalLocked = totalLocked.Add(lockedCollateral)
				totalPending = totalPending.Add(usage)
			case contracts.V2ContractStatusSuccessful, contracts.V2ContractStatusRenewed:
				totalEarned = totalEarned.Add(usage)
			}
		}
		return rows.Err()
	}()
	if err != nil {
		return fmt.Errorf("failed to calculate v2 metrics: %w", err)
	}

	log.Debug("resetting contract metrics", zap.Stringer("lockedCollateral", totalLocked), zap.Stringer("riskedCollateral", totalPending.RiskedCollateral))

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

// CheckContractAccountFunding checks that the contract account funding table
// is correct.
func (s *Store) CheckContractAccountFunding() error {
	return s.transaction(func(tx *txn) error {
		return checkContractAccountFunding(tx, s.log)
	})
}

// RecalcContractAccountFunding recalculates the contract account funding table.
func (s *Store) RecalcContractAccountFunding() error {
	return s.writeTransaction(func(tx *txn) error {
		return recalcContractAccountFunding(tx, s.log)
	})
}

// RecalcMetrics rebuilds database-backed metrics, excluding legacy registry gauges.
func (s *Store) RecalcMetrics() error {
	return s.writeTransaction(func(tx *txn) error {
		if err := recalcContractCountMetrics(tx); err != nil {
			return err
		} else if err := recalcContractSectorsMetrics(tx); err != nil {
			return err
		} else if err := recalcContractRevenueCollateralMetrics(tx, s.log); err != nil {
			return err
		} else if err := recalcVolumeMetrics(tx, s.log); err != nil {
			return err
		} else if err := recalcWalletMetrics(tx); err != nil {
			return err
		}
		timestamp := time.Now()
		if err := recalcAccountMetrics(tx, timestamp); err != nil {
			return err
		}
		return recalcPricingMetrics(tx, timestamp)
	})
}

// RecalcSectorReferences recomputes the reference count of every stored sector
// from the contract and temp storage roots.
func (s *Store) RecalcSectorReferences() error {
	return s.writeTransaction(recalcSectorReferences)
}

// Vacuum runs the VACUUM command on the database.
func (s *Store) Vacuum() error {
	_, err := s.writerDB.Exec(`VACUUM`)
	return err
}
