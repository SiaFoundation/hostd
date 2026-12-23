package sqlite

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	proto4 "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	rhp4 "go.sia.tech/coreutils/rhp/v4"
	"go.sia.tech/hostd/v2/host/contracts"
	"go.uber.org/zap"
)

var _ contracts.ContractStore = (*Store)(nil)

// v2RootsMap identifies the sector roots stored for a single v2 contract.
type v2RootsMap struct {
	id, revision int64
}

// FirstContractHeight returns the height of the first active or pending
// contract. This is used to determine the earliest checkpoint for instant sync.
func (s *Store) FirstContractHeight() (height uint64, exists bool, err error) {
	err = s.transaction(func(tx *txn) error {
		var nullHeight sql.Null[uint64]
		const query = `SELECT MIN(negotiation_height) FROM contracts_v2 WHERE contract_status IN ($1, $2);`
		err := tx.QueryRow(query, contracts.V2ContractStatusActive, contracts.V2ContractStatusPending).Scan(&nullHeight)
		exists = nullHeight.Valid
		height = nullHeight.V
		return err
	})
	return
}

// Contracts returns a paginated list of contracts.
func (s *Store) Contracts(filter contracts.ContractFilter) (contracts []contracts.Contract, count int, err error) {
	if filter.Limit <= 0 || filter.Limit > 100 {
		filter.Limit = 100
	}

	whereClause, whereParams, err := buildContractFilter(filter)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to build where clause: %w", err)
	}

	contractQuery := fmt.Sprintf(`SELECT c.contract_id, rt.contract_id AS renewed_to, rf.contract_id AS renewed_from, c.contract_status, c.negotiation_height, c.formation_confirmed,
	COALESCE(c.revision_number=c.confirmed_revision_number, false) AS revision_confirmed, c.resolution_height, c.locked_collateral, c.rpc_revenue,
	c.storage_revenue, c.ingress_revenue, c.egress_revenue, c.account_funding, c.risked_collateral, c.raw_revision, c.host_sig, c.renter_sig
FROM contracts c
INNER JOIN contract_renters r ON (c.renter_id=r.id)
LEFT JOIN contracts rt ON (c.renewed_to=rt.id)
LEFT JOIN contracts rf ON (c.renewed_from=rf.id) %s %s LIMIT ? OFFSET ?`, whereClause, buildOrderBy(filter))

	countQuery := fmt.Sprintf(`SELECT COUNT(*) FROM contracts c
INNER JOIN contract_renters r ON (c.renter_id=r.id)
LEFT JOIN contracts rt ON (c.renewed_to=rt.id)
LEFT JOIN contracts rf ON (c.renewed_from=rf.id) %s`, whereClause)

	err = s.transaction(func(tx *txn) error {
		if err := tx.QueryRow(countQuery, whereParams...).Scan(&count); err != nil {
			return fmt.Errorf("failed to query contract count: %w", err)
		}

		rows, err := tx.Query(contractQuery, append(whereParams, filter.Limit, filter.Offset)...)
		if err != nil {
			return fmt.Errorf("failed to query contracts: %w", err)
		}
		contracts, err = collectRows(rows, scanContract)
		return err
	})
	return
}

// Contract returns the contract with the given ID.
func (s *Store) Contract(id types.FileContractID) (contract contracts.Contract, err error) {
	err = s.transaction(func(tx *txn) error {
		const query = `SELECT id FROM contracts WHERE contract_id=$1;`
		var dbID int64
		err := tx.QueryRow(query, encode(id)).Scan(&dbID)
		if errors.Is(err, sql.ErrNoRows) {
			return proto4.ErrContractNotFound
		} else if err != nil {
			return fmt.Errorf("failed to get contract id: %w", err)
		}
		contract, err = getContract(tx, dbID)
		return err
	})
	return
}

// V2ContractElement returns the latest v2 state element with the given ID.
func (s *Store) V2ContractElement(contractID types.FileContractID) (basis types.ChainIndex, ele types.V2FileContractElement, err error) {
	err = s.transaction(func(tx *txn) error {
		const query = `SELECT cs.raw_contract, cs.leaf_index, cs.merkle_proof, g.last_scanned_index AS basis
FROM contracts_v2 c
INNER JOIN contract_v2_state_elements cs ON (c.id = cs.contract_id)
CROSS JOIN global_settings g
WHERE c.contract_id=?`

		err := tx.QueryRow(query, encode(contractID)).Scan(decode(&ele.V2FileContract), decode(&ele.StateElement.LeafIndex), decode(&ele.StateElement.MerkleProof), decode(&basis))
		if errors.Is(err, sql.ErrNoRows) {
			return proto4.ErrContractNotFound
		}
		ele.ID = contractID
		return err
	})
	return
}

// V2ContractPayoutExists returns true if a renewed or unresolved contract with
// the given renter key and total payout exists.
func (s *Store) V2ContractPayoutExists(renterKey types.PublicKey, payout types.Currency) (exists bool, err error) {
	err = s.transaction(func(tx *txn) error {
		exists = false // reset in case of retry
		// renewed_to is cleared when a renewal is rejected, renewed_from isn't
		const query = `SELECT c.raw_revision
FROM contracts_v2 c
INNER JOIN contract_renters r ON (c.renter_id = r.id)
WHERE r.public_key=$1 AND (c.resolution_height IS NULL OR c.contract_status=$2
	OR EXISTS (SELECT 1 FROM contracts_v2 rn WHERE rn.renewed_from=c.id))`
		rows, err := tx.Query(query, encode(renterKey), contracts.V2ContractStatusRenewed)
		if err != nil {
			return fmt.Errorf("failed to query contracts: %w", err)
		}
		defer rows.Close()

		for rows.Next() {
			var fc types.V2FileContract
			if err := rows.Scan(decode(&fc)); err != nil {
				return fmt.Errorf("failed to scan contract: %w", err)
			}
			// revisions can't change the total payout
			if fc.RenterOutput.Value.Add(fc.HostOutput.Value).Equals(payout) {
				exists = true
				return nil
			}
		}
		return rows.Err()
	})
	return
}

// V2Contract returns the contract with the given ID.
func (s *Store) V2Contract(id types.FileContractID) (contract contracts.V2Contract, err error) {
	err = s.transaction(func(tx *txn) error {
		const query = `SELECT c.contract_id, rt.contract_id AS renewed_to, rf.contract_id AS renewed_from, c.contract_status, c.negotiation_height, c.confirmation_index,
COALESCE(c.revision_number=cs.revision_number, false) AS revision_confirmed, c.resolution_block_id, c.resolution_height, c.rpc_revenue,
c.storage_revenue, c.ingress_revenue, c.egress_revenue, c.account_funding, c.risked_collateral, c.raw_revision
FROM contracts_v2 c
LEFT JOIN contract_v2_state_elements cs ON (c.id = cs.contract_id)
LEFT JOIN contracts_v2 rt ON (c.renewed_to = rt.id)
LEFT JOIN contracts_v2 rf ON (c.renewed_from = rf.id)
WHERE c.contract_id=$1;`
		contract, err = scanV2Contract(tx.QueryRow(query, encode(id)))
		return err
	})
	return
}

// RebroadcastFormationSets returns formation sets that should be rebroadcast
func (s *Store) RebroadcastFormationSets(minNegotiationheight uint64) (rebroadcast [][]types.Transaction, err error) {
	err = s.transaction(func(tx *txn) error {
		rows, err := tx.Query(`SELECT formation_txn_set FROM contracts WHERE formation_confirmed=false AND negotiation_height > $1`, minNegotiationheight)
		if err != nil {
			return err
		}
		rebroadcast, err = collectRows(rows, func(s scanner) (formationSet []types.Transaction, err error) {
			var buf []byte
			if err = s.Scan(&buf); err != nil {
				return
			} else if err = decodeTxnSet(buf, &formationSet); err != nil {
				return nil, fmt.Errorf("failed to decode formation txn set: %w", err)
			}
			return formationSet, nil
		})
		return err
	})
	return
}

// V2Contracts returns a paginated list of v2 contracts.
func (s *Store) V2Contracts(filter contracts.V2ContractFilter) (contracts []contracts.V2Contract, count int, err error) {
	if filter.Limit <= 0 || filter.Limit > 100 {
		filter.Limit = 100
	}

	whereClause, whereParams, err := buildV2ContractFilter(filter)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to build where clause: %w", err)
	}

	contractQuery := fmt.Sprintf(`SELECT c.contract_id, rt.contract_id AS renewed_to, rf.contract_id AS renewed_from, c.contract_status, c.negotiation_height, c.confirmation_index,
COALESCE(c.revision_number=cs.revision_number, false) AS revision_confirmed, c.resolution_block_id, c.resolution_height, c.rpc_revenue,
c.storage_revenue, c.ingress_revenue, c.egress_revenue, c.account_funding, c.risked_collateral, c.raw_revision
FROM contracts_v2 c
LEFT JOIN contract_v2_state_elements cs ON (c.id = cs.contract_id)
INNER JOIN contract_renters r ON (c.renter_id=r.id)
LEFT JOIN contracts_v2 rt ON (c.renewed_to=rt.id)
LEFT JOIN contracts_v2 rf ON (c.renewed_from=rf.id) %s %s LIMIT ? OFFSET ?`, whereClause, buildV2OrderBy(filter))

	countQuery := fmt.Sprintf(`SELECT COUNT(*) FROM contracts_v2 c
INNER JOIN contract_renters r ON (c.renter_id=r.id)
LEFT JOIN contracts_v2 rt ON (c.renewed_to=rt.id)
LEFT JOIN contracts_v2 rf ON (c.renewed_from=rf.id) %s`, whereClause)

	err = s.transaction(func(tx *txn) error {
		if err := tx.QueryRow(countQuery, whereParams...).Scan(&count); err != nil {
			return fmt.Errorf("failed to query contract count: %w", err)
		}

		rows, err := tx.Query(contractQuery, append(whereParams, filter.Limit, filter.Offset)...)
		if err != nil {
			return fmt.Errorf("failed to query contracts: %w", err)
		}
		contracts, err = collectRows(rows, scanV2Contract)
		return err
	})
	return
}

// AddV2Contract adds a new contract to the database.
func (s *Store) AddV2Contract(contract contracts.V2Contract, formationSet rhp4.TransactionSet) error {
	return s.writeTransaction(func(tx *txn) error {
		if err := resetRejectedV2Contract(tx, contract.ID); err != nil {
			return fmt.Errorf("failed to reset rejected contract: %w", err)
		}

		var mapID, mapRevisionNumber int64
		err := tx.QueryRow(`INSERT INTO contract_v2_roots_map (id, revision_number) VALUES (
		(SELECT COALESCE(MAX(id), 0) + 1 FROM contract_v2_roots_map),
		0) RETURNING id, revision_number;`).Scan(&mapID, &mapRevisionNumber)
		if err != nil {
			return fmt.Errorf("failed to insert contract v2 roots map: %w", err)
		}
		_, err = insertV2Contract(tx, contract, mapID, mapRevisionNumber, formationSet)
		return err
	})
}

// RenewV2Contract adds a new v2 contract to the database and sets the old
// contract's renewed_from field. The new contract inherits the old contract's
// sector roots. The status of the old contract should continue to be active
// until the renewal is confirmed
func (s *Store) RenewV2Contract(renewal contracts.V2Contract, renewalSet rhp4.TransactionSet, renewedID types.FileContractID) error {
	return s.writeTransaction(func(tx *txn) error {
		if err := resetRejectedV2Contract(tx, renewal.ID); err != nil {
			return fmt.Errorf("failed to reset rejected contract: %w", err)
		}

		// get the old contract's database ID, roots map ID, and roots map revision number
		var clearedDBID, clearedMapID, clearedRevisionNumber int64
		err := tx.QueryRow(`SELECT id, contract_v2_roots_map_id, contract_v2_roots_map_revision_number FROM contracts_v2 WHERE contract_id=$1;`, encode(renewedID)).Scan(&clearedDBID, &clearedMapID, &clearedRevisionNumber)
		if err != nil {
			return fmt.Errorf("failed to get renewed contract: %w", err)
		}

		renewedMapID := clearedMapID
		renewedRevisionNumber := clearedRevisionNumber + 1
		_, err = tx.Exec(`INSERT INTO contract_v2_roots_map (id, revision_number) VALUES ($1, $2);`, renewedMapID, renewedRevisionNumber)
		if err != nil {
			return fmt.Errorf("failed to insert contract v2 roots map: %w", err)
		}

		// add the new contract
		renewedDBID, err := insertV2Contract(tx, renewal, renewedMapID, renewedRevisionNumber, renewalSet)
		if err != nil {
			return fmt.Errorf("failed to insert renewed contract: %w", err)
		}

		_, err = updateResolvedV2Contract(tx, renewedID, renewedDBID)
		if err != nil {
			return fmt.Errorf("failed to resolve existing contract: %w", err)
		}

		// update the renewed_from field
		err = tx.QueryRow(`UPDATE contracts_v2 SET renewed_from=$1 WHERE id=$2 RETURNING id;`, clearedDBID, renewedDBID).Scan(&renewedDBID)
		if err != nil {
			return fmt.Errorf("failed to update renewed contract: %w", err)
		}
		return nil
	})
}

// AddContract adds a new contract to the database.
func (s *Store) AddContract(revision contracts.SignedRevision, formationSet []types.Transaction, lockedCollateral types.Currency, initialUsage contracts.Usage, negotiationHeight uint64) error {
	return s.writeTransaction(func(tx *txn) error {
		_, err := insertContract(tx, revision, formationSet, lockedCollateral, initialUsage, negotiationHeight)
		if err != nil {
			return fmt.Errorf("failed to add contract: %w", err)
		}
		return nil
	})
}

// RenewContract adds a new contract to the database and sets the old
// contract's renewed_from field. The old contract's sector roots are
// copied to the new contract.
func (s *Store) RenewContract(renewal contracts.SignedRevision, clearing contracts.SignedRevision, renewalTxnSet []types.Transaction, lockedCollateral types.Currency, clearingUsage, renewalUsage contracts.Usage, negotiationHeight uint64) error {
	return s.writeTransaction(func(tx *txn) error {
		// add the new contract
		renewedDBID, err := insertContract(tx, renewal, renewalTxnSet, lockedCollateral, renewalUsage, negotiationHeight)
		if err != nil {
			return fmt.Errorf("failed to insert renewed contract: %w", err)
		}

		clearedDBID, err := clearContract(tx, clearing, renewedDBID, clearingUsage)
		if err != nil {
			return fmt.Errorf("failed to clear contract: %w", err)
		}

		err = tx.QueryRow(`UPDATE contracts SET renewed_from=$1 WHERE id=$2 RETURNING id;`, clearedDBID, renewedDBID).Scan(&renewedDBID)
		if err != nil {
			return fmt.Errorf("failed to update renewed contract: %w", err)
		}

		// move the sector roots from the old contract to the new contract
		_, err = tx.Exec(`UPDATE contract_sector_roots SET contract_id=$1 WHERE contract_id=$2`, renewedDBID, clearedDBID)
		if err != nil {
			return fmt.Errorf("failed to copy sector roots: %w", err)
		}
		return nil
	})
}

func incrementV2ContractUsage(tx *txn, dbID int64, usage proto4.Usage) error {
	const query = `SELECT rpc_revenue, storage_revenue, ingress_revenue, egress_revenue, account_funding, risked_collateral FROM contracts_v2 WHERE id=$1;`
	var existing proto4.Usage
	err := tx.QueryRow(query, dbID).Scan(
		decode(&existing.RPC),
		decode(&existing.Storage),
		decode(&existing.Ingress),
		decode(&existing.Egress),
		decode(&existing.AccountFunding),
		decode(&existing.RiskedCollateral))
	if err != nil {
		return fmt.Errorf("failed to get existing revenue: %w", err)
	}

	total := existing.Add(usage)
	if total == existing {
		return nil
	}

	var updatedID int64
	err = tx.QueryRow(`UPDATE contracts_v2 SET (rpc_revenue, storage_revenue, ingress_revenue, egress_revenue, account_funding, risked_collateral) = ($1, $2, $3, $4, $5, $6) WHERE id=$7 RETURNING id;`,
		encode(total.RPC),
		encode(total.Storage),
		encode(total.Ingress),
		encode(total.Egress),
		encode(total.AccountFunding),
		encode(total.RiskedCollateral),
		dbID).Scan(&updatedID)
	if err != nil {
		return fmt.Errorf("failed to update contract revenue: %w", err)
	}
	return nil
}

// ReviseV2Contract atomically updates a contract's revision and sectors
func (s *Store) ReviseV2Contract(id types.FileContractID, revision types.V2FileContract, oldRoots, newRoots []types.Hash256, usage proto4.Usage) error {
	return s.writeTransaction(func(tx *txn) error {
		contractDBID, err := reviseV2Contract(tx, id, revision, usage)
		if err != nil {
			return fmt.Errorf("failed to revise contract: %w", err)
		} else if err := updateV2ContractSectors(tx, contractDBID, oldRoots, newRoots); err != nil {
			return fmt.Errorf("failed to update contract sectors: %w", err)
		}
		return nil
	})
}

// ReviseContract atomically updates a contract's revision and sectors
func (s *Store) ReviseContract(revision contracts.SignedRevision, oldRoots, newRoots []types.Hash256, usage contracts.Usage) error {
	return s.writeTransaction(func(tx *txn) error {
		// revise the contract
		contractID, err := reviseContract(tx, revision, usage)
		if err != nil {
			return fmt.Errorf("failed to revise contract: %w", err)
		} else if err := updateContractSectors(tx, contractID, oldRoots, newRoots); err != nil {
			return fmt.Errorf("failed to update contract sectors: %w", err)
		}
		return nil
	})
}

// V2SectorRoots returns the sector roots of all v2 contracts that have not
// been rejected and are either unresolved or were resolved at or after
// minHeight.
func (s *Store) V2SectorRoots(minHeight uint64) (roots map[types.FileContractID][]types.Hash256, err error) {
	err = s.transaction(func(tx *txn) error {
		const contractsQuery = `SELECT contract_id, raw_revision, contract_v2_roots_map_id, contract_v2_roots_map_revision_number FROM contracts_v2
WHERE contract_status <> $1 AND (resolution_height IS NULL OR last_status_update_height >= $2);`
		rows, err := tx.Query(contractsQuery, contracts.V2ContractStatusRejected, minHeight)
		if err != nil {
			return err
		}

		type contractRef struct {
			id        types.FileContractID
			sectors   uint64
			mapID     int64
			mapRevNum int64
		}
		contracts, err := collectRows(rows, func(s scanner) (ref contractRef, err error) {
			var fc types.V2FileContract
			if err = s.Scan(decode(&ref.id), decode(&fc), &ref.mapID, &ref.mapRevNum); err != nil {
				return
			}
			ref.sectors = fc.Filesize / proto4.SectorSize
			return ref, nil
		})
		if err != nil {
			return err
		}

		roots = make(map[types.FileContractID][]types.Hash256)
		for _, ref := range contracts {
			roots[ref.id], err = v2ContractRoots(tx, ref.mapID, ref.mapRevNum, ref.sectors)
			if err != nil {
				return fmt.Errorf("failed to get roots for contract %v: %w", ref.id, err)
			}
		}
		return nil
	})
	return
}

// ContractActions returns the contract lifecycle actions for the given index.
func (s *Store) ContractActions(index types.ChainIndex, revisionBroadcastHeight uint64) (actions contracts.LifecycleActions, err error) {
	err = s.transaction(func(tx *txn) error {
		actions.Basis, err = getProofBasis(tx)
		if err != nil {
			return fmt.Errorf("failed to get proof basis: %w", err)
		}

		actions.RebroadcastV2Formation, err = rebroadcastV2Contracts(tx)
		if err != nil {
			return fmt.Errorf("failed to get v2 formation broadcast actions: %w", err)
		}

		actions.BroadcastV2Revision, err = broadcastV2Revision(tx, index, revisionBroadcastHeight)
		if err != nil {
			return fmt.Errorf("failed to get v2 revision broadcast actions: %w", err)
		}

		actions.BroadcastV2Proof, err = proofV2Contracts(tx, index, s.log.Named("proofV2Contracts"))
		if err != nil {
			return fmt.Errorf("failed to get v2 proof broadcast actions: %w", err)
		}
		actions.BroadcastV2Expiration, err = expireV2Contracts(tx, index)
		if err != nil {
			return fmt.Errorf("failed to get v2 expiration broadcast actions: %w", err)
		}
		return nil
	})
	return
}

// ExpireV2ContractSectorsAtTip expires all sectors that are no longer covered by
// an active contract as of the last scanned index, minus the reorg buffer.
func (s *Store) ExpireV2ContractSectorsAtTip(ctx context.Context) error {
	log := s.log.Named("ExpireV2ContractSectors")
	maps, height, err := s.expiredV2RootsMaps()
	if err != nil {
		return fmt.Errorf("failed to get expired contracts: %w", err)
	}
	// delete in batches to avoid holding a lock on the database for too long
	var batch int
	for _, m := range maps {
		after := int64(-1)
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			var ids []int64
			ids, after, err = s.prunableV2SectorRoots(m, after, height)
			if err != nil {
				return fmt.Errorf("failed to query prunable sectors: %w", err)
			} else if len(ids) == 0 {
				break
			}
			expired, err := s.deletePrunableV2SectorRoots(ids, height)
			if err != nil {
				return fmt.Errorf("failed to prune sectors: %w", err)
			}
			log.Debug("removed sectors", zap.Int64("expired", expired), zap.Int("batch", batch))
			batch++
			if len(ids) < sqlSectorBatchSize {
				break
			}
			jitterSleep(50 * time.Millisecond) // allow other transactions to run
		}
	}
	return nil
}

// expiredV2RootsMaps returns the roots maps of all expired v2 contracts and the
// height below which resolved contracts are considered expired.
func (s *Store) expiredV2RootsMaps() (maps []v2RootsMap, height uint64, err error) {
	err = s.transaction(func(tx *txn) error {
		index, err := lastScannedIndex(tx)
		if err != nil {
			return fmt.Errorf("failed to get last scanned index: %w", err)
		} else if index.Height < contracts.ReorgBuffer {
			return nil
		}
		height = index.Height - contracts.ReorgBuffer
		rows, err := tx.Query(`SELECT DISTINCT c.contract_v2_roots_map_id, c.contract_v2_roots_map_revision_number FROM contracts_v2 c
WHERE (c.resolution_height < $1 OR c.contract_status = $2) AND EXISTS (
	SELECT 1 FROM contract_v2_sector_roots csr
	WHERE csr.contract_v2_roots_map_id = c.contract_v2_roots_map_id
	AND csr.contract_v2_roots_map_revision_number = c.contract_v2_roots_map_revision_number
)`, height, contracts.V2ContractStatusRejected)
		if err != nil {
			return err
		}
		maps, err = collectRows(rows, func(s scanner) (m v2RootsMap, err error) {
			err = s.Scan(&m.id, &m.revision)
			return
		})
		return err
	})
	return
}

// ExpiredV2Contracts returns the IDs of v2 contracts that were rejected or
// resolved at a height in [minHeight, maxHeight).
func (s *Store) ExpiredV2Contracts(minHeight, maxHeight uint64) (ids []types.FileContractID, err error) {
	err = s.transaction(func(tx *txn) error {
		const query = `SELECT contract_id FROM contracts_v2
WHERE contract_status IN ($1, $2, $3, $4) AND last_status_update_height >= $5 AND last_status_update_height < $6`
		rows, err := tx.Query(query, contracts.V2ContractStatusRejected, contracts.V2ContractStatusSuccessful, contracts.V2ContractStatusFailed, contracts.V2ContractStatusRenewed, minHeight, maxHeight)
		if err != nil {
			return fmt.Errorf("failed to query contracts: %w", err)
		}
		ids, err = collectRows(rows, func(s scanner) (id types.FileContractID, err error) {
			err = s.Scan(decode(&id))
			return id, err
		})
		return err
	})
	return
}

func getContract(tx *txn, contractID int64) (contracts.Contract, error) {
	const query = `SELECT c.contract_id, rt.contract_id AS renewed_to, rf.contract_id AS renewed_from, c.contract_status, c.negotiation_height, c.formation_confirmed,
	COALESCE(c.revision_number=c.confirmed_revision_number, false) AS revision_confirmed, c.resolution_height, c.locked_collateral, c.rpc_revenue,
	c.storage_revenue, c.ingress_revenue, c.egress_revenue, c.account_funding, c.risked_collateral, c.raw_revision, c.host_sig, c.renter_sig
	FROM contracts c
	LEFT JOIN contracts rt ON (c.renewed_to = rt.id)
	LEFT JOIN contracts rf ON (c.renewed_from = rf.id)
	WHERE c.id=$1;`
	row := tx.QueryRow(query, contractID)
	contract, err := scanContract(row)
	if errors.Is(err, sql.ErrNoRows) {
		err = proto4.ErrContractNotFound
	}
	return contract, err
}

// prunableV2RootPredicate matches roots (csr) of an expired contract that are no
// longer needed by its renewals. $1 is the expiry height, $2 the rejected status.
//
// A root is prunable if either
//   - no live contract at a higher revision covers its index
//   - it was replaced at a higher revision and no live contract at an
//     intermediate revision still resolves it
const prunableV2RootPredicate = `(NOT EXISTS (
	SELECT 1 FROM contracts_v2 c2
	WHERE c2.contract_v2_roots_map_id = csr.contract_v2_roots_map_id
	AND c2.contract_v2_roots_map_revision_number > csr.contract_v2_roots_map_revision_number
	AND (c2.resolution_height IS NULL OR c2.resolution_height >= $1)
	AND c2.contract_status != $2
	AND csr.root_index < c2.sector_count
) OR EXISTS (
	SELECT 1 FROM contract_v2_sector_roots csr2
	WHERE csr2.contract_v2_roots_map_id = csr.contract_v2_roots_map_id
	AND csr2.contract_v2_roots_map_revision_number > csr.contract_v2_roots_map_revision_number
	AND csr2.root_index = csr.root_index
	AND NOT EXISTS (
		SELECT 1 FROM contracts_v2 live
		WHERE live.contract_v2_roots_map_id = csr.contract_v2_roots_map_id
		AND live.contract_v2_roots_map_revision_number > csr.contract_v2_roots_map_revision_number
		AND live.contract_v2_roots_map_revision_number < csr2.contract_v2_roots_map_revision_number
		AND (live.resolution_height IS NULL OR live.resolution_height >= $1)
		AND live.contract_status != $2
		AND csr.root_index < live.sector_count
	)
))`

// prunableV2SectorRoots returns the IDs of up to sqlSectorBatchSize prunable
// roots with an index greater than after and the highest index returned. The
// search is slow, so it must not run on the write connection.
func (s *Store) prunableV2SectorRoots(m v2RootsMap, after int64, height uint64) (ids []int64, last int64, err error) {
	const query = `SELECT csr.id, csr.root_index FROM contract_v2_sector_roots csr
WHERE ` + prunableV2RootPredicate + `
AND csr.contract_v2_roots_map_id = $3 AND csr.contract_v2_roots_map_revision_number = $4 AND csr.root_index > $5
ORDER BY csr.root_index ASC
LIMIT $6`
	err = s.transaction(func(tx *txn) error {
		rows, err := tx.Query(query, height, contracts.V2ContractStatusRejected, m.id, m.revision, after, sqlSectorBatchSize)
		if err != nil {
			return err
		}
		ids, err = collectRows(rows, func(s scanner) (id int64, err error) {
			err = s.Scan(&id, &last)
			return
		})
		return err
	})
	return
}

// deletePrunableV2SectorRoots deletes the roots with the given IDs. Roots that
// are no longer prunable, e.g. due to a reorg, are skipped.
func (s *Store) deletePrunableV2SectorRoots(ids []int64, height uint64) (deleted int64, err error) {
	query := `DELETE FROM contract_v2_sector_roots AS csr
WHERE EXISTS (
	SELECT 1 FROM contracts_v2 c
	WHERE c.contract_v2_roots_map_id = csr.contract_v2_roots_map_id
	AND c.contract_v2_roots_map_revision_number = csr.contract_v2_roots_map_revision_number
	AND (c.resolution_height < $1 OR c.contract_status = $2)
) AND ` + prunableV2RootPredicate + `
AND csr.id IN (` + queryPlaceHolders(len(ids)) + `)`
	err = s.writeTransaction(func(tx *txn) error {
		// the tip may have moved backward since height was computed
		index, err := lastScannedIndex(tx)
		if err != nil {
			return fmt.Errorf("failed to get last scanned index: %w", err)
		} else if index.Height < contracts.ReorgBuffer {
			return nil
		}
		height := min(height, index.Height-contracts.ReorgBuffer)
		args := append([]any{height, contracts.V2ContractStatusRejected}, queryArgs(ids)...)
		res, err := tx.Exec(query, args...)
		if err != nil {
			return err
		}
		deleted, err = res.RowsAffected()
		return err
	})
	return
}

// updateResolvedV2Contract clears a contract and returns its ID
func updateResolvedV2Contract(tx *txn, contractID types.FileContractID, renewedDBID int64) (dbID int64, err error) {
	const clearQuery = `UPDATE contracts_v2 SET renewed_to=$1 WHERE contract_id=$2 RETURNING id;`
	err = tx.QueryRow(clearQuery,
		renewedDBID,
		encode(contractID),
	).Scan(&dbID)
	return
}

// clearContract clears a contract and returns its ID
func clearContract(tx *txn, revision contracts.SignedRevision, renewedDBID int64, usage contracts.Usage) (dbID int64, err error) {
	// update the existing contract
	const clearQuery = `UPDATE contracts SET (renewed_to, revision_number, host_sig, renter_sig, raw_revision) = ($1, $2, $3, $4, $5) WHERE contract_id=$6 RETURNING id;`
	err = tx.QueryRow(clearQuery,
		renewedDBID,
		encode(revision.Revision.RevisionNumber),
		encode(revision.HostSignature),
		encode(revision.RenterSignature),
		encode(revision.Revision),
		encode(revision.Revision.ParentID),
	).Scan(&dbID)
	if err != nil {
		return 0, fmt.Errorf("failed to update contract %q: %w", revision.Revision.ParentID, err)
	} else if err := updateContractUsage(tx, dbID, types.ZeroCurrency, usage); err != nil {
		return 0, fmt.Errorf("failed to update usage: %w", err)
	}
	return
}

// reviseContract revises a contract and returns its ID
func reviseContract(tx *txn, revision contracts.SignedRevision, usage contracts.Usage) (int64, error) {
	var contractID int64
	err := tx.QueryRow(`UPDATE contracts SET (revision_number, raw_revision, host_sig, renter_sig) = ($1, $2, $3, $4) WHERE contract_id=$6 RETURNING id;`,
		encode(revision.Revision.RevisionNumber),
		encode(revision.Revision),
		encode(revision.HostSignature),
		encode(revision.RenterSignature),
		encode(revision.Revision.ParentID),
	).Scan(&contractID)
	if err != nil {
		return 0, fmt.Errorf("failed to update contract: %w", err)
	} else if err := updateContractUsage(tx, contractID, types.ZeroCurrency, usage); err != nil {
		return 0, fmt.Errorf("failed to update contract usage: %w", err)
	}
	return contractID, nil
}

func updateContractUsage(tx *txn, contractID int64, lockedCollateral types.Currency, usage contracts.Usage) error {
	if err := incrementContractUsage(tx, contractID, usage); err != nil {
		return fmt.Errorf("failed to update contract usage: %w", err)
	}

	var status contracts.ContractStatus
	err := tx.QueryRow(`SELECT contract_status FROM contracts WHERE id=$1`, contractID).Scan(&status)
	if err != nil {
		return fmt.Errorf("failed to get contract status: %w", err)
	}

	switch status {
	case contracts.ContractStatusActive:
		incrementCurrencyStat, done, err := incrementCurrencyStatStmt(tx)
		if err != nil {
			return fmt.Errorf("failed to prepare increment currency stat statement: %w", err)
		}
		defer done()

		if err := updatePotentialRevenueMetrics(usage, false, incrementCurrencyStat); err != nil {
			return fmt.Errorf("failed to update potential revenue: %w", err)
		} else if err := updateCollateralMetrics(lockedCollateral, usage.RiskedCollateral, false, incrementCurrencyStat); err != nil {
			return fmt.Errorf("failed to update collateral metrics: %w", err)
		}
	case contracts.ContractStatusSuccessful:
		incrementCurrencyStat, done, err := incrementCurrencyStatStmt(tx)
		if err != nil {
			return fmt.Errorf("failed to prepare increment currency stat statement: %w", err)
		}
		defer done()

		if err := updateEarnedRevenueMetrics(usage, false, incrementCurrencyStat); err != nil {
			return fmt.Errorf("failed to update potential revenue: %w", err)
		}
	}
	return nil
}

func rebroadcastV2Contracts(tx *txn) (rebroadcast []rhp4.TransactionSet, err error) {
	rows, err := tx.Query(`SELECT formation_txn_set, formation_txn_set_basis FROM contracts_v2 WHERE confirmation_index IS NULL AND contract_status <> ?`, contracts.V2ContractStatusRejected)
	if err != nil {
		return nil, err
	}
	return collectRows(rows, func(s scanner) (formationSet rhp4.TransactionSet, err error) {
		var buf []byte
		if err = s.Scan(&buf, decode(&formationSet.Basis)); err != nil {
			return
		}
		dec := types.NewBufDecoder(buf)
		types.DecodeSlice(dec, &formationSet.Transactions)
		if err = dec.Err(); err != nil {
			return rhp4.TransactionSet{}, fmt.Errorf("failed to decode formation txn set: %w", err)
		}
		return formationSet, nil
	})
}

func broadcastV2Revision(tx *txn, index types.ChainIndex, revisionBroadcastHeight uint64) (revisions []types.V2FileContractRevision, err error) {
	const query = `SELECT c.raw_revision, c.contract_id, cs.leaf_index, cs.merkle_proof, cs.raw_contract
	FROM contracts_v2 c
	INNER JOIN contract_v2_state_elements cs ON (c.id = cs.contract_id)
	WHERE c.confirmation_index IS NOT NULL AND c.resolution_block_id IS NULL AND cs.revision_number != c.revision_number AND c.proof_height BETWEEN ? AND ?`

	rows, err := tx.Query(query, index.Height, revisionBroadcastHeight)
	if err != nil {
		return nil, err
	}
	return collectRows(rows, func(s scanner) (rev types.V2FileContractRevision, err error) {
		err = s.Scan(decode(&rev.Revision),
			decode(&rev.Parent.ID),
			decode(&rev.Parent.StateElement.LeafIndex),
			decode(&rev.Parent.StateElement.MerkleProof),
			decode(&rev.Parent.V2FileContract))
		return rev, err
	})
}

func proofV2Contracts(tx *txn, index types.ChainIndex, log *zap.Logger) (elements []contracts.V2ProofElement, err error) {
	const query = `SELECT c.contract_id, cs.raw_contract, cs.leaf_index, cs.merkle_proof
	FROM contracts_v2 c
	INNER JOIN contract_v2_state_elements cs ON (c.id = cs.contract_id)
	WHERE c.confirmation_index IS NOT NULL AND c.resolution_block_id IS NULL AND c.proof_height <= $1 AND c.expiration_height > $1`

	rows, err := tx.Query(query, index.Height)
	if err != nil {
		return nil, err
	}
	elements, err = collectRows(rows, func(s scanner) (element contracts.V2ProofElement, err error) {
		fce := &element.V2FileContractElement
		err = s.Scan(decode(&fce.ID), decode(&fce.V2FileContract), decode(&fce.StateElement.LeafIndex), decode(&fce.StateElement.MerkleProof))
		return element, err
	})
	if err != nil {
		return nil, err
	}

	stmt, err := tx.Prepare(`SELECT id, height, leaf_index, merkle_proof FROM contracts_v2_chain_index_elements WHERE height=$1`)
	if err != nil {
		return nil, fmt.Errorf("failed to prepare chain index element statement: %w", err)
	}
	defer stmt.Close()

	for i := range elements {
		proofHeight := elements[i].V2FileContractElement.V2FileContract.ProofHeight
		err := stmt.QueryRow(proofHeight).Scan(
			decode(&elements[i].ChainIndexElement.ChainIndex.ID),
			&elements[i].ChainIndexElement.ChainIndex.Height,
			decode(&elements[i].ChainIndexElement.StateElement.LeafIndex),
			decode(&elements[i].ChainIndexElement.StateElement.MerkleProof),
		)
		if errors.Is(err, sql.ErrNoRows) {
			// should not happen, but safer to ignore the error than fail every contract
			log.Error("missing chain index element for contract", zap.String("contractID", elements[i].V2FileContractElement.ID.String()), zap.Uint64("proofHeight", proofHeight))
			continue
		} else if err != nil {
			return nil, fmt.Errorf("failed to get chain index element: %w", err)
		}
		elements[i].ChainIndexElement.ID = elements[i].ChainIndexElement.ChainIndex.ID
	}

	return
}

func expireV2Contracts(tx *txn, index types.ChainIndex) (elements []types.V2FileContractElement, err error) {
	const query = `SELECT c.contract_id, cs.raw_contract, cs.leaf_index, cs.merkle_proof
	FROM contracts_v2 c
	INNER JOIN contract_v2_state_elements cs ON (c.id = cs.contract_id)
	WHERE c.resolution_block_id IS NULL AND c.expiration_height <= $1`

	rows, err := tx.Query(query, index.Height)
	if err != nil {
		return nil, err
	}
	return collectRows(rows, func(s scanner) (fce types.V2FileContractElement, err error) {
		err = s.Scan(decode(&fce.ID), decode(&fce.V2FileContract), decode(&fce.StateElement.LeafIndex), decode(&fce.StateElement.MerkleProof))
		return fce, err
	})
}

func incrementContractUsage(tx *txn, dbID int64, usage contracts.Usage) error {
	const query = `SELECT rpc_revenue, storage_revenue, ingress_revenue, egress_revenue, account_funding, risked_collateral FROM contracts WHERE id=$1;`
	var total contracts.Usage
	err := tx.QueryRow(query, dbID).Scan(
		decode(&total.RPCRevenue),
		decode(&total.StorageRevenue),
		decode(&total.IngressRevenue),
		decode(&total.EgressRevenue),
		decode(&total.AccountFunding),
		decode(&total.RiskedCollateral))
	if err != nil {
		return fmt.Errorf("failed to get existing revenue: %w", err)
	}
	total = total.Add(usage)
	var updatedID int64
	err = tx.QueryRow(`UPDATE contracts SET (rpc_revenue, storage_revenue, ingress_revenue, egress_revenue, account_funding, risked_collateral) = ($1, $2, $3, $4, $5, $6) WHERE id=$7 RETURNING id;`,
		encode(total.RPCRevenue),
		encode(total.StorageRevenue),
		encode(total.IngressRevenue),
		encode(total.EgressRevenue),
		encode(total.AccountFunding),
		encode(total.RiskedCollateral),
		dbID).Scan(&updatedID)
	if err != nil {
		return fmt.Errorf("failed to update contract revenue: %w", err)
	}
	return nil
}

func renterDBID(tx *txn, renterKey types.PublicKey) (int64, error) {
	var dbID int64
	err := tx.QueryRow(`SELECT id FROM contract_renters WHERE public_key=$1;`, encode(renterKey)).Scan(&dbID)
	if err == nil {
		return dbID, nil
	} else if !errors.Is(err, sql.ErrNoRows) {
		return 0, fmt.Errorf("failed to get renter: %w", err)
	}
	err = tx.QueryRow(`INSERT INTO contract_renters (public_key) VALUES ($1) RETURNING id;`, encode(renterKey)).Scan(&dbID)
	return dbID, err
}

func insertContract(tx *txn, revision contracts.SignedRevision, formationSet []types.Transaction, lockedCollateral types.Currency, initialUsage contracts.Usage, negotiationHeight uint64) (dbID int64, err error) {
	const query = `INSERT INTO contracts (contract_id, renter_id, locked_collateral, rpc_revenue, storage_revenue, ingress_revenue,
egress_revenue, registry_read, registry_write, account_funding, risked_collateral, revision_number, negotiation_height, window_start, window_end, formation_txn_set,
raw_revision, host_sig, renter_sig, confirmed_revision_number, contract_status, formation_confirmed) VALUES
 ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, false) RETURNING id;`
	renterID, err := renterDBID(tx, revision.RenterKey())
	if err != nil {
		return 0, fmt.Errorf("failed to get renter id: %w", err)
	}
	err = tx.QueryRow(query,
		encode(revision.Revision.ParentID),
		renterID,
		encode(lockedCollateral),
		encode(initialUsage.RPCRevenue),
		encode(initialUsage.StorageRevenue),
		encode(initialUsage.IngressRevenue),
		encode(initialUsage.EgressRevenue),
		encode(initialUsage.RegistryRead),
		encode(initialUsage.RegistryWrite),
		encode(initialUsage.AccountFunding),
		encode(initialUsage.RiskedCollateral),
		encode(revision.Revision.RevisionNumber),
		negotiationHeight,             // stored as int64 for queries, should never overflow
		revision.Revision.WindowStart, // stored as int64 for queries, should never overflow
		revision.Revision.WindowEnd,   // stored as int64 for queries, should never overflow
		encodeTxnSet(formationSet),
		encode(revision.Revision),
		encode(revision.HostSignature),
		encode(revision.RenterSignature),
		encode(0), // confirmed_revision_number
		contracts.ContractStatusPending,
	).Scan(&dbID)
	if err != nil {
		return 0, fmt.Errorf("failed to insert contract: %w", err)
	}
	return
}

// resetRejectedV2Contract is a helper that checks if a contract
// already exists and is rejected.
//
// If the contract exists, and its contract_status is rejected the
// existing contract and metrics will be reset so the new contract
// can be inserted and returns (nil).
//
// If the contract exists, and its contract_status is not rejected,
// [contracts.ErrContractExists] will be returned.
//
// If the contract does not exist, this is a no-op and returns (nil).

func resetRejectedV2Contract(tx *txn, contractID types.FileContractID) error {
	var dbID int64
	var status contracts.V2ContractStatus
	var contractMapID, contractMapRevisionNumber int64
	err := tx.QueryRow(`SELECT id, contract_status, contract_v2_roots_map_id, contract_v2_roots_map_revision_number FROM contracts_v2 WHERE contract_id=$1;`, encode(contractID)).Scan(&dbID, &status, &contractMapID, &contractMapRevisionNumber)
	if errors.Is(err, sql.ErrNoRows) {
		return nil // contract does not exist
	} else if err != nil {
		return fmt.Errorf("failed to check contract existence: %w", err)
	}

	if status != contracts.V2ContractStatusRejected {
		return contracts.ErrContractExists
	}

	incrementNumericStat, done, err := incrementNumericStatStmt(tx)
	if err != nil {
		return fmt.Errorf("failed to increment contract stats: %w", err)
	}
	defer done()

	// cleanup sector references for rejected contracts
	// note: this should already be handled, but there is a small race where
	// not all of the sectors may be cleaned up before the renter tries to
	// renew. Instead of failing, it is preferred to clean up the remaining roots.
	_, err = tx.Exec(`DELETE FROM contract_v2_sector_roots WHERE contract_v2_roots_map_id=$1 AND contract_v2_roots_map_revision_number=$2;`, contractMapID, contractMapRevisionNumber)
	if err != nil {
		return fmt.Errorf("failed to delete rejected contract sectors: %w", err)
	}

	if _, err = tx.Exec(`DELETE FROM contracts_v2 WHERE id=$1;`, dbID); err != nil {
		return fmt.Errorf("failed to delete rejected contract: %w", err)
	} else if _, err = tx.Exec(`DELETE FROM contract_v2_roots_map WHERE id=$1 AND revision_number=$2;`, contractMapID, contractMapRevisionNumber); err != nil {
		return fmt.Errorf("failed to delete rejected contract roots map: %w", err)
	}

	if err := incrementNumericStat(metricRejectedContracts, -1, time.Now()); err != nil {
		return fmt.Errorf("failed to update rejected contracts metric: %w", err)
	}
	return nil
}

func v2ContractRoots(tx *txn, contractMapID, contractMapRevision int64, maxSectors uint64) (roots []types.Hash256, err error) {
	// sector_root is a bare column not in GROUP BY, but SQLite guarantees it
	// comes from the row with the maximum revision_number per root_index.
	// See https://www.sqlite.org/lang_select.html#bare_columns_in_an_aggregate_query
	const rootsQuery = `SELECT sector_root FROM (
    SELECT s.sector_root, cr.root_index, MAX(cr.contract_v2_roots_map_revision_number)
    FROM contract_v2_sector_roots cr
    INNER JOIN stored_sectors s ON (cr.sector_id = s.id)
    WHERE cr.contract_v2_roots_map_id = $1
    AND cr.contract_v2_roots_map_revision_number <= $2
    AND cr.root_index < $3
    GROUP BY cr.root_index)
	ORDER BY root_index ASC;`

	rows, err := tx.Query(rootsQuery, contractMapID, contractMapRevision, maxSectors)
	if err != nil {
		return nil, fmt.Errorf("failed to query roots for map %v: %w", contractMapID, err)
	}
	return collectRows(rows, func(s scanner) (root types.Hash256, err error) {
		err = s.Scan(decode(&root))
		return root, err
	})
}

func lastScannedIndex(tx *txn) (index types.ChainIndex, err error) {
	err = tx.QueryRow(`SELECT last_scanned_index FROM global_settings`).Scan(decodeNullable(&index))
	return
}

func insertV2Contract(tx *txn, contract contracts.V2Contract, mapID, mapRevisionNumber int64, formationSet rhp4.TransactionSet) (dbID int64, err error) {
	const query = `INSERT INTO contracts_v2 (contract_id, renter_id, locked_collateral, rpc_revenue, storage_revenue, ingress_revenue,
egress_revenue, account_funding, risked_collateral, revision_number, negotiation_height, proof_height, expiration_height, formation_txn_set,
formation_txn_set_basis, raw_revision, contract_status, sector_count, contract_v2_roots_map_id, contract_v2_roots_map_revision_number,
last_status_update_height, last_status_update_block_id) VALUES
 ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22) RETURNING id;`

	renterID, err := renterDBID(tx, contract.RenterPublicKey)
	if err != nil {
		return 0, fmt.Errorf("failed to get renter id: %w", err)
	}

	index, err := lastScannedIndex(tx)
	if err != nil {
		return 0, fmt.Errorf("failed to get last scanned index: %w", err)
	}

	err = tx.QueryRow(query,
		encode(contract.ID),
		renterID,
		encode(contract.V2FileContract.TotalCollateral),
		encode(contract.Usage.RPC),
		encode(contract.Usage.Storage),
		encode(contract.Usage.Ingress),
		encode(contract.Usage.Egress),
		encode(contract.Usage.AccountFunding),
		encode(contract.Usage.RiskedCollateral),
		encode(contract.RevisionNumber),
		contract.NegotiationHeight,          // stored as int64 for queries, should never overflow
		contract.V2FileContract.ProofHeight, // stored as int64 for queries, should never overflow
		contract.ExpirationHeight,           // stored as int64 for queries, should never overflow
		encodeSlice(formationSet.Transactions),
		encode(formationSet.Basis),
		encode(contract.V2FileContract),
		contracts.V2ContractStatusPending,
		contract.V2FileContract.Filesize/proto4.SectorSize,
		mapID,
		mapRevisionNumber,
		index.Height,
		encode(index.ID),
	).Scan(&dbID)
	return dbID, err
}

func updateContractSectors(tx *txn, contractDBID int64, oldRoots, newRoots []types.Hash256) error {
	selectRootIDStmt, err := tx.Prepare(`SELECT id FROM stored_sectors WHERE sector_root=?`)
	if err != nil {
		return fmt.Errorf("failed to prepare select root ID statement: %w", err)
	}
	defer selectRootIDStmt.Close()

	updateRootStmt, err := tx.Prepare(`INSERT INTO contract_sector_roots (contract_id, sector_id, root_index) VALUES (?, ?, ?) ON CONFLICT (contract_id, root_index) DO UPDATE SET sector_id=excluded.sector_id`)
	if err != nil {
		return fmt.Errorf("failed to prepare update root statement: %w", err)
	}
	defer updateRootStmt.Close()

	for i, root := range newRoots {
		if i < len(oldRoots) && oldRoots[i] == root {
			continue
		}

		var newSectorID int64
		if err := selectRootIDStmt.QueryRow(encode(root)).Scan(&newSectorID); err != nil {
			return fmt.Errorf("failed to get sector ID: %w", err)
		} else if _, err := updateRootStmt.Exec(contractDBID, newSectorID, i); err != nil {
			return fmt.Errorf("failed to update sector root: %w", err)
		}
	}

	if len(newRoots) < len(oldRoots) {
		_, err := tx.Exec(`DELETE FROM contract_sector_roots WHERE contract_id=$1 AND root_index >= $2`, contractDBID, len(newRoots))
		if err != nil {
			return fmt.Errorf("failed to remove old roots: %w", err)
		}
	}

	delta := len(newRoots) - len(oldRoots)
	if err := incrementNumericStat(tx, metricContractSectors, delta, time.Now()); err != nil {
		return fmt.Errorf("failed to update contract sectors: %w", err)
	}
	return nil
}

func updateV2ContractUsage(tx *txn, contractDBID int64, usage proto4.Usage) error {
	if err := incrementV2ContractUsage(tx, contractDBID, usage); err != nil {
		return fmt.Errorf("failed to update contract usage: %w", err)
	}

	var status contracts.V2ContractStatus
	err := tx.QueryRow(`SELECT contract_status FROM contracts_v2 WHERE id=$1`, contractDBID).Scan(&status)
	if err != nil {
		return fmt.Errorf("failed to get contract status: %w", err)
	}

	switch status {
	case contracts.V2ContractStatusActive:
		incrementCurrencyStat, done, err := incrementCurrencyStatStmt(tx)
		if err != nil {
			return fmt.Errorf("failed to prepare increment currency stat statement: %w", err)
		}
		defer done()

		if err := updateV2PotentialRevenueMetrics(usage, false, incrementCurrencyStat); err != nil {
			return fmt.Errorf("failed to update potential revenue: %w", err)
		} else if err := updateCollateralMetrics(types.ZeroCurrency, usage.RiskedCollateral, false, incrementCurrencyStat); err != nil {
			return fmt.Errorf("failed to update collateral metrics: %w", err)
		}
	case contracts.V2ContractStatusSuccessful, contracts.V2ContractStatusRenewed:
		incrementCurrencyStat, done, err := incrementCurrencyStatStmt(tx)
		if err != nil {
			return fmt.Errorf("failed to prepare increment currency stat statement: %w", err)
		}
		defer done()

		if err := updateV2EarnedRevenueMetrics(usage, false, incrementCurrencyStat); err != nil {
			return fmt.Errorf("failed to update potential revenue: %w", err)
		}
	}
	return nil
}

func reviseV2Contract(tx *txn, id types.FileContractID, revision types.V2FileContract, usage proto4.Usage) (int64, error) {
	var contractDBID int64
	var existingRevision uint64
	if err := tx.
		QueryRow(`SELECT id, revision_number FROM contracts_v2 WHERE contract_id=?`, encode(id)).
		Scan(&contractDBID, decode(&existingRevision)); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, fmt.Errorf("contract %q: %w", id, proto4.ErrContractNotFound)
		}
		return 0, fmt.Errorf("failed to fetch contract: %w", err)
	}
	if revision.RevisionNumber <= existingRevision {
		return 0, fmt.Errorf("revision number went backwards: existing=%d revised=%d", existingRevision, revision.RevisionNumber)
	}

	if _, err := tx.Exec(`UPDATE contracts_v2 SET raw_revision=?, revision_number=?, sector_count=? WHERE id=?`, encode(revision), encode(revision.RevisionNumber), revision.Filesize/proto4.SectorSize, contractDBID); err != nil {
		return 0, fmt.Errorf("failed to update contract: %w", err)
	} else if err := updateV2ContractUsage(tx, contractDBID, usage); err != nil {
		return 0, fmt.Errorf("failed to update contract usage: %w", err)
	}
	return contractDBID, nil
}

func updateV2ContractSectors(tx *txn, contractDBID int64, oldRoots, newRoots []types.Hash256) error {
	selectRootIDStmt, err := tx.Prepare(`SELECT id FROM stored_sectors WHERE sector_root=?`)
	if err != nil {
		return fmt.Errorf("failed to prepare select root ID statement: %w", err)
	}
	defer selectRootIDStmt.Close()

	updateRootStmt, err := tx.Prepare(`INSERT INTO contract_v2_sector_roots (contract_v2_roots_map_id, contract_v2_roots_map_revision_number, sector_id, root_index) VALUES (?, ?, ?, ?) ON CONFLICT (contract_v2_roots_map_id, contract_v2_roots_map_revision_number, root_index) DO UPDATE SET sector_id=excluded.sector_id`)
	if err != nil {
		return fmt.Errorf("failed to prepare update root statement: %w", err)
	}
	defer updateRootStmt.Close()

	var contractMapID, contractMapRevisionID int64
	err = tx.QueryRow(`SELECT contract_v2_roots_map_id, contract_v2_roots_map_revision_number FROM contracts_v2 WHERE id=$1`, contractDBID).Scan(&contractMapID, &contractMapRevisionID)
	if err != nil {
		return fmt.Errorf("failed to get contract map ID: %w", err)
	}

	for i, root := range newRoots {
		if i < len(oldRoots) && oldRoots[i] == root {
			continue
		}

		var newSectorID int64
		if err := selectRootIDStmt.QueryRow(encode(root)).Scan(&newSectorID); err != nil {
			return fmt.Errorf("failed to get sector ID: %w", err)
		} else if _, err := updateRootStmt.Exec(contractMapID, contractMapRevisionID, newSectorID, i); err != nil {
			return fmt.Errorf("failed to update sector root: %w", err)
		}
	}

	if len(newRoots) < len(oldRoots) {
		_, err := tx.Exec(`DELETE FROM contract_v2_sector_roots WHERE contract_v2_roots_map_id=$1 AND contract_v2_roots_map_revision_number=$2 AND root_index >= $3`, contractMapID, contractMapRevisionID, len(newRoots))
		if err != nil {
			return fmt.Errorf("failed to remove old roots: %w", err)
		}
	}

	var status contracts.V2ContractStatus
	if err := tx.QueryRow(`SELECT contract_status FROM contracts_v2 WHERE id=$1`, contractDBID).Scan(&status); err != nil {
		return fmt.Errorf("failed to get contract status: %w", err)
	}

	if status == contracts.V2ContractStatusActive {
		delta := len(newRoots) - len(oldRoots)
		if err := incrementNumericStat(tx, metricContractSectors, delta, time.Now()); err != nil {
			return fmt.Errorf("failed to update contract sectors: %w", err)
		}
	}
	return nil
}

func encodeTxnSet(txns []types.Transaction) []byte {
	var buf bytes.Buffer
	e := types.NewEncoder(&buf)
	types.EncodeSlice(e, txns)
	e.Flush()
	return buf.Bytes()
}

func decodeTxnSet(b []byte, txns *[]types.Transaction) error {
	d := types.NewBufDecoder(b)
	types.DecodeSlice(d, txns)
	return d.Err()
}

func buildContractFilter(filter contracts.ContractFilter) (string, []any, error) {
	var whereClause []string
	var queryParams []any

	if len(filter.Statuses) != 0 {
		whereClause = append(whereClause, `c.contract_status IN (`+queryPlaceHolders(len(filter.Statuses))+`)`)
		queryParams = append(queryParams, queryArgs(filter.Statuses)...)
	}

	if len(filter.ContractIDs) != 0 {
		whereClause = append(whereClause, `c.contract_id IN (`+queryPlaceHolders(len(filter.ContractIDs))+`)`)
		for _, value := range filter.ContractIDs {
			queryParams = append(queryParams, encode(value))
		}
	}

	if len(filter.RenewedFrom) != 0 {
		whereClause = append(whereClause, `rf.contract_id IN (`+queryPlaceHolders(len(filter.RenewedFrom))+`)`)
		for _, value := range filter.RenewedFrom {
			queryParams = append(queryParams, encode(value))
		}
	}

	if len(filter.RenewedTo) != 0 {
		whereClause = append(whereClause, `rt.contract_id IN (`+queryPlaceHolders(len(filter.RenewedTo))+`)`)
		for _, value := range filter.RenewedTo {
			queryParams = append(queryParams, encode(value))
		}
	}

	if len(filter.RenterKey) != 0 {
		whereClause = append(whereClause, `r.public_key IN (`+queryPlaceHolders(len(filter.RenterKey))+`)`)
		for _, value := range filter.RenterKey {
			queryParams = append(queryParams, encode(value))
		}
	}

	if filter.MinNegotiationHeight > 0 && filter.MaxNegotiationHeight > 0 {
		if filter.MinNegotiationHeight < filter.MaxNegotiationHeight {
			return "", nil, errors.New("min negotiation height must be less than max negotiation height")
		}
		whereClause = append(whereClause, `c.negotiation_height BETWEEN ? AND ?`)
		queryParams = append(queryParams, filter.MinNegotiationHeight, filter.MaxNegotiationHeight)
	} else if filter.MinNegotiationHeight > 0 {
		whereClause = append(whereClause, `c.negotiation_height >= ?`)
		queryParams = append(queryParams, filter.MinNegotiationHeight)
	} else if filter.MaxNegotiationHeight > 0 {
		whereClause = append(whereClause, `c.negotiation_height <= ?`)
		queryParams = append(queryParams, filter.MaxNegotiationHeight)
	}

	if filter.MinExpirationHeight > 0 && filter.MaxExpirationHeight > 0 {
		if filter.MinExpirationHeight < filter.MaxExpirationHeight {
			return "", nil, errors.New("min expiration height must be less than max expiration height")
		}
		whereClause = append(whereClause, `c.window_start BETWEEN ? AND ?`)
		queryParams = append(queryParams, filter.MinExpirationHeight, filter.MaxExpirationHeight)
	} else if filter.MinExpirationHeight > 0 {
		whereClause = append(whereClause, `c.window_start >= ?`)
		queryParams = append(queryParams, filter.MinExpirationHeight)
	} else if filter.MaxExpirationHeight > 0 {
		whereClause = append(whereClause, `c.window_start <= ?`)
		queryParams = append(queryParams, filter.MaxExpirationHeight)
	}
	if len(whereClause) == 0 {
		return "", nil, nil
	}
	return "WHERE " + strings.Join(whereClause, " AND "), queryParams, nil
}

func buildOrderBy(filter contracts.ContractFilter) string {
	dir := "ASC"
	if filter.SortDesc {
		dir = "DESC"
	}
	switch filter.SortField {
	case contracts.ContractSortStatus:
		return `ORDER BY c.contract_status ` + dir
	case contracts.ContractSortNegotiationHeight:
		return `ORDER BY c.negotiation_height ` + dir
	default:
		return `ORDER BY c.window_start ` + dir
	}
}

func buildV2ContractFilter(filter contracts.V2ContractFilter) (string, []any, error) {
	var whereClause []string
	var queryParams []any

	if len(filter.Statuses) != 0 {
		whereClause = append(whereClause, `c.contract_status IN (`+queryPlaceHolders(len(filter.Statuses))+`)`)
		queryParams = append(queryParams, queryArgs(filter.Statuses)...)
	}

	if len(filter.ContractIDs) != 0 {
		whereClause = append(whereClause, `c.contract_id IN (`+queryPlaceHolders(len(filter.ContractIDs))+`)`)
		for _, value := range filter.ContractIDs {
			queryParams = append(queryParams, encode(value))
		}
	}

	if len(filter.RenewedFrom) != 0 {
		whereClause = append(whereClause, `rf.contract_id IN (`+queryPlaceHolders(len(filter.RenewedFrom))+`)`)
		for _, value := range filter.RenewedFrom {
			queryParams = append(queryParams, encode(value))
		}
	}

	if len(filter.RenewedTo) != 0 {
		whereClause = append(whereClause, `rt.contract_id IN (`+queryPlaceHolders(len(filter.RenewedTo))+`)`)
		for _, value := range filter.RenewedTo {
			queryParams = append(queryParams, encode(value))
		}
	}

	if len(filter.RenterKey) != 0 {
		whereClause = append(whereClause, `r.public_key IN (`+queryPlaceHolders(len(filter.RenterKey))+`)`)
		for _, value := range filter.RenterKey {
			queryParams = append(queryParams, encode(value))
		}
	}

	if filter.MinNegotiationHeight > 0 && filter.MaxNegotiationHeight > 0 {
		if filter.MinNegotiationHeight < filter.MaxNegotiationHeight {
			return "", nil, errors.New("min negotiation height must be less than max negotiation height")
		}
		whereClause = append(whereClause, `c.negotiation_height BETWEEN ? AND ?`)
		queryParams = append(queryParams, filter.MinNegotiationHeight, filter.MaxNegotiationHeight)
	} else if filter.MinNegotiationHeight > 0 {
		whereClause = append(whereClause, `c.negotiation_height >= ?`)
		queryParams = append(queryParams, filter.MinNegotiationHeight)
	} else if filter.MaxNegotiationHeight > 0 {
		whereClause = append(whereClause, `c.negotiation_height <= ?`)
		queryParams = append(queryParams, filter.MaxNegotiationHeight)
	}

	if filter.MinExpirationHeight > 0 && filter.MaxExpirationHeight > 0 {
		if filter.MinExpirationHeight < filter.MaxExpirationHeight {
			return "", nil, errors.New("min expiration height must be less than max expiration height")
		}
		whereClause = append(whereClause, `c.expiration_height BETWEEN ? AND ?`)
		queryParams = append(queryParams, filter.MinExpirationHeight, filter.MaxExpirationHeight)
	} else if filter.MinExpirationHeight > 0 {
		whereClause = append(whereClause, `c.expiration_height >= ?`)
		queryParams = append(queryParams, filter.MinExpirationHeight)
	} else if filter.MaxExpirationHeight > 0 {
		whereClause = append(whereClause, `c.expiration_height <= ?`)
		queryParams = append(queryParams, filter.MaxExpirationHeight)
	}
	if len(whereClause) == 0 {
		return "", nil, nil
	}
	return "WHERE " + strings.Join(whereClause, " AND "), queryParams, nil
}

func buildV2OrderBy(filter contracts.V2ContractFilter) string {
	dir := "ASC"
	if filter.SortDesc {
		dir = "DESC"
	}
	switch filter.SortField {
	case contracts.ContractSortStatus:
		return `ORDER BY c.contract_status ` + dir
	case contracts.ContractSortNegotiationHeight:
		return `ORDER BY c.negotiation_height ` + dir
	default:
		return `ORDER BY c.expiration_height ` + dir
	}
}

func scanContract(row scanner) (c contracts.Contract, err error) {
	var contractID types.FileContractID
	err = row.Scan(decode(&contractID),
		decodeNullable(&c.RenewedTo),
		decodeNullable(&c.RenewedFrom),
		&c.Status,
		&c.NegotiationHeight,
		&c.FormationConfirmed,
		&c.RevisionConfirmed,
		decodeNullable(&c.ResolutionHeight),
		decode(&c.LockedCollateral),
		decode(&c.Usage.RPCRevenue),
		decode(&c.Usage.StorageRevenue),
		decode(&c.Usage.IngressRevenue),
		decode(&c.Usage.EgressRevenue),
		decode(&c.Usage.AccountFunding),
		decode(&c.Usage.RiskedCollateral),
		decode(&c.Revision),
		decode(&c.HostSignature),
		decode(&c.RenterSignature),
	)
	if err != nil {
		return contracts.Contract{}, fmt.Errorf("failed to scan contract: %w", err)
	} else if c.Revision.ParentID != contractID {
		panic("contract id mismatch")
	}
	return
}

func scanV2Contract(row scanner) (c contracts.V2Contract, err error) {
	err = row.Scan(decode(&c.ID),
		decodeNullable(&c.RenewedTo),
		decodeNullable(&c.RenewedFrom),
		&c.Status,
		&c.NegotiationHeight,
		decodeNullable(&c.FormationIndex),
		&c.RevisionConfirmed,
		decodeNullable(&c.ResolutionIndex.ID),
		decodeNullable(&c.ResolutionIndex.Height),
		decode(&c.Usage.RPC),
		decode(&c.Usage.Storage),
		decode(&c.Usage.Ingress),
		decode(&c.Usage.Egress),
		decode(&c.Usage.AccountFunding),
		decode(&c.Usage.RiskedCollateral),
		decode(&c.V2FileContract),
	)
	if errors.Is(err, sql.ErrNoRows) {
		err = proto4.ErrContractNotFound
	}
	return
}
