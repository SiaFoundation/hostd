package contracts

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"go.sia.tech/core/consensus"
	proto4 "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	rhp4 "go.sia.tech/coreutils/rhp/v4"
	"go.sia.tech/coreutils/threadgroup"
	"go.sia.tech/hostd/v2/alerts"
	"go.uber.org/zap"
)

type (
	// ChainManager defines the interface required by the contract manager to
	// interact with the consensus set.
	ChainManager interface {
		Tip() types.ChainIndex
		TipState() consensus.State
		BestIndex(height uint64) (types.ChainIndex, bool)
		UnconfirmedParents(txn types.Transaction) []types.Transaction
		UpdateV2TransactionSet(txns []types.V2Transaction, from, to types.ChainIndex) ([]types.V2Transaction, error)
		V2TransactionSet(basis types.ChainIndex, txn types.V2Transaction) (types.ChainIndex, []types.V2Transaction, error)
	}

	// A Wallet manages Siacoins and funds transactions
	Wallet interface {
		Address() types.Address
		UnlockConditions() types.UnlockConditions
		ReleaseInputs(txns []types.Transaction, v2txns []types.V2Transaction)

		FundV2Transaction(txn *types.V2Transaction, amount types.Currency, useUnconfirmed bool) (types.ChainIndex, []int, error)
		SignV2Inputs(txn *types.V2Transaction, toSign []int)

		BroadcastV2TransactionSet(types.ChainIndex, []types.V2Transaction) error
		RecommendedFee() types.Currency
	}

	// A StorageManager stores and retrieves sectors.
	StorageManager interface {
		// ReadSector reads the sector with the given root from disk
		ReadSector(root types.Hash256, offset, length uint64) ([]byte, []types.Hash256, error)

		// VerifySector verifies that the sector with the given root
		// is not corrupt by reading it from disk and recalculating its
		// root. This differs from ReadSector in that it does not use the cache.
		//
		// If the sector is not found, [storage.ErrSectorNotFound] is returned.
		// If the sector is corrupt, [storage.ErrSectorCorrupt] is returned along with the calculated root.
		VerifySector(root types.Hash256) (types.Hash256, error)
	}

	// Alerts registers and dismisses global alerts.
	Alerts interface {
		Register(alerts.Alert)
		Dismiss(...types.Hash256)
	}

	// A Manager manages contracts' lifecycle
	Manager struct {
		rejectBuffer             uint64
		revisionSubmissionBuffer uint64

		store ContractStore
		tg    *threadgroup.ThreadGroup
		log   *zap.Logger

		alerts  Alerts
		storage StorageManager
		chain   ChainManager
		wallet  Wallet

		locks *locker // contracts must be locked while they are being modified

		roots *rootsCache

		pruneSignal chan struct{}
	}
)

var (
	// ErrAlreadyRenewed is returned when a contract has already been renewed.
	ErrAlreadyRenewed = errors.New("renewed contracts cannot be revised")
)

// Contracts returns a paginated list of contracts matching the filter and the
// total number of contracts matching the filter.
func (cm *Manager) Contracts(filter ContractFilter) ([]Contract, int, error) {
	return cm.store.Contracts(filter)
}

// Contract returns the contract with the given id.
func (cm *Manager) Contract(id types.FileContractID) (Contract, error) {
	return cm.store.Contract(id)
}

// V2Contracts returns a paginated list of contracts matching the filter and the
// total number of contracts matching the filter.
func (cm *Manager) V2Contracts(filter V2ContractFilter) ([]V2Contract, int, error) {
	return cm.store.V2Contracts(filter)
}

// V2Contract returns the v2 contract with the given ID.
func (cm *Manager) V2Contract(id types.FileContractID) (V2Contract, error) {
	return cm.store.V2Contract(id)
}

// V2FileContractElement returns the chain index and file contract element for the
// given contract ID.
func (cm *Manager) V2FileContractElement(id types.FileContractID) (types.ChainIndex, types.V2FileContractElement, error) {
	return cm.store.V2ContractElement(id)
}

// AddContract stores the provided contract, should error if the contract
// already exists.
func (cm *Manager) AddContract(revision SignedRevision, formationSet []types.Transaction, lockedCollateral types.Currency, initialUsage Usage) error {
	done, err := cm.tg.Add()
	if err != nil {
		return err
	}
	defer done()
	if err := cm.store.AddContract(revision, formationSet, lockedCollateral, initialUsage, cm.chain.TipState().Index.Height); err != nil {
		return err
	}
	cm.log.Debug("contract formed", zap.Stringer("contractID", revision.Revision.ParentID))
	return nil
}

// RenewContract renews a contract. It is expected that the existing
// contract will be cleared.
func (cm *Manager) RenewContract(renewal SignedRevision, existing SignedRevision, formationSet []types.Transaction, lockedCollateral types.Currency, clearingUsage, initialUsage Usage) error {
	done, err := cm.tg.Add()
	if err != nil {
		return err
	}
	defer done()

	// sanity checks
	existingRoots := cm.roots.SectorRoots(existing.Revision.ParentID)
	if existing.Revision.FileMerkleRoot != (types.Hash256{}) {
		return errors.New("existing contract must be cleared")
	} else if existing.Revision.Filesize != 0 {
		return errors.New("existing contract must be cleared")
	} else if existing.Revision.RevisionNumber != types.MaxRevisionNumber {
		return errors.New("existing contract must be cleared")
	} else if renewal.Revision.Filesize != uint64(proto4.SectorSize*len(existingRoots)) {
		return errors.New("renewal contract must have same file size as existing contract")
	} else if renewal.Revision.FileMerkleRoot != proto4.MetaRoot(existingRoots) {
		return errors.New("renewal root does not match existing roots")
	}

	if err := cm.store.RenewContract(renewal, existing, formationSet, lockedCollateral, clearingUsage, initialUsage, cm.chain.TipState().Index.Height); err != nil {
		return err
	}
	cm.roots.UpdateSectorRoots(renewal.Revision.ParentID, existingRoots)
	cm.log.Debug("contract renewed", zap.Stringer("renewalID", renewal.Revision.ParentID), zap.Stringer("existingID", existing.Revision.ParentID))
	return nil
}

// ReviseV2Contract atomically updates a contract and its associated sector roots.
func (cm *Manager) ReviseV2Contract(contractID types.FileContractID, revision types.V2FileContract, newRoots []types.Hash256, usage proto4.Usage) error {
	done, err := cm.tg.Add()
	if err != nil {
		return err
	}
	defer done()

	existing, err := cm.store.V2Contract(contractID)
	if err != nil {
		return fmt.Errorf("failed to get existing contract: %w", err)
	}

	// note: not checking status here since that is only changed after the renewal is confirmed.
	if existing.RenewedTo != (types.FileContractID{}) {
		return ErrAlreadyRenewed
	}
	if revision.RevisionNumber <= existing.RevisionNumber {
		return fmt.Errorf("revision number went backwards: existing=%d revised=%d", existing.RevisionNumber, revision.RevisionNumber)
	}

	oldRoots := cm.roots.SectorRoots(contractID)

	// validate the contract revision fields
	switch {
	case existing.RenterPublicKey != revision.RenterPublicKey:
		return errors.New("renter public key does not match")
	case existing.HostPublicKey != revision.HostPublicKey:
		return errors.New("host public key does not match")
	case existing.ProofHeight != revision.ProofHeight:
		return errors.New("proof height does not match")
	case existing.ExpirationHeight != revision.ExpirationHeight:
		return errors.New("expiration height does not match")
	case revision.Filesize != uint64(proto4.SectorSize*len(newRoots)):
		return errors.New("revision has incorrect file size")
	case revision.Capacity < revision.Filesize:
		return errors.New("revision capacity must be greater than or equal to file size")
	}

	// validate signatures
	sigHash := cm.chain.TipState().ContractSigHash(revision)
	if !revision.RenterPublicKey.VerifyHash(sigHash, revision.RenterSignature) {
		return errors.New("renter signature is invalid")
	} else if !revision.HostPublicKey.VerifyHash(sigHash, revision.HostSignature) {
		return errors.New("host signature is invalid")
	}

	// validate contract Merkle root
	metaRoot := proto4.MetaRoot(newRoots)
	if revision.FileMerkleRoot != metaRoot {
		return errors.New("revision root does not match")
	}

	// revise the contract in the store
	err = cm.store.ReviseV2Contract(contractID, revision, oldRoots, newRoots, usage)
	if err != nil {
		return err
	}
	// update the sector roots cache
	cm.roots.UpdateSectorRoots(contractID, newRoots)
	cm.log.Debug("contract revised",
		zap.Stringer("contractID", contractID),
		zap.Uint64("previousRevisionNumber", existing.RevisionNumber),
		zap.Uint64("revisionNumber", revision.RevisionNumber))
	return nil
}

// AddV2Contract stores the provided contract, should error if the contract
// already exists.
func (cm *Manager) AddV2Contract(formation rhp4.TransactionSet, usage proto4.Usage) error {
	done, err := cm.tg.Add()
	if err != nil {
		return err
	}
	defer done()

	formationSet := formation.Transactions
	if len(formationSet) == 0 {
		return errors.New("no formation transactions provided")
	} else if len(formationSet[len(formationSet)-1].FileContracts) != 1 {
		return errors.New("last transaction must contain one file contract")
	}

	formationTxn := formationSet[len(formationSet)-1]
	fc := formationTxn.FileContracts[0]
	contractID := formationTxn.V2FileContractID(formationTxn.ID(), 0)

	contract := V2Contract{
		V2FileContract: fc,

		ID:                contractID,
		Status:            V2ContractStatusPending,
		NegotiationHeight: cm.chain.Tip().Height,
		Usage:             usage,
	}

	if err := cm.store.AddV2Contract(contract, formation); err != nil {
		return err
	}
	cm.roots.UpdateSectorRoots(contractID, nil)
	cm.log.Debug("contract formed", zap.Stringer("contractID", contractID))
	return nil
}

// RenewV2Contract renews a contract. It is expected that the existing
// contract will be cleared.
func (cm *Manager) RenewV2Contract(renewal rhp4.TransactionSet, usage proto4.Usage) error {
	done, err := cm.tg.Add()
	if err != nil {
		return err
	}
	defer done()

	renewalSet := renewal.Transactions
	if len(renewalSet) == 0 {
		return errors.New("no renewal transactions provided")
	} else if len(renewalSet[len(renewalSet)-1].FileContractResolutions) != 1 {
		return errors.New("last transaction must contain one file contract resolution")
	}

	resolutionTxn := renewalSet[len(renewalSet)-1]
	resolution, ok := resolutionTxn.FileContractResolutions[0].Resolution.(*types.V2FileContractRenewal)
	if !ok {
		return fmt.Errorf("unexpected resolution type %T", resolutionTxn.FileContractResolutions[0].Resolution)
	}

	parentID := resolutionTxn.FileContractResolutions[0].Parent.ID
	existing, err := cm.store.V2Contract(types.FileContractID(parentID))
	if err != nil {
		return fmt.Errorf("failed to get existing contract: %w", err)
	}
	fc := resolution.NewContract

	existingID := types.FileContractID(existing.ID)
	existingRoots := cm.roots.SectorRoots(existingID)
	if fc.FileMerkleRoot != proto4.MetaRoot(existingRoots) {
		return errors.New("renewal root does not match existing roots")
	}

	contract := V2Contract{
		V2FileContract: fc,

		ID:                existingID.V2RenewalID(),
		Status:            V2ContractStatusPending,
		NegotiationHeight: cm.chain.Tip().Height,
		RenewedFrom:       existingID,
		Usage:             usage,
	}

	if err := cm.store.RenewV2Contract(contract, renewal, existingID); err != nil {
		return err
	}
	cm.roots.UpdateSectorRoots(contract.ID, existingRoots)
	cm.log.Debug("contract renewed", zap.Stringer("formedID", contract.ID), zap.Stringer("existingID", existingID))
	return nil
}

// SectorRoots returns the roots of all sectors stored by the contract.
func (cm *Manager) SectorRoots(id types.FileContractID) []types.Hash256 {
	return cm.roots.SectorRoots(id)
}

// Close closes the contract manager.
func (cm *Manager) Close() error {
	cm.tg.Stop()
	return nil
}

// isGoodForModification validates if a contract can be modified
func (cm *Manager) isGoodForModification(contract Contract) error {
	height := cm.chain.TipState().Index.Height
	switch {
	case contract.Status != ContractStatusActive && contract.Status != ContractStatusPending:
		return fmt.Errorf("contract status is %v, contract cannot be used", contract.Status)
	case (height + cm.revisionSubmissionBuffer) > contract.Revision.WindowStart:
		return fmt.Errorf("contract is too close to the proof window to be revised (%v > %v)", height+cm.revisionSubmissionBuffer, contract.Revision.WindowStart)
	case contract.Revision.RevisionNumber == math.MaxUint64:
		return fmt.Errorf("contract has reached the maximum number of revisions")
	}
	return nil
}

// NewManager creates a new contract manager.
func NewManager(store ContractStore, storage StorageManager, chain ChainManager, wallet Wallet, opts ...ManagerOption) (*Manager, error) {
	cm := &Manager{
		store:   store,
		storage: storage,
		chain:   chain,
		wallet:  wallet,

		rejectBuffer:             18,
		revisionSubmissionBuffer: 144,

		alerts: alerts.NewNop(),
		tg:     threadgroup.New(),
		log:    zap.NewNop(),

		locks: newLocker(),

		pruneSignal: make(chan struct{}, 1),
	}

	for _, opt := range opts {
		opt(cm)
	}

	tip, err := store.Tip()
	if err != nil {
		return nil, fmt.Errorf("failed to get tip: %w", err)
	}
	expireHeight := tip.Height
	if expireHeight > ReorgBuffer {
		expireHeight -= ReorgBuffer
	}

	cm.log.Debug("building sector roots cache")
	start := time.Now()
	roots, err := store.V2SectorRoots(expireHeight)
	if err != nil {
		return nil, fmt.Errorf("failed to get v2 sector roots: %w", err)
	}
	cm.log.Debug("loaded sector roots", zap.Duration("elapsed", time.Since(start)))

	cm.roots = &rootsCache{
		store:             store,
		contractSectors:   roots,
		lastExpiredHeight: expireHeight,
	}

	// expire any backlog on startup instead of waiting for the next block
	cm.triggerSectorPruning()
	ctx, cancel, err := cm.tg.AddContext(context.Background())
	if err != nil {
		return nil, err
	}
	go func() {
		defer cancel()
		cm.pruneSectorsLoop(ctx)
	}()
	return cm, nil
}

// triggerSectorPruning wakes the pruning loop without blocking.
func (cm *Manager) triggerSectorPruning() {
	select {
	case cm.pruneSignal <- struct{}{}:
	default:
	}
}

// pruneSectorsLoop removes the sector roots of expired v2 contracts up to the
// current tip, minus the reorg buffer.
func (cm *Manager) pruneSectorsLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-cm.pruneSignal:
			tip, err := cm.store.Tip()
			if err != nil {
				cm.log.Error("failed to get tip", zap.Error(err))
			} else if tip.Height > ReorgBuffer {
				height := tip.Height - ReorgBuffer
				if err := cm.store.ExpireV2ContractSectors(ctx, height); err != nil && !errors.Is(err, context.Canceled) {
					cm.log.Error("failed to expire v2 contract sectors", zap.Uint64("height", height), zap.Error(err))
				}
			}
		}
	}
}
