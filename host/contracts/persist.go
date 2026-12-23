package contracts

import (
	"context"

	proto4 "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	rhp4 "go.sia.tech/coreutils/rhp/v4"
)

type (
	// A ContractStore stores contracts for the host. It also updates stored
	// contracts and determines which contracts need lifecycle actions.
	ContractStore interface {
		// ContractActions returns the lifecycle actions for the contract at the
		// given index.
		ContractActions(index types.ChainIndex, revisionBroadcastHeight uint64) (LifecycleActions, error)
		// Tip returns the last scanned chain index.
		Tip() (types.ChainIndex, error)

		// V2SectorRoots returns the sector roots of all v2 contracts that
		// have not been rejected and are either unresolved or were resolved
		// at or after minHeight.
		V2SectorRoots(minHeight uint64) (map[types.FileContractID][]types.Hash256, error)

		// Contracts returns a paginated list of contracts sorted by expiration
		// asc.
		Contracts(ContractFilter) ([]Contract, int, error)
		// Contract returns the contract with the given ID.
		Contract(types.FileContractID) (Contract, error)
		// AddContract stores the provided contract, should error if the contract
		// already exists in the store.
		AddContract(revision SignedRevision, formationSet []types.Transaction, lockedCollateral types.Currency, initialUsage Usage, negotiationHeight uint64) error
		// RenewContract renews a contract. It is expected that the existing
		// contract will be cleared.
		RenewContract(renewal SignedRevision, existing SignedRevision, formationSet []types.Transaction, lockedCollateral types.Currency, clearingUsage, initialUsage Usage, negotiationHeight uint64) error
		// ReviseContract atomically updates a contract and its associated
		// sector roots.
		ReviseContract(revision SignedRevision, oldRoots, newRoots []types.Hash256, usage Usage) error

		// V2ContractElement returns the latest v2 state element with the given ID.
		V2ContractElement(types.FileContractID) (types.ChainIndex, types.V2FileContractElement, error)
		// V2ContractPayoutExists returns true if a renewed or unresolved contract
		// with the given renter key and total payout exists.
		V2ContractPayoutExists(renterKey types.PublicKey, payout types.Currency) (bool, error)
		// V2Contracts returns a paginated list of v2 contracts sorted by expiration
		// asc.
		V2Contracts(V2ContractFilter) ([]V2Contract, int, error)
		// V2Contract returns the v2 contract with the given ID.
		V2Contract(types.FileContractID) (V2Contract, error)

		// AddV2Contract stores the provided contract, should error if the contract
		// already exists in the store.
		AddV2Contract(V2Contract, rhp4.TransactionSet) error
		// RenewV2Contract renews a contract. It is expected that the existing
		// contract will be cleared.
		RenewV2Contract(renewal V2Contract, renewalSet rhp4.TransactionSet, renewedID types.FileContractID) error
		// ReviseV2Contract atomically updates a contract and its associated
		// sector roots.
		ReviseV2Contract(id types.FileContractID, revision types.V2FileContract, oldRoots, newRoots []types.Hash256, usage proto4.Usage) error
		// ExpireV2ContractSectorsAtTip removes sector roots for any v2 contracts
		// that are rejected or were resolved more than ReorgBuffer blocks before
		// the last scanned index.
		ExpireV2ContractSectorsAtTip(ctx context.Context) error
		// ExpiredV2Contracts returns the IDs of v2 contracts that were
		// rejected or resolved at a height in [minHeight, maxHeight).
		ExpiredV2Contracts(minHeight, maxHeight uint64) ([]types.FileContractID, error)

		// RHP4AccountBalance returns the balance of an account.
		RHP4AccountBalance(proto4.Account) (types.Currency, error)
		// RHP4AccountBalances returns the balances of multiple accounts. Balances is returned
		// in the same order as the input accounts. If an account does not exist, the balance
		// at that index will be types.ZeroCurrency.
		RHP4AccountBalances([]proto4.Account) ([]types.Currency, error)
		// RHP4CreditAccounts atomically revises a contract and credits the accounts
		RHP4CreditAccounts([]proto4.AccountDeposit, types.FileContractID, types.V2FileContract, proto4.Usage) (balances []types.Currency, err error)
		// RHP4DebitAccount debits an account, falling through to attached pools
		// in attachment order when the account's own balance is insufficient.
		RHP4DebitAccount(proto4.Account, proto4.Usage) error

		// RHP4PoolBalances returns the balances of multiple pools in input
		// order. Unknown pools return types.ZeroCurrency.
		RHP4PoolBalances([]proto4.Account) ([]types.Currency, error)
		// RHP4CreditPools atomically revises a contract and credits the pools.
		// Pools are created on first credit.
		RHP4CreditPools([]proto4.AccountDeposit, types.FileContractID, types.V2FileContract, proto4.Usage) (balances []types.Currency, err error)
		// RHP4AttachPools attaches accounts to pools atomically. If any
		// referenced pool is missing, proto4.ErrPoolNotFound is returned and
		// no mutation occurs.
		RHP4AttachPools([]proto4.PoolAttachment) error
		// RHP4DetachPools detaches the given account/pool pairs atomically.
		// Missing pairs are silently ignored.
		RHP4DetachPools([]proto4.PoolDetachment) error
	}
)
