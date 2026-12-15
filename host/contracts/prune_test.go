package contracts_test

import (
	"context"
	"testing"
	"time"

	"go.sia.tech/core/types"
	"go.sia.tech/hostd/v2/host/contracts"
	"go.sia.tech/hostd/v2/index"
	"go.sia.tech/hostd/v2/internal/testutil"
	"go.sia.tech/hostd/v2/persist/sqlite"
	"go.uber.org/zap/zaptest"
)

// blockingContractStore blocks sector expiry until released or cancelled.
type blockingContractStore struct {
	*sqlite.Store
	started chan uint64
	release chan struct{}
}

func (s *blockingContractStore) ExpireV2ContractSectors(ctx context.Context, height uint64) error {
	s.started <- height
	select {
	case <-s.release:
	case <-ctx.Done():
		return ctx.Err()
	}
	return s.Store.ExpireV2ContractSectors(ctx, height)
}

func setTip(t *testing.T, db *sqlite.Store, height uint64) {
	t.Helper()
	if err := db.UpdateChainState(func(tx index.UpdateTx) error {
		return tx.SetLastIndex(types.ChainIndex{Height: height})
	}); err != nil {
		t.Fatal(err)
	}
}

func expectHeight(t *testing.T, ch <-chan uint64, want uint64) {
	t.Helper()
	select {
	case got := <-ch:
		if got != want {
			t.Fatalf("expected expiry at height %d, got %d", want, got)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for expiry at height %d", want)
	}
}

func within(t *testing.T, d time.Duration, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatalf("call did not return within %v", d)
	}
}

func TestSectorPruningDoesNotBlockProcessActions(t *testing.T) {
	log := zaptest.NewLogger(t)
	network, genesis := testutil.V2Network()
	cn := testutil.NewConsensusNode(t, network, genesis, log)

	store := &blockingContractStore{
		Store:   cn.Store,
		started: make(chan uint64, 10),
		release: make(chan struct{}),
	}

	// a backlog from before startup is expired without waiting for a block
	setTip(t, cn.Store, 20)
	cm, err := contracts.NewManager(store, nil, cn.Chain, nil, contracts.WithLog(log.Named("contracts")))
	if err != nil {
		t.Fatal(err)
	}
	expectHeight(t, store.started, 20-contracts.ReorgBuffer)

	// chain processing must not wait on the blocked expiry
	setTip(t, cn.Store, 30)
	for range 5 {
		within(t, time.Second, func() {
			if err := cm.ProcessActions(types.ChainIndex{Height: 30}); err != nil {
				t.Error(err)
			}
		})
	}

	// the queued signals coalesce into one run at the latest tip
	store.release <- struct{}{}
	expectHeight(t, store.started, 30-contracts.ReorgBuffer)

	// closing cancels the in-progress run
	within(t, 5*time.Second, func() { cm.Close() })
	select {
	case h := <-store.started:
		t.Fatalf("unexpected expiry at height %d after close", h)
	default:
	}
}
