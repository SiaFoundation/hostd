package contracts_test

import (
	"context"
	"testing"
	"time"

	"go.sia.tech/core/types"
	"go.sia.tech/hostd/v2/host/contracts"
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

func (s *blockingContractStore) ExpireV2ContractSectorsAtTip(ctx context.Context) error {
	tip, err := s.Store.Tip()
	if err != nil {
		return err
	}
	s.started <- tip.Height
	select {
	case <-s.release:
	case <-ctx.Done():
		return ctx.Err()
	}
	return s.Store.ExpireV2ContractSectorsAtTip(ctx)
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
	testutil.SetTip(t, cn.Store, 20)
	cm, err := contracts.NewManager(store, nil, cn.Chain, nil, contracts.WithLog(log.Named("contracts")))
	if err != nil {
		t.Fatal(err)
	}
	testutil.ExpectHeight(t, store.started, 20)

	// chain processing must not wait on the blocked expiry
	testutil.SetTip(t, cn.Store, 30)
	for range 5 {
		testutil.Within(t, time.Second, func() {
			if err := cm.ProcessActions(types.ChainIndex{Height: 30}); err != nil {
				t.Error(err)
			}
		})
	}

	// the queued signals coalesce into one run at the latest tip
	store.release <- struct{}{}
	testutil.ExpectHeight(t, store.started, 30)

	// closing cancels the in-progress run
	testutil.Within(t, 5*time.Second, func() { cm.Close() })
	select {
	case h := <-store.started:
		t.Fatalf("unexpected expiry at tip %d after close", h)
	default:
	}
}
