package storage_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"go.sia.tech/core/types"
	"go.sia.tech/hostd/v2/host/storage"
	"go.sia.tech/hostd/v2/internal/testutil"
	"go.sia.tech/hostd/v2/persist/sqlite"
	"go.uber.org/zap/zaptest"
)

// blockingVolumeStore blocks temp sector expiry until released or cancelled.
type blockingVolumeStore struct {
	*sqlite.Store
	started chan uint64
	release chan struct{}
}

func (s *blockingVolumeStore) ExpireTempSectorsAtTip(ctx context.Context) error {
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
	return s.Store.ExpireTempSectorsAtTip(ctx)
}

func TestTempSectorExpiryDoesNotBlockProcessActions(t *testing.T) {
	log := zaptest.NewLogger(t)
	db, err := sqlite.OpenDatabase(filepath.Join(t.TempDir(), "hostd.db"), log.Named("sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	store := &blockingVolumeStore{
		Store:   db,
		started: make(chan uint64, 10),
		release: make(chan struct{}),
	}

	// a backlog from before startup is expired without waiting for a block
	testutil.SetTip(t, db, 10)
	vm, err := storage.NewVolumeManager(store, storage.WithLogger(log.Named("volumes")))
	if err != nil {
		t.Fatal(err)
	}
	testutil.ExpectHeight(t, store.started, 10)

	// chain processing must not wait on the blocked expiry
	testutil.SetTip(t, db, 20)
	for range 5 {
		testutil.Within(t, time.Second, func() {
			if err := vm.ProcessActions(types.ChainIndex{Height: 20}); err != nil {
				t.Error(err)
			}
		})
	}

	// the queued signals coalesce into one run at the latest tip
	store.release <- struct{}{}
	testutil.ExpectHeight(t, store.started, 20)

	// closing cancels the in-progress run
	testutil.Within(t, 5*time.Second, func() { vm.Close() })
	select {
	case h := <-store.started:
		t.Fatalf("unexpected expiry at tip %d after close", h)
	default:
	}
}
