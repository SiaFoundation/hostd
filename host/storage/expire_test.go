package storage_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"go.sia.tech/core/types"
	"go.sia.tech/hostd/v2/host/storage"
	"go.sia.tech/hostd/v2/index"
	"go.sia.tech/hostd/v2/persist/sqlite"
	"go.uber.org/zap/zaptest"
)

// blockingVolumeStore blocks temp sector expiry until released or cancelled.
type blockingVolumeStore struct {
	*sqlite.Store
	started chan uint64
	release chan struct{}
}

func (s *blockingVolumeStore) ExpireTempSectors(ctx context.Context, height uint64) error {
	s.started <- height
	select {
	case <-s.release:
	case <-ctx.Done():
		return ctx.Err()
	}
	return s.Store.ExpireTempSectors(ctx, height)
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

	setTip := func(height uint64) {
		t.Helper()
		if err := db.UpdateChainState(func(tx index.UpdateTx) error {
			return tx.SetLastIndex(types.ChainIndex{Height: height})
		}); err != nil {
			t.Fatal(err)
		}
	}
	expectHeight := func(want uint64) {
		t.Helper()
		select {
		case got := <-store.started:
			if got != want {
				t.Fatalf("expected expiry at height %d, got %d", want, got)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for expiry at height %d", want)
		}
	}
	within := func(d time.Duration, fn func()) {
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

	// a backlog from before startup is expired without waiting for a block
	setTip(10)
	vm, err := storage.NewVolumeManager(store, storage.WithLogger(log.Named("volumes")))
	if err != nil {
		t.Fatal(err)
	}
	expectHeight(10)

	// chain processing must not wait on the blocked expiry
	setTip(20)
	for range 5 {
		within(time.Second, func() {
			if err := vm.ProcessActions(types.ChainIndex{Height: 20}); err != nil {
				t.Error(err)
			}
		})
	}

	// the queued signals coalesce into one run at the latest tip
	store.release <- struct{}{}
	expectHeight(20)

	// closing cancels the in-progress run
	within(5*time.Second, func() { vm.Close() })
	select {
	case h := <-store.started:
		t.Fatalf("unexpected expiry at height %d after close", h)
	default:
	}
}
