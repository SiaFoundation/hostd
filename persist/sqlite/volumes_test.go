package sqlite

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	proto4 "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	rhp4 "go.sia.tech/coreutils/rhp/v4"
	"go.sia.tech/hostd/v2/host/contracts"
	"go.sia.tech/hostd/v2/host/settings"
	"go.sia.tech/hostd/v2/host/storage"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest"
	"lukechampine.com/frand"
)

// addTestVolume is a helper to add a new volume to the database
func addTestVolume(db *Store, name string, size uint64) (storage.Volume, error) {
	volumeID, err := db.AddVolume(name, false)
	if err != nil {
		return storage.Volume{}, fmt.Errorf("failed to add volume: %w", err)
	} else if err := db.GrowVolume(volumeID, size); err != nil {
		return storage.Volume{}, fmt.Errorf("failed to grow volume: %w", err)
	} else if err := db.SetAvailable(volumeID, true); err != nil {
		return storage.Volume{}, fmt.Errorf("failed to set volume available: %w", err)
	}
	return db.Volume(volumeID)
}

func storeTestSector(t *testing.T, db *Store) (loc storage.SectorLocation) {
	t.Helper()
	err := db.AddTempSector(frand.Entropy256(), 100, func(l storage.SectorLocation) error {
		loc = l
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return
}

func TestVolumeDistributionFill(t *testing.T) {
	log := zaptest.NewLogger(t)
	db, err := OpenDatabase(filepath.Join(t.TempDir(), "test.db"), log)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if err := db.UpdateSettings(settings.Settings{VolumeDistribution: settings.VolumeDistributionFill}); err != nil {
		t.Fatal(err)
	}

	const sectors = 4
	first, err := addTestVolume(db, "first", sectors)
	if err != nil {
		t.Fatal(err)
	}
	unavailable, err := addTestVolume(db, "unavailable", sectors)
	if err != nil {
		t.Fatal(err)
	} else if err := db.SetAvailable(unavailable.ID, false); err != nil {
		t.Fatal(err)
	}
	last, err := addTestVolume(db, "last", sectors)
	if err != nil {
		t.Fatal(err)
	}

	for _, volume := range []storage.Volume{first, last} {
		for i := range uint64(sectors) {
			loc := storeTestSector(t, db)
			if loc.Volume != volume.ID || loc.Index != i {
				t.Fatalf("expected volume %d index %d, got %+v", volume.ID, i, loc)
			}
		}
	}
}

func TestVolumeDistributionDistribute(t *testing.T) {
	for _, configured := range []bool{false, true} {
		t.Run(fmt.Sprintf("configured=%v", configured), func(t *testing.T) {
			db, err := OpenDatabase(filepath.Join(t.TempDir(), "test.db"), zap.NewNop())
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()

			if configured {
				if err := db.UpdateSettings(settings.Settings{VolumeDistribution: settings.VolumeDistributionDistribute}); err != nil {
					t.Fatal(err)
				}
			}

			small, err := addTestVolume(db, "small", 100)
			if err != nil {
				t.Fatal(err)
			} else if _, err := addTestVolume(db, "large", 900); err != nil {
				t.Fatal(err)
			}

			// a tenth of the free space is in the small volume
			var n int
			for range 200 {
				if storeTestSector(t, db).Volume == small.ID {
					n++
				}
			}
			if n == 0 || n > 60 {
				t.Fatalf("expected about 20 of 200 sectors in the small volume, got %d", n)
			}
		})
	}
}

func TestStoreSectorRetry(t *testing.T) {
	db, err := OpenDatabase(filepath.Join(t.TempDir(), "test.db"), zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if err := db.UpdateSettings(settings.Settings{VolumeDistribution: settings.VolumeDistributionFill}); err != nil {
		t.Fatal(err)
	}
	bad, err := addTestVolume(db, "bad", 1)
	if err != nil {
		t.Fatal(err)
	}
	good, err := addTestVolume(db, "good", 1)
	if err != nil {
		t.Fatal(err)
	}

	var attempts []int64
	err = db.AddTempSector(frand.Entropy256(), 100, func(loc storage.SectorLocation) error {
		attempts = append(attempts, loc.Volume)
		if loc.Volume == bad.ID {
			return errors.New("write failed")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	} else if !reflect.DeepEqual(attempts, []int64{bad.ID, good.ID}) {
		t.Fatalf("expected a retry in volume %d, got %v", good.ID, attempts)
	}
}

func TestFailedWriteRotatesLocation(t *testing.T) {
	db, err := OpenDatabase(filepath.Join(t.TempDir(), "test.db"), zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	const sectors = 4
	if _, err := addTestVolume(db, "test", sectors); err != nil {
		t.Fatal(err)
	}

	writeErr := errors.New("write failed")
	for i := range uint64(2 * sectors) {
		err := db.AddTempSector(frand.Entropy256(), 100, func(loc storage.SectorLocation) error {
			if loc.Index != i%sectors {
				t.Fatalf("expected index %d, got %d", i%sectors, loc.Index)
			}
			return writeErr
		})
		if !errors.Is(err, writeErr) {
			t.Fatalf("expected write error, got %v", err)
		}
	}
}

// TestEmptyLocationLockedVolume ensures a volume whose empty locations are all
// reserved by in-flight writes is skipped.
func TestEmptyLocationLockedVolume(t *testing.T) {
	log := zaptest.NewLogger(t)
	db, err := OpenDatabase(filepath.Join(t.TempDir(), "test.db"), log)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if err := db.UpdateSettings(settings.Settings{VolumeDistribution: settings.VolumeDistributionFill}); err != nil {
		t.Fatal(err)
	}

	first, err := addTestVolume(db, "first", 1)
	if err != nil {
		t.Fatal(err)
	}
	second, err := addTestVolume(db, "second", 1)
	if err != nil {
		t.Fatal(err)
	}

	err = db.AddTempSector(frand.Entropy256(), 100, func(loc storage.SectorLocation) error {
		if loc.Volume != first.ID {
			t.Fatalf("expected volume %d, got %+v", first.ID, loc)
		}
		// the only location in the first volume is locked
		if loc := storeTestSector(t, db); loc.Volume != second.ID {
			t.Fatalf("expected volume %d, got %+v", second.ID, loc)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestVolumeSetReadOnly(t *testing.T) {
	log := zaptest.NewLogger(t)
	db, err := OpenDatabase(filepath.Join(t.TempDir(), "test.db"), log)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// add a volume that is available and writable
	volume, err := addTestVolume(db, "test", 10)
	if err != nil {
		t.Fatal(err)
	}

	// try to add a sector to the volume
	err = db.AddTempSector(frand.Entropy256(), 100, func(loc storage.SectorLocation) error { return nil })
	if err != nil {
		t.Fatal(err)
	}

	// set the volume to read-only
	if err := db.SetReadOnly(volume.ID, true); err != nil {
		t.Fatal(err)
	}

	// try to add another sector to the volume, should fail with
	// ErrNotEnoughStorage
	err = db.AddTempSector(frand.Entropy256(), 100, func(loc storage.SectorLocation) error { return nil })
	if !errors.Is(err, storage.ErrNotEnoughStorage) {
		t.Fatalf("expected ErrNotEnoughStorage, got %v", err)
	}
}

func TestAddSector(t *testing.T) {
	log := zaptest.NewLogger(t)
	db, err := OpenDatabase(filepath.Join(t.TempDir(), "test.db"), log)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	volumeID, err := db.AddVolume("test", false)
	if err != nil {
		t.Fatal(err)
	} else if err := db.SetAvailable(volumeID, true); err != nil {
		t.Fatal(err)
	}

	root := frand.Entropy256()
	// try to store a sector in the empty volume, should return
	// ErrNotEnoughStorage
	err = db.AddTempSector(root, 100, func(storage.SectorLocation) error { return nil })
	if !errors.Is(err, storage.ErrNotEnoughStorage) {
		t.Fatalf("expected ErrNotEnoughStorage, got %v", err)
	}

	// grow the volume to support a sector
	if err := db.GrowVolume(volumeID, 1); err != nil {
		t.Fatal(err)
	}
	// store the sector
	err = db.AddTempSector(root, 100, func(loc storage.SectorLocation) error {
		// check that the sector was stored in the expected location
		if loc.Volume != volumeID {
			t.Fatalf("expected volume ID %v, got %v", volumeID, loc.Volume)
		} else if loc.Index != 0 {
			t.Fatalf("expected sector index 0, got %v", loc.Index)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	// check the location was added
	loc, err := db.SectorLocation(root)
	if err != nil {
		t.Fatal(err)
	}

	if loc.Volume != volumeID {
		t.Fatalf("expected volume ID %v, got %v", volumeID, loc.Volume)
	} else if loc.Index != 0 {
		t.Fatalf("expected sector index 0, got %v", loc.Index)
	}

	volumes, err := db.Volumes()
	if err != nil {
		t.Fatal(err)
	}
	if len(volumes) != 1 {
		t.Fatalf("expected 1 volume, got %v", len(volumes))
	} else if volumes[0].UsedSectors != 1 {
		t.Fatalf("expected 1 used sector, got %v", volumes[0].UsedSectors)
	}

	// storing the sector again does not write
	err = db.AddTempSector(root, 100, func(storage.SectorLocation) error {
		t.Fatal("unexpected write for a stored sector")
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	volumes, err = db.Volumes()
	if err != nil {
		t.Fatal(err)
	}
	if len(volumes) != 1 {
		t.Fatalf("expected 1 volume, got %v", len(volumes))
	} else if volumes[0].UsedSectors != 1 {
		t.Fatalf("expected 1 used sector, got %v", volumes[0].UsedSectors)
	}

	// try to store another sector in the volume, should return
	// ErrNotEnoughStorage
	err = db.AddTempSector(frand.Entropy256(), 100, func(storage.SectorLocation) error { return nil })
	if !errors.Is(err, storage.ErrNotEnoughStorage) {
		t.Fatalf("expected ErrNotEnoughStorage, got %v", err)
	}
}

// TestStoreSectorRollbackReleasedLocation ensures that a failed write does not
// double-count a location that was already released while the sector was being
// written. fn is called outside of a transaction, so the reference can be
// cleared by a migration or a removal before the rollback runs.
func TestStoreSectorRollbackReleasedLocation(t *testing.T) {
	log := zaptest.NewLogger(t)
	db, err := OpenDatabase(filepath.Join(t.TempDir(), "test.db"), log)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	volume, err := addTestVolume(db, "test", 2)
	if err != nil {
		t.Fatal(err)
	}

	root := frand.Entropy256()
	writeErr := errors.New("write failed")
	err = db.AddTempSector(root, 100, func(loc storage.SectorLocation) error {
		// the sector is not published until fn returns
		if err := db.RemoveSector(root); !errors.Is(err, storage.ErrSectorNotFound) {
			t.Fatalf("expected unpublished sector, got %v", err)
		}
		return writeErr // cause rollback
	})
	if !errors.Is(err, writeErr) {
		t.Fatalf("expected write error, got %v", err)
	}

	// usage is unchanged after the failed write
	v, err := db.Volume(volume.ID)
	if err != nil {
		t.Fatal(err)
	} else if v.UsedSectors != 0 {
		t.Fatalf("expected 0 used sectors, got %v", v.UsedSectors)
	}

	// the volume must still be fully writable
	for range 2 {
		if err := db.AddTempSector(frand.Entropy256(), 100, func(storage.SectorLocation) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	if v, err := db.Volume(volume.ID); err != nil {
		t.Fatal(err)
	} else if v.UsedSectors != 2 {
		t.Fatalf("expected 2 used sectors, got %v", v.UsedSectors)
	}
}

// TestForceRemoveVolumeSectorsUsage ensures that force deleting a volume's
// sectors keeps used_sectors in step with each batch, so an interrupted
// removal does not leave the counter above the number of stored sectors.
func TestForceRemoveVolumeSectorsUsage(t *testing.T) {
	log := zaptest.NewLogger(t)
	db, err := OpenDatabase(filepath.Join(t.TempDir(), "test.db"), log)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// size the volume to a single batch so one call removes every sector
	const sectors = 3
	volume, err := addTestVolume(db, "test", sectors)
	if err != nil {
		t.Fatal(err)
	}

	for range sectors {
		if err := db.AddTempSector(frand.Entropy256(), 100, func(storage.SectorLocation) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	if v, err := db.Volume(volume.ID); err != nil {
		t.Fatal(err)
	} else if v.UsedSectors != sectors {
		t.Fatalf("expected %v used sectors, got %v", sectors, v.UsedSectors)
	}

	// removing the sectors without first migrating them should cause them all
	// to be lost and used sectors to be decremented to 0
	removed, lost, err := db.batchRemoveVolumeSectors(volume.ID, true)
	if err != nil {
		t.Fatal(err)
	} else if removed != sectors {
		t.Fatalf("expected %v removed, got %v", sectors, removed)
	} else if lost != sectors {
		t.Fatalf("expected %v lost, got %v", sectors, lost)
	}

	// the volume row still exists at this point; its metadata must match the
	// now-empty volume_sectors table
	v, err := db.Volume(volume.ID)
	if err != nil {
		t.Fatal(err)
	} else if v.UsedSectors != 0 {
		t.Fatalf("expected 0 used sectors, got %v", v.UsedSectors)
	} else if v.TotalSectors != 0 {
		t.Fatalf("expected 0 total sectors, got %v", v.TotalSectors)
	}
}

func TestHasSector(t *testing.T) {
	log := zaptest.NewLogger(t)
	db, err := OpenDatabase(filepath.Join(t.TempDir(), "test.db"), log)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	volumeID, err := db.AddVolume("test", false)
	if err != nil {
		t.Fatal(err)
	} else if err := db.SetAvailable(volumeID, true); err != nil {
		t.Fatal(err)
	} else if err := db.GrowVolume(volumeID, 1); err != nil {
		t.Fatal(err)
	}

	root := frand.Entropy256()
	// store the sector
	err = db.AddTempSector(root, 100, func(loc storage.SectorLocation) error {
		// check that the sector was stored in the expected location
		if loc.Volume != volumeID {
			t.Fatalf("expected volume ID %v, got %v", volumeID, loc.Volume)
		} else if loc.Index != 0 {
			t.Fatalf("expected sector index 0, got %v", loc.Index)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	// check the location was added
	loc, err := db.SectorLocation(root)
	if err != nil {
		t.Fatal(err)
	}

	if loc.Volume != volumeID {
		t.Fatalf("expected volume ID %v, got %v", volumeID, loc.Volume)
	} else if loc.Index != 0 {
		t.Fatalf("expected sector index 0, got %v", loc.Index)
	}

	// the sector exists while it is referenced by temp storage
	exists, err := db.HasSector(root)
	if err != nil {
		t.Fatal(err)
	} else if !exists {
		t.Fatal("expected sector to exist")
	}

	if err := expireTempSectorsAt(db, 100); err != nil {
		t.Fatal(err)
	}

	// the sector no longer exists once it is unreferenced
	exists, err = db.HasSector(root)
	if err != nil {
		t.Fatal(err)
	} else if exists {
		t.Fatal("expected sector to not exist")
	}
}

func TestVolumeAdd(t *testing.T) {
	log := zaptest.NewLogger(t)
	db, err := OpenDatabase(filepath.Join(t.TempDir(), "test.db"), log)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	var volumes []storage.Volume
	for i := 1; i <= 5; i++ {
		localPath := fmt.Sprintf("test %v", i)
		volumeID, err := db.AddVolume(localPath, false)
		if err != nil {
			t.Fatal(err)
		}

		volume, err := db.Volume(volumeID)
		if err != nil {
			t.Fatal(err)
		} else if volume.ID != int64(i) {
			t.Fatalf("expected volume ID to be %v, got %v", i, volume.ID)
		} else if volume.LocalPath != localPath {
			t.Fatalf("expected local path to be %v, got %v", localPath, volume.LocalPath)
		}

		dbVolumes, err := db.Volumes()
		if err != nil {
			t.Fatal(err)
		} else if len(dbVolumes) != i {
			t.Fatalf("expected %v volumes, got %v", i, len(volumes))
		}

		added, err := db.Volume(volumeID)
		if err != nil {
			t.Fatal(err)
		}
		volumes = append(volumes, added)
	}

	dbVolumes, err := db.Volumes()
	if err != nil {
		t.Fatal(err)
	}
	if len(dbVolumes) != len(volumes) {
		t.Fatalf("expected %v volumes, got %v", len(volumes), len(dbVolumes))
	}

	for i, volume := range volumes {
		dbVolume := dbVolumes[i]
		if !reflect.DeepEqual(volume, dbVolume) {
			t.Fatalf("expected volume to be %v, got %v", volume, dbVolume)
		}
	}
}

func TestGrowVolume(t *testing.T) {
	const initialSectors = 64
	log := zaptest.NewLogger(t)
	db, err := OpenDatabase(filepath.Join(t.TempDir(), "test.db"), log)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	volume, err := addTestVolume(db, "test", initialSectors)
	if err != nil {
		t.Fatal(err)
	}

	volumes, err := db.Volumes()
	if err != nil {
		t.Fatal(err)
	} else if len(volumes) != 1 {
		t.Fatalf("expected 1 volume, got %v", len(volumes))
	} else if volumes[0].UsedSectors != 0 {
		t.Fatalf("expected 0 used sectors, got %v", volumes[0].UsedSectors)
	} else if volumes[0].TotalSectors != initialSectors {
		t.Fatalf("expected %v total sectors, got %v", initialSectors, volumes[0].TotalSectors)
	} else if m, err := db.Metrics(time.Now()); err != nil {
		t.Fatal(err)
	} else if m.Storage.TotalSectors != initialSectors {
		t.Fatalf("expected %v total sectors, got %v", initialSectors, m.Storage.TotalSectors)
	}

	// double the number of sectors in the volume
	if err := db.GrowVolume(volume.ID, initialSectors*2); err != nil {
		t.Fatal(err)
	}

	// check that the volume's available sectors match
	volumes, err = db.Volumes()
	if err != nil {
		t.Fatal(err)
	} else if len(volumes) != 1 {
		t.Fatalf("expected 1 volume, got %v", len(volumes))
	} else if volumes[0].UsedSectors != 0 {
		t.Fatalf("expected 0 used sectors, got %v", volumes[0].UsedSectors)
	} else if volumes[0].TotalSectors != initialSectors*2 {
		t.Fatalf("expected %v total sectors, got %v", initialSectors*2, volumes[0].TotalSectors)
	} else if m, err := db.Metrics(time.Now()); err != nil {
		t.Fatal(err)
	} else if m.Storage.TotalSectors != initialSectors*2 {
		t.Fatalf("expected %v total sectors, got %v", initialSectors*2, m.Storage.TotalSectors)
	}

	// add a second volume
	volume2, err := addTestVolume(db, "test2", initialSectors/2)
	if err != nil {
		t.Fatal(err)
	}

	if volume, err := db.Volume(volume2.ID); err != nil {
		t.Fatal(err)
	} else if volume.ID != volume2.ID {
		t.Fatalf("expected volume ID %v, got %v", volume2.ID, volume.ID)
	} else if volume.UsedSectors != 0 {
		t.Fatalf("expected 0 used sectors, got %v", volume.UsedSectors)
	} else if volume.TotalSectors != initialSectors/2 {
		t.Fatalf("expected %v total sectors, got %v", initialSectors/2, volume.TotalSectors)
	}

	volumes, err = db.Volumes()
	if err != nil {
		t.Fatal(err)
	} else if len(volumes) != 2 {
		t.Fatalf("expected 2 volumes, got %v", len(volumes))
	} else if volumes[0].UsedSectors != 0 {
		t.Fatalf("expected 0 used sectors, got %v", volumes[0].UsedSectors)
	} else if volumes[0].TotalSectors != initialSectors*2 {
		t.Fatalf("expected %v total sectors, got %v", initialSectors*2, volumes[0].TotalSectors)
	} else if volumes[1].TotalSectors != initialSectors/2 {
		t.Fatalf("expected %v total sectors, got %v", initialSectors/2, volumes[1].TotalSectors)
	} else if m, err := db.Metrics(time.Now()); err != nil {
		t.Fatal(err)
	} else if n := uint64((initialSectors * 2) + (initialSectors / 2)); m.Storage.TotalSectors != n {
		t.Fatalf("expected %v total sectors, got %v", n, m.Storage.TotalSectors)
	}
}

func TestShrinkVolume(t *testing.T) {
	const initialSectors = 64
	log := zaptest.NewLogger(t)
	db, err := OpenDatabase(filepath.Join(t.TempDir(), "test.db"), log)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	volume, err := addTestVolume(db, "test", initialSectors)
	if err != nil {
		t.Fatal(err)
	} else if m, err := db.Metrics(time.Now()); err != nil {
		t.Fatal(err)
	} else if m.Storage.TotalSectors != initialSectors {
		t.Fatalf("expected %v total sectors, got %v", initialSectors, m.Storage.TotalSectors)
	}

	// shrink the volume by half
	if err := db.ShrinkVolume(volume.ID, initialSectors/2); err != nil {
		t.Fatal(err)
	} else if m, err := db.Metrics(time.Now()); err != nil {
		t.Fatal(err)
	} else if m.Storage.TotalSectors != initialSectors/2 {
		t.Fatalf("expected %v total sectors, got %v", initialSectors/2, m.Storage.TotalSectors)
	}

	// add a few sectors
	for i := range 5 {
		err := db.AddTempSector(frand.Entropy256(), 100, func(loc storage.SectorLocation) error {
			if loc.Volume != volume.ID {
				t.Fatalf("expected volume ID %v, got %v", volume.ID, loc.Volume)
			} else if loc.Index != uint64(i) {
				t.Fatalf("expected sector index %v, got %v", i, loc.Index)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	// check that the volume cannot be shrunk below the used sectors
	if err := db.ShrinkVolume(volume.ID, 2); !errors.Is(err, storage.ErrVolumeNotEmpty) {
		t.Fatalf("expected ErrVolumeNotEmpty, got %v", err)
	}

	// check that the volume can be shrunk to the used sectors
	if err := db.ShrinkVolume(volume.ID, 5); err != nil {
		t.Fatal(err)
	} else if m, err := db.Metrics(time.Now()); err != nil {
		t.Fatal(err)
	} else if m.Storage.TotalSectors != 5 {
		t.Fatalf("expected %v total sectors, got %v", 5, m.Storage.TotalSectors)
	}
}

// TestGrowVolumeInterruptedRemoval ensures a volume whose removal stopped
// partway can be grown back to its original size.
func TestGrowVolumeInterruptedRemoval(t *testing.T) {
	for _, force := range []bool{false, true} {
		t.Run(fmt.Sprintf("force=%v", force), func(t *testing.T) {
			db, err := OpenDatabase(filepath.Join(t.TempDir(), "test.db"), zap.NewNop())
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()

			volume, err := addTestVolume(db, "test", 2*sqlSectorBatchSize)
			if err != nil {
				t.Fatal(err)
			}

			if _, _, err := db.batchRemoveVolumeSectors(volume.ID, force); err != nil {
				t.Fatal(err)
			} else if err := db.GrowVolume(volume.ID, 2*sqlSectorBatchSize); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestMigrateSourceNotPruned(t *testing.T) {
	db, err := OpenDatabase(filepath.Join(t.TempDir(), "test.db"), zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	source, err := addTestVolume(db, "source", 1)
	if err != nil {
		t.Fatal(err)
	}
	// an unreferenced sector is a prune candidate
	root := frand.Entropy256()
	if err := db.AddTempSector(root, 100, func(storage.SectorLocation) error { return nil }); err != nil {
		t.Fatal(err)
	} else if err := expireTempSectorsAt(db, 100); err != nil {
		t.Fatal(err)
	} else if err := db.SetReadOnly(source.ID, true); err != nil {
		t.Fatal(err)
	}
	destination, err := addTestVolume(db, "destination", 1)
	if err != nil {
		t.Fatal(err)
	}

	migrated, failed, err := db.MigrateSectors(context.Background(), source.ID, 0, func(from, _ storage.SectorLocation) error {
		// the sweep must not release the source while it is being copied
		if err := db.PruneSectors(context.Background()); err != nil {
			t.Fatal(err)
		} else if loc, err := db.SectorLocation(root); err != nil {
			t.Fatal(err)
		} else if loc.ID != from.ID {
			t.Fatalf("source released during copy: %+v", loc)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	} else if migrated != 1 || failed != 0 {
		t.Fatalf("unexpected counts: %d migrated, %d failed", migrated, failed)
	}
	if loc, err := db.SectorLocation(root); err != nil {
		t.Fatal(err)
	} else if loc.Volume != destination.ID {
		t.Fatalf("sector remains in volume %d", loc.Volume)
	}
	// once unlocked, the sweep removes it
	if err := db.PruneSectors(context.Background()); err != nil {
		t.Fatal(err)
	} else if _, err := db.SectorLocation(root); !errors.Is(err, storage.ErrSectorNotFound) {
		t.Fatalf("expected pruned sector, got %v", err)
	}
}

func TestMigrateDestinationLocks(t *testing.T) {
	for _, failCommit := range []bool{false, true} {
		t.Run(fmt.Sprintf("failCommit=%v", failCommit), func(t *testing.T) {
			db, err := OpenDatabase(filepath.Join(t.TempDir(), "test.db"), zap.NewNop())
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			source, err := addTestVolume(db, "source", 1)
			if err != nil {
				t.Fatal(err)
			}
			root := types.Hash256(frand.Entropy256())
			if err := db.AddTempSector(root, 100, func(storage.SectorLocation) error { return nil }); err != nil {
				t.Fatal(err)
			} else if err := db.SetReadOnly(source.ID, true); err != nil {
				t.Fatal(err)
			}
			destination, err := addTestVolume(db, "destination", 2)
			if err != nil {
				t.Fatal(err)
			}
			// steer the allocator to index 1
			err = db.writeTransaction(func(tx *txn) error {
				_, err := tx.Exec(`UPDATE volume_sectors SET sector_writes=1 WHERE volume_id=$1 AND volume_index=0`, destination.ID)
				return err
			})
			if err != nil {
				t.Fatal(err)
			}
			migrated, failed, err := db.MigrateSectors(context.Background(), source.ID, 0, func(from, to storage.SectorLocation) error {
				if to.Volume != destination.ID || to.Index != 1 {
					t.Fatalf("unexpected destination: %+v", to)
				}
				for _, force := range []bool{false, true} {
					if err := db.RemoveVolume(destination.ID, force); err == nil {
						t.Fatalf("removed reserved destination with force=%v", force)
					}
				}
				if err := db.ShrinkVolume(destination.ID, 1); err == nil {
					t.Fatal("shrunk reserved destination")
				}
				// a reservation inside the retained range does not block shrinking
				if err := db.GrowVolume(destination.ID, 3); err != nil {
					t.Fatal(err)
				} else if err := db.ShrinkVolume(destination.ID, 2); err != nil {
					t.Fatal(err)
				}
				if vol, err := db.Volume(destination.ID); err != nil {
					t.Fatal(err)
				} else if vol.TotalSectors != 2 || vol.UsedSectors != 0 {
					t.Fatalf("destination changed: %+v", vol)
				}
				if failCommit {
					// fail the location swap
					return db.writeTransaction(func(tx *txn) error {
						_, err := tx.Exec(`CREATE TRIGGER fail_migration BEFORE UPDATE OF sector_id ON volume_sectors
WHEN NEW.sector_id IS NOT NULL
BEGIN SELECT RAISE(ABORT, 'injected migration failure'); END`)
						return err
					})
				}
				return nil
			})
			if failCommit && err == nil || !failCommit && err != nil {
				t.Fatalf("unexpected migration error: %v", err)
			} else if failed != 0 || failCommit && migrated != 0 || !failCommit && migrated != 1 {
				t.Fatalf("unexpected counts: %d migrated, %d failed", migrated, failed)
			}
			var locks int
			if err := db.readerDB.QueryRow(`SELECT COUNT(*) FROM volume_sector_locks`).Scan(&locks); err != nil {
				t.Fatal(err)
			} else if locks != 0 {
				t.Fatalf("migration left %d locks", locks)
			}
			if failCommit {
				if loc, err := db.SectorLocation(root); err != nil {
					t.Fatal(err)
				} else if loc.Volume != source.ID {
					t.Fatalf("source was not restored: %+v", loc)
				}
				if err := db.ShrinkVolume(destination.ID, 1); err != nil {
					t.Fatal(err)
				} else if err := db.RemoveVolume(destination.ID, false); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestMigrateConcurrency(t *testing.T) {
	const initialSectors = 256
	log := zap.NewNop()
	db, err := OpenDatabase(filepath.Join(t.TempDir(), "test.db"), log)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	v1, err := addTestVolume(db, "test", initialSectors)
	if err != nil {
		t.Fatal(err)
	}

	// fill the volume
	for range initialSectors {
		if err := db.AddTempSector(frand.Entropy256(), 100, func(storage.SectorLocation) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}

	v1, err = db.Volume(v1.ID)
	if err != nil {
		t.Fatal(err)
	} else if v1.TotalSectors != v1.UsedSectors {
		t.Fatalf("expected v1 to be full")
	}

	// add a secondary volume to accept the sectors
	_, err = addTestVolume(db, "test2", initialSectors*2)
	if err != nil {
		t.Fatal(err)
	}

	if err := db.SetReadOnly(v1.ID, true); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// prevent database close panic by waiting until migration has stopped or completed
	var wg sync.WaitGroup
	wg.Go(func() {
		_, _, err := db.MigrateSectors(ctx, v1.ID, 0, func(from, to storage.SectorLocation) error {
			// simulate disk i/o
			time.Sleep(50 * time.Millisecond)
			return nil
		})
		if err != nil && !errors.Is(err, context.Canceled) {
			panic(err)
		}
	})

	// fill the second volume
	for range initialSectors {
		root := types.Hash256(frand.Entropy256())
		err := db.AddTempSector(root, 100, func(storage.SectorLocation) error {
			// simulate disk i/o
			time.Sleep(10 * time.Millisecond)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		log.Debug("stored sector", zap.Stringer("root", root))
	}

	cancel()
	wg.Wait()

	v1, err = db.Volume(v1.ID)
	if err != nil {
		t.Fatal(err)
	} else if v1.TotalSectors == v1.UsedSectors {
		t.Fatalf("expected v1 to have migrated sectors")
	}
}

func TestRemoveVolume(t *testing.T) {
	const initialSectors = 128
	log := zaptest.NewLogger(t)
	db, err := OpenDatabase(filepath.Join(t.TempDir(), "test.db"), log)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	volume, err := addTestVolume(db, "test", initialSectors)
	if err != nil {
		t.Fatal(err)
	}

	// check that the empty volume can be removed
	if err := db.RemoveVolume(volume.ID, false); err != nil {
		t.Fatal(err)
	}

	// add another volume
	volume, err = addTestVolume(db, "test", initialSectors)
	if err != nil {
		t.Fatal(err)
	}

	// add a few sectors
	for i := range 5 {
		sectorRoot := frand.Entropy256()
		err := db.AddTempSector(sectorRoot, uint64(i), func(loc storage.SectorLocation) error {
			if loc.Volume != volume.ID {
				t.Fatalf("expected volume ID %v, got %v", volume.ID, loc.Volume)
			} else if loc.Index != uint64(i) {
				t.Fatalf("expected sector index 0, got %v", loc.Index)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	// check that the metrics were updated correctly
	if m, err := db.Metrics(time.Now()); err != nil {
		t.Fatal(err)
	} else if m.Storage.TotalSectors != initialSectors {
		t.Fatalf("expected %v total sectors, got %v", initialSectors, m.Storage.TotalSectors)
	} else if m.Storage.PhysicalSectors != 5 {
		t.Fatalf("expected %v used sectors, got %v", 5, m.Storage.PhysicalSectors)
	}

	// check that the volume cannot be removed
	if err := db.RemoveVolume(volume.ID, false); !errors.Is(err, storage.ErrVolumeNotEmpty) {
		t.Fatalf("expected ErrVolumeNotEmpty, got %v", err)
	}

	// expire all of the temporary sectors
	if err := expireTempSectorsAt(db, 5); err != nil {
		t.Fatal(err)
	} else if err := db.PruneSectors(context.Background()); err != nil {
		t.Fatal(err)
	}

	// check that the volume can be removed
	if err := db.RemoveVolume(volume.ID, false); err != nil {
		t.Fatal(err)
	}

	// check that the metrics were updated correctly
	if m, err := db.Metrics(time.Now()); err != nil {
		t.Fatal(err)
	} else if m.Storage.TotalSectors != 0 {
		t.Fatalf("expected %v total sectors, got %v", 0, m.Storage.TotalSectors)
	} else if m.Storage.PhysicalSectors != 0 {
		t.Fatalf("expected %v used sectors, got %v", 0, m.Storage.PhysicalSectors)
	}
}

func TestMigrateSectors(t *testing.T) {
	const initialSectors = 64
	log := zaptest.NewLogger(t)
	db, err := OpenDatabase(filepath.Join(t.TempDir(), "test.db"), log)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	volume, err := addTestVolume(db, "test", initialSectors)
	if err != nil {
		t.Fatal(err)
	}

	// store enough sectors to fill the volume
	roots := make([]types.Hash256, initialSectors)
	for i := range roots {
		root := frand.Entropy256()
		roots[i] = root
		err := db.AddTempSector(root, 100, func(loc storage.SectorLocation) error {
			if loc.Volume != volume.ID {
				t.Fatalf("expected volume ID %v, got %v", volume.ID, loc.Volume)
			} else if loc.Index != uint64(i) {
				t.Fatalf("expected sector index %v, got %v", i, loc.Index)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		} else if err := db.AddTemporarySectors([]storage.TempSector{{Root: root, Expiration: uint64(i)}}); err != nil {
			t.Fatal(err)
		}
	}

	// remove the first half of the sectors
	for _, root := range roots[:initialSectors/2] {
		if err := db.RemoveSector(root); err != nil {
			t.Fatal(err)
		}
	}

	roots = roots[initialSectors/2:]
	// migrate the remaining sectors to the first half of the volume
	var i int
	migrated, failed, err := db.MigrateSectors(context.Background(), volume.ID, initialSectors/2, func(from, to storage.SectorLocation) error {
		if to.Volume != volume.ID {
			t.Fatalf("expected volume ID %v, got %v", volume.ID, to.Volume)
		} else if to.Index != uint64(i) {
			t.Fatalf("expected sector index %v, got %v", i, to.Index)
		} else if to.Root != roots[i] {
			t.Fatalf("expected sector root index %d %v, got %v", i, roots[i], to.Root)
		}
		i++
		return nil
	})
	if err != nil {
		t.Fatal(err)
	} else if i != 32 {
		t.Fatalf("expected 32 sectors, got %v", i)
	} else if migrated != 32 {
		t.Fatalf("expected 32 migrated sectors, got %v", migrated)
	} else if failed != 0 {
		t.Fatalf("expected 0 failed sectors, got %v", failed)
	}

	// check that the sector metadata has been updated
	for i, root := range roots {
		if loc, err := db.SectorLocation(root); err != nil {
			t.Fatal(err)
		} else if loc.Volume != volume.ID {
			t.Fatalf("expected volume ID %v, got %v", volume.ID, loc.Volume)
		} else if loc.Index != uint64(i) {
			t.Fatalf("expected sector index %v, got %v", i, loc.Index)
		}
	}

	// add a second volume with only a quarter of the initial space
	volume2, err := addTestVolume(db, "test2", initialSectors/4)
	if err != nil {
		t.Fatal(err)
	} else if err := db.SetReadOnly(volume.ID, true); err != nil { // set the volume to read-onl
		t.Fatal(err)
	}

	// migrate the remaining sectors from the first volume; should partially complete
	migrated, failed, err = db.MigrateSectors(context.Background(), volume.ID, 0, func(from, to storage.SectorLocation) error {
		return nil
	})
	if !errors.Is(err, storage.ErrNotEnoughStorage) {
		t.Fatalf("expected not enough storage error, got %v", err)
	} else if migrated != initialSectors/4 {
		t.Fatalf("expected %v migrated sectors, got %v", initialSectors/4, migrated)
	} else if failed != 0 {
		t.Fatalf("expected %v failed sectors, got %v", initialSectors-(initialSectors/4), failed)
	}

	// check that volume 2 is now full
	v2, err := db.Volume(volume2.ID)
	if err != nil {
		t.Fatal(err)
	} else if v2.ID != volume2.ID {
		t.Fatalf("expected volume ID %v, got %v", volume2.ID, v2.ID)
	} else if v2.UsedSectors != v2.TotalSectors {
		t.Fatalf("expected volume to be full, got %v/%v", v2.UsedSectors, v2.TotalSectors)
	}

	// check that volume 1 was reduced by the same amount
	v1, err := db.Volume(volume.ID)
	if err != nil {
		t.Fatal(err)
	} else if v1.ID != volume.ID {
		t.Fatalf("expected volume ID %v, got %v", volume.ID, v1.ID)
	} else if v1.UsedSectors != initialSectors/4 {
		t.Fatalf("expected volume to have %v sectors, got %v/%v", initialSectors/4, v1.UsedSectors, v1.TotalSectors)
	}
}

func TestPrune(t *testing.T) {
	const sectors = 75

	log := zaptest.NewLogger(t)
	db, err := OpenDatabase(filepath.Join(t.TempDir(), "test.db"), log)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	volume, err := addTestVolume(db, "test", sectors)
	if err != nil {
		t.Fatal(err)
	}

	// store enough sectors to fill the volume
	roots := make([]types.Hash256, 0, sectors)
	for i := range sectors {
		root := frand.Entropy256()
		err := db.AddTempSector(root, 50, func(loc storage.SectorLocation) error {
			if loc.Volume != volume.ID {
				t.Fatalf("expected volume ID %v, got %v", volume.ID, loc.Volume)
			} else if loc.Index != uint64(i) {
				t.Fatalf("expected sector index %v, got %v", i, loc.Index)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		roots = append(roots, root)
	}
	// expire the upload references so only the references added below remain
	if err := expireTempSectorsAt(db, 50); err != nil {
		t.Fatal(err)
	}

	renterKey := types.NewPrivateKeyFromSeed(frand.Bytes(32))
	hostKey := types.NewPrivateKeyFromSeed(frand.Bytes(32))

	revisionNumber := uint64(0)
	addContract := func(t *testing.T, proofHeight, expirationHeight uint64) contracts.V2Contract {
		t.Helper()
		c := contracts.V2Contract{
			ID: frand.Entropy256(),
			V2FileContract: types.V2FileContract{
				RenterPublicKey:  renterKey.PublicKey(),
				HostPublicKey:    hostKey.PublicKey(),
				RevisionNumber:   revisionNumber,
				ProofHeight:      proofHeight,
				ExpirationHeight: expirationHeight,
			},
		}
		revisionNumber++
		if err := db.AddV2Contract(c, rhp4.TransactionSet{}); err != nil {
			t.Fatal(err)
		}
		return c
	}

	addSectorsToContract := func(t *testing.T, c *contracts.V2Contract, sectors []types.Hash256) {
		t.Helper()

		c.V2FileContract.RevisionNumber = revisionNumber
		c.V2FileContract.Filesize = uint64(len(sectors)) * proto4.SectorSize
		revisionNumber++
		if err := db.ReviseV2Contract(c.ID, c.V2FileContract, nil, sectors, proto4.Usage{}); err != nil {
			t.Fatal(err)
		}
	}

	resolveContract := func(t *testing.T, c contracts.V2Contract, height uint64) {
		t.Helper()

		err := db.writeTransaction(func(tx *txn) error {
			_, err := tx.Exec(`UPDATE contracts_v2 SET resolution_height=$1, resolution_block_id=$2, contract_status=$3 WHERE contract_id=$4`,
				height, encode(types.BlockID{}), contracts.V2ContractStatusSuccessful, encode(c.ID))
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	contract1Sectors, contract2Sectors, tempSectors, unreferencedSectors := roots[:10], roots[10:25], roots[25:50], roots[50:]

	c1 := addContract(t, 100, 200)
	c2 := addContract(t, 110, 210)

	// add the sectors to the contract
	addSectorsToContract(t, &c1, contract1Sectors)
	addSectorsToContract(t, &c2, contract2Sectors)

	// add the temporary sectors
	var tempRoots []storage.TempSector
	for _, root := range tempSectors {
		tempRoots = append(tempRoots, storage.TempSector{
			Root:       root,
			Expiration: 100,
		})
	}
	if err := db.AddTemporarySectors(tempRoots); err != nil {
		t.Fatal(err)
	}

	assertSectors := func(t *testing.T, temp uint64, available, deleted []types.Hash256) {
		t.Helper()

		for _, root := range available {
			if _, err := db.SectorLocation(root); err != nil {
				t.Fatalf("sector %v not found: %s", available, err)
			}
		}
		for _, root := range deleted {
			if _, err := db.SectorLocation(root); !errors.Is(err, storage.ErrSectorNotFound) {
				t.Fatalf("expected ErrSectorNotFound, got %v", err)
			}
		}

		used, _, err := db.StorageUsage()
		if err != nil {
			t.Fatalf("failed to get storage usage: %v", err)
		} else if used != uint64(len(available)) {
			t.Fatalf("expected %v sectors, got %v", used, len(available))
		}

		m, err := db.Metrics(time.Now())
		if err != nil {
			t.Fatalf("failed to get metrics: %v", err)
		} else if m.Storage.PhysicalSectors != uint64(len(available)) {
			t.Fatalf("expected %v physical sectors, got %v", len(available), m.Storage.PhysicalSectors)
		} else if m.Storage.TempSectors != temp {
			t.Fatalf("expected %v temporary sectors, got %v", temp, m.Storage.TempSectors)
		}

		// verify stored_sectors table is also being pruned
		var stored int
		if err := db.writerDB.QueryRow(`SELECT COUNT(*) FROM stored_sectors`).Scan(&stored); err != nil {
			t.Fatalf("failed to count stored_sectors: %v", err)
		} else if stored != len(available) {
			t.Fatalf("expected %d stored_sectors entries, got %d", len(available), stored)
		}
	}
	assertSectors(t, 25, roots, nil)

	// prune the unreferenced sectors
	available, deleted := roots[:len(roots)-len(unreferencedSectors)], unreferencedSectors
	if err := db.PruneSectors(context.Background()); err != nil {
		t.Fatal(err)
	}
	assertSectors(t, 25, available, deleted)

	// resolve c1 and expire its sectors
	resolveContract(t, c1, 100)
	if err := expireV2ContractSectorsAt(db, 101); err != nil {
		t.Fatal(err)
	} else if err := db.PruneSectors(context.Background()); err != nil {
		t.Fatal(err)
	}
	available, deleted = append(contract2Sectors, tempSectors...), append(deleted, contract1Sectors...)
	assertSectors(t, 25, available, deleted)

	// expire the temp sectors
	if err := expireTempSectorsAt(db, 101); err != nil {
		t.Fatal(err)
	} else if err := db.PruneSectors(context.Background()); err != nil {
		t.Fatal(err)
	}
	available, deleted = contract2Sectors, append(deleted, tempSectors...)
	assertSectors(t, 0, available, deleted)

	// resolve c2 and expire its sectors
	resolveContract(t, c2, 110)
	if err := expireV2ContractSectorsAt(db, 111); err != nil {
		t.Fatal(err)
	} else if err := db.PruneSectors(context.Background()); err != nil {
		t.Fatal(err)
	}
	available, deleted = nil, append(deleted, contract2Sectors...)
	assertSectors(t, 0, available, deleted)
}

func TestSectorRefCount(t *testing.T) {
	log := zaptest.NewLogger(t)
	db, err := OpenDatabase(filepath.Join(t.TempDir(), "test.db"), log)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if _, err := addTestVolume(db, "test", 3); err != nil {
		t.Fatal(err)
	}

	roots := make([]types.Hash256, 3)
	for i := range roots {
		roots[i] = frand.Entropy256()
		if err := db.AddTempSector(roots[i], 50, func(storage.SectorLocation) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	if err := expireTempSectorsAt(db, 50); err != nil {
		t.Fatal(err)
	}

	assertRefCounts := func(t *testing.T, expected ...int) {
		t.Helper()
		for i, root := range roots {
			var n int
			err := db.readerDB.QueryRow(`SELECT ref_count FROM stored_sectors WHERE sector_root=$1`, encode(root)).Scan(&n)
			if err != nil {
				t.Fatal(err)
			} else if n != expected[i] {
				t.Fatalf("expected ref_count %d for sector %d, got %d", expected[i], i, n)
			}
		}
	}
	assertRefCounts(t, 0, 0, 0)

	if err := db.AddTempSector(roots[0], 100, func(storage.SectorLocation) error { return nil }); err != nil {
		t.Fatal(err)
	}
	assertRefCounts(t, 1, 0, 0)

	contract := contracts.V2Contract{
		ID: frand.Entropy256(),
		V2FileContract: types.V2FileContract{
			RevisionNumber: 1,
		},
	}
	if err := db.AddV2Contract(contract, rhp4.TransactionSet{}); err != nil {
		t.Fatal(err)
	}
	revise := func(t *testing.T, oldRoots, newRoots []types.Hash256) {
		t.Helper()
		contract.V2FileContract.RevisionNumber++
		contract.V2FileContract.Filesize = uint64(len(newRoots)) * proto4.SectorSize
		if err := db.ReviseV2Contract(contract.ID, contract.V2FileContract, oldRoots, newRoots, proto4.Usage{}); err != nil {
			t.Fatal(err)
		}
	}

	// append two roots to the contract
	revise(t, nil, roots[:2])
	assertRefCounts(t, 2, 1, 0)

	// replace the second root, which updates the existing row in place
	revise(t, roots[:2], []types.Hash256{roots[0], roots[2]})
	assertRefCounts(t, 2, 0, 1)

	// trim the contract back to one root
	revise(t, []types.Hash256{roots[0], roots[2]}, roots[:1])
	assertRefCounts(t, 2, 0, 0)

	if err := expireTempSectorsAt(db, 101); err != nil {
		t.Fatal(err)
	}
	assertRefCounts(t, 1, 0, 0)

	// resolve the contract and expire its sectors
	err = db.writeTransaction(func(tx *txn) error {
		_, err := tx.Exec(`UPDATE contracts_v2 SET resolution_height=$1, resolution_block_id=$2, contract_status=$3 WHERE contract_id=$4`,
			100, encode(types.BlockID{}), contracts.V2ContractStatusSuccessful, encode(contract.ID))
		return err
	})
	if err != nil {
		t.Fatal(err)
	} else if err := expireV2ContractSectorsAt(db, 101); err != nil {
		t.Fatal(err)
	}
	// expiry only drops the reference, the sweep removes the sector
	assertRefCounts(t, 0, 0, 0)

	if err := db.PruneSectors(context.Background()); err != nil {
		t.Fatal(err)
	}
	var stored int
	if err := db.readerDB.QueryRow(`SELECT COUNT(*) FROM stored_sectors`).Scan(&stored); err != nil {
		t.Fatal(err)
	} else if stored != 0 {
		t.Fatalf("expected all sectors pruned, %d remain", stored)
	}
}

func TestPruneRepairsRefCount(t *testing.T) {
	log := zaptest.NewLogger(t)
	db, err := OpenDatabase(filepath.Join(t.TempDir(), "test.db"), log)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if _, err := addTestVolume(db, "test", 1); err != nil {
		t.Fatal(err)
	}

	root := types.Hash256(frand.Entropy256())
	if err := db.AddTempSector(root, 100, func(storage.SectorLocation) error { return nil }); err != nil {
		t.Fatal(err)
	}
	err = db.writeTransaction(func(tx *txn) error {
		_, err := tx.Exec(`UPDATE stored_sectors SET ref_count=0 WHERE sector_root=$1`, encode(root))
		return err
	})
	if err != nil {
		t.Fatal(err)
	} else if err := db.PruneSectors(context.Background()); err != nil {
		t.Fatal(err)
	} else if _, err := db.SectorLocation(root); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := db.readerDB.QueryRow(`SELECT ref_count FROM stored_sectors WHERE sector_root=$1`, encode(root)).Scan(&n); err != nil {
		t.Fatal(err)
	} else if n != 1 {
		t.Fatalf("expected repaired ref_count 1, got %d", n)
	}
}

func TestVolumeSectorLocksCleared(t *testing.T) {
	log := zaptest.NewLogger(t)
	fp := filepath.Join(t.TempDir(), "test.db")
	db, err := OpenDatabase(fp, log)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { db.Close() }()

	if _, err := addTestVolume(db, "test", 1); err != nil {
		t.Fatal(err)
	}
	var locationID int64
	if err := db.readerDB.QueryRow(`SELECT id FROM volume_sectors LIMIT 1`).Scan(&locationID); err != nil {
		t.Fatal(err)
	} else if err := db.writeTransaction(func(tx *txn) error { return lockVolumeSector(tx, locationID) }); err != nil {
		t.Fatal(err)
	} else if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db, err = OpenDatabase(fp, log)
	if err != nil {
		t.Fatal(err)
	}
	var locks int
	if err := db.readerDB.QueryRow(`SELECT COUNT(*) FROM volume_sector_locks`).Scan(&locks); err != nil {
		t.Fatal(err)
	} else if locks != 0 {
		t.Fatalf("expected locks to be cleared, got %d", locks)
	}
}

func BenchmarkVolumeGrow(b *testing.B) {
	log := zaptest.NewLogger(b)
	db, err := OpenDatabase(filepath.Join(b.TempDir(), "test.db"), log)
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	volumeID, err := db.AddVolume("test", false)
	if err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	b.ReportAllocs()
	b.ReportMetric(float64(b.N), "sectors")

	// grow the volume to b.N sectors
	if err := db.GrowVolume(volumeID, uint64(b.N)); err != nil {
		b.Fatal(err)
	}
}

func BenchmarkVolumeShrink(b *testing.B) {
	log := zaptest.NewLogger(b)
	db, err := OpenDatabase(filepath.Join(b.TempDir(), "test.db"), log)
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	volumeID, err := db.AddVolume("test", false)
	if err != nil {
		b.Fatal(err)
	}

	// grow the volume to b.N sectors
	if err := db.GrowVolume(volumeID, uint64(b.N+1)); err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	b.ReportAllocs()
	b.ReportMetric(float64(b.N), "sectors")

	// remove all sectors from the volume
	if err := db.ShrinkVolume(volumeID, 1); err != nil {
		b.Fatal(err)
	}
}

func BenchmarkVolumeMigrate(b *testing.B) {
	log := zaptest.NewLogger(b)
	db, err := OpenDatabase(filepath.Join(b.TempDir(), "test.db"), log)
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	volume1, err := addTestVolume(db, "test", uint64(b.N))
	if err != nil {
		b.Fatal(err)
	}

	roots := make([]types.Hash256, b.N)
	for i := range roots {
		roots[i] = frand.Entropy256()
		err := db.AddTempSector(roots[i], 100, func(loc storage.SectorLocation) error { return nil })
		if err != nil {
			b.Fatalf("failed to store sector %v: %v", i, err)
		}
	}

	_, err = addTestVolume(db, "test2", uint64(b.N))
	if err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	b.ReportAllocs()
	b.ReportMetric(float64(b.N), "sectors")

	// migrate all sectors from the first volume to the second
	migrated, failed, err := db.MigrateSectors(context.Background(), volume1.ID, 0, func(from, to storage.SectorLocation) error {
		return nil
	})
	if err != nil {
		b.Fatal(err)
	} else if migrated != b.N {
		b.Fatalf("expected %v migrated sectors, got %v", b.N, migrated)
	} else if failed != 0 {
		b.Fatalf("expected 0 failed sectors, got %v", failed)
	}
}

func BenchmarkStoreSector(b *testing.B) {
	const (
		sectorsPerTiB uint64 = (1 << 40) / (1 << 22)
		minSectors           = 20 * sectorsPerTiB
	)

	sectors := max(minSectors, uint64(b.N))

	log := zaptest.NewLogger(b)
	db, err := OpenDatabase(filepath.Join(b.TempDir(), "test.db"), log)
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	_, err = addTestVolume(db, "test", sectors)
	if err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	b.ReportAllocs()
	b.ReportMetric(float64(b.N), "sectors")

	for i := 0; i < b.N; i++ {
		err := db.AddTempSector(frand.Entropy256(), 100, func(loc storage.SectorLocation) error { return nil })
		if err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkStoreSectorReadOnlyVolume stores sectors while an older read-only
// volume has empty locations.
func BenchmarkStoreSectorReadOnlyVolume(b *testing.B) {
	const sectorsPerTiB uint64 = (1 << 40) / (1 << 22)

	log := zaptest.NewLogger(b)
	db, err := OpenDatabase(filepath.Join(b.TempDir(), "test.db"), log)
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	readOnly, err := addTestVolume(db, "readonly", sectorsPerTiB)
	if err != nil {
		b.Fatal(err)
	} else if err := db.SetReadOnly(readOnly.ID, true); err != nil {
		b.Fatal(err)
	}

	_, err = addTestVolume(db, "test", max(sectorsPerTiB, uint64(b.N)))
	if err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	b.ReportAllocs()
	b.ReportMetric(float64(b.N), "sectors")

	for i := 0; i < b.N; i++ {
		err := db.AddTempSector(frand.Entropy256(), 100, func(loc storage.SectorLocation) error { return nil })
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkStoreSectorParallel(b *testing.B) {
	const (
		sectorsPerTiB uint64 = (1 << 40) / (1 << 22)
		minSectors           = 20 * sectorsPerTiB
	)

	sectors := max(minSectors, uint64(b.N))

	log := zap.NewNop()
	db, err := OpenDatabase(filepath.Join(b.TempDir(), "test.db"), log)
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	_, err = addTestVolume(db, "test", sectors)
	if err != nil {
		b.Fatal(err)
	}

	for _, nThreads := range []int{5, 10, 50} {
		b.Run(fmt.Sprintf("%d", nThreads), func(b *testing.B) {
			b.ReportAllocs()
			b.ReportMetric(float64(b.N), "sectors")
			b.SetBytes(proto4.SectorSize)

			var wg sync.WaitGroup
			jobs := make(chan struct{})
			for range nThreads {
				wg.Go(func() {
					for range jobs {
						err := db.AddTempSector(frand.Entropy256(), 100, func(loc storage.SectorLocation) error { return nil })
						if err != nil {
							b.Error(err)
							return
						}
					}
				})
			}
			for i := 0; i < b.N; i++ {
				jobs <- struct{}{}
			}
			close(jobs)
			wg.Wait()
		})
	}
}

func BenchmarkReadSector(b *testing.B) {
	const (
		sectorsPerTiB uint64 = (1 << 40) / (1 << 22)
		minSectors           = 20 * sectorsPerTiB
	)

	sectors := max(minSectors, uint64(b.N))

	log := zaptest.NewLogger(b)
	db, err := OpenDatabase(filepath.Join(b.TempDir(), "test.db"), log)
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	_, err = addTestVolume(db, "test", sectors)
	if err != nil {
		b.Fatal(err)
	}

	root := frand.Entropy256()
	err = db.AddTempSector(root, 100, func(loc storage.SectorLocation) error { return nil })
	if err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	b.ReportAllocs()
	b.ReportMetric(float64(b.N), "sectors")

	for i := 0; i < b.N; i++ {
		if _, err := db.SectorLocation(root); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkReadSectorParallel(b *testing.B) {
	const (
		sectorsPerTiB uint64 = (1 << 40) / (1 << 22)
		minSectors           = 20 * sectorsPerTiB
	)

	sectors := max(minSectors, uint64(b.N))

	log := zap.NewNop()
	db, err := OpenDatabase(filepath.Join(b.TempDir(), "test.db"), log)
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	_, err = addTestVolume(db, "test", sectors)
	if err != nil {
		b.Fatal(err)
	}

	roots := make([]types.Hash256, 50)
	for i := range roots {
		err = db.AddTempSector(roots[i], 100, func(loc storage.SectorLocation) error { return nil })
		if err != nil {
			b.Fatal(err)
		}
	}

	for _, nThreads := range []int{5, 10, 50} {
		b.Run(fmt.Sprintf("%d", nThreads), func(b *testing.B) {
			b.ReportAllocs()
			b.ReportMetric(float64(b.N), "sectors")
			b.SetBytes(proto4.SectorSize)

			var wg sync.WaitGroup
			jobs := make(chan int)
			for i := range nThreads {
				wg.Go(func() {
					for range jobs {
						_, err := db.SectorLocation(roots[i])
						if err != nil {
							b.Error(err)
							return
						}
					}
				})
			}
			for i := 0; i < b.N; i++ {
				jobs <- i % len(roots)
			}
			close(jobs)
			wg.Wait()
		})
	}
}

func BenchmarkPruneSectors(b *testing.B) {
	runBenchmark := func(b *testing.B, retained uint64) {
		b.Helper()

		b.Run(fmt.Sprintf("retained=%d", retained), func(b *testing.B) {
			prunable := uint64(b.N) * sqlSectorBatchSize * 2

			log := zap.NewNop()
			db, err := OpenDatabase(filepath.Join(b.TempDir(), "test.db"), log)
			if err != nil {
				b.Fatal(err)
			}
			defer db.Close()

			if _, err := addTestVolume(db, "test", retained+prunable); err != nil {
				b.Fatal(err)
			}

			// add a contract to the database
			contract := contracts.V2Contract{
				ID: frand.Entropy256(),
				V2FileContract: types.V2FileContract{
					RevisionNumber: 1,
				},
			}

			if err := db.AddV2Contract(contract, rhp4.TransactionSet{}); err != nil {
				b.Fatal(err)
			}

			// store the retained sectors at the beginning of the table and
			// commit them to the contract so pruning must skip past them
			roots := make([]types.Hash256, 0, retained)
			for range retained {
				root := types.Hash256(frand.Entropy256())
				roots = append(roots, root)

				if err := db.AddTempSector(root, 100, func(loc storage.SectorLocation) error { return nil }); err != nil {
					b.Fatal(err)
				}
			}

			revision := contract.V2FileContract
			revision.RevisionNumber++
			revision.Filesize = proto4.SectorSize * uint64(len(roots))
			revision.FileMerkleRoot = proto4.MetaRoot(roots)

			if err := db.ReviseV2Contract(contract.ID, revision, nil, roots, proto4.Usage{}); err != nil {
				b.Fatal(err)
			}

			// the merkle cache is enabled by default
			if err := cacheTestSubtrees(db, roots); err != nil {
				b.Fatal(err)
			}

			// store the prunable sectors
			prunableRoots := make([]types.Hash256, 0, prunable)
			for range prunable {
				root := types.Hash256(frand.Entropy256())
				prunableRoots = append(prunableRoots, root)

				if err := db.AddTempSector(root, 0, func(loc storage.SectorLocation) error { return nil }); err != nil {
					b.Fatal(err)
				}
			}
			if err := expireTempSectorsAt(db, 0); err != nil {
				b.Fatal(err)
			}

			if err := cacheTestSubtrees(db, prunableRoots); err != nil {
				b.Fatal(err)
			}

			b.ResetTimer()
			b.ReportAllocs()
			b.ReportMetric(float64(retained), "retained")

			for range b.N {
				var n int
				err := db.writeTransaction(func(tx *txn) (err error) {
					n, err = pruneSectorBatch(tx, log)
					return
				})
				if err != nil {
					b.Fatal(err)
				} else if n == 0 {
					b.Fatal("expected a batch of sectors to prune")
				}
			}
		})
	}

	// each retained sector is stored during setup, so the largest volume is
	// capped at 100 GiB to keep the benchmark runnable
	for _, n := range []uint64{
		10,
		100,
		1000,
		(100 << 30) / proto4.SectorSize, // 100 GiB
	} {
		runBenchmark(b, n)
	}
}

// BenchmarkPruneSectorsFullScan measures the scan a prune pass makes when it
// finds nothing to prune.
func BenchmarkPruneSectorsFullScan(b *testing.B) {
	runBenchmark := func(b *testing.B, sectors uint64) {
		b.Helper()

		log := zap.NewNop()
		db, err := OpenDatabase(filepath.Join(b.TempDir(), "test.db"), log)
		if err != nil {
			b.Fatal(err)
		}
		defer db.Close()

		if _, err := addTestVolume(db, "test", sectors); err != nil {
			b.Fatal(err)
		}

		// add a contract to commit the sectors to
		contract := contracts.V2Contract{
			ID: frand.Entropy256(),
			V2FileContract: types.V2FileContract{
				RevisionNumber: 1,
			},
		}
		if err := db.AddV2Contract(contract, rhp4.TransactionSet{}); err != nil {
			b.Fatal(err)
		}

		roots := make([]types.Hash256, 0, sectors)
		for range sectors {
			root := types.Hash256(frand.Entropy256())
			roots = append(roots, root)

			if err := db.AddTempSector(root, 50, func(loc storage.SectorLocation) error { return nil }); err != nil {
				b.Fatal(err)
			}
		}
		if err := expireTempSectorsAt(db, 50); err != nil {
			b.Fatal(err)
		}

		// hold half the sectors in a contract and half in temp storage so
		// nothing is prunable and both NOT EXISTS branches are exercised
		contractRoots, tempRoots := roots[:len(roots)/2], roots[len(roots)/2:]

		revision := contract.V2FileContract
		revision.RevisionNumber++
		revision.Filesize = proto4.SectorSize * uint64(len(contractRoots))
		revision.FileMerkleRoot = proto4.MetaRoot(contractRoots)

		if err := db.ReviseV2Contract(contract.ID, revision, nil, contractRoots, proto4.Usage{}); err != nil {
			b.Fatal(err)
		}

		for _, root := range tempRoots {
			if err := db.AddTempSector(root, 100, func(storage.SectorLocation) error { return nil }); err != nil {
				b.Fatal(err)
			}
		}

		// the merkle cache is enabled by default
		if err := cacheTestSubtrees(db, roots); err != nil {
			b.Fatal(err)
		}

		tablePages := storedSectorsPages(db)

		b.Run(fmt.Sprintf("sectors=%d", sectors), func(b *testing.B) {
			b.ReportAllocs()
			b.ReportMetric(float64(tablePages), "tablePages")

			for range b.N {
				var n int
				err := db.writeTransaction(func(tx *txn) (err error) {
					n, err = pruneSectorBatch(tx, log)
					return
				})
				if err != nil {
					b.Fatal(err)
				} else if n != 0 {
					b.Fatal("expected nothing to prune")
				}
			}
		})
	}

	// each sector is stored during setup, so cap the largest volume
	for _, sectors := range []uint64{
		1000,
		10000,
		(100 << 30) / proto4.SectorSize, // 100 GiB
	} {
		runBenchmark(b, sectors)
	}
}

// cacheTestSubtrees populates the merkle cache for the given sector roots, as
// production does for every stored sector.
func cacheTestSubtrees(db *Store, roots []types.Hash256) error {
	// 1024 roots, 32 KiB, per sector
	subtrees := proto4.CachedSectorSubtrees(new([proto4.SectorSize]byte))
	encoded := encode(subtrees)

	const batchSize = 1000
	for i := 0; i < len(roots); i += batchSize {
		batch := roots[i:min(i+batchSize, len(roots))]

		err := db.writeTransaction(func(tx *txn) error {
			stmt, err := tx.Prepare(`INSERT INTO sector_subtree_cache (sector_id, subtree_roots)
SELECT id, $1 FROM stored_sectors WHERE sector_root=$2
ON CONFLICT (sector_id) DO UPDATE SET subtree_roots=EXCLUDED.subtree_roots`)
			if err != nil {
				return fmt.Errorf("failed to prepare statement: %w", err)
			}
			defer stmt.Close()

			for _, root := range batch {
				if _, err := stmt.Exec(encoded, encode(root)); err != nil {
					return fmt.Errorf("failed to cache subtrees: %w", err)
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// storedSectorsPages returns the number of leaf pages the stored_sectors
// b-tree occupies. Requires the sqlite_dbstat build tag, 0 without it.
func storedSectorsPages(db *Store) (pages int64) {
	err := db.transaction(func(tx *txn) error {
		return tx.QueryRow(`SELECT COUNT(*) FROM dbstat WHERE name='stored_sectors' AND pagetype='leaf'`).Scan(&pages)
	})
	if err != nil {
		return 0
	}
	return pages
}
