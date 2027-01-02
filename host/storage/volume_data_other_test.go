//go:build !windows

package storage

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

// TestVolumeDataRemoveRace asserts that a file opened by another instance while
// it is being removed is never deleted.
func TestVolumeDataRemoveRace(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hostdata.dat")
	for i := range 200 {
		d, err := openVolumeData(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			t.Fatal(err)
		}

		started, done, opened := make(chan struct{}), make(chan struct{}), make(chan volumeData, 1)
		go func() {
			defer close(opened)
			close(started)
			for {
				if d, err := openVolumeData(path, os.O_RDWR, 0600); err == nil {
					opened <- d
					return
				}
				select {
				case <-done:
					return
				default:
					runtime.Gosched()
				}
			}
		}()
		<-started
		err = d.Remove()
		close(done)
		if err != nil {
			t.Fatal(err)
		} else if other, ok := <-opened; ok {
			other.Close()
			t.Fatalf("iteration %d: opened a volume that was being removed", i)
		}
	}
}

func TestVolumeDataRemoveReplaced(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hostdata.dat")
	d, err := openVolumeData(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		t.Fatal(err)
	} else if err := os.Rename(path, path+".bak"); err != nil {
		t.Fatal(err)
	} else if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}

	if err := d.Remove(); err == nil {
		t.Fatal("expected error removing replaced file")
	} else if _, err := os.Stat(path); err != nil {
		t.Fatal(err)
	}
}

// syncErrData is a volumeData that fails to sync.
type syncErrData struct {
	volumeData
	err error
}

func (d syncErrData) Sync() error { return d.err }

func TestVolumeCloseSyncError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hostdata.dat")
	d, err := openVolumeData(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		t.Fatal(err)
	}

	errSync := errors.New("sync failed")
	v := &volume{location: path, data: syncErrData{d, errSync}}
	if err := v.Close(); !errors.Is(err, errSync) {
		t.Fatalf("expected sync error, got %v", err)
	}

	// the lock must have been released
	d, err = openVolumeData(path, os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	} else if err := d.Close(); err != nil {
		t.Fatal(err)
	}
}
