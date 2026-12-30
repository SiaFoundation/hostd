package storage

import (
	"errors"
	"fmt"
	"os"
	"sync"

	proto4 "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/hostd/v2/internal/filelock"
)

type (
	// volumeData wraps the methods needed to read and write sector data to a
	// volume.
	volumeData interface {
		// ReadSector reads len(p) bytes at offset without crossing a sector boundary.
		ReadSector(p []byte, offset int64) (int, error)
		// WriteSector writes a sector at a sector-aligned offset.
		WriteSector(data *[proto4.SectorSize]byte, offset int64) (int, error)

		Sync() error
		Truncate(int64) error
		Close() error
		// Remove deletes the file and closes it. A file opened by another
		// instance is never deleted.
		Remove() error
	}

	// A volume stores and retrieves sector data from a local file
	volume struct {
		recorder *sectorAccessRecorder

		// when reading or writing to the volume, a read lock should be held.
		// When resizing or updating the volume's state, a write lock should be
		// held.
		mu sync.RWMutex

		location string     // location is the path to the volume's file
		data     volumeData // data is a flatfile that stores the volume's sector data

		statsMu sync.Mutex
		stats   VolumeStats
	}

	// VolumeStats contains statistics about a volume
	VolumeStats struct {
		FailedReads      uint64  `json:"failedReads"`
		FailedWrites     uint64  `json:"failedWrites"`
		SuccessfulReads  uint64  `json:"successfulReads"`
		SuccessfulWrites uint64  `json:"successfulWrites"`
		CorruptSectors   uint64  `json:"corruptSectors"`
		Status           string  `json:"status"`
		Errors           []error `json:"errors"`
	}

	// A Volume stores and retrieves sector data
	Volume struct {
		ID           int64  `json:"id"`
		LocalPath    string `json:"localPath"`
		UsedSectors  uint64 `json:"usedSectors"`
		TotalSectors uint64 `json:"totalSectors"`
		ReadOnly     bool   `json:"readOnly"`
		Available    bool   `json:"available"`
	}

	// VolumeMeta contains the metadata of a volume.
	VolumeMeta struct {
		Volume
		VolumeStats
	}
)

// ErrVolumeNotAvailable is returned when a volume is not available
var ErrVolumeNotAvailable = errors.New("volume not available")

func (v *volume) incrementReadStats(n uint64, err error) {
	v.statsMu.Lock()
	defer v.statsMu.Unlock()
	if err != nil {
		v.stats.FailedReads++
		v.appendError(err)
		return
	}
	v.recorder.AddRead(n)
	v.stats.SuccessfulReads++
}

func (v *volume) incrementWriteStats(n uint64, err error) {
	v.statsMu.Lock()
	defer v.statsMu.Unlock()
	if err != nil {
		v.stats.FailedWrites++
		v.appendError(err)
		return
	}
	v.recorder.AddWrite(n)
	v.stats.SuccessfulWrites++
}

func (v *volume) incrementCorruptSectors() uint64 {
	v.statsMu.Lock()
	defer v.statsMu.Unlock()
	v.stats.CorruptSectors++
	return v.stats.CorruptSectors
}

func (v *volume) appendError(err error) {
	v.stats.Errors = append(v.stats.Errors, err)
	if len(v.stats.Errors) > 100 {
		v.stats.Errors = v.stats.Errors[len(v.stats.Errors)-100:]
	}
}

// Location returns the location of the volume
func (v *volume) Location() string {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.location
}

// alertID returns a deterministic alert ID for a volume and context
func (v *volume) alertID(context string) types.Hash256 {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return types.HashBytes([]byte(v.location + context))
}

// OpenVolume opens the volume at localPath
func (v *volume) OpenVolume(localPath string) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.data != nil {
		return nil
	}
	d, err := openVolumeData(localPath, os.O_RDWR, 0700)
	if err != nil {
		return err
	}
	v.location = localPath
	v.data = d
	return nil
}

// SetStatus sets the status of the volume. If the new status is resizing, the
// volume must be ready. If the new status is removing, the volume must be ready
// or unavailable.
func (v *volume) SetStatus(status string) error {
	v.mu.Lock()
	defer v.mu.Unlock()

	if v.stats.Status == status {
		return nil
	}

	switch status {
	case VolumeStatusRemoving:
		if v.stats.Status != VolumeStatusReady && v.stats.Status != VolumeStatusUnavailable {
			return fmt.Errorf("volume is %v", v.stats.Status)
		}
	case VolumeStatusResizing:
		if v.stats.Status != VolumeStatusReady {
			return fmt.Errorf("volume is %v", v.stats.Status)
		}
	case VolumeStatusReady, VolumeStatusUnavailable:
	default:
		panic("cannot set status to " + status) // developer error
	}
	v.stats.Status = status
	return nil
}

func (v *volume) Status() string {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.stats.Status
}

// ReadSector reads a chunk of data from the volume at index
func (v *volume) ReadSector(index, offset, length uint64) ([]byte, error) {
	v.mu.RLock()
	defer v.mu.RUnlock()

	if v.data == nil {
		return nil, ErrVolumeNotAvailable
	}

	data := make([]byte, length)
	n, err := v.data.ReadSector(data, int64(index*proto4.SectorSize+offset))
	if err != nil {
		return nil, fmt.Errorf("failed to read sector at index %v: %w", index, err)
	} else if uint64(n) != length {
		return nil, fmt.Errorf("short read at index %v: expected %v, got %v", index, length, n)
	}
	v.incrementReadStats(uint64(n), err)
	return data, nil
}

// WriteSector writes a sector to the volume at index
func (v *volume) WriteSector(data *[proto4.SectorSize]byte, index uint64) error {
	v.mu.RLock()
	defer v.mu.RUnlock()

	if v.data == nil {
		panic("volume not open") // developer error
	}
	n, err := v.data.WriteSector(data, int64(index*proto4.SectorSize))
	if err != nil {
		if isNotEnoughStorageErr(err) {
			err = ErrNotEnoughStorage
		} else {
			err = fmt.Errorf("failed to write sector to index %v: %w", index, err)
		}
	} else if n != proto4.SectorSize {
		err = fmt.Errorf("short write at index %v: expected %v, got %v", index, proto4.SectorSize, n)
	}
	v.incrementWriteStats(uint64(n), err)
	return err
}

// Sync syncs the volume
func (v *volume) Sync() error {
	v.mu.Lock()
	defer v.mu.Unlock()

	if v.data == nil {
		return nil
	}
	err := v.data.Sync()
	if err != nil {
		v.appendError(fmt.Errorf("failed to sync volume: %w", err))
	}
	return err
}

// Resize resizes the volume to the new number of sectors
func (v *volume) Resize(newSectors uint64) error {
	v.mu.Lock()
	defer v.mu.Unlock()

	if v.data == nil {
		return ErrVolumeNotAvailable
	}
	return v.data.Truncate(int64(newSectors * proto4.SectorSize))
}

// Stats returns the current statistics of the volume
func (v *volume) Stats() VolumeStats {
	v.statsMu.Lock()
	defer v.statsMu.Unlock()
	return v.stats
}

// Close syncs and closes the volume. The volume is closed even if the sync
// fails so that its lock is always released.
func (v *volume) Close() error {
	v.mu.Lock()
	defer v.mu.Unlock()

	if v.data == nil {
		return nil
	}
	var errs []error
	if err := v.data.Sync(); err != nil {
		errs = append(errs, fmt.Errorf("failed to sync volume: %w", err))
	}
	if err := v.data.Close(); err != nil {
		errs = append(errs, fmt.Errorf("failed to close volume: %w", err))
	}
	v.data = nil

	v.statsMu.Lock()
	defer v.statsMu.Unlock()
	v.stats.Status = VolumeStatusUnavailable
	return errors.Join(errs...)
}

// Remove closes the volume and deletes its file. It is a no-op if the volume is
// not open.
func (v *volume) Remove() error {
	v.mu.Lock()
	defer v.mu.Unlock()

	if v.data == nil {
		return nil
	}
	err := v.data.Remove()
	v.data = nil

	v.statsMu.Lock()
	defer v.statsMu.Unlock()
	v.stats.Status = VolumeStatusUnavailable
	return err
}

// lockVolumeFile exclusively locks a volume file. It is a no-op if the
// filesystem does not support locking.
func lockVolumeFile(f *os.File) error {
	if err := filelock.Lock(f); err != nil && !errors.Is(err, errors.ErrUnsupported) {
		return fmt.Errorf("failed to lock volume file: %w", err)
	}
	return nil
}
