package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	proto2 "go.sia.tech/core/rhp/v2"
	proto4 "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/coreutils/threadgroup"
	"go.sia.tech/hostd/v2/alerts"
	"go.sia.tech/hostd/v2/internal/filelock"
	"go.uber.org/zap"
	"lukechampine.com/frand"
)

const (
	// MaxTempSectorBlocks is the maximum number of blocks that a temp sector
	// can be stored for.
	MaxTempSectorBlocks = 144 * 7 // 7 days
)

// NoWritableStorageAlertID is the ID of the alert registered when volumes
// have free space, but none of it is writable.
var NoWritableStorageAlertID = frand.Entropy256()

// errRootMismatch is returned when the data at a location does not hash to the
// expected root.
var errRootMismatch = errors.New("sector root mismatch")

// CorruptSectorAlertCategory is the category of alerts registered when a sector
// fails to verify against its root while being read. Each affected volume gets
// its own alert (keyed by volume) grouped under this category.
const CorruptSectorAlertCategory = "corrupt sectors"

// VolumeStatus is the status of a volume.
const (
	VolumeStatusUnavailable = "unavailable"
	VolumeStatusCreating    = "creating"
	VolumeStatusResizing    = "resizing"
	VolumeStatusRemoving    = "removing"
	VolumeStatusReady       = "ready"
)

type (
	// Alerts can be used to register alerts.
	Alerts interface {
		Register(alerts.Alert)
		Dismiss(...types.Hash256)
		IsActive(types.Hash256) bool
	}

	// A SectorLocation is a location of a sector within a volume.
	SectorLocation struct {
		ID     int64
		Volume int64
		Index  uint64
		Root   types.Hash256
	}

	// SectorMetadata contains the metadata of a sector.
	SectorMetadata struct {
		Location       SectorLocation
		CachedSubtrees []types.Hash256
	}

	// A TempSector is a stored sector that is not attached to a contract. It
	// will be deleted after the expiration height unless it is appended to a
	// contract.
	TempSector struct {
		Root       types.Hash256
		Expiration uint64
	}

	// A SectorReference contains the references to a sector.
	SectorReference struct {
		Contracts   []types.FileContractID `json:"contracts"`
		TempStorage int                    `json:"tempStorage"`
	}

	// A VolumeManager manages storage using local volumes.
	VolumeManager struct {
		merkleCacheEnabled bool
		pruneInterval      time.Duration

		vs       VolumeStore
		recorder *sectorAccessRecorder

		alerts Alerts
		tg     *threadgroup.ThreadGroup
		log    *zap.Logger

		expireSignal chan struct{}

		mu      sync.Mutex // protects the following fields
		volumes map[int64]*volume
	}
)

// initVolume adds a volume to the volume manager. If the volume is already
// added, it is returned. The volume mutex must be held before calling this
// function.
func (vm *VolumeManager) initVolume(id int64, location string, status string, d volumeData) *volume {
	if v, ok := vm.volumes[id]; ok {
		return v
	}
	v := &volume{
		location: location,
		recorder: vm.recorder,
		stats: VolumeStats{
			Status: status,
		},
		data: d,
	}
	vm.volumes[id] = v
	return v
}

// loadVolumes opens all volumes. Volumes that are already loaded are skipped.
func (vm *VolumeManager) loadVolumes() error {
	done, err := vm.tg.Add()
	if err != nil {
		return fmt.Errorf("failed to add to threadgroup: %w", err)
	}
	defer done()

	volumes, err := vm.vs.Volumes()
	if err != nil {
		return fmt.Errorf("failed to load volumes: %w", err)
	}
	vm.mu.Lock()
	defer vm.mu.Unlock()
	// load the volumes into memory
	for _, vol := range volumes {
		// if the volume has not been loaded yet, create a new volume
		v := vm.initVolume(vol.ID, vol.LocalPath, VolumeStatusUnavailable, nil)
		if err := v.OpenVolume(vol.LocalPath); errors.Is(err, filelock.ErrLocked) {
			return fmt.Errorf("failed to open volume %q: %w", vol.LocalPath, err)
		} else if err != nil {
			v.appendError(fmt.Errorf("failed to open volume: %w", err))
			vm.log.Error("unable to open volume", zap.Error(err), zap.Int64("id", vol.ID), zap.String("path", vol.LocalPath))
			// mark the volume as unavailable
			if err := vm.vs.SetAvailable(vol.ID, false); err != nil {
				return fmt.Errorf("failed to mark volume '%v' as unavailable: %w", vol.LocalPath, err)
			}

			// register an alert
			vm.alerts.Register(alerts.Alert{
				ID:       frand.Entropy256(),
				Severity: alerts.SeverityError,
				Message:  "Failed to open volume",
				Data: map[string]any{
					"volume": vol.LocalPath,
					"error":  err.Error(),
				},
				Timestamp: time.Now(),
			})

			continue
		}
		// mark the volume as available
		if err := vm.vs.SetAvailable(vol.ID, true); err != nil {
			return fmt.Errorf("failed to mark volume '%v' as available: %w", vol.LocalPath, err)
		} else if err := v.SetStatus(VolumeStatusReady); err != nil {
			return fmt.Errorf("failed to set volume status: %w", err)
		}
		vm.log.Debug("loaded volume", zap.Int64("id", vol.ID), zap.String("path", vol.LocalPath))
	}
	// alerts are not persisted, so re-evaluate writable storage at startup
	vm.updateNoWritableStorageAlert(nil)
	return nil
}

// migrateSector migrates a sector to a new location. The sector is read from
// its current location and written to its new location. The volume is
// immediately synced after the sector is written.
func (vm *VolumeManager) migrateSector(from, to SectorLocation) error {
	// read the sector from the old location
	data, err := vm.readLocation(from, 0, proto4.SectorSize)
	if err != nil {
		return fmt.Errorf("failed to read sector: %w", err)
	}
	sector := (*[proto4.SectorSize]byte)(data)
	// calculate the returned root
	root := proto2.SectorRoot(sector)
	// verify the the sector is not corrupt
	if root != from.Root {
		return fmt.Errorf("sector corrupt: %v != %v", from.Root, root)
	} else if root != to.Root {
		// sanity check
		panic("migrateSector called with mismatched roots")
	}

	vm.mu.Lock()
	vol, ok := vm.volumes[to.Volume]
	vm.mu.Unlock()
	if !ok {
		return fmt.Errorf("volume %v not found", from.Volume)
	}
	// write the sector to the new location and sync the volume
	if err := vol.WriteSector(sector, to.Index); err != nil {
		return fmt.Errorf("failed to write sector: %w", err)
	} else if err := vol.Sync(); err != nil {
		return fmt.Errorf("failed to sync volume: %w", err)
	}
	return nil
}

// growVolume grows a volume by adding sectors to the end of the volume.
func (vm *VolumeManager) growVolume(ctx context.Context, id int64, volume *volume, oldMaxSectors, newMaxSectors uint64) error {
	log := vm.log.Named("grow").With(zap.Int64("volumeID", id), zap.Uint64("start", oldMaxSectors), zap.Uint64("end", newMaxSectors))
	if oldMaxSectors > newMaxSectors { // sanity check
		log.Panic("old sectors must be less than new sectors")
	}

	// register an alert
	alert := alerts.Alert{
		ID:       frand.Entropy256(),
		Message:  "Growing volume",
		Severity: alerts.SeverityInfo,
		Data: map[string]any{
			"volumeID":       id,
			"oldSectors":     oldMaxSectors,
			"currentSectors": oldMaxSectors,
			"targetSectors":  newMaxSectors,
		},
		Timestamp: time.Now(),
	}
	vm.alerts.Register(alert)
	// dismiss the alert when the function returns. It is the caller's
	// responsibility to register a completion alert
	defer vm.alerts.Dismiss(alert.ID)

	for current := oldMaxSectors; current < newMaxSectors; current += resizeBatchSize {
		// stop early if the context is cancelled
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		target := min(current+resizeBatchSize, newMaxSectors)

		// truncate the file and add the indices to the volume store. resize is
		// done in chunks to prevent holding a lock for too long and to allow
		// progress tracking.
		if err := volume.Resize(target); err != nil {
			return fmt.Errorf("failed to expand volume data: %w", err)
		} else if err := vm.vs.GrowVolume(id, target); err != nil {
			return fmt.Errorf("failed to expand volume metadata: %w", err)
		}
		log.Debug("expanded volume", zap.Uint64("current", current))

		// update the alert
		alert.Data["currentSectors"] = target
		vm.alerts.Register(alert)
		// sleep to allow other operations to run
		time.Sleep(time.Millisecond)
	}
	return nil
}

// shrinkVolume shrinks a volume by removing sectors from the end of the volume.
func (vm *VolumeManager) shrinkVolume(ctx context.Context, id int64, volume *volume, oldMaxSectors, newMaxSectors uint64) error {
	log := vm.log.Named("shrink").With(zap.Int64("volumeID", id), zap.Uint64("start", oldMaxSectors), zap.Uint64("end", newMaxSectors))
	if oldMaxSectors <= newMaxSectors {
		return errors.New("old sectors must be greater than new sectors")
	}

	// register the alert
	a := alerts.Alert{
		ID:       frand.Entropy256(),
		Message:  "Shrinking volume",
		Severity: alerts.SeverityInfo,
		Data: map[string]any{
			"volumeID":        id,
			"oldSectors":      oldMaxSectors,
			"currentSectors":  oldMaxSectors,
			"targetSectors":   newMaxSectors,
			"migratedSectors": 0,
		},
		Timestamp: time.Now(),
	}
	vm.alerts.Register(a)
	// dismiss the alert when the function returns. It is the caller's
	// responsibility to register a completion alert
	defer vm.alerts.Dismiss(a.ID)

	// migrate any sectors outside of the target range.
	var migrated int
	migrated, failed, err := vm.vs.MigrateSectors(ctx, id, newMaxSectors, func(from, to SectorLocation) error {
		if err := vm.migrateSector(from, to); err != nil {
			return err
		}
		migrated++
		// update the alert
		a.Data["migratedSectors"] = migrated
		vm.alerts.Register(a)
		return nil
	})
	log.Info("migrated sectors", zap.Int("migrated", migrated), zap.Int("failed", failed))
	if err != nil {
		return err
	} else if failed > 0 {
		return ErrMigrationFailed
	}

	for current := oldMaxSectors; current > newMaxSectors; {
		// stop early if the context is cancelled
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		var target uint64
		if current > resizeBatchSize {
			target = max(current-resizeBatchSize, newMaxSectors)
		} else {
			target = newMaxSectors
		}

		if err := vm.vs.ShrinkVolume(id, target); err != nil {
			return fmt.Errorf("failed to shrink volume metadata: %w", err)
		} else if err := volume.Resize(target); err != nil {
			return fmt.Errorf("failed to shrink volume data to %v sectors: %w", current, err)
		}

		log.Debug("shrunk volume", zap.Uint64("current", current))

		current = target
		// update the alert
		a.Data["currentSectors"] = current
		vm.alerts.Register(a)
		// sleep to allow other operations to run
		time.Sleep(time.Millisecond)
	}
	return nil
}

// writeSector atomically adds a sector to the database and writes it to disk
func (vm *VolumeManager) writeSector(loc SectorLocation, root types.Hash256, data *[proto4.SectorSize]byte) error {
	start := time.Now()

	vm.mu.Lock()
	vol, ok := vm.volumes[loc.Volume]
	vm.mu.Unlock()
	if !ok {
		return fmt.Errorf("volume %v not found", loc.Volume)
	}

	// write the sector to the volume
	if err := vol.WriteSector(data, loc.Index); err != nil {
		stats := vol.Stats()
		vm.alerts.Register(alerts.Alert{
			ID:       vol.alertID("write"),
			Severity: alerts.SeverityError,
			Message:  "Failed to write sector",
			Data: map[string]any{
				"volume":       vol.Location(),
				"failedReads":  stats.FailedReads,
				"failedWrites": stats.FailedWrites,
				"sector":       root,
				"error":        err.Error(),
			},
			Timestamp: time.Now(),
		})
		return err
	}
	vm.log.Debug("wrote sector", zap.Stringer("root", root), zap.Int64("volume", loc.Volume), zap.Uint64("index", loc.Index), zap.Duration("elapsed", time.Since(start)))

	return vol.Sync()
}

func (vm *VolumeManager) updateNoWritableStorageAlert(cause error) {
	volumes, err := vm.vs.Volumes()
	if err != nil {
		vm.log.Error("failed to check writable storage", zap.Error(err))
		return
	}

	var (
		totalSectors           uint64
		usedSectors            uint64
		writableFreeSectors    uint64
		readOnlyFreeSectors    uint64
		unavailableFreeSectors uint64
	)
	for _, vol := range volumes {
		totalSectors += vol.TotalSectors
		usedSectors += vol.UsedSectors

		var freeSectors uint64
		if vol.TotalSectors > vol.UsedSectors {
			freeSectors = vol.TotalSectors - vol.UsedSectors
		}

		switch {
		case !vol.Available:
			unavailableFreeSectors += freeSectors
		case vol.ReadOnly:
			readOnlyFreeSectors += freeSectors
		default:
			writableFreeSectors += freeSectors
		}
	}

	// only alert when free space exists that cannot be written to. A host
	// with no free space at all is simply full, and a host with no volumes
	// configured has no capacity to lose.
	if writableFreeSectors > 0 || readOnlyFreeSectors+unavailableFreeSectors == 0 {
		vm.alerts.Dismiss(NoWritableStorageAlertID)
		return
	}

	// skip re-registering if the alert is already active to avoid
	// re-broadcasting it and resetting its timestamp
	if vm.alerts.IsActive(NoWritableStorageAlertID) {
		return
	}

	data := map[string]any{
		"totalSectors":           totalSectors,
		"usedSectors":            usedSectors,
		"writableFreeSectors":    writableFreeSectors,
		"readOnlyFreeSectors":    readOnlyFreeSectors,
		"unavailableFreeSectors": unavailableFreeSectors,
	}
	if cause != nil {
		data["error"] = cause.Error()
	}
	vm.alerts.Register(alerts.Alert{
		ID:        NoWritableStorageAlertID,
		Severity:  alerts.SeverityCritical,
		Message:   "No writable storage available",
		Data:      data,
		Timestamp: time.Now(),
	})
}

// volumeStats returns the stats for a volume. A lock must be held on the volume
// manager before this function is called.
func (vm *VolumeManager) volumeStats(id int64) VolumeStats {
	v, ok := vm.volumes[id]
	if !ok {
		return VolumeStats{
			Status: VolumeStatusUnavailable,
		}
	}
	return v.Stats()
}

// Close gracefully shutsdown the volume manager.
func (vm *VolumeManager) Close() error {
	// wait for all operations to stop
	vm.tg.Stop()

	vm.mu.Lock()
	defer vm.mu.Unlock()
	// flush any pending metrics
	vm.recorder.Flush()
	// sync and close all open volumes
	for id, vol := range vm.volumes {
		if err := vol.Close(); err != nil {
			vm.log.Error("failed to close volume", zap.Int64("id", id), zap.Error(err))
		}
		delete(vm.volumes, id)
	}
	return nil
}

// FlushMetrics flushes the recorded sector access metrics to the database.
// This is normally called automatically at regular intervals.
func (vm *VolumeManager) FlushMetrics() {
	vm.recorder.Flush()
}

// SectorReferences returns the references to a sector.
func (vm *VolumeManager) SectorReferences(root types.Hash256) (SectorReference, error) {
	return vm.vs.SectorReferences(root)
}

// Usage returns the total and used storage space, in sectors, from the storage manager.
func (vm *VolumeManager) Usage() (usedSectors uint64, totalSectors uint64, err error) {
	done, err := vm.tg.Add()
	if err != nil {
		return 0, 0, err
	}
	defer done()
	return vm.vs.StorageUsage()
}

// Volumes returns a list of all volumes in the storage manager.
func (vm *VolumeManager) Volumes() ([]VolumeMeta, error) {
	done, err := vm.tg.Add()
	if err != nil {
		return nil, err
	}
	defer done()

	volumes, err := vm.vs.Volumes()
	if err != nil {
		return nil, fmt.Errorf("failed to get volumes: %w", err)
	}

	vm.mu.Lock()
	defer vm.mu.Unlock()
	var results []VolumeMeta
	for _, vol := range volumes {
		meta := VolumeMeta{
			Volume:      vol,
			VolumeStats: vm.volumeStats(vol.ID),
		}
		results = append(results, meta)
	}

	return results, nil
}

// Volume returns a volume by its ID.
func (vm *VolumeManager) Volume(id int64) (VolumeMeta, error) {
	done, err := vm.tg.Add()
	if err != nil {
		return VolumeMeta{}, err
	}
	defer done()

	vol, err := vm.vs.Volume(id)
	if err != nil {
		return VolumeMeta{}, fmt.Errorf("failed to get volume: %w", err)
	}

	vm.mu.Lock()
	defer vm.mu.Unlock()

	return VolumeMeta{
		Volume:      vol,
		VolumeStats: vm.volumeStats(vol.ID),
	}, nil
}

// AddVolume adds a new volume to the storage manager
func (vm *VolumeManager) AddVolume(ctx context.Context, localPath string, maxSectors uint64, result chan<- error) (Volume, error) {
	if maxSectors == 0 {
		return Volume{}, errors.New("max sectors must be greater than 0")
	}

	done, err := vm.tg.Add()
	if err != nil {
		return Volume{}, err
	}
	defer done()

	// check that the volume file does not already exist
	if _, err := os.Stat(localPath); err == nil {
		return Volume{}, fmt.Errorf("volume file already exists: %s", localPath)
	} else if !errors.Is(err, os.ErrNotExist) {
		return Volume{}, fmt.Errorf("failed to stat volume file: %w", err)
	}

	d, err := openVolumeData(localPath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0666)
	if err != nil {
		return Volume{}, fmt.Errorf("failed to create volume file: %w", err)
	}

	volumeID, err := vm.vs.AddVolume(localPath, false)
	if err != nil {
		if err := d.Remove(); err != nil {
			vm.log.Error("failed to remove volume file", zap.String("path", localPath), zap.Error(err))
		}
		return Volume{}, fmt.Errorf("failed to add volume to store: %w", err)
	}

	// add the new volume to the volume map
	vm.mu.Lock()
	vol := vm.initVolume(volumeID, localPath, VolumeStatusCreating, d)
	vm.mu.Unlock()

	vm.vs.SetAvailable(volumeID, true)

	go func() {
		log := vm.log.Named("initialize").With(zap.Int64("volumeID", volumeID), zap.Uint64("maxSectors", maxSectors))
		start := time.Now()

		err := vm.growVolume(ctx, volumeID, vol, 0, maxSectors)
		alert := alerts.Alert{
			ID: frand.Entropy256(),
			Data: map[string]any{
				"volumeID": volumeID,
				"elapsed":  time.Since(start),
				"target":   maxSectors,
			},
			Timestamp: time.Now(),
		}
		if err != nil {
			log.Error("failed to initialize volume", zap.Error(err))
			alert.Message = "Failed to initialize volume"
			alert.Severity = alerts.SeverityError
			alert.Data["error"] = err.Error()
		} else {
			alert.Message = "Volume initialized"
			alert.Severity = alerts.SeverityInfo
		}
		vm.alerts.Register(alert)
		vol.SetStatus(VolumeStatusReady)
		// growVolume commits in batches, so writable space may have changed
		// even on failure
		vm.updateNoWritableStorageAlert(nil)
		select {
		case result <- err:
		default:
		}
	}()
	return vm.vs.Volume(volumeID)
}

// SetReadOnly sets the read-only status of a volume.
func (vm *VolumeManager) SetReadOnly(id int64, readOnly bool) error {
	done, err := vm.tg.Add()
	if err != nil {
		return err
	}
	defer done()

	// check that the volume is available and not busy
	vm.mu.Lock()
	vol, ok := vm.volumes[id]
	vm.mu.Unlock()
	if !ok {
		return fmt.Errorf("volume %v not found", id)
	} else if vol.Status() != VolumeStatusReady {
		return fmt.Errorf("volume is %v", vol.Status())
	}

	if err := vm.vs.SetReadOnly(id, readOnly); err != nil {
		return fmt.Errorf("failed to set volume %v to read-only: %w", id, err)
	}
	vm.updateNoWritableStorageAlert(nil)
	return nil
}

// RemoveVolume removes a volume from the manager.
func (vm *VolumeManager) RemoveVolume(ctx context.Context, id int64, force bool, result chan<- error) error {
	log := vm.log.Named("remove").With(zap.Int64("volumeID", id), zap.Bool("force", force))
	done, err := vm.tg.Add()
	if err != nil {
		return err
	}
	defer done()

	vm.mu.Lock()
	vol, ok := vm.volumes[id]
	vm.mu.Unlock()
	if !ok {
		return fmt.Errorf("volume %v not found", id)
	}

	// a volume locked by another instance can't be removed. If it can't be
	// opened for any other reason, it can only be removed by force.
	if err := vol.OpenVolume(vol.Location()); err != nil && !errors.Is(err, os.ErrNotExist) && (!force || errors.Is(err, filelock.ErrLocked)) {
		return fmt.Errorf("failed to open volume: %w", err)
	}

	oldStatus := vol.Status()
	if err := vol.SetStatus(VolumeStatusRemoving); err != nil {
		return fmt.Errorf("failed to set volume status: %w", err)
	}
	resetStatus := func() {
		if oldStatus == VolumeStatusUnavailable {
			// the volume was only opened to remove it
			if err := vol.Close(); err != nil {
				log.Error("failed to close volume", zap.Error(err))
			}
		}
		vol.SetStatus(oldStatus)
	}

	stat, err := vm.vs.Volume(id)
	if err != nil {
		resetStatus()
		return fmt.Errorf("failed to get volume: %w", err)
	}

	// set the volume to read-only to prevent new sectors from being added
	if err := vm.vs.SetReadOnly(id, true); err != nil {
		resetStatus()
		return fmt.Errorf("failed to set volume %v to read-only: %w", id, err)
	}
	vm.updateNoWritableStorageAlert(nil)

	alert := alerts.Alert{
		ID:       frand.Entropy256(),
		Message:  "Removing volume",
		Severity: alerts.SeverityInfo,
		Data: map[string]any{
			"volumeID": id,
			"sectors":  stat.TotalSectors,
			"used":     stat.UsedSectors,
			"migrated": 0,
			"failed":   0,
		},
		Timestamp: time.Now(),
	}

	go func() {
		var migrated, failed int

		updateRemovalAlert := func(message string, severity alerts.Severity, err error) {
			alert.Message = message
			alert.Severity = severity
			alert.Data["migrated"] = migrated
			alert.Data["failed"] = failed
			if err != nil {
				alert.Data["error"] = err.Error()
			}
			vm.alerts.Register(alert)
		}

		doMigration := func() error {
			migrated, failed, err = vm.vs.MigrateSectors(ctx, id, 0, func(from, to SectorLocation) error {
				err := vm.migrateSector(from, to)
				if err != nil {
					failed++
				} else {
					migrated++
				}
				updateRemovalAlert("Removing volume", alerts.SeverityInfo, nil) // error is ignored during migration
				return err
			})
			if err != nil {
				log.Error("failed to migrate sectors", zap.Error(err))
				// update the alert
				updateRemovalAlert("Failed to remove volume", alerts.SeverityError, err)
				return err
			} else if !force && failed > 0 {
				updateRemovalAlert("Failed to remove volume", alerts.SeverityError, ErrMigrationFailed)
				return ErrMigrationFailed
			}

			// remove the volume from the volume store
			if err := vm.vs.RemoveVolume(id, force); err != nil {
				log.Error("failed to remove volume", zap.Error(err))
				// update the alert
				updateRemovalAlert("Failed to remove volume", alerts.SeverityError, err)
				return err
			}
			vm.mu.Lock()
			delete(vm.volumes, id)
			vm.mu.Unlock()

			// remove the volume file from disk. The volume is reopened if it
			// was closed by a shutdown so that only a locked file is deleted.
			err := vol.OpenVolume(stat.LocalPath)
			if err == nil {
				err = vol.Remove()
			}
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				log.Error("failed to remove volume file", zap.Error(err))
				updateRemovalAlert("Failed to delete volume file", alerts.SeverityError, err)
				return err
			}
			updateRemovalAlert("Volume removed", alerts.SeverityInfo, nil)
			return nil
		}

		err := doMigration()
		resetStatus()
		vm.updateNoWritableStorageAlert(nil)
		select {
		case result <- err:
		default:
		}
	}()

	return nil
}

// ResizeVolume resizes a volume to the specified size.
func (vm *VolumeManager) ResizeVolume(ctx context.Context, id int64, maxSectors uint64, result chan<- error) error {
	done, err := vm.tg.Add()
	if err != nil {
		return err
	}
	defer done()

	stat, err := vm.vs.Volume(id)
	if err != nil {
		return fmt.Errorf("failed to get volume: %w", err)
	}

	vm.mu.Lock()
	defer vm.mu.Unlock()

	vol, ok := vm.volumes[id]
	if !ok {
		return fmt.Errorf("volume %v not found", id)
	}

	// check that the volume is not already being resized
	if err := vol.SetStatus(VolumeStatusResizing); err != nil {
		return fmt.Errorf("failed to set volume status: %w", err)
	}

	var resetReadOnly bool
	if stat.TotalSectors > maxSectors && !stat.ReadOnly {
		// set the volume to read-only to prevent new sectors from being added
		// while the volume is being shrunk
		if err := vm.vs.SetReadOnly(id, true); err != nil {
			return fmt.Errorf("failed to set volume %v to read-only: %w", id, err)
		}
		resetReadOnly = true
		vm.updateNoWritableStorageAlert(nil)
	}

	go func() {
		log := vm.log.Named("resize").With(zap.Int64("volumeID", id))

		var err error
		defer func() {
			if resetReadOnly {
				// reset the volume to read-write
				if err := vm.vs.SetReadOnly(id, false); err != nil {
					vm.log.Error("failed to set volume to read-write", zap.Error(err))
				}
			}
			vol.SetStatus(VolumeStatusReady)
			vm.updateNoWritableStorageAlert(nil)
			select {
			case result <- err:
			default:
			}
		}()

		ctx, cancel, err := vm.tg.AddContext(ctx)
		if err != nil {
			return
		}
		defer cancel()

		start := time.Now()

		current := stat.TotalSectors
		target := maxSectors

		switch {
		case current > target:
			// volume is shrinking
			err = vm.shrinkVolume(ctx, id, vol, stat.TotalSectors, maxSectors)
		case current < target:
			// volume is growing
			err = vm.growVolume(ctx, id, vol, stat.TotalSectors, maxSectors)
		}

		alert := alerts.Alert{
			ID: frand.Entropy256(),
			Data: map[string]any{
				"volumeID":      id,
				"elapsed":       time.Since(start),
				"targetSectors": maxSectors,
			},
			Timestamp: time.Now(),
		}

		if err != nil {
			log.Error("failed to resize volume", zap.Error(err))
			alert.Message = "Volume resize failed"
			alert.Severity = alerts.SeverityError
			alert.Data["error"] = err.Error()
		} else {
			alert.Message = "Volume resized"
			alert.Severity = alerts.SeverityInfo
		}
		vm.alerts.Register(alert)
	}()
	return nil
}

// RemoveSector deletes a sector's metadata and zeroes its data.
func (vm *VolumeManager) RemoveSector(root types.Hash256) error {
	done, err := vm.tg.Add()
	if err != nil {
		return err
	}
	defer done()

	vm.mu.Lock()
	defer vm.mu.Unlock()

	// get the sector's current location
	loc, err := vm.vs.SectorLocation(root)
	if err != nil {
		return fmt.Errorf("failed to locate sector %v: %w", root, err)
	}

	// remove the sector from the volume store
	if err := vm.vs.RemoveSector(root); err != nil {
		return fmt.Errorf("failed to remove sector %v: %w", root, err)
	}

	// get the volume from memory
	vol, ok := vm.volumes[loc.Volume]
	if !ok {
		return fmt.Errorf("volume %v not found", loc.Volume)
	}

	// zero the sector and immediately sync the volume
	var zeroes [proto2.SectorSize]byte
	if err := vol.WriteSector(&zeroes, loc.Index); err != nil {
		return fmt.Errorf("failed to zero sector %v: %w", root, err)
	} else if err := vol.Sync(); err != nil {
		return fmt.Errorf("failed to sync volume %v: %w", loc.Volume, err)
	}
	return nil
}

func (vm *VolumeManager) readLocation(loc SectorLocation, offset, length uint64) ([]byte, error) {
	vm.mu.Lock()
	v, ok := vm.volumes[loc.Volume]
	if !ok {
		vm.mu.Unlock()
		return nil, fmt.Errorf("volume %v not found", loc.Volume)
	}
	vm.mu.Unlock()
	sector, err := v.ReadSector(loc.Index, offset, length)
	if err != nil {
		stats := v.Stats()
		vm.alerts.Register(alerts.Alert{
			ID:       v.alertID("read"),
			Severity: alerts.SeverityError,
			Message:  "Failed to read sector",
			Data: map[string]any{
				"volume":       v.Location(),
				"failedReads":  stats.FailedReads,
				"failedWrites": stats.FailedWrites,
				"sector":       loc.Root,
				"error":        err.Error(),
			},
			Timestamp: time.Now(),
		})
		return nil, fmt.Errorf("failed to read sector data: %w", err)
	}
	return sector, nil
}

// readCachedSegment reads the segment covering offset and length and builds
// its proof from the cached subtrees. errRootMismatch is returned if the proof
// does not verify against root.
func (vm *VolumeManager) readCachedSegment(meta SectorMetadata, root types.Hash256, offset, length uint64) ([]byte, []types.Hash256, error) {
	leafStart, leafEnd, segmentOffset, segmentLength := segmentRange(offset, length)
	buf, err := vm.readLocation(meta.Location, segmentOffset, segmentLength)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to read sector segment: %w", err)
	} else if uint64(len(buf)) != segmentLength {
		return nil, nil, fmt.Errorf("read length mismatch: expected %d, got %d", segmentLength, len(buf))
	}

	data := buf[(offset - segmentOffset):][:length]
	proof := proto4.BuildSectorProof(buf, leafStart, leafEnd, meta.CachedSubtrees)
	rpv := proto4.NewRangeProofVerifier(leafStart, leafEnd)
	if _, err := rpv.ReadFrom(bytes.NewReader(data)); err != nil || !rpv.Verify(proof, root) {
		return nil, nil, errRootMismatch
	}
	return data, proof, nil
}

// readVerified reads the full sector at loc and returns it with its subtree
// roots. errRootMismatch is returned if the data does not hash to root.
func (vm *VolumeManager) readVerified(loc SectorLocation, root types.Hash256) ([]byte, []types.Hash256, error) {
	sector, err := vm.readLocation(loc, 0, proto4.SectorSize)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to read full sector data: %w", err)
	} else if uint64(len(sector)) != proto4.SectorSize {
		return nil, nil, fmt.Errorf("read length mismatch: expected %d, got %d", proto4.SectorSize, len(sector))
	}
	subtrees := proto4.CachedSectorSubtrees((*[proto4.SectorSize]byte)(sector))
	if proto4.MetaRoot(subtrees) != root {
		return nil, nil, errRootMismatch
	}
	return sector, subtrees, nil
}

// VerifySector verifies that the sector with the given root
// is not corrupt by reading it from disk and recalculating its
// root. This differs from ReadSector in that it does not use the cache.
//
// If the sector is not found, [ErrSectorNotFound] is returned.
// If the sector is corrupt, [ErrSectorCorrupt] is returned along with the
// calculated root.
func (vm *VolumeManager) VerifySector(root types.Hash256) (types.Hash256, error) {
	done, err := vm.tg.Add()
	if err != nil {
		return types.Hash256{}, err
	}
	defer done()

	loc, err := vm.vs.SectorLocation(root)
	if err != nil {
		return types.Hash256{}, fmt.Errorf("failed to locate sector: %w", err)
	}

	sector, err := vm.readLocation(loc, 0, proto4.SectorSize)
	if err != nil {
		return types.Hash256{}, fmt.Errorf("failed to read sector: %w", err)
	}

	calculatedRoot := proto4.SectorRoot((*[proto4.SectorSize]byte)(sector))
	if calculatedRoot != root {
		return calculatedRoot, ErrSectorCorrupt
	}
	return calculatedRoot, nil
}

// ReadSector reads the sector with the given root from disk
func (vm *VolumeManager) ReadSector(root types.Hash256, offset, length uint64) ([]byte, []types.Hash256, error) {
	done, err := vm.tg.Add()
	if err != nil {
		return nil, nil, err
	}
	defer done()

	switch {
	case offset >= proto4.SectorSize:
		return nil, nil, fmt.Errorf("offset exceeds sector bounds")
	case length > proto4.SectorSize-offset:
		return nil, nil, fmt.Errorf("length exceeds sector bounds")
	case offset%proto4.LeafSize != 0:
		return nil, nil, fmt.Errorf("offset must be a multiple of leaf size (%d bytes)", proto4.LeafSize)
	case length%proto4.LeafSize != 0:
		return nil, nil, fmt.Errorf("length must be a multiple of leaf size (%d bytes)", proto4.LeafSize)
	}

	// get the location of the sector
	meta, err := vm.vs.SectorMetadata(root)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to locate sector: %w", err)
	}

	cached := len(meta.CachedSubtrees) != 0
	if cached {
		data, proof, err := vm.readCachedSegment(meta, root, offset, length)
		if err == nil {
			return data, proof, nil
		} else if !errors.Is(err, errRootMismatch) {
			return nil, nil, err
		}
	}

	loc := meta.Location
	sector, subtrees, err := vm.readVerified(loc, root)
	if errors.Is(err, errRootMismatch) {
		// the sector may have been migrated since its location was fetched
		loc, err = vm.vs.SectorLocation(root)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to locate sector: %w", err)
		} else if loc.ID == meta.Location.ID {
			vm.registerCorruptSectorAlert(loc, root)
			return nil, nil, ErrSectorCorrupt
		}
		sector, subtrees, err = vm.readVerified(loc, root)
		if errors.Is(err, errRootMismatch) {
			vm.registerCorruptSectorAlert(loc, root)
			return nil, nil, ErrSectorCorrupt
		}
	}
	if err != nil {
		return nil, nil, err
	}

	if cached && loc.ID == meta.Location.ID {
		vm.log.Warn("cached sector proof failed to verify, refreshing cache", zap.Stringer("root", root))
	}
	if vm.merkleCacheEnabled {
		if err := vm.vs.CacheSubtrees(root, subtrees); err != nil {
			vm.log.Error("failed to cache sector subtrees", zap.Stringer("root", root), zap.Error(err))
		}
	}
	leafStart, leafEnd, segmentOffset, segmentLength := segmentRange(offset, length)
	proof := proto4.BuildSectorProof(sector[segmentOffset:][:segmentLength], leafStart, leafEnd, subtrees)
	return sector[offset:][:length], proof, nil
}

func (vm *VolumeManager) registerCorruptSectorAlert(loc SectorLocation, root types.Hash256) {
	vm.mu.Lock()
	v, ok := vm.volumes[loc.Volume]
	vm.mu.Unlock()
	if !ok {
		vm.log.Error("failed to register corrupt sector alert: volume not found", zap.Int64("volume", loc.Volume), zap.Stringer("root", root))
		return
	}

	corruptSectors := v.incrementCorruptSectors()
	vm.log.Error("corrupt sector detected", zap.Stringer("root", root), zap.String("volume", v.Location()), zap.Uint64("corruptSectors", corruptSectors))
	vm.alerts.Register(alerts.Alert{
		ID:       v.alertID("corrupt"),
		Category: CorruptSectorAlertCategory,
		Severity: alerts.SeverityError,
		Message:  "Corrupt sector detected",
		Data: map[string]any{
			"volume":         v.Location(),
			"sector":         root,
			"corruptSectors": corruptSectors,
		},
		Timestamp: time.Now(),
	})
}

// HasSector returns true if the host is storing a sector
func (vm *VolumeManager) HasSector(root types.Hash256) (bool, error) {
	done, err := vm.tg.Add()
	if err != nil {
		return false, err
	}
	defer done()

	return vm.vs.HasSector(root)
}

// StoreSector writes a sector to disk and adds it to temporary storage
func (vm *VolumeManager) StoreSector(root types.Hash256, data *[proto4.SectorSize]byte, subtrees []types.Hash256, expiration uint64) error {
	done, err := vm.tg.Add()
	if err != nil {
		return fmt.Errorf("failed to add task group: %w", err)
	}
	defer done()

	err = vm.vs.AddTempSector(root, expiration, func(loc SectorLocation) error {
		return vm.writeSector(loc, root, data)
	})
	if errors.Is(err, ErrNotEnoughStorage) {
		vm.updateNoWritableStorageAlert(err)
		return proto4.ErrNotEnoughStorage
	} else if err != nil {
		return fmt.Errorf("failed to store sector: %w", err)
	} else if vm.alerts.IsActive(NoWritableStorageAlertID) {
		// a nil error does not prove writable space remains: the sector may
		// already have been stored, so re-evaluate instead of dismissing
		vm.updateNoWritableStorageAlert(nil)
	}
	if vm.merkleCacheEnabled {
		go func() {
			// optimistically cache the sector subtrees after storing
			// the sector to avoid blocking the RPC response
			if err := vm.vs.CacheSubtrees(root, subtrees); err != nil {
				vm.log.Error("failed to cache sector subtrees", zap.Stringer("sector", root), zap.Error(err))
			}
		}()
	}
	return nil
}

// ProcessActions processes the actions for the given chain index.
func (vm *VolumeManager) ProcessActions(index types.ChainIndex) error {
	select {
	case vm.expireSignal <- struct{}{}:
	default: // already signaled
	}
	return nil
}

// expireTempSectorsLoop removes expired temp sectors on startup and whenever it
// is signaled.
func (vm *VolumeManager) expireTempSectorsLoop(ctx context.Context) {
	for {
		if err := vm.vs.ExpireTempSectorsAtTip(ctx); err != nil && !errors.Is(err, context.Canceled) {
			vm.log.Error("failed to expire temp sectors", zap.Error(err))
		}
		select {
		case <-ctx.Done():
			return
		case <-vm.expireSignal:
		}
	}
}

// segmentRange returns the leaf range covered by offset and length and the
// byte range of the subtree-aligned segment containing it.
func segmentRange(offset, length uint64) (leafStart, leafEnd, segmentOffset, segmentLength uint64) {
	leafStart, leafEnd = offset/proto4.LeafSize, (offset+length+proto4.LeafSize-1)/proto4.LeafSize
	segmentStart, segmentEnd := proto4.SectorSubtreeRange(leafStart, leafEnd)
	return leafStart, leafEnd, segmentStart * proto4.LeafSize, (segmentEnd - segmentStart) * proto4.LeafSize
}

// NewVolumeManager creates a new VolumeManager.
func NewVolumeManager(vs VolumeStore, opts ...VolumeManagerOption) (*VolumeManager, error) {
	vm := &VolumeManager{
		pruneInterval:      5 * time.Minute,
		merkleCacheEnabled: true,
		vs:                 vs,

		log:    zap.NewNop(),
		alerts: alerts.NewNop(),
		tg:     threadgroup.New(),

		expireSignal: make(chan struct{}, 1),
		volumes:      make(map[int64]*volume),
	}

	for _, opt := range opts {
		opt(vm)
	}

	ctx, cancel, err := vm.tg.AddContext(context.Background())
	if err != nil {
		return nil, err
	}
	go func() {
		defer cancel()
		vm.expireTempSectorsLoop(ctx)
	}()

	pruneCtx, pruneCancel, err := vm.tg.AddContext(context.Background())
	if err != nil {
		cancel()
		return nil, err
	}
	go func() {
		defer pruneCancel()

		for {
			select {
			case <-pruneCtx.Done():
				return
			case <-time.After(vm.pruneInterval):
				if err := vm.vs.PruneSectors(pruneCtx); err != nil && !errors.Is(err, context.Canceled) {
					vm.log.Error("failed to prune sectors", zap.Error(err))
				}
				// expired temp sectors and pruned sectors free space without
				// a write attempt. Re-evaluating unconditionally also bounds
				// how long a stale alert can persist
				vm.updateNoWritableStorageAlert(nil)
			}
		}
	}()

	vm.recorder = &sectorAccessRecorder{
		store: vs,
		log:   vm.log.Named("recorder"),
	}

	if err := vm.loadVolumes(); err != nil {
		vm.Close() // release the locks on any opened volumes
		return nil, err
	}
	go vm.recorder.Run(vm.tg.Done())
	return vm, nil
}
