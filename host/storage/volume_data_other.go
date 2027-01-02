//go:build !windows

package storage

import (
	"errors"
	"fmt"
	"os"

	proto4 "go.sia.tech/core/rhp/v4"
)

type volumeDataFile struct {
	*os.File
}

func (v volumeDataFile) ReadSector(p []byte, offset int64) (int, error) {
	return v.ReadAt(p, offset)
}

func (v volumeDataFile) WriteSector(data *[proto4.SectorSize]byte, offset int64) (int, error) {
	return v.WriteAt(data[:], offset)
}

// Remove deletes the file before closing it, since closing releases the lock and
// would allow another instance to open the file before it is deleted.
func (v volumeDataFile) Remove() error {
	err := checkVolumePath(v.File, v.Name())
	if err == nil {
		err = os.Remove(v.Name())
	}
	if errors.Is(err, os.ErrNotExist) {
		err = nil
	}
	return errors.Join(err, v.Close())
}

// checkVolumePath returns an error if path no longer refers to f.
func checkVolumePath(f *os.File, path string) error {
	opened, err := f.Stat()
	if err != nil {
		return fmt.Errorf("failed to stat open volume file: %w", err)
	}
	current, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("failed to stat volume file: %w", err)
	} else if !os.SameFile(opened, current) {
		return fmt.Errorf("volume file %q was replaced", path)
	}
	return nil
}

func openVolumeData(path string, flag int, perm os.FileMode) (volumeData, error) {
	f, err := os.OpenFile(path, flag, perm)
	if err != nil {
		return nil, err
	} else if err := lockVolumeFile(f); err != nil {
		f.Close()
		return nil, err
	} else if err := checkVolumePath(f, path); err != nil {
		// the file was removed before the lock was acquired
		f.Close()
		return nil, err
	}
	return &volumeDataFile{f}, nil
}
