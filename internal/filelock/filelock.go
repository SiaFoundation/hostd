// Package filelock provides cross platform exclusive locking of files and
// directories
package filelock

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

const dirLockName = "hostd.lock"

// ErrLocked is returned when a file or directory is already locked.
var ErrLocked = errors.New("in use by another hostd instance")

// Lock exclusively locks f without blocking. If the file is already locked,
// ErrLocked is returned. If the filesystem does not support locking, the error
// wraps errors.ErrUnsupported. The lock is released when f is closed or the
// process exits.
func Lock(f *os.File) error {
	return lockFile(f)
}

// LockDir exclusively locks dir without blocking by locking a file within it.
// It returns the same errors as Lock. The lock is released when the returned
// file is closed or the process exits. Removing the lock file while it is held
// allows another process to lock dir.
func LockDir(dir string) (*os.File, error) {
	path := filepath.Join(dir, dirLockName)
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
	if err == nil {
		// if a command is run as a different user, the host's user must still
		// be able to open the lock file
		inheritAccess(f, dir)
	} else if errors.Is(err, os.ErrExist) {
		f, err = os.OpenFile(path, os.O_RDWR, 0)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to open lock file: %w", err)
	} else if err := lockFile(f); err != nil {
		f.Close()
		return nil, fmt.Errorf("%q: %w", dir, err)
	}
	return f, nil
}
