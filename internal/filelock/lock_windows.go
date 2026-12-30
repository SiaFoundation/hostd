//go:build windows

package filelock

import (
	"errors"
	"fmt"
	"math"
	"os"

	"golang.org/x/sys/windows"
)

// lockFile is based on lock in cmd/go/internal:
// https://github.com/golang/go/blob/go1.27.3/src/cmd/go/internal/lockedfile/internal/filelock/filelock_windows.go#L27-L44
func lockFile(f *os.File) error {
	// lock a byte past EOF since locked bytes can't be read by other handles
	ol := &windows.Overlapped{Offset: math.MaxUint32 - 1, OffsetHigh: math.MaxInt32}
	err := windows.LockFileEx(windows.Handle(f.Fd()), windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY, 0, 1, 0, ol)
	switch {
	case errors.Is(err, windows.ERROR_LOCK_VIOLATION):
		return ErrLocked
	case errors.Is(err, windows.ERROR_INVALID_FUNCTION):
		// returned by filesystem drivers that do not implement locking
		return fmt.Errorf("%w: %w", errors.ErrUnsupported, err)
	default:
		return err
	}
}

func inheritAccess(*os.File, string) {}
