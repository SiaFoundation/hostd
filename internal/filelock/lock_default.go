//go:build !windows

package filelock

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"

	"golang.org/x/sys/unix"
)

// lockFile is based on lock in cmd/go/internal:
// https://github.com/golang/go/blob/go1.27.3/src/cmd/go/internal/lockedfile/internal/filelock/filelock_unix.go#L21-L36
func lockFile(f *os.File) error {
	var err error
	for {
		err = unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB)
		if !errors.Is(err, unix.EINTR) {
			break
		}
	}
	switch {
	case errors.Is(err, unix.EWOULDBLOCK):
		return ErrLocked
	case errors.Is(err, unix.EACCES):
		// Linux returns EACCES when a file on an SMB share is locked
		return fmt.Errorf("%w: %w", ErrLocked, err)
	case errors.Is(err, unix.ENOLCK):
		// NFS returns ENOLCK when the lock service is unavailable
		return fmt.Errorf("%w: %w", errors.ErrUnsupported, err)
	default:
		return err
	}
}

// inheritAccess gives the users that can write to dir access to f. It is best
// effort since not all filesystems support changing the owner.
func inheritAccess(f *os.File, dir string) {
	info, err := os.Stat(filepath.Clean(dir))
	if err != nil {
		return
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return
	}
	uid := -1 // only root can change the user
	if os.Geteuid() == 0 {
		uid = int(stat.Uid)
	}
	err = f.Chown(uid, int(stat.Gid))
	switch perm := info.Mode().Perm(); {
	case perm&0002 != 0:
		_ = f.Chmod(0666)
	case perm&0020 != 0 && err == nil:
		_ = f.Chmod(0660)
	}
}
