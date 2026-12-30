//go:build !windows

package filelock

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func TestLockDirAccess(t *testing.T) {
	// only root can create a directory owned by another user
	uid, gid := os.Geteuid(), os.Getegid()
	if uid == 0 {
		uid, gid = 1234, 5678
	} else if groups, err := os.Getgroups(); err != nil {
		t.Fatal(err)
	} else {
		// prefer a group that is not the default for new files
		for _, g := range groups {
			if g != gid {
				gid = g
				break
			}
		}
	}

	tests := []struct {
		name     string
		dirMode  os.FileMode
		lockMode os.FileMode
	}{
		{"user", 0700, 0600},
		{"group", 0770, 0660},
		{"world", 0777, 0666},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.Chown(dir, uid, gid); err != nil {
				t.Fatal(err)
			} else if err := os.Chmod(dir, tt.dirMode); err != nil {
				t.Fatal(err)
			}
			lock, err := LockDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer lock.Close()

			info, err := os.Stat(filepath.Join(dir, dirLockName))
			if err != nil {
				t.Fatal(err)
			}
			stat := info.Sys().(*syscall.Stat_t)
			if int(stat.Uid) != uid || int(stat.Gid) != gid {
				t.Fatalf("expected owner %d:%d, got %d:%d", uid, gid, stat.Uid, stat.Gid)
			} else if info.Mode().Perm() != tt.lockMode {
				t.Fatalf("expected mode %v, got %v", tt.lockMode, info.Mode().Perm())
			}
		})
	}
}
