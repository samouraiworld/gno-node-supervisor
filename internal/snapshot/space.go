package snapshot

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

// FreeBytes is the space an unprivileged process may still write on the
// volume that holds dir.
func FreeBytes(dir string) (uint64, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(dir, &st); err != nil {
		return 0, fmt.Errorf("statfs %s: %w", dir, err)
	}
	return st.Bavail * uint64(st.Bsize), nil
}

// SameVolume reports whether a and b are on the same file system: a rename
// between them is then atomic.
func SameVolume(a, b string) (bool, error) {
	var sa, sb unix.Stat_t
	if err := unix.Stat(a, &sa); err != nil {
		return false, fmt.Errorf("stat %s: %w", a, err)
	}
	if err := unix.Stat(b, &sb); err != nil {
		return false, fmt.Errorf("stat %s: %w", b, err)
	}
	return sa.Dev == sb.Dev, nil
}

// DirSize is the sum of the sizes of the regular files under dir (0 if dir
// does not exist).
func DirSize(dir string) (int64, error) {
	var n int64
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if errors.Is(err, os.ErrNotExist) && p != dir {
			return nil // removed meanwhile (a compaction of the running node)
		}
		if err != nil {
			return err
		}
		if d.Type().IsRegular() {
			fi, err := d.Info()
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			if err != nil {
				return err
			}
			n += fi.Size()
		}
		return nil
	})
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	return n, err
}

// Need is the space a restore needs on the volume that holds the node's
// data (Lours, 2026-12-11): the archive, plus the larger of the current db
// and ratio times the archive (the unpacked size is not published), plus
// the floor kept free.
func Need(archive, currentDB int64, ratio float64, minFree uint64) uint64 {
	unpacked := max(currentDB, int64(float64(archive)*ratio))
	return uint64(archive) + uint64(unpacked) + minFree
}
