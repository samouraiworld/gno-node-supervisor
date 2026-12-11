package snapshot

import (
	"archive/tar"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/klauspost/compress/zstd"
)

// Limits bound an extraction.
type Limits struct {
	// MaxBytes caps the sum of the regular files' sizes (a decompression
	// bomb).
	MaxBytes int64
	// Free reports the free bytes on the volume dest is on; MinFree is the
	// floor the extraction keeps there. Checked every checkEvery bytes
	// written. Nil Free disables the check.
	Free    func() (uint64, error)
	MinFree uint64
	// MaxEntries caps the number of entries (default defaultMaxEntries):
	// empty files and directories cost inodes and metadata, not bytes.
	MaxEntries int
}

// defaultMaxEntries is far above a pruned node's db (tens of thousands of
// files on gnoland-1, 2026-12).
const defaultMaxEntries = 1_000_000

// entryCost is what each entry is counted for in the free-space checks,
// beside its size: a directory block or an inode.
const entryCost = 4 << 10

// checkEvery is how often, in bytes written, the free space is checked.
const checkEvery = 64 << 20

// ErrNoSpace is returned when an extraction would leave less than MinFree.
var ErrNoSpace = errors.New("not enough free space")

// dbPrefix is the directory every snapshot entry is under.
const dbPrefix = "db"

// Extract unpacks the zstd tar archive into dest, which must not exist: the
// archive's db/ becomes dest. Only directories and regular files are
// accepted: no link, device or FIFO, no path that leaves db/. Files and
// directories are synced. On error dest is left for the caller to remove.
func Extract(ctx context.Context, archive, dest string, lim Limits) error {
	if lim.MaxEntries == 0 {
		lim.MaxEntries = defaultMaxEntries
	}
	if _, err := os.Lstat(dest); !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("%s exists already", dest)
	}
	f, err := os.Open(archive)
	if err != nil {
		return err
	}
	defer f.Close()
	// snapshots.gno.land's frames use a 2 MiB window (2026-12); 128 MiB
	// leaves room for --long, and bounds what a crafted frame can make the
	// supervisor allocate.
	zr, err := zstd.NewReader(f, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxWindow(128<<20),
		zstd.WithDecoderMaxMemory(256<<20))
	if err != nil {
		return err
	}
	defer zr.Close()
	if err := os.Mkdir(dest, 0o700); err != nil {
		return err
	}
	tr := tar.NewReader(zr)
	var total, sinceCheck int64
	entries := 0
	dirs := []string{dest}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("read %s: %w", filepath.Base(archive), err)
		}
		rel, err := entryPath(hdr.Name)
		if err != nil {
			return err
		}
		if entries++; entries > lim.MaxEntries {
			return fmt.Errorf("snapshot has more than %d entries: refused", lim.MaxEntries)
		}
		if rel == "" {
			if hdr.Typeflag != tar.TypeDir {
				return fmt.Errorf("entry %q: db is not a directory", hdr.Name)
			}
			continue
		}
		target := filepath.Join(dest, filepath.FromSlash(rel))
		if err := realParents(dest, target); err != nil {
			return err
		}
		cost := int64(entryCost)
		if hdr.Typeflag == tar.TypeReg && hdr.Size > 0 {
			cost += hdr.Size
		}
		if sinceCheck+cost >= checkEvery || sinceCheck == 0 {
			if err := lim.check(cost); err != nil {
				return err
			}
			sinceCheck = 0
		}
		sinceCheck += cost
		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := os.Mkdir(target, 0o700); err != nil && !errors.Is(err, os.ErrExist) {
				return err
			}
			if fi, err := os.Lstat(target); err != nil || !fi.IsDir() {
				return fmt.Errorf("entry %q: not a directory", hdr.Name)
			}
			dirs = append(dirs, target)
		case tar.TypeReg:
			if hdr.Size < 0 || total+hdr.Size > lim.MaxBytes {
				return fmt.Errorf("snapshot unpacks to more than %d bytes: refused", lim.MaxBytes)
			}
			total += hdr.Size
			if err := writeFile(target, tr, hdr.Size); err != nil {
				return fmt.Errorf("entry %q: %w", hdr.Name, err)
			}
		default:
			return fmt.Errorf("entry %q: type %q refused (only directories and regular files)", hdr.Name, hdr.Typeflag)
		}
	}
	if err := lim.check(0); err != nil {
		return err
	}
	for i := len(dirs) - 1; i >= 0; i-- {
		if err := syncDir(dirs[i]); err != nil {
			return err
		}
	}
	return nil
}

// check fails if writing next more bytes would leave less than MinFree.
func (lim Limits) check(next int64) error {
	if lim.Free == nil {
		return nil
	}
	free, err := lim.Free()
	if err != nil {
		return err
	}
	if free < lim.MinFree+uint64(next) {
		return fmt.Errorf("%w: %d bytes free, %d more to write, %d must stay free", ErrNoSpace, free, next, lim.MinFree)
	}
	return nil
}

// entryPath returns the path of a tar entry relative to db/ ("" for db/
// itself). Anything else is refused.
func entryPath(name string) (string, error) {
	n := strings.TrimPrefix(name, "./")
	if n == "" || strings.HasPrefix(n, "/") || strings.Contains(n, "\\") {
		return "", fmt.Errorf("entry %q: refused path", name)
	}
	for _, part := range strings.Split(strings.TrimSuffix(n, "/"), "/") {
		if part == ".." || part == "." || part == "" {
			return "", fmt.Errorf("entry %q: refused path", name)
		}
	}
	clean := path.Clean(n)
	if clean == dbPrefix {
		return "", nil
	}
	rel, ok := strings.CutPrefix(clean, dbPrefix+"/")
	if !ok {
		return "", fmt.Errorf("entry %q is outside db/: refused", name)
	}
	return rel, nil
}

// realParents checks that every directory between root and target is a real
// directory, not a link.
func realParents(root, target string) error {
	rel, err := filepath.Rel(root, filepath.Dir(target))
	if err != nil || strings.HasPrefix(rel, "..") {
		return fmt.Errorf("%s escapes %s", target, root)
	}
	p := root
	if rel == "." {
		return nil
	}
	for _, part := range strings.Split(rel, string(filepath.Separator)) {
		p = filepath.Join(p, part)
		fi, err := os.Lstat(p)
		if err != nil {
			return fmt.Errorf("parent of %s: %w", target, err)
		}
		if !fi.IsDir() {
			return fmt.Errorf("parent %s is not a directory", p)
		}
	}
	return nil
}

func writeFile(target string, r io.Reader, size int64) error {
	f, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	n, err := io.Copy(f, io.LimitReader(r, size))
	if err == nil && n != size {
		err = io.ErrUnexpectedEOF
	}
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// stallReader ends a download that receives nothing for timeout, by
// cancelling its request.
type stallReader struct {
	r       io.Reader
	timeout time.Duration
	cancel  func()
	once    sync.Once
	timer   *time.Timer
	stalled atomic.Bool
}

func (s *stallReader) Read(p []byte) (int, error) {
	s.once.Do(func() {
		s.timer = time.AfterFunc(s.timeout, func() { s.stalled.Store(true); s.cancel() })
	})
	n, err := s.r.Read(p)
	if n > 0 {
		s.timer.Reset(s.timeout)
	}
	return n, err
}

func (s *stallReader) stop() {
	if s.timer != nil {
		s.timer.Stop()
	}
}
