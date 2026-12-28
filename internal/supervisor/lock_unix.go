//go:build unix

package supervisor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

// LockFile is the file the supervisor locks inside the data directory.
const LockFile = "gnosupervisor.lock"

// Lock takes an exclusive, non-blocking lock on dataDir, so that two
// supervisors never run nodes on the same data directory. The kernel drops
// the lock when the process ends, however it ends. It does not protect
// against a second machine signing with the same key.
//
// The returned file is handed to every gnoland child as an extra file
// descriptor: the lock is held by the open file, so it stays taken until the
// supervisor and its child have both exited. A supervisor killed outright
// cannot release the data directory while its node is still shutting down.
func Lock(dataDir string) (*os.File, error) {
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, err
	}
	// The data directory holds the state file, which decides what runs:
	// no one else may write in it (spec 5.3).
	resolved, err := filepath.EvalSymlinks(dataDir)
	if err != nil {
		return nil, err
	}
	if err := checkPrivateDir(resolved); err != nil {
		return nil, fmt.Errorf("data directory: %w", err)
	}
	path := filepath.Join(dataDir, LockFile)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, fmt.Errorf("%s is locked: another supervisor runs a node on %s: %w", path, dataDir, ErrLocked)
		}
		return nil, fmt.Errorf("lock %s: %w", path, err)
	}
	return f, nil
}

// ErrLocked is returned by Lock when a supervisor holds the lock.
var ErrLocked = errors.New("locked")

// lockPath takes an exclusive lock on path, creating it, and waits for it
// until ctx is done. Closing the file releases it.
func lockPath(ctx context.Context, path string) (*os.File, error) {
	return lockPathUnless(ctx, path, nil)
}

// lockPathUnless is lockPath, which also gives up waiting with the error
// stop returns (nil: wait on).
func lockPathUnless(ctx context.Context, path string, stop func() error) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	return flockUnless(ctx, f, stop)
}

// lockDir takes an exclusive lock on the directory dir itself, and waits for
// it until ctx is done. It leaves no file, which another user could not open
// later. It is not Lock, which locks LockFile. Closing the file releases it.
func lockDir(ctx context.Context, dir string) (*os.File, error) {
	f, err := os.Open(dir)
	if err != nil {
		return nil, err
	}
	return flockUnless(ctx, f, nil)
}

// flockUnless waits for the lock on f as lockPathUnless does, and closes f
// if it does not get it.
func flockUnless(ctx context.Context, f *os.File, stop func() error) (*os.File, error) {
	for {
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return f, nil
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			f.Close()
			return nil, fmt.Errorf("lock %s: %w", f.Name(), err)
		}
		if stop != nil {
			if err := stop(); err != nil {
				f.Close()
				return nil, err
			}
		}
		select {
		case <-ctx.Done():
			f.Close()
			return nil, ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// checkPrivateDir refuses a directory that someone else could write into:
// the supervisor executes what it finds in its cache, so the cache must be
// as private as the binary it runs. It must be a real directory owned by
// this user, writable by no one else.
func checkPrivateDir(dir string) error {
	fi, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	switch {
	case !fi.IsDir():
		return fmt.Errorf("%s is not a directory", dir)
	case fi.Mode().Perm()&0o022 != 0:
		return fmt.Errorf("%s is writable by group or others (%v); the supervisor runs what it holds (chmod go-w %s)", dir, fi.Mode().Perm(), dir)
	case !ok || int(st.Uid) != os.Geteuid():
		return fmt.Errorf("%s is not owned by this user; the supervisor runs what it holds", dir)
	}
	return nil
}

// checkPrivateFile refuses a regular file someone else could have written:
// it must be owned by this user and writable by no one else.
func checkPrivateFile(path string) error {
	fi, err := os.Lstat(path)
	if err != nil {
		return err
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	switch {
	case !fi.Mode().IsRegular():
		return fmt.Errorf("%s is not a regular file", path)
	case fi.Mode().Perm()&0o022 != 0:
		return fmt.Errorf("%s is writable by group or others (%v)", path, fi.Mode().Perm())
	case !ok || int(st.Uid) != os.Geteuid():
		return fmt.Errorf("%s is not owned by this user", path)
	}
	return nil
}

// signalGroup signals the child's process group (see childAttrs), so that
// processes gnoland may start stop with it.
func signalGroup(p *os.Process, sig syscall.Signal) error {
	if err := syscall.Kill(-p.Pid, sig); err != nil {
		return p.Signal(sig)
	}
	return nil
}

// readOperatorFile reads a file the operator owns and the supervisor only
// reads (the approved releases): a regular file, not a symbolic link, owned
// by root or by this user, writable by no one else. The checks run on the
// open descriptor, so the file read is the file checked.
func readOperatorFile(path string) ([]byte, error) {
	// O_NONBLOCK: a FIFO put in its place does not block the open; it is
	// refused below as not a regular file.
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	switch {
	case !fi.Mode().IsRegular():
		return nil, fmt.Errorf("%s is not a regular file", path)
	case fi.Mode().Perm()&0o022 != 0:
		return nil, fmt.Errorf("%s is writable by group or others (%v)", path, fi.Mode().Perm())
	case !ok || (st.Uid != 0 && int(st.Uid) != os.Geteuid()):
		return nil, fmt.Errorf("%s is owned neither by root nor by this user", path)
	}
	return io.ReadAll(io.LimitReader(f, maxOperatorFile+1))
}
