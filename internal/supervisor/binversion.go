package supervisor

import (
	"context"
	"debug/elf"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/mod/semver"
)

// The release check runs the prepared binary once: gnoland version prints
// the version compiled into it (tm2 version.Version, which the release
// build sets to the git tag) and reads no file, flag or network. It is the
// same value the node's /status reports as build_version.
const (
	defaultVersionTimeout = 30 * time.Second
	versionOutputMax      = 4 << 10
	versionPrefix         = "gnoland version: "
	stderrInError         = 256 // bytes of stderr an error quotes
)

// binaryVersion runs `bin version` in the version sandbox (see sandbox.go)
// and returns the version it prints. The binary runs as an unprivileged
// user, with an empty environment (GOMAXPROCS aside), no input, no file but
// its own, no network, bounded processes and memory, in its own process
// group, which is killed when the timeout ends; its output is bounded. Any
// failure is an error: the caller refuses the release.
func (s *Store) binaryVersion(ctx context.Context, bin string) (string, error) {
	fi, err := os.Lstat(bin)
	if err != nil || !fi.Mode().IsRegular() {
		return "", fmt.Errorf("image has no regular file /%s", imageBinary)
	}
	if fi.Mode().Perm()&0o100 == 0 {
		return "", fmt.Errorf("/%s is not executable", imageBinary)
	}
	return s.sandboxedVersion(ctx, bin, func() (*os.File, error) {
		return os.OpenFile(bin, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	})
}

// sandboxedVersion runs `bin version` in the version sandbox, bin opened by
// open once the version lock is held, and returns the version it prints.
func (s *Store) sandboxedVersion(ctx context.Context, bin string, open func() (*os.File, error)) (string, error) {
	if err := s.Sandbox.check(); err != nil {
		return "", err
	}
	// Before the lock as well: the run that cannot be stopped holds it
	// until it exits, which may be never.
	if err := s.checkNotStuck(); err != nil {
		return "", err
	}
	lock, err := s.versionLock(ctx)
	if err != nil {
		return "", err
	}
	// Held until the run is reaped: past a run that cannot be stopped,
	// by the goroutine that reaps it.
	held := lock
	defer func() { held.Close() }()
	// Read under the lock: a run that cannot be stopped is marked while
	// its lock is held, so a run that waited for the lock sees the mark.
	if err := s.checkNotStuck(); err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	f, err := open()
	if err != nil {
		return "", err
	}
	defer f.Close()
	// The helpers' parent-death signal is the starting thread's: keep it
	// until they are done.
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	timeout := s.versionTimeout()
	k, err := s.Sandbox.startKiller(killerLife(timeout))
	if err != nil {
		return "", fmt.Errorf("version sandbox: %w", err)
	}
	defer k.close()
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// Output past the cap stops the run at once.
	stdout := &cappedBuffer{max: versionOutputMax, overflowed: cancel}
	stderr := &cappedBuffer{max: versionOutputMax, overflowed: cancel}
	cmd, status, err := s.Sandbox.command(f, false)
	if err != nil {
		return "", fmt.Errorf("version sandbox: %w", err)
	}
	cmd.Stdout, cmd.Stderr = stdout, stderr
	cmd.WaitDelay = time.Second // a process left holding the output pipes
	failure, err, killErr := s.runSandboxed(runCtx, cmd, status, k, bin, lock)
	if errors.Is(err, errCannotStop) {
		held = io.NopCloser(nil)
		return "", err
	}

	switch {
	case ctx.Err() != nil:
		return "", ctx.Err()
	case stdout.overflowed == nil || stderr.overflowed == nil:
		return "", fmt.Errorf("gnoland version printed more than %d bytes", versionOutputMax)
	case errors.Is(runCtx.Err(), context.DeadlineExceeded):
		return "", fmt.Errorf("gnoland version did not finish within %s", timeout)
	case failure != "":
		return "", sandboxFailure(failure)
	case err != nil && strings.Contains(stderr.String(), "failed to create new OS thread") && !s.Sandbox.sameUser():
		return "", fmt.Errorf("gnoland version could not start a thread: the process limit of uid %d (%d tasks) is reached; does another process use that uid? (stderr: %q)",
			s.Sandbox.UID, s.Sandbox.helperArgs(false).procs, truncate(stderr.String(), stderrInError))
	case err != nil:
		return "", fmt.Errorf("gnoland version: %w (stderr: %q)", err, truncate(stderr.String(), stderrInError))
	case killErr != nil:
		return "", fmt.Errorf("version sandbox: stopping the run: %w", killErr)
	}
	return parseVersionOutput(stdout.String())
}

// runSandboxed starts cmd, a version sandbox helper, and waits for it to
// exit; when ctx ends first, it kills the run's process group through k.
// It returns the helper's failure from status ("" when the binary
// executed, or after a dry run), the run's error (errStopped if killed),
// and, for a run that may fork (tests), the error of killing what it left
// in its group.
//
// The run leads its own process group, which it cannot leave. Until the
// leader is reaped (cmd.Wait, last), the group's number cannot be given to
// another group: waitExited waits without reaping.
//
// A run that cannot be stopped is reaped whenever it exits; lock is closed
// then, not before.
func (s *Store) runSandboxed(ctx context.Context, cmd *exec.Cmd, status *statusPipe, k *killer, bin string, lock io.Closer) (failure string, err, killErr error) {
	if err := cmd.Start(); err != nil {
		status.close()
		return "", fmt.Errorf("version sandbox: %w", err), nil
	}
	failed := status.read()
	pgid := cmd.Process.Pid
	exited := make(chan error, 1)
	go func() { exited <- waitExited(pgid) }()
	stopped := false
	select {
	case werr := <-exited:
		if werr != nil {
			// Not known to have exited: stopped as at the timeout.
			s.Log.Warn("version sandbox: waiting for the run", "binary", bin, "err", werr)
			stopped = true
			if kerr := k.kill(pgid); kerr != nil {
				s.stuckRun.Store(true)
				go func() {
					_ = cmd.Wait()
					lock.Close()
				}()
				return "", fmt.Errorf("%w: %w", errCannotStop, kerr), nil
			}
		}
	case <-ctx.Done():
		// A kill that fails is retried. A run that cannot be stopped is
		// left behind, reported, and reaped whenever it exits; the release
		// is refused all the same, and so is every later one.
		stopped = true
		for attempt := 1; ; attempt++ {
			kerr := k.kill(pgid)
			select {
			case <-exited:
			case <-time.After(time.Second):
				if attempt < maxKillAttempts {
					s.Log.Warn("version sandbox: the run did not stop; retrying", "binary", bin, "err", kerr)
					continue
				}
				s.stuckRun.Store(true)
				s.Log.Error("version sandbox: cannot stop the run; no release is checked until the supervisor restarts", "binary", bin, "pgid", pgid, "err", kerr)
				go func() {
					<-exited
					_ = cmd.Wait()
					lock.Close()
				}()
				return "", fmt.Errorf("%w: %w", errCannotStop, kerr), nil
			}
			break // exited
		}
	}
	// A run that could fork (tests' shell scripts) may have left processes
	// in its group, holding the output pipes past WaitDelay, say. In
	// production the run starts none.
	if s.Sandbox.allowSameUser {
		killErr = k.kill(pgid)
	}
	err = cmd.Wait()
	if stopped {
		err = errStopped
	}
	return <-failed, err, killErr
}

// CheckVersionSandbox tests the version sandbox: a supervisor that cannot
// apply it (it lacks CAP_SETUID, the kernel has no Landlock, a policy
// refuses the execveat) learns it when it starts and before a halt, not at
// the switch. It applies the sandbox once without running a binary, then,
// unless executed is false, runs the supervisor's own binary in it as it
// runs a release's: `gnoland version` through execveat, under every limit,
// which must print selfTestOutput. A dynamically linked supervisor (cgo)
// cannot run under Landlock, which a static gnoland can: it stops at the
// dry run (executed false).
func (s *Store) CheckVersionSandbox(ctx context.Context) (executed bool, err error) {
	if err := s.dryRunVersionSandbox(ctx); err != nil {
		return false, err
	}
	if static, err := selfIsStatic(); err != nil || !static {
		return false, err
	}
	v, err := s.sandboxedVersion(ctx, sandboxSelf, func() (*os.File, error) { return os.Open(sandboxSelf) })
	if err != nil {
		return true, fmt.Errorf("self-test: %w", err)
	}
	if v != selfTestVersion {
		return true, fmt.Errorf("self-test: the run printed version %q, not %q", v, selfTestVersion)
	}
	return true, nil
}

// selfIsStatic says the supervisor's binary has no program interpreter
// (PT_INTERP): a static binary, which runs with no file but its own.
// The answer is kept; an error is not, so a passing failure is retried.
func selfIsStatic() (bool, error) {
	selfLink.Lock()
	defer selfLink.Unlock()
	if selfLink.known {
		return selfLink.static, nil
	}
	f, err := elf.Open(sandboxSelf)
	if err != nil {
		return false, fmt.Errorf("self-test: %w", err)
	}
	defer f.Close()
	static := true
	for _, p := range f.Progs {
		if p.Type == elf.PT_INTERP {
			static = false
		}
	}
	selfLink.known, selfLink.static = true, static
	return static, nil
}

var selfLink struct {
	sync.Mutex
	known, static bool
}

// dryRunVersionSandbox applies the version sandbox once and stops before
// the execveat.
func (s *Store) dryRunVersionSandbox(ctx context.Context) error {
	if err := s.Sandbox.check(); err != nil {
		return err
	}
	// The helper needs a regular file on descriptor 3, an ELF executable:
	// the dry run executes nothing.
	f, err := os.Open(sandboxSelf)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := s.checkNotStuck(); err != nil {
		return err
	}
	lock, err := s.versionLock(ctx)
	if err != nil {
		return err
	}
	held := lock
	defer func() { held.Close() }()
	if err := s.checkNotStuck(); err != nil {
		return err
	}
	timeout := s.versionTimeout()
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	k, err := s.Sandbox.startKiller(killerLife(timeout))
	if err != nil {
		return fmt.Errorf("version sandbox: %w", err)
	}
	defer k.close()
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	stderr := &cappedBuffer{max: versionOutputMax}
	cmd, status, err := s.Sandbox.command(f, true)
	if err != nil {
		return fmt.Errorf("version sandbox: %w", err)
	}
	cmd.Stdout, cmd.Stderr = stderr, stderr
	cmd.WaitDelay = time.Second
	failure, err, killErr := s.runSandboxed(ctx, cmd, status, k, sandboxSelf, lock)
	switch {
	case errors.Is(err, errCannotStop):
		held = io.NopCloser(nil)
		return err
	case errors.Is(err, errStopped):
		return fmt.Errorf("version sandbox: the dry run did not finish within %s", timeout)
	case failure != "":
		return sandboxFailure(failure)
	case err != nil:
		return fmt.Errorf("version sandbox: %w (%q)", err, truncate(stderr.String(), stderrInError))
	case killErr != nil:
		return fmt.Errorf("version sandbox: stopping the dry run: %w", killErr)
	}
	return nil
}

// versionTimeout bounds a run of the sandbox.
func (s *Store) versionTimeout() time.Duration {
	if s.VersionTimeout > 0 {
		return s.VersionTimeout
	}
	return defaultVersionTimeout
}

// checkNotStuck refuses a run after one that could not be stopped: runs of
// the same user must not meet. Call it with the version lock held.
func (s *Store) checkNotStuck() error {
	if s.stuckRun.Load() {
		return errors.New("version sandbox: an earlier run could not be stopped and may still be alive: restart the supervisor")
	}
	return nil
}

// maxKillAttempts bounds the attempts to stop a run past its timeout.
const maxKillAttempts = 10

var (
	errStopped    = errors.New("stopped at the timeout")
	errCannotStop = errors.New("version sandbox: cannot stop the run past its timeout")
)

// sandboxFailure is the error for what the helper reported on its status
// descriptor, which the binary never gets.
func sandboxFailure(status string) error {
	return fmt.Errorf("version sandbox: %q", truncate(strings.TrimSpace(strings.TrimPrefix(status, sandboxErrPrefix)), stderrInError))
}

// versionLockFile, in the cache, serializes the runs of gnoland version.
const versionLockFile = "version-check.lock"

// versionLock takes the lock that lets one run of the sandbox at a time,
// of every supervisor sharing the cache: runs of the same user must not
// meet (one could reach another's helper before it restricts itself).
func (s *Store) versionLock(ctx context.Context) (io.Closer, error) {
	if err := os.MkdirAll(s.Dir, 0o700); err != nil {
		return nil, err
	}
	if err := checkPrivateDir(s.Dir); err != nil {
		return nil, fmt.Errorf("cache directory: %w", err)
	}
	// This supervisor's own runs wait for each other first, for as long as
	// ctx lasts: each is bounded by its timeout, or marked stuck. A run that
	// cannot be stopped keeps the lock until it exits, which may be never: a
	// run waiting for it gives up once one is marked.
	release, err := s.waitLocalRun(ctx)
	if err != nil {
		return nil, err
	}
	// Then the lock of every supervisor sharing the cache, held by another
	// one's run: waited for at most the bound of a run, its stop included,
	// so that a supervisor stuck there is not waited for for ever.
	wait := s.sharedLockWait()
	waitCtx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	f, err := lockPathUnless(waitCtx, filepath.Join(s.Dir, versionLockFile), s.checkNotStuck)
	if err != nil {
		release()
		if ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
			return nil, fmt.Errorf("version sandbox: another supervisor sharing the cache held the version lock past %s", wait)
		}
		return nil, err
	}
	return &versionLockHeld{f: f, release: release}, nil
}

// sharedLockWait bounds the wait for another supervisor's run: what it may
// hold the version lock for, its timeout and its stop (its kill helper's
// life, the wait for its output pipes, the helper's own stop) included.
func (s *Store) sharedLockWait() time.Duration {
	if s.lockWait > 0 {
		return s.lockWait
	}
	return killerLife(s.versionTimeout()) + 5*time.Second
}

// waitLocalRun waits for this supervisor's other run of the sandbox to end.
func (s *Store) waitLocalRun(ctx context.Context) (func(), error) {
	s.localRunOnce.Do(func() { s.localRun = make(chan struct{}, 1) })
	t := time.NewTicker(200 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case s.localRun <- struct{}{}:
			var once sync.Once
			return func() { once.Do(func() { <-s.localRun }) }, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-t.C:
			if err := s.checkNotStuck(); err != nil {
				return nil, err
			}
		}
	}
}

// versionLockHeld is the version lock: the file lock, and this
// supervisor's turn.
type versionLockHeld struct {
	f       *os.File
	release func()
}

func (l *versionLockHeld) Close() error {
	err := l.f.Close()
	l.release()
	return err
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}

// parseVersionOutput reads the one line gnoland version prints:
// "gnoland version: <version>". A version that is not semver (develop, for
// a build that did not set it) is reported as is: it cannot match.
func parseVersionOutput(out string) (string, error) {
	v, ok := strings.CutPrefix(strings.TrimSpace(out), versionPrefix)
	if !ok || v == "" || strings.ContainsFunc(v, func(r rune) bool { return r <= ' ' || r == 0x7f }) {
		return "", fmt.Errorf("gnoland version printed %q, not %q", truncate(out, stderrInError), versionPrefix+"<version>")
	}
	return v, nil
}

// checkBinaryVersion compares the version the binary reports with the
// release it must be: the version the ledger entry, or the signature, binds
// to the image digest. Build metadata (+...) is ignored, as for the version
// the running node reports.
func checkBinaryVersion(reported, version string) error {
	if !semver.IsValid(reported) || versionLabel(reported) != version {
		return fmt.Errorf("the image's gnoland reports version %q, the release is %s", reported, version)
	}
	return nil
}

// cappedBuffer keeps the first max bytes written to it. On more, it calls
// overflowed once, then sets it to nil. It never fails a write, so the
// child is stopped by overflowed, not by a broken pipe.
type cappedBuffer struct {
	b          []byte
	max        int
	overflowed func()
}

func (c *cappedBuffer) Write(p []byte) (int, error) {
	n := len(p)
	if room := c.max - len(c.b); room < len(p) {
		p = p[:max(room, 0)]
		if c.overflowed != nil {
			c.overflowed()
			c.overflowed = nil
		}
	}
	c.b = append(c.b, p...)
	return n, nil
}

func (c *cappedBuffer) String() string { return string(c.b) }
