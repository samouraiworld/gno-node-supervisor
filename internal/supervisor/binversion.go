package supervisor

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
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
// user, with an empty environment, no input, no file but its own, no
// network, bounded processes and memory, in its own process group, which is
// killed when the timeout ends; its output is bounded. Any failure is an
// error: the caller refuses the release.
func (s *Store) binaryVersion(ctx context.Context, bin string) (string, error) {
	fi, err := os.Lstat(bin)
	if err != nil || !fi.Mode().IsRegular() {
		return "", fmt.Errorf("image has no regular file /%s", imageBinary)
	}
	if fi.Mode().Perm()&0o100 == 0 {
		return "", fmt.Errorf("/%s is not executable", imageBinary)
	}
	if err := s.Sandbox.check(); err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	f, err := os.OpenFile(bin, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return "", err
	}
	defer f.Close()

	timeout := s.VersionTimeout
	if timeout <= 0 {
		timeout = defaultVersionTimeout
	}
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// Output past the cap stops the run at once.
	stdout := &cappedBuffer{max: versionOutputMax, overflowed: cancel}
	stderr := &cappedBuffer{max: versionOutputMax, overflowed: cancel}
	cmd := s.Sandbox.command(f, false)
	cmd.Stdout, cmd.Stderr = stdout, stderr
	cmd.WaitDelay = time.Second // a process left holding the output pipes
	if err := cmd.Start(); err != nil {
		return "", fmt.Errorf("version sandbox: %w", err)
	}
	// The run leads its own process group (childAttrs), which it cannot
	// leave: killing the group stops it and anything it started.
	pgid := cmd.Process.Pid
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err = <-done:
	case <-runCtx.Done():
		// A kill that fails (the helper did not start, say) is retried. A
		// run that cannot be stopped is left behind, reported: the release
		// is refused all the same.
		err = errStopped
		for attempt := 1; ; attempt++ {
			kerr := s.Sandbox.kill(pgid)
			select {
			case <-done:
			case <-time.After(time.Second):
				if attempt < maxKillAttempts {
					s.Log.Warn("version sandbox: the run did not stop; retrying", "binary", bin, "err", kerr)
					continue
				}
				// Its output is still being copied: not read here.
				s.Log.Error("version sandbox: cannot stop the run", "binary", bin, "pgid", pgid, "err", kerr)
				return "", fmt.Errorf("version sandbox: cannot stop the run past its timeout: %w", kerr)
			}
			break // done
		}
	}
	// A run that could fork (tests' shell scripts) may have left processes
	// in its group, holding the output pipes past WaitDelay, say. In
	// production the run starts none, and the group's number may already be
	// someone else's.
	var killErr error
	if s.Sandbox.allowSameUser {
		killErr = s.Sandbox.kill(pgid)
	}

	switch {
	case ctx.Err() != nil:
		return "", ctx.Err()
	case stdout.overflowed == nil || stderr.overflowed == nil:
		return "", fmt.Errorf("gnoland version printed more than %d bytes", versionOutputMax)
	case errors.Is(runCtx.Err(), context.DeadlineExceeded):
		return "", fmt.Errorf("gnoland version did not finish within %s", timeout)
	case sandboxFailed(err, stderr.String()):
		return "", fmt.Errorf("version sandbox: %s", truncate(strings.TrimSpace(strings.TrimPrefix(stderr.String(), sandboxErrPrefix)), stderrInError))
	case err != nil:
		return "", fmt.Errorf("gnoland version: %w (stderr: %q)", err, truncate(stderr.String(), stderrInError))
	case killErr != nil:
		return "", fmt.Errorf("version sandbox: stopping the run: %w", killErr)
	}
	return parseVersionOutput(stdout.String())
}

// CheckVersionSandbox applies the version sandbox once, without running a
// binary: a supervisor that cannot (it lacks CAP_SETUID, the kernel has no
// Landlock) learns it when it starts, not at the next release. It stops
// before the execveat, so a policy that refuses only that is found at the
// first release. A release is refused all the same.
func (s *Store) CheckVersionSandbox(ctx context.Context) error {
	if err := s.Sandbox.check(); err != nil {
		return err
	}
	// The helper needs a regular file on descriptor 3; the dry run executes
	// nothing.
	f, err := os.Open(sandboxSelf)
	if err != nil {
		return err
	}
	defer f.Close()
	ctx, cancel := context.WithTimeout(ctx, defaultVersionTimeout)
	defer cancel()
	stderr := &cappedBuffer{max: versionOutputMax}
	cmd := s.Sandbox.command(f, true)
	cmd.Stdout, cmd.Stderr = stderr, stderr
	cmd.WaitDelay = time.Second
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("version sandbox: %w", err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err = <-done:
	case <-ctx.Done():
		_ = s.Sandbox.kill(cmd.Process.Pid)
		select {
		case err = <-done:
		case <-time.After(time.Second):
			return errors.New("version sandbox: the dry run did not stop")
		}
	}
	switch {
	case sandboxFailed(err, stderr.String()):
		return fmt.Errorf("version sandbox: %s", truncate(strings.TrimSpace(strings.TrimPrefix(stderr.String(), sandboxErrPrefix)), stderrInError))
	case err != nil:
		return fmt.Errorf("version sandbox: %w (%q)", err, truncate(stderr.String(), stderrInError))
	}
	return nil
}

// maxKillAttempts bounds the attempts to stop a run past its timeout.
const maxKillAttempts = 10

var errStopped = errors.New("stopped at the timeout")

// sandboxFailed says the helper failed before running the binary.
func sandboxFailed(err error, stderr string) bool {
	var exit *exec.ExitError
	return errors.As(err, &exit) && exit.ExitCode() == sandboxExitCode && strings.HasPrefix(stderr, sandboxErrPrefix)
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
