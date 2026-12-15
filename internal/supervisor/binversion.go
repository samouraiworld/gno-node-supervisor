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
)

// The release check runs the prepared binary once: gnoland version prints
// the version compiled into it (tm2 version.Version, which the release
// build sets to the git tag) and reads no file, flag or network. It is the
// same value the node's /status reports as build_version.
const (
	defaultVersionTimeout = 30 * time.Second
	versionOutputMax      = 4 << 10
	versionPrefix         = "gnoland version: "
)

// binaryVersion runs `bin version` and returns the version it prints. The
// binary runs with an empty environment, in an empty directory created for
// it, with no input and no file descriptor but its output, in its own
// process group, which is killed when the timeout ends; its output is
// bounded. Any failure is an error: the caller refuses the release.
func (s *Store) binaryVersion(ctx context.Context, bin string) (string, error) {
	fi, err := os.Lstat(bin)
	if err != nil || !fi.Mode().IsRegular() {
		return "", fmt.Errorf("image has no regular file /%s", imageBinary)
	}
	if fi.Mode().Perm()&0o100 == 0 {
		return "", fmt.Errorf("/%s is not executable", imageBinary)
	}

	timeout := s.VersionTimeout
	if timeout <= 0 {
		timeout = defaultVersionTimeout
	}
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	dir, err := os.MkdirTemp(s.Dir, ".version-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(dir)

	stdout := &cappedBuffer{max: versionOutputMax}
	stderr := &cappedBuffer{max: versionOutputMax}
	cmd := exec.CommandContext(runCtx, bin, "version")
	cmd.Dir = dir
	cmd.Env = []string{} // not nil: nil would pass the supervisor's environment
	cmd.Stdout, cmd.Stderr = stdout, stderr
	cmd.SysProcAttr = childAttrs()
	cmd.Cancel = func() error { return signalGroup(cmd.Process, syscall.SIGKILL) }
	cmd.WaitDelay = time.Second // a process left holding the output pipes
	err = cmd.Run()

	switch {
	case ctx.Err() != nil:
		return "", ctx.Err()
	case errors.Is(runCtx.Err(), context.DeadlineExceeded):
		return "", fmt.Errorf("gnoland version did not finish within %s", timeout)
	case err != nil:
		return "", fmt.Errorf("gnoland version: %w (stderr: %q)", err, stderr.String())
	case stdout.overflow || stderr.overflow:
		return "", fmt.Errorf("gnoland version printed more than %d bytes", versionOutputMax)
	}
	return parseVersionOutput(stdout.String())
}

// parseVersionOutput reads the one line gnoland version prints:
// "gnoland version: <version>".
func parseVersionOutput(out string) (string, error) {
	v, ok := strings.CutPrefix(strings.TrimSpace(out), versionPrefix)
	if !ok || v == "" || strings.ContainsFunc(v, func(r rune) bool { return r <= ' ' || r == 0x7f }) {
		return "", fmt.Errorf("gnoland version printed %q, not %q", out, versionPrefix+"<version>")
	}
	return v, nil
}

// checkBinaryVersion compares the version the binary reports with the
// release it must be: the version the ledger entry, or the signature, binds
// to the image digest. Build metadata (+...) is ignored, as for the version
// the running node reports.
func checkBinaryVersion(reported, version string) error {
	if versionLabel(reported) != version {
		return fmt.Errorf("the image's gnoland reports version %q, the release is %s", reported, version)
	}
	return nil
}

// cappedBuffer keeps the first max bytes written to it and notes whether
// there were more. It never fails a write, so the child is not stopped by a
// broken pipe before its exit status is known.
type cappedBuffer struct {
	b        []byte
	max      int
	overflow bool
}

func (c *cappedBuffer) Write(p []byte) (int, error) {
	n := len(p)
	if room := c.max - len(c.b); room < len(p) {
		c.overflow = true
		p = p[:max(room, 0)]
	}
	c.b = append(c.b, p...)
	return n, nil
}

func (c *cappedBuffer) String() string { return string(c.b) }
