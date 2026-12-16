//go:build unix

package supervisor

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"syscall"
	"time"
)

// sameUser says the run is the supervisor's own user: no credential
// change, and the supervisor's own signals reach the run.
func (sb VersionSandbox) sameUser() bool {
	return sb.SameUser || int(sb.UID) == os.Getuid() && int(sb.GID) == os.Getgid()
}

// command returns the helper's command, which runs bin version (or, for a
// dry run, applies the sandbox and exits).
func (sb VersionSandbox) command(bin *os.File, dryRun bool) *exec.Cmd {
	cmd := exec.Command(sandboxSelf, append([]string{sandboxArg}, sb.helperArgs(dryRun).encode()...)...)
	cmd.ExtraFiles = []*os.File{bin}
	cmd.Dir = "/"
	cmd.Env = []string{} // not nil: nil would pass the supervisor's environment
	// Its own process group (see childAttrs), and SIGKILL if the
	// supervisor dies (the seccomp filter keeps the binary from clearing
	// it).
	cmd.SysProcAttr = sandboxAttrs()
	sb.setCredential(cmd)
	return cmd
}

func (sb VersionSandbox) setCredential(cmd *exec.Cmd) {
	if sb.sameUser() {
		return
	}
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Credential = &syscall.Credential{Uid: sb.UID, Gid: sb.GID, Groups: []uint32{}}
}

// kill sends SIGKILL to the process group pgid, which the run leads. As
// the supervisor's own user, it signals the group itself; as another user,
// through the kill helper, started as that user.
func (sb VersionSandbox) kill(pgid int) error {
	if pgid <= 1 {
		return fmt.Errorf("refusing to signal process group %d", pgid)
	}
	if sb.sameUser() {
		if err := syscall.Kill(-pgid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
			return err
		}
		return nil
	}
	cmd := exec.Command(sandboxSelf, sandboxKillArg, strconv.Itoa(pgid), strconv.Itoa(os.Getuid()))
	cmd.Dir = "/"
	cmd.Env = []string{}
	sb.setCredential(cmd)
	out := &cappedBuffer{max: stderrInError}
	cmd.Stdout, cmd.Stderr = out, out
	cmd.WaitDelay = time.Second
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("kill helper: %w", err)
	}
	// The helper runs as the sandbox's user: the supervisor may not be able
	// to signal it either. Its wait is bounded, not its life.
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		if err != nil {
			return fmt.Errorf("kill helper: %w (%q)", err, out.String())
		}
	case <-time.After(killHelperTimeout):
		return errors.New("kill helper: did not finish")
	}
	return nil
}

// killHelperTimeout bounds a run of the kill helper.
const killHelperTimeout = 2 * time.Second

// sandboxKill is the kill helper: it signals a process group, as the
// sandbox's user. It refuses to run as root or as the user it was started
// by, so it can never signal the supervisor's own processes.
func sandboxKill(args []string) error {
	if len(args) != 2 {
		return errors.New("usage: <pgid> <parent uid>")
	}
	pgid, err := strconv.Atoi(args[0])
	if err != nil || pgid <= 1 {
		return fmt.Errorf("bad process group %q", args[0])
	}
	parent, err := strconv.Atoi(args[1])
	if err != nil {
		return fmt.Errorf("bad uid %q", args[1])
	}
	if uid := os.Getuid(); uid == 0 || uid == parent || os.Geteuid() != uid {
		return fmt.Errorf("refusing to signal as uid %d (euid %d), started by uid %d", uid, os.Geteuid(), parent)
	}
	err = syscall.Kill(-pgid, syscall.SIGKILL)
	if errors.Is(err, syscall.ESRCH) {
		return nil
	}
	return err
}
