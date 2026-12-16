//go:build linux

package supervisor

import (
	"errors"
	"os/exec"
	"syscall"

	"golang.org/x/sys/unix"
)

// childAttrs puts gnoland in its own process group, so that a terminal's
// Ctrl-C reaches only the supervisor, which forwards it once it has decided
// what the stop means. It also asks the kernel to send SIGTERM to gnoland if
// the supervisor dies without forwarding a signal (SIGKILL, OOM), so that no
// orphan node keeps signing while a restarted supervisor starts another one.
func childAttrs() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGTERM}
}

// sandboxAttrs are the version sandbox helper's: its own process group,
// and SIGKILL when the supervisor dies.
func sandboxAttrs() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGKILL}
}

// nodeCommand runs bin with args through the node relay (nodeExec): the
// supervisor itself, which drops every capability and sets no_new_privs,
// then executes bin in its place (same process). A supervisor given
// CAP_SETUID and CAP_SETGID for the version sandbox does not pass them to
// gnoland: root would otherwise get its bounding set back on execve.
func nodeCommand(bin string, args []string) *exec.Cmd {
	return exec.Command(sandboxSelf, append([]string{nodeExecArg, bin}, args...)...)
}

// waitExited returns once the process pid has exited, without reaping it:
// while it stays a zombie, neither its pid nor its process group's number
// can be given to another process.
func waitExited(pid int) error {
	for {
		var info unix.Siginfo
		err := unix.Waitid(unix.P_PID, pid, &info, unix.WEXITED|unix.WNOWAIT, nil)
		if !errors.Is(err, unix.EINTR) {
			return err
		}
	}
}
