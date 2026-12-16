//go:build unix && !linux

package supervisor

import (
	"os/exec"
	"syscall"
)

// childAttrs puts gnoland in its own process group (see proc_linux.go).
func childAttrs() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Setpgid: true}
}

// sandboxAttrs are the version sandbox helper's (see proc_linux.go).
func sandboxAttrs() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Setpgid: true}
}

// nodeCommand runs gnoland directly: the node relay is Linux only.
func nodeCommand(bin string, args []string) *exec.Cmd { return exec.Command(bin, args...) }

// waitExited: the version sandbox, which needs it, is Linux only.
func waitExited(int) error { return nil }
