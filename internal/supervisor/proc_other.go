//go:build !unix

package supervisor

import (
	"os"
	"os/exec"
	"syscall"
)

func childAttrs() *syscall.SysProcAttr { return nil }

func nodeCommand(bin string, args []string, files []*os.File) (*exec.Cmd, func() error, error) {
	cmd := exec.Command(bin, args...)
	cmd.ExtraFiles = files
	return cmd, func() error { return nil }, nil
}
