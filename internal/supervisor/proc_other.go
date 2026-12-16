//go:build !unix

package supervisor

import (
	"os/exec"
	"syscall"
)

func childAttrs() *syscall.SysProcAttr { return nil }

func nodeCommand(bin string, args []string) *exec.Cmd { return exec.Command(bin, args...) }
