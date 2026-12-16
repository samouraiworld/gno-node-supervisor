//go:build !unix

package supervisor

import (
	"errors"
	"os"
	"os/exec"
)

var errNoSandbox = errors.New("the version sandbox needs Linux")

func (sb VersionSandbox) command(*os.File, bool) *exec.Cmd {
	return exec.Command(sandboxSelf, sandboxArg)
}

func (sb VersionSandbox) kill(int) error { return errNoSandbox }

func sandboxKill([]string) error { return errNoSandbox }
