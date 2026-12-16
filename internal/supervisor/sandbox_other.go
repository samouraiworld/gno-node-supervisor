//go:build !unix

package supervisor

import (
	"errors"
	"io"
	"os"
	"os/exec"
	"time"
)

var errNoSandbox = errors.New("the version sandbox needs Linux")

type statusPipe struct{}

func (p *statusPipe) read() <-chan string {
	c := make(chan string, 1)
	c <- ""
	return c
}

func (p *statusPipe) close() {}

func (sb VersionSandbox) command(*os.File, bool) (*exec.Cmd, *statusPipe, error) {
	return exec.Command(sandboxSelf, sandboxArg), &statusPipe{}, nil
}

type killer struct{}

func (sb VersionSandbox) startKiller(time.Duration) (*killer, error) { return nil, errNoSandbox }

func (k *killer) kill(int) error { return errNoSandbox }

func (k *killer) close() bool { return true }

func killerLife(timeout time.Duration) time.Duration { return timeout }

func parseKillArgs([]string) (int, time.Duration, error) { return 0, 0, errNoSandbox }

func sandboxKill(int, io.Reader, io.Writer) error { return errNoSandbox }
