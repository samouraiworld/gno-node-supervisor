//go:build !linux

package supervisor

import (
	"errors"
	"os"
)

// sandboxExec needs Landlock, seccomp and execveat: Linux only.
func sandboxExec(helperArgs) error { return errors.New("the version sandbox needs Linux") }

func setNotDumpable() error { return nil }

func selfTestConfined() error { return errors.New("the version sandbox needs Linux") }

// nodeExec: nodeCommand runs gnoland directly off Linux.
func nodeExec([]string) (*os.File, error) { return nil, errors.New("the node relay needs Linux") }
