//go:build !linux

package supervisor

import "errors"

// sandboxExec needs Landlock, seccomp and execveat: Linux only.
func sandboxExec(helperArgs) error { return errors.New("the version sandbox needs Linux") }

func setNotDumpable() error { return nil }

// nodeExec: nodeCommand runs gnoland directly off Linux.
func nodeExec([]string) error { return errors.New("the node relay needs Linux") }
