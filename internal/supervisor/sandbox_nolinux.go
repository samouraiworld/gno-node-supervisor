//go:build !linux

package supervisor

import "errors"

// sandboxExec needs Landlock, seccomp and execveat: Linux only.
func sandboxExec(helperArgs) error { return errors.New("the version sandbox needs Linux") }

// DropAmbientCapabilities: ambient capabilities are Linux only.
func DropAmbientCapabilities() error { return nil }
