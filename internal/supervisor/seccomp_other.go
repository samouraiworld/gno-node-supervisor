//go:build linux && !amd64 && !arm64

package supervisor

import "errors"

const x32SyscallBit = 0

// The filter's system call numbers are checked on amd64 and arm64 only.
func seccompArch() (arch uint32, x32 bool, err error) {
	return 0, false, errors.New("the version sandbox supports linux/amd64 and linux/arm64 only")
}

var seccompForkCalls []uint32

var seccompDeniedArch []uint32
