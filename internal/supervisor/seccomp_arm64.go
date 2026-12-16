//go:build linux && arm64

package supervisor

import "golang.org/x/sys/unix"

const x32SyscallBit = 0

func seccompArch() (arch uint32, x32 bool, err error) { return unix.AUDIT_ARCH_AARCH64, false, nil }

// seccompForkCalls: arm64 has no fork or vfork; clone is filtered by its
// flags.
var seccompForkCalls []uint32

// seccompDeniedArch: arm64 has only the *at forms (seccompDenied).
var seccompDeniedArch []uint32
