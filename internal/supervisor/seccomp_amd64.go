//go:build linux && amd64

package supervisor

import "golang.org/x/sys/unix"

// x32SyscallBit marks a system call of the x32 ABI, which the filter
// refuses: its numbers differ from the ones the filter compares.
const x32SyscallBit = 0x40000000

func seccompArch() (arch uint32, x32 bool, err error) { return unix.AUDIT_ARCH_X86_64, true, nil }

// seccompForkCalls create a process; refused with noFork (clone is
// filtered by its flags).
var seccompForkCalls = []uint32{unix.SYS_FORK, unix.SYS_VFORK}

// seccompDeniedArch: amd64's path-based metadata calls (seccompDenied).
var seccompDeniedArch = []uint32{
	unix.SYS_CHMOD, unix.SYS_CHOWN, unix.SYS_LCHOWN,
	unix.SYS_UTIME, unix.SYS_UTIMES, unix.SYS_FUTIMESAT,
}
