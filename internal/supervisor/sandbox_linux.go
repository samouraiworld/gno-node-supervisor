//go:build linux

package supervisor

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

// sandboxBinFD is the descriptor the helper receives the binary on.
const sandboxBinFD = 3

// sandboxExec is the version sandbox's helper (see sandbox.go). The kernel
// started it as the sandbox's user. It restricts itself, then replaces
// itself with the binary on descriptor 3, running gnoland version. It
// returns an error when the binary did not run, nil after a dry run.
//
// Landlock, the seccomp filter and no_new_privs apply to the calling thread
// and pass to the program it executes, so all of it runs on one thread.
func sandboxExec(h helperArgs) error {
	runtime.LockOSThread()
	// Not dumpable: no other process of the user ptraces the helper (or
	// reads its /proc entries) before the seccomp filter is in place.
	if err := setNotDumpable(); err != nil {
		return err
	}
	if unix.Getuid() == 0 || unix.Geteuid() == 0 {
		return errors.New("refusing to run gnoland version as root")
	}

	// The supervisor started it as the leader of its own process group,
	// which the supervisor kills at the timeout.
	if pgid, err := unix.Getpgid(0); err != nil || pgid != unix.Getpid() {
		return fmt.Errorf("not the leader of its own process group (%d, %w)", pgid, err)
	}

	var st unix.Stat_t
	if err := unix.Fstat(sandboxBinFD, &st); err != nil {
		return fmt.Errorf("descriptor %d: %w", sandboxBinFD, err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return fmt.Errorf("descriptor %d is not a regular file", sandboxBinFD)
	}
	// No descriptor but the output and the binary reaches the binary.
	if err := closeOnExecFrom(sandboxBinFD + 1); err != nil {
		return err
	}
	// gnoland is an ELF executable. The tests' scripts keep their own
	// descriptor: the kernel hands an interpreter the script as /dev/fd/3.
	head := make([]byte, 4)
	n, _ := unix.Pread(sandboxBinFD, head, 0)
	switch {
	case n == 4 && string(head) == "\x7fELF":
	case h.scripts && n >= 2 && string(head[:2]) == "#!":
	default:
		return fmt.Errorf("the binary is not an ELF executable (it starts with %q)", head[:max(n, 0)])
	}
	if string(head) == "\x7fELF" {
		if _, err := unix.FcntlInt(sandboxBinFD, unix.F_SETFD, unix.FD_CLOEXEC); err != nil {
			return fmt.Errorf("fcntl: %w", err)
		}
	}

	prog, err := seccompProgram(unix.Getpid(), h.noFork)
	if err != nil {
		return fmt.Errorf("seccomp: %w", err)
	}
	exec, err := prepareExecveat(sandboxBinFD, []string{"gnoland", "version"}, []string{versionGoMaxProcs})
	if err != nil {
		return err
	}
	// The lowest CPU priority: a busy run does not slow the node down.
	// The thread's nice value passes to the binary.
	if err := unix.Setpriority(unix.PRIO_PROCESS, 0, 19); err != nil {
		return fmt.Errorf("setpriority: %w", err)
	}
	if err := unix.Prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0); err != nil {
		return fmt.Errorf("no_new_privs: %w", err)
	}
	if err := dropCapabilities(); err != nil {
		return err
	}
	if h.landlock {
		if err := landlockBinaryOnly(sandboxBinFD); err != nil {
			return err
		}
	}
	if err := installSeccomp(prog); err != nil {
		return fmt.Errorf("seccomp: %w", err)
	}
	if err := setLimits(h.procs, h.mem); err != nil {
		return err
	}
	if h.dryRun {
		return nil
	}
	for attempt := 1; ; attempt++ {
		err := exec()
		// A binary just extracted can be busy (ETXTBSY) while another
		// process of the supervisor, forked with it still open for writing,
		// has not executed yet: retry.
		if !errors.Is(err, unix.ETXTBSY) || attempt == 5 {
			return fmt.Errorf("execveat: %w", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// prepareExecveat returns a function that executes the file open on fd,
// with argv and env. Everything it needs is allocated here.
func prepareExecveat(fd int, argv, env []string) (func() error, error) {
	empty, err := unix.BytePtrFromString("")
	if err != nil {
		return nil, err
	}
	argvp := make([]*byte, len(argv)+1)
	for i, a := range argv {
		if argvp[i], err = unix.BytePtrFromString(a); err != nil {
			return nil, err
		}
	}
	envp := make([]*byte, len(env)+1)
	for i, e := range env {
		if envp[i], err = unix.BytePtrFromString(e); err != nil {
			return nil, err
		}
	}
	return func() error {
		_, _, errno := unix.RawSyscall6(unix.SYS_EXECVEAT, uintptr(fd), uintptr(unsafe.Pointer(empty)),
			uintptr(unsafe.Pointer(&argvp[0])), uintptr(unsafe.Pointer(&envp[0])), unix.AT_EMPTY_PATH, 0)
		return errno
	}, nil
}

// closeOnExecFrom marks every descriptor from first on close-on-exec:
// close_range, or, on a kernel older than 5.11, each descriptor
// /proc/self/fd lists.
func closeOnExecFrom(first int) error {
	err := unix.CloseRange(uint(first), math.MaxUint32, unix.CLOSE_RANGE_CLOEXEC)
	if err == nil {
		return nil
	}
	if !errors.Is(err, unix.ENOSYS) && !errors.Is(err, unix.EINVAL) {
		return fmt.Errorf("close_range: %w", err)
	}
	return closeOnExecListed(first)
}

func closeOnExecListed(first int) error {
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return fmt.Errorf("no close_range, and cannot list the descriptors: %w", err)
	}
	for _, e := range entries {
		fd, err := strconv.Atoi(e.Name())
		if err != nil || fd < first {
			continue
		}
		// The directory's own descriptor is closed by now: EBADF.
		if _, err := unix.FcntlInt(uintptr(fd), unix.F_SETFD, unix.FD_CLOEXEC); err != nil && !errors.Is(err, unix.EBADF) {
			return fmt.Errorf("fcntl %d: %w", fd, err)
		}
	}
	return nil
}

// nodeExec is the node relay (see nodeCommand): it sets no_new_privs and
// drops every capability, then executes args[1] with args[1:], in its
// place. args[0] is the status descriptor, closed by a successful execve,
// which nodeExec returns for the caller to report a failure on. With
// no_new_privs, execve gives a process no capability it does not have:
// root would otherwise get its bounding set back, which a container can
// only shrink with CAP_SETPCAP. Both apply to the calling thread (the main
// thread, locked in init), which executes gnoland.
func nodeExec(args []string) (*os.File, error) {
	if len(args) < 2 {
		return nil, errors.New("usage: <status descriptor> <absolute path of gnoland> [arguments]")
	}
	fd, err := strconv.Atoi(args[0])
	if err != nil || fd <= 2 {
		return nil, fmt.Errorf("bad status descriptor %q", args[0])
	}
	if _, err := unix.FcntlInt(uintptr(fd), unix.F_SETFD, unix.FD_CLOEXEC); err != nil {
		return nil, fmt.Errorf("status descriptor: %w", err)
	}
	status := os.NewFile(uintptr(fd), "status")
	if !filepath.IsAbs(args[1]) {
		return status, fmt.Errorf("%q is not an absolute path", args[1])
	}
	runtime.LockOSThread()
	if err := unix.Prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0); err != nil {
		return status, fmt.Errorf("no_new_privs: %w", err)
	}
	if err := dropCapabilities(); err != nil {
		return status, err
	}
	return status, unix.Exec(args[1], args[1:], os.Environ())
}

// setNotDumpable keeps other processes of the user from tracing the
// calling process or reading its memory through /proc.
func setNotDumpable() error {
	if err := unix.Prctl(unix.PR_SET_DUMPABLE, 0, 0, 0, 0); err != nil {
		return fmt.Errorf("PR_SET_DUMPABLE: %w", err)
	}
	return nil
}

// selfTestConfined checks, from inside the self-test run, the layers of
// the version sandbox it can see: no new privileges, a seccomp filter that
// refuses sockets, no capability, not root. Landlock and the limits are
// checked by the tests (testdata/sandboxprobe).
func selfTestConfined() error {
	if v, err := unix.PrctlRetInt(unix.PR_GET_NO_NEW_PRIVS, 0, 0, 0, 0); err != nil {
		return fmt.Errorf("PR_GET_NO_NEW_PRIVS: %w", err)
	} else if v != 1 {
		return errors.New("no_new_privs is not set")
	}
	if v, err := unix.PrctlRetInt(unix.PR_GET_SECCOMP, 0, 0, 0, 0); err != nil {
		return fmt.Errorf("PR_GET_SECCOMP: %w", err)
	} else if v != 2 {
		return errors.New("no seccomp filter")
	}
	fd, err := unix.Socket(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err == nil {
		unix.Close(fd)
		return errors.New("socket is not refused")
	}
	if !errors.Is(err, unix.EPERM) {
		return fmt.Errorf("socket: %w, not EPERM", err)
	}
	hdr := unix.CapUserHeader{Version: unix.LINUX_CAPABILITY_VERSION_3}
	var data [2]unix.CapUserData
	if err := unix.Capget(&hdr, &data[0]); err != nil {
		return fmt.Errorf("capget: %w", err)
	}
	for _, d := range data {
		if d.Effective|d.Permitted|d.Inheritable != 0 {
			return fmt.Errorf("capabilities left: %+v", data)
		}
	}
	if os.Geteuid() == 0 || os.Getegid() == 0 {
		return errors.New("runs as root")
	}
	return nil
}

// dropCapabilities clears every capability set of the thread (an ambient
// capability given to a non-root supervisor would otherwise pass to the
// binary), and checks none is left.
func dropCapabilities() error {
	if err := unix.Prctl(unix.PR_CAP_AMBIENT, unix.PR_CAP_AMBIENT_CLEAR_ALL, 0, 0, 0); err != nil && !errors.Is(err, unix.EINVAL) {
		return fmt.Errorf("clearing ambient capabilities: %w", err)
	}
	hdr := unix.CapUserHeader{Version: unix.LINUX_CAPABILITY_VERSION_3}
	var data [2]unix.CapUserData
	if err := unix.Capset(&hdr, &data[0]); err != nil {
		return fmt.Errorf("capset: %w", err)
	}
	if err := unix.Capget(&hdr, &data[0]); err != nil {
		return fmt.Errorf("capget: %w", err)
	}
	for _, d := range data {
		if d.Effective|d.Permitted|d.Inheritable != 0 {
			return fmt.Errorf("capabilities left after dropping them: %+v", data)
		}
	}
	return nil
}

// setLimits sets the run's resource limits; procs 0 sets no RLIMIT_NPROC.
// It comes last before execveat: the helper itself allocates little past
// it (a race-enabled test build's runtime needs more address space than
// the binary gets).
func setLimits(procs, mem uint64) error {
	for _, l := range []struct {
		name     string
		resource int
		value    uint64
	}{
		{"RLIMIT_NPROC", unix.RLIMIT_NPROC, procs},
		{"RLIMIT_AS", unix.RLIMIT_AS, mem},
		{"RLIMIT_NOFILE", unix.RLIMIT_NOFILE, versionMaxFiles},
		{"RLIMIT_FSIZE", unix.RLIMIT_FSIZE, 0},
		{"RLIMIT_CORE", unix.RLIMIT_CORE, 0},
		{"RLIMIT_CPU", unix.RLIMIT_CPU, versionMaxCPUSeconds},
		{"RLIMIT_RTPRIO", unix.RLIMIT_RTPRIO, 0},
		{"RLIMIT_MSGQUEUE", unix.RLIMIT_MSGQUEUE, 0},
		{"RLIMIT_MEMLOCK", unix.RLIMIT_MEMLOCK, 0},
	} {
		switch {
		case l.resource == unix.RLIMIT_NPROC && procs == 0:
			continue
		case l.resource == unix.RLIMIT_AS && raceBuild:
			// The race detector's runtime, in this helper, already holds
			// more: a race-enabled test build runs without this limit.
			continue
		}
		// A limit only goes down: one above an inherited limit, soft or
		// hard, keeps that.
		var cur unix.Rlimit
		if err := unix.Getrlimit(l.resource, &cur); err != nil {
			return fmt.Errorf("%s: %w", l.name, err)
		}
		v := min(l.value, cur.Cur, cur.Max)
		if err := unix.Setrlimit(l.resource, &unix.Rlimit{Cur: v, Max: v}); err != nil {
			return fmt.Errorf("%s: %w", l.name, err)
		}
	}
	return nil
}

// Landlock access rights, by the ABI version that introduced them.
const (
	landlockFSv1 = unix.LANDLOCK_ACCESS_FS_EXECUTE | unix.LANDLOCK_ACCESS_FS_WRITE_FILE |
		unix.LANDLOCK_ACCESS_FS_READ_FILE | unix.LANDLOCK_ACCESS_FS_READ_DIR |
		unix.LANDLOCK_ACCESS_FS_REMOVE_DIR | unix.LANDLOCK_ACCESS_FS_REMOVE_FILE |
		unix.LANDLOCK_ACCESS_FS_MAKE_CHAR | unix.LANDLOCK_ACCESS_FS_MAKE_DIR |
		unix.LANDLOCK_ACCESS_FS_MAKE_REG | unix.LANDLOCK_ACCESS_FS_MAKE_SOCK |
		unix.LANDLOCK_ACCESS_FS_MAKE_FIFO | unix.LANDLOCK_ACCESS_FS_MAKE_BLOCK |
		unix.LANDLOCK_ACCESS_FS_MAKE_SYM
	landlockNetv4    = unix.LANDLOCK_ACCESS_NET_BIND_TCP | unix.LANDLOCK_ACCESS_NET_CONNECT_TCP
	landlockScopedv6 = unix.LANDLOCK_SCOPE_ABSTRACT_UNIX_SOCKET | unix.LANDLOCK_SCOPE_SIGNAL
)

// landlockBinaryOnly restricts the thread to executing and reading the
// file open on fd: no other file or directory, for any access the kernel's
// Landlock handles; from ABI 4 no TCP bind or connect, from ABI 6 no
// abstract UNIX socket or signal outside the sandbox.
func landlockBinaryOnly(fd int) error {
	abi, _, errno := unix.Syscall(unix.SYS_LANDLOCK_CREATE_RULESET, 0, 0, unix.LANDLOCK_CREATE_RULESET_VERSION)
	if errno != 0 {
		return fmt.Errorf("the kernel offers no Landlock (%w): see --version-check-without-landlock", errno)
	}
	attr := unix.LandlockRulesetAttr{Access_fs: landlockFSv1}
	if abi >= 2 {
		attr.Access_fs |= unix.LANDLOCK_ACCESS_FS_REFER
	}
	if abi >= 3 {
		attr.Access_fs |= unix.LANDLOCK_ACCESS_FS_TRUNCATE
	}
	if abi >= 4 {
		attr.Access_net = landlockNetv4
	}
	if abi >= 5 {
		attr.Access_fs |= unix.LANDLOCK_ACCESS_FS_IOCTL_DEV
	}
	if abi >= 6 {
		attr.Scoped = landlockScopedv6
	}
	rfd, _, errno := unix.Syscall(unix.SYS_LANDLOCK_CREATE_RULESET,
		uintptr(unsafe.Pointer(&attr)), unsafe.Sizeof(attr), 0)
	if errno != 0 {
		return fmt.Errorf("landlock_create_ruleset: %w", errno)
	}
	defer unix.Close(int(rfd))
	rule := unix.LandlockPathBeneathAttr{
		Allowed_access: unix.LANDLOCK_ACCESS_FS_EXECUTE | unix.LANDLOCK_ACCESS_FS_READ_FILE,
		Parent_fd:      int32(fd),
	}
	if _, _, errno := unix.Syscall6(unix.SYS_LANDLOCK_ADD_RULE, rfd, unix.LANDLOCK_RULE_PATH_BENEATH,
		uintptr(unsafe.Pointer(&rule)), 0, 0, 0); errno != 0 {
		return fmt.Errorf("landlock_add_rule: %w", errno)
	}
	if _, _, errno := unix.Syscall(unix.SYS_LANDLOCK_RESTRICT_SELF, rfd, 0, 0); errno != 0 {
		return fmt.Errorf("landlock_restrict_self: %w", errno)
	}
	return nil
}

// installSeccomp installs the filter seccompProgram built.
func installSeccomp(prog []unix.SockFilter) error {
	fprog := unix.SockFprog{Len: uint16(len(prog)), Filter: &prog[0]}
	_, _, errno := unix.RawSyscall(unix.SYS_SECCOMP, unix.SECCOMP_SET_MODE_FILTER, 0, uintptr(unsafe.Pointer(&fprog)))
	runtime.KeepAlive(prog)
	if errno != 0 {
		return errno
	}
	return nil
}

// seccompDenied are refused, with EPERM, on every architecture the filter
// supports (seccompDeniedArch adds the calls one architecture has):
//   - sockets: no network (the binary shares the node's network namespace),
//     nor any use of a socket it would have inherited;
//   - a new process group or session: the supervisor stops the run through
//     its group;
//   - another process's memory, file descriptors, scheduling, priority or
//     signals through tkill or a pidfd (a process of the same user, the
//     node's with --version-check-same-user, is otherwise in reach);
//   - file metadata Landlock does not cover: mode, owner, times, extended
//     attributes (setxattrat and removexattrat from Linux 6.13 too),
//     truncation by path;
//   - System V and POSIX IPC, whose memory outlives the run;
//   - user, group and capability changes, namespaces, io_uring, BPF,
//     keyrings.
var seccompDenied = []uint32{
	unix.SYS_SOCKET, unix.SYS_SOCKETPAIR, unix.SYS_CONNECT, unix.SYS_BIND, unix.SYS_LISTEN,
	unix.SYS_ACCEPT, unix.SYS_ACCEPT4, unix.SYS_SENDTO, unix.SYS_SENDMSG, unix.SYS_SENDMMSG,
	unix.SYS_RECVFROM, unix.SYS_RECVMSG, unix.SYS_RECVMMSG, unix.SYS_SHUTDOWN,
	unix.SYS_GETSOCKOPT, unix.SYS_SETSOCKOPT, unix.SYS_GETSOCKNAME, unix.SYS_GETPEERNAME,
	unix.SYS_SETSID, unix.SYS_SETPGID,
	unix.SYS_PTRACE, unix.SYS_PROCESS_VM_READV, unix.SYS_PROCESS_VM_WRITEV,
	unix.SYS_PIDFD_OPEN, unix.SYS_PIDFD_GETFD, unix.SYS_PIDFD_SEND_SIGNAL, unix.SYS_TKILL,
	unix.SYS_KCMP, unix.SYS_MOVE_PAGES, unix.SYS_MIGRATE_PAGES, unix.SYS_PROCESS_MADVISE,
	unix.SYS_PROCESS_MRELEASE, unix.SYS_GET_ROBUST_LIST,
	unix.SYS_SETPRIORITY, unix.SYS_IOPRIO_SET, unix.SYS_SCHED_SETAFFINITY,
	unix.SYS_SCHED_SETSCHEDULER, unix.SYS_SCHED_SETPARAM, unix.SYS_SCHED_SETATTR,
	unix.SYS_FCHMOD, unix.SYS_FCHMODAT, unix.SYS_FCHMODAT2, unix.SYS_FCHOWN, unix.SYS_FCHOWNAT,
	unix.SYS_UTIMENSAT, unix.SYS_TRUNCATE,
	unix.SYS_SETXATTR, unix.SYS_LSETXATTR, unix.SYS_FSETXATTR,
	unix.SYS_REMOVEXATTR, unix.SYS_LREMOVEXATTR, unix.SYS_FREMOVEXATTR,
	unix.SYS_SETXATTRAT, unix.SYS_REMOVEXATTRAT,
	unix.SYS_SHMGET, unix.SYS_SHMAT, unix.SYS_SHMCTL, unix.SYS_MSGGET, unix.SYS_MSGSND,
	unix.SYS_MSGRCV, unix.SYS_MSGCTL, unix.SYS_SEMGET, unix.SYS_SEMOP, unix.SYS_SEMTIMEDOP,
	unix.SYS_SEMCTL, unix.SYS_MQ_OPEN, unix.SYS_MQ_UNLINK,
	unix.SYS_SETUID, unix.SYS_SETGID, unix.SYS_SETREUID, unix.SYS_SETREGID,
	unix.SYS_SETRESUID, unix.SYS_SETRESGID, unix.SYS_SETFSUID, unix.SYS_SETFSGID,
	unix.SYS_SETGROUPS, unix.SYS_CAPSET,
	unix.SYS_UNSHARE, unix.SYS_SETNS, unix.SYS_MOUNT,
	unix.SYS_IO_URING_SETUP, unix.SYS_IO_URING_ENTER, unix.SYS_IO_URING_REGISTER,
	unix.SYS_BPF, unix.SYS_PERF_EVENT_OPEN, unix.SYS_USERFAULTFD,
	unix.SYS_KEYCTL, unix.SYS_ADD_KEY, unix.SYS_REQUEST_KEY,
}

// fcntl and ioctl commands that direct a signal (SIGIO, or any with
// F_SETSIG) at another process, or push input into a terminal.
var (
	fcntlDenied = []uint32{unix.F_SETOWN, unix.F_SETOWN_EX, unix.F_SETSIG}
	ioctlDenied = []uint32{0x8901 /* FIOSETOWN */, 0x8902 /* SIOCSPGRP */, unix.TIOCSTI}
)

// cloneNamespaces are the clone flags that create a namespace.
const cloneNamespaces = unix.CLONE_NEWNS | unix.CLONE_NEWUSER | unix.CLONE_NEWNET | unix.CLONE_NEWPID |
	unix.CLONE_NEWIPC | unix.CLONE_NEWUTS | unix.CLONE_NEWCGROUP

// seccompProgram builds the filter for the running architecture. Besides
// seccompDenied, it refuses clone with a namespace flag or any of the high
// 32 flag bits (clone3, whose flags it cannot read, with ENOSYS: the Go
// runtime and C libraries fall back to clone), a signal to any process but pid, the run itself (kill: also its
// own group, 0 or -pid), prlimit64 on another process, PR_SET_PDEATHSIG,
// and fcntlDenied and ioctlDenied. With noFork, clone must create a thread, not a process. It
// kills the process on a call from another architecture's ABI.
func seccompProgram(pid int, noFork bool) ([]unix.SockFilter, error) {
	arch, x32, err := seccompArch()
	if err != nil {
		return nil, err
	}
	const (
		offNr     = 0
		offArch   = 4
		offArg0   = 16 // low 32 bits of args[0], little-endian
		offArg0Hi = 20
		offArg1   = 24 // low 32 bits of args[1]
	)
	self := uint32(pid)
	var p bpf
	p.load(offArch)
	p.jeq(arch, "", "kill")
	p.load(offNr)
	if x32 {
		p.jge(x32SyscallBit, "kill", "")
	}
	for _, nr := range append(seccompDenied, seccompDeniedArch...) {
		p.jeq(nr, "deny", "")
	}
	if noFork {
		for _, nr := range seccompForkCalls {
			p.jeq(nr, "deny", "")
		}
	}
	p.jeq(unix.SYS_CLONE3, "nosys", "")
	p.jeq(unix.SYS_CLONE, "clone", "")
	p.jeq(unix.SYS_KILL, "kill-arg", "")
	p.jeq(unix.SYS_TGKILL, "self-arg", "")
	p.jeq(unix.SYS_RT_SIGQUEUEINFO, "self-arg", "")
	p.jeq(unix.SYS_RT_TGSIGQUEUEINFO, "self-arg", "")
	p.jeq(unix.SYS_PRLIMIT64, "kill-arg", "") // 0 or self; -self matches no process
	p.jeq(unix.SYS_FCNTL, "fcntl", "")
	p.jeq(unix.SYS_IOCTL, "ioctl", "")
	p.jeq(unix.SYS_PRCTL, "prctl", "")
	p.ret(unix.SECCOMP_RET_ALLOW)

	// The run may not clear the SIGKILL it gets when the supervisor dies.
	p.label("prctl")
	p.load(offArg0)
	p.jeq(unix.PR_SET_PDEATHSIG, "deny", "allow")

	p.label("fcntl")
	p.load(offArg1)
	for _, cmd := range fcntlDenied {
		p.jeq(cmd, "deny", "")
	}
	p.ret(unix.SECCOMP_RET_ALLOW)

	p.label("ioctl")
	p.load(offArg1)
	for _, cmd := range ioctlDenied {
		p.jeq(cmd, "deny", "")
	}
	p.ret(unix.SECCOMP_RET_ALLOW)

	p.label("clone")
	p.load(offArg0Hi)
	p.jeq(0, "", "deny")
	p.load(offArg0)
	p.jset(cloneNamespaces, "deny", "")
	if noFork {
		p.jset(unix.CLONE_THREAD, "allow", "deny")
	} else {
		p.ret(unix.SECCOMP_RET_ALLOW)
	}

	p.label("kill-arg")
	p.load(offArg0)
	p.jeq(self, "allow", "")
	p.jeq(0, "allow", "")
	p.jeq(-self, "allow", "deny")

	p.label("self-arg")
	p.load(offArg0)
	p.jeq(self, "allow", "deny")

	p.label("allow")
	p.ret(unix.SECCOMP_RET_ALLOW)
	p.label("deny")
	p.ret(unix.SECCOMP_RET_ERRNO | uint32(unix.EPERM))
	p.label("nosys")
	p.ret(unix.SECCOMP_RET_ERRNO | uint32(unix.ENOSYS))
	p.label("kill")
	p.ret(unix.SECCOMP_RET_KILL_PROCESS)
	return p.build()
}

// bpf assembles a classic BPF program whose conditional jumps go forward
// to labels ("" is the next instruction).
type bpf struct {
	prog   []unix.SockFilter
	labels map[string]int
	jumps  []bpfJump
}

type bpfJump struct {
	at     int
	jt, jf string
}

func (p *bpf) load(off uint32) {
	p.prog = append(p.prog, unix.SockFilter{Code: unix.BPF_LD | unix.BPF_W | unix.BPF_ABS, K: off})
}

func (p *bpf) ret(k uint32) {
	p.prog = append(p.prog, unix.SockFilter{Code: unix.BPF_RET | unix.BPF_K, K: k})
}

func (p *bpf) jeq(k uint32, jt, jf string)  { p.jump(unix.BPF_JEQ, k, jt, jf) }
func (p *bpf) jge(k uint32, jt, jf string)  { p.jump(unix.BPF_JGE, k, jt, jf) }
func (p *bpf) jset(k uint32, jt, jf string) { p.jump(unix.BPF_JSET, k, jt, jf) }

func (p *bpf) jump(op uint16, k uint32, jt, jf string) {
	p.jumps = append(p.jumps, bpfJump{len(p.prog), jt, jf})
	p.prog = append(p.prog, unix.SockFilter{Code: unix.BPF_JMP | op | unix.BPF_K, K: k})
}

func (p *bpf) label(name string) {
	if p.labels == nil {
		p.labels = map[string]int{}
	}
	p.labels[name] = len(p.prog)
}

func (p *bpf) build() ([]unix.SockFilter, error) {
	offset := func(at int, label string) (uint8, error) {
		if label == "" {
			return 0, nil
		}
		to, ok := p.labels[label]
		if !ok {
			return 0, fmt.Errorf("no label %q", label)
		}
		off := to - at - 1
		if off < 0 || off > math.MaxUint8 {
			return 0, fmt.Errorf("jump of %d instructions to %q", off, label)
		}
		return uint8(off), nil
	}
	for _, j := range p.jumps {
		var err error
		if p.prog[j.at].Jt, err = offset(j.at, j.jt); err != nil {
			return nil, err
		}
		if p.prog[j.at].Jf, err = offset(j.at, j.jf); err != nil {
			return nil, err
		}
	}
	return p.prog, nil
}
