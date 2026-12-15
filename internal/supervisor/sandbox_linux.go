//go:build linux

package supervisor

import (
	"errors"
	"fmt"
	"math"
	"runtime"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

// DropAmbientCapabilities clears the process's ambient capabilities, so
// that the programs it executes (gnoland) do not inherit them. A non-root
// supervisor gets CAP_SETUID and CAP_SETGID for the version sandbox as
// ambient capabilities (systemd AmbientCapabilities); it keeps them in its
// own effective set, which the sandbox uses before executing the helper.
func DropAmbientCapabilities() error {
	err := unix.Prctl(unix.PR_CAP_AMBIENT, unix.PR_CAP_AMBIENT_CLEAR_ALL, 0, 0, 0)
	if errors.Is(err, unix.EINVAL) { // a kernel before 4.3: no ambient set
		return nil
	}
	return err
}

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
	if unix.Getuid() == 0 || unix.Geteuid() == 0 {
		return errors.New("refusing to run gnoland version as root")
	}

	var st unix.Stat_t
	if err := unix.Fstat(sandboxBinFD, &st); err != nil {
		return fmt.Errorf("descriptor %d: %w", sandboxBinFD, err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return fmt.Errorf("descriptor %d is not a regular file", sandboxBinFD)
	}
	// No descriptor but the output and the binary reaches the binary.
	if err := unix.CloseRange(sandboxBinFD+1, math.MaxUint32, unix.CLOSE_RANGE_CLOEXEC); err != nil &&
		!errors.Is(err, unix.ENOSYS) && !errors.Is(err, unix.EINVAL) {
		return fmt.Errorf("close_range: %w", err)
	}
	// The binary does not keep its own descriptor, unless it is a script:
	// the kernel hands an interpreter the script as /dev/fd/3.
	head := make([]byte, 2)
	if n, _ := unix.Pread(sandboxBinFD, head, 0); n != 2 || string(head) != "#!" {
		if _, err := unix.FcntlInt(sandboxBinFD, unix.F_SETFD, unix.FD_CLOEXEC); err != nil {
			return fmt.Errorf("fcntl: %w", err)
		}
	}

	prog, err := seccompProgram(unix.Getpid(), h.noFork)
	if err != nil {
		return fmt.Errorf("seccomp: %w", err)
	}
	exec, err := prepareExecveat(sandboxBinFD, []string{"gnoland", "version"})
	if err != nil {
		return err
	}
	if err := unix.Prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0); err != nil {
		return fmt.Errorf("no_new_privs: %w", err)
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
// with argv and an empty environment. Everything it needs is allocated
// here.
func prepareExecveat(fd int, argv []string) (func() error, error) {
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
	envp := []*byte{nil}
	return func() error {
		_, _, errno := unix.RawSyscall6(unix.SYS_EXECVEAT, uintptr(fd), uintptr(unsafe.Pointer(empty)),
			uintptr(unsafe.Pointer(&argvp[0])), uintptr(unsafe.Pointer(&envp[0])), unix.AT_EMPTY_PATH, 0)
		return errno
	}, nil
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
	} {
		switch {
		case l.resource == unix.RLIMIT_NPROC && procs == 0:
			continue
		case l.resource == unix.RLIMIT_AS && raceBuild:
			// The race detector's runtime, in this helper, already holds
			// more: a race-enabled test build runs without this limit.
			continue
		}
		// A limit only goes down: one above the inherited hard limit keeps
		// that.
		var cur unix.Rlimit
		if err := unix.Getrlimit(l.resource, &cur); err != nil {
			return fmt.Errorf("%s: %w", l.name, err)
		}
		v := min(l.value, cur.Max)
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
// supports: sockets (so no network: the binary shares the node's network
// namespace), a new process group or session (the supervisor stops the run
// through its group), other processes' memory and file descriptors,
// namespaces, io_uring, BPF and keyrings, signals through tkill or a pidfd.
var seccompDenied = []uint32{
	unix.SYS_SOCKET, unix.SYS_SOCKETPAIR,
	unix.SYS_SETSID, unix.SYS_SETPGID,
	unix.SYS_PTRACE, unix.SYS_PROCESS_VM_READV, unix.SYS_PROCESS_VM_WRITEV,
	unix.SYS_PIDFD_OPEN, unix.SYS_PIDFD_GETFD, unix.SYS_PIDFD_SEND_SIGNAL, unix.SYS_TKILL,
	unix.SYS_UNSHARE, unix.SYS_SETNS, unix.SYS_MOUNT,
	unix.SYS_IO_URING_SETUP, unix.SYS_IO_URING_ENTER, unix.SYS_IO_URING_REGISTER,
	unix.SYS_BPF, unix.SYS_PERF_EVENT_OPEN, unix.SYS_USERFAULTFD,
	unix.SYS_KEYCTL, unix.SYS_ADD_KEY, unix.SYS_REQUEST_KEY,
}

// cloneNamespaces are the clone flags that create a namespace.
const cloneNamespaces = unix.CLONE_NEWNS | unix.CLONE_NEWUSER | unix.CLONE_NEWNET | unix.CLONE_NEWPID |
	unix.CLONE_NEWIPC | unix.CLONE_NEWUTS | unix.CLONE_NEWCGROUP

// seccompProgram builds the filter for the running architecture. Besides
// seccompDenied, it refuses clone with a namespace flag (clone3, whose flags
// it cannot read, with ENOSYS: the Go runtime and C libraries fall back to
// clone), and a signal to any process but pid, the run itself (kill: also
// its own group, 0 or -pid). With noFork, clone must create a thread, not a
// process. It kills the process on a call from another architecture's ABI.
func seccompProgram(pid int, noFork bool) ([]unix.SockFilter, error) {
	arch, x32, err := seccompArch()
	if err != nil {
		return nil, err
	}
	const (
		offNr   = 0
		offArch = 4
		offArg0 = 16 // low 32 bits of args[0], little-endian
	)
	self := uint32(pid)
	var p bpf
	p.load(offArch)
	p.jeq(arch, "", "kill")
	p.load(offNr)
	if x32 {
		p.jge(x32SyscallBit, "kill", "")
	}
	for _, nr := range seccompDenied {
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
	p.ret(unix.SECCOMP_RET_ALLOW)

	p.label("clone")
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
