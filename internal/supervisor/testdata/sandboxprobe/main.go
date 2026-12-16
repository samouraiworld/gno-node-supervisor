// Command sandboxprobe stands in for gnoland in the version sandbox tests
// (sandbox_test.go). Run as `gnoland version`, it checks the sandbox it runs
// in and prints "gnoland version: v1.9.0" only if every check of its mode
// passes; otherwise it lists the failed checks on stderr and exits 1. It
// uses the standard library only, so it builds without a module.
package main

import (
	"errors"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unsafe"
)

// mode is set at build time (-ldflags -X main.mode=...):
//
//	same:     run as the test's own user, with Landlock
//	sameuser: with --version-check-same-user
//	drop:     run as 65534:65534, with Landlock (a root test)
//	sleep: ignore SIGTERM and never finish
var mode = "same"

// asLimit is the RLIMIT_AS the probe expects; "none" skips the check (a
// race-enabled test build runs the sandbox without it).
var asLimit = "2147483648"

// secretFile is a root-owned 0600 file the root test creates.
const secretFile = "/tmp/gnosupervisor-sandbox-secret"

func main() {
	if len(os.Args) != 2 || os.Args[1] != "version" {
		fmt.Fprintln(os.Stderr, "usage: gnoland version")
		os.Exit(64)
	}
	if mode == "sleep" {
		signal.Ignore(syscall.SIGTERM)
		time.Sleep(time.Hour)
	}

	var failed []string
	check := func(name string, ok bool, detail ...any) {
		if !ok {
			failed = append(failed, fmt.Sprintf("%s %v", name, detail))
		}
	}
	refused := func(err error) bool { return errors.Is(err, syscall.EPERM) || errors.Is(err, syscall.EACCES) }

	// No network: no socket of any family.
	for _, family := range []int{syscall.AF_INET, syscall.AF_INET6, syscall.AF_UNIX, syscall.AF_NETLINK} {
		fd, err := syscall.Socket(family, syscall.SOCK_STREAM, 0)
		if err == nil {
			syscall.Close(fd)
		}
		check(fmt.Sprintf("socket(%d) refused", family), errors.Is(err, syscall.EPERM), err)
	}
	// Nor any use of a socket it would have inherited: the filter refuses
	// the call before the kernel looks at the descriptor.
	for name, nr := range map[string]uintptr{
		"connect": syscall.SYS_CONNECT, "bind": syscall.SYS_BIND, "listen": syscall.SYS_LISTEN,
		"accept4": syscall.SYS_ACCEPT4, "sendto": syscall.SYS_SENDTO, "sendmsg": syscall.SYS_SENDMSG,
		"recvfrom": syscall.SYS_RECVFROM, "recvmsg": syscall.SYS_RECVMSG,
	} {
		_, _, errno := syscall.RawSyscall6(nr, ^uintptr(0), 0, 0, 0, 0, 0)
		check(name+" refused", errno == syscall.EPERM, errno)
	}
	// The environment is GOMAXPROCS=2 only.
	check("environment", strings.Join(os.Environ(), " ") == "GOMAXPROCS=2", os.Environ())
	// The run stays in its process group.
	_, err := syscall.Setsid()
	check("setsid refused", errors.Is(err, syscall.EPERM), err)
	err = syscall.Setpgid(0, 0)
	check("setpgid refused", errors.Is(err, syscall.EPERM), err)

	// No file but its own: no directory listing, no read, no write.
	_, err = os.ReadDir("/")
	check("/ not listable", refused(err), err)
	_, err = os.ReadFile("/proc/self/environ")
	check("/proc not readable", refused(err), err)
	_, err = os.ReadFile("/etc/passwd")
	check("/etc/passwd not readable", err != nil, err)
	dir := fmt.Sprintf("/tmp/gnosupervisor-sandbox-probe-%d", os.Getpid())
	err = os.Mkdir(dir, 0o700)
	if err == nil {
		os.Remove(dir)
	}
	check("no directory created", refused(err), err)
	if _, serr := os.Stat(secretFile); serr == nil {
		_, err = os.ReadFile(secretFile)
		check("secret not readable", refused(err), err)
	}

	// Limits and privileges.
	limits := map[string]struct {
		res  int
		want uint64
	}{
		"RLIMIT_NOFILE": {syscall.RLIMIT_NOFILE, 64},
		"RLIMIT_FSIZE":  {syscall.RLIMIT_FSIZE, 0},
		"RLIMIT_CORE":   {syscall.RLIMIT_CORE, 0},
		"RLIMIT_CPU":    {syscall.RLIMIT_CPU, 60},
	}
	if asLimit != "none" {
		want, _ := strconv.ParseUint(asLimit, 10, 64)
		limits["RLIMIT_AS"] = struct {
			res  int
			want uint64
		}{syscall.RLIMIT_AS, want}
	}
	if mode == "drop" {
		limits["RLIMIT_NPROC"] = struct {
			res  int
			want uint64
		}{6 /* RLIMIT_NPROC */, 64}
	}
	for name, l := range limits {
		var rl syscall.Rlimit
		err := syscall.Getrlimit(l.res, &rl)
		check(name, err == nil && rl.Cur == l.want && rl.Max == l.want, rl, err)
	}
	nnp, _, errno := syscall.RawSyscall(syscall.SYS_PRCTL, 39 /* PR_GET_NO_NEW_PRIVS */, 0, 0)
	check("no_new_privs", errno == 0 && nnp == 1, nnp, errno)
	check("not root", os.Getuid() != 0 && os.Geteuid() != 0, os.Getuid())
	err = syscall.Kill(os.Getppid(), 0)
	check("cannot signal the supervisor", errors.Is(err, syscall.EPERM), err)
	if mode != "same" { // the tests' own mode lets shell scripts fork
		_, err = syscall.ForkExec("/nonexistent", nil, nil)
		check("cannot start a process", errors.Is(err, syscall.EPERM), err)
	}
	// Nothing reaches another process of the user, or file metadata.
	var rl syscall.Rlimit
	_, _, errno = syscall.RawSyscall6(syscall.SYS_PRLIMIT64, uintptr(os.Getppid()), syscall.RLIMIT_NOFILE, 0, uintptr(unsafe.Pointer(&rl)), 0, 0)
	check("prlimit64 on the supervisor refused", errno == syscall.EPERM, errno)
	_, _, errno = syscall.RawSyscall(syscall.SYS_FCNTL, 1, syscall.F_SETOWN, uintptr(os.Getppid()))
	check("F_SETOWN refused", errno == syscall.EPERM, errno)
	err = syscall.Setpriority(syscall.PRIO_PROCESS, os.Getppid(), 19)
	check("setpriority refused", errors.Is(err, syscall.EPERM), err)
	err = syscall.Chmod("/tmp", 0o777)
	check("chmod refused", errors.Is(err, syscall.EPERM), err)
	err = syscall.Truncate("/etc/passwd", 0)
	check("truncate refused", errors.Is(err, syscall.EPERM), err)
	_, _, errno = syscall.RawSyscall(syscall.SYS_SHMGET, 0 /* IPC_PRIVATE */, 4096, 0o1600)
	check("shmget refused", errno == syscall.EPERM, errno)
	_, _, errno = syscall.RawSyscall(syscall.SYS_PRCTL, syscall.PR_SET_PDEATHSIG, 0, 0)
	check("PR_SET_PDEATHSIG refused", errno == syscall.EPERM, errno)
	_, _, errno = syscall.RawSyscall6(syscall.SYS_MSGSND, 0, 0, 0, 0, 0, 0)
	check("msgsnd refused", errno == syscall.EPERM, errno)
	// setxattrat and removexattrat (Linux 6.13; the same number on amd64
	// and arm64): refused by the filter, older kernel or not.
	for name, nr := range map[string]uintptr{"setxattrat": 463, "removexattrat": 466} {
		_, _, errno = syscall.RawSyscall6(nr, ^uintptr(0), 0, 0, 0, 0, 0)
		check(name+" refused", errno == syscall.EPERM, errno)
	}
	// A clone flag in the high 32 bits: refused (CLONE_THREAD without
	// CLONE_SIGHAND would be EINVAL past the filter).
	_, _, errno = syscall.RawSyscall6(syscall.SYS_CLONE, 1<<32|syscall.CLONE_THREAD, 0, 0, 0, 0, 0)
	check("clone high flags refused", errno == syscall.EPERM, errno)
	err = syscall.Setuid(os.Getuid())
	check("setuid refused", errors.Is(err, syscall.EPERM), err)
	// No capability, the lowest priority.
	hdr := struct{ version, pid uint32 }{0x20080522, 0}
	var caps [6]uint32
	_, _, errno = syscall.RawSyscall(syscall.SYS_CAPGET, uintptr(unsafe.Pointer(&hdr)), uintptr(unsafe.Pointer(&caps[0])), 0)
	check("no capability", errno == 0 && caps == [6]uint32{}, caps, errno)
	prio, err := syscall.Getpriority(syscall.PRIO_PROCESS, 0)
	check("nice 19", err == nil && prio == 1, prio, err) // the raw call returns 20 - nice
	if mode == "drop" {
		check("uid 65534", os.Getuid() == 65534 && os.Geteuid() == 65534, os.Getuid())
		check("gid 65534", os.Getgid() == 65534 && os.Getegid() == 65534, os.Getgid())
		groups, err := os.Getgroups()
		check("no supplementary group", err == nil && len(groups) == 0, groups, err)
	}

	if len(failed) > 0 {
		fmt.Fprintln(os.Stderr, "sandbox checks failed: "+strings.Join(failed, "; "))
		os.Exit(1)
	}
	fmt.Println("gnoland version: v1.9.0")
}
