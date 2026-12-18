package supervisor

import (
	"errors"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"strings"
	"time"
)

// The supervisor runs gnoland version on a release it has not started yet,
// before any switch. That binary is not trusted: it runs in a sandbox.
//
// The supervisor runs itself again as a small helper (os.Args[1] ==
// sandboxArg), started by the kernel as VersionSandbox.UID and GID, with the
// binary as file descriptor 3 (opened by the supervisor: the helper's user
// cannot open the cache). The helper forbids new privileges, applies
// Landlock (no file but the binary) and a seccomp filter (no socket, so no
// network; no new process group or session; no signal but to itself; no
// ptrace; no new process), sets resource limits, then executes the binary
// from the descriptor. The binary never runs as root and never sees the data
// directory, the keys, the supervisor's environment or the network.
//
// The supervisor stops a run that outlives its timeout through a second
// helper (os.Args[1] == sandboxKillArg), started as the same user before
// the run, that kills the run's process group on request: root without
// CAP_KILL cannot signal a process of another user, and the run cannot
// leave its group. Started first, the helper needs no new process when the
// run has used up the user's process limit or the container's.
//
// A supervisor that cannot switch user (a container that runs it as a
// non-root user: Docker gives such a user no capability) runs the binary
// as its own user instead (VersionSandbox.SameUser). Landlock is then
// required: the user owns the data directory.
//
// gnoland itself, the node, runs through a third helper (os.Args[1] ==
// nodeExecArg, see nodeCommand), which gives it no capability.
const (
	sandboxArg        = "__gnosupervisor-version-sandbox"
	sandboxStatusFD   = 4 // the version helper reports why it failed here
	sandboxKillArg    = "__gnosupervisor-version-kill"
	nodeExecArg       = "__gnosupervisor-node-exec"
	sandboxExitCode   = 125
	nodeExecExitCode  = 127
	sandboxErrPrefix  = "gnosupervisor version sandbox: "
	nodeExecErrPrefix = "gnosupervisor node relay: "
	sandboxSelf       = "/proc/self/exe"
)

// Limits of the sandbox. gnoland version needs about 1 GiB of address
// space (the Go runtime reserves it at start, v1.8.1 and v1.9.0 alike) and
// a few threads: GOMAXPROCS=2 keeps them to a handful whatever the CPUs.
// The process limit stays far below a container's (512 in the Ansible
// role), which the node shares.
const (
	DefaultVersionMaxProcs  = 64
	DefaultVersionMaxMemory = 2 << 30
	versionMaxFiles         = 64
	versionMaxCPUSeconds    = 60
	versionGoMaxProcs       = "GOMAXPROCS=2"
)

// VersionSandbox says how the sandbox runs gnoland version.
type VersionSandbox struct {
	// UID and GID the binary runs as: a user no other process uses, never
	// root. Zero (the zero value) refuses every run. The supervisor needs
	// CAP_SETUID and CAP_SETGID to switch to it.
	UID, GID uint32
	// SameUser runs the binary as the supervisor's own user, which must not
	// be root, instead of UID and GID: for a supervisor that cannot switch
	// user. It requires Landlock.
	SameUser bool
	// WithoutLandlock runs the binary without Landlock where the kernel
	// does not offer it. The binary then sees every file its user may
	// read. Off, a kernel without Landlock refuses every release.
	WithoutLandlock bool
	// MaxProcs bounds the processes and threads of UID (RLIMIT_NPROC: it
	// counts every task of that user on the host, the kill helper's
	// included; the binary itself may start threads, not processes). Zero
	// means DefaultVersionMaxProcs. Not with SameUser.
	MaxProcs uint64
	// MaxMemory bounds the address space of the binary, in bytes
	// (RLIMIT_AS). Zero means DefaultVersionMaxMemory.
	MaxMemory uint64

	// allowSameUser lets tests, which cannot change user, run the binary
	// as their own user with UID and GID, the rules of SameUser aside.
	allowSameUser bool
}

func (sb VersionSandbox) check() error {
	if sb.SameUser {
		if os.Getuid() == 0 || os.Geteuid() == 0 {
			return errors.New("the supervisor runs as root: --version-check-same-user would run gnoland version as root; set --version-check-user")
		}
		if sb.WithoutLandlock {
			return errors.New("--version-check-same-user needs Landlock: it cannot go with --version-check-without-landlock")
		}
		return nil
	}
	if sb.UID == 0 || sb.GID == 0 {
		return errors.New("no unprivileged user is configured to run gnoland version (--version-check-user)")
	}
	if int(sb.UID) == os.Getuid() && !sb.allowSameUser {
		return fmt.Errorf("gnoland version must run as a user other than the supervisor's (uid %d): set --version-check-user, or --version-check-same-user", sb.UID)
	}
	return nil
}

// helperArgs are the version helper's arguments, after sandboxArg.
type helperArgs struct {
	landlock bool
	procs    uint64 // 0: no RLIMIT_NPROC
	mem      uint64
	noFork   bool
	scripts  bool // run a #! script too, not only an ELF executable (tests)
	dryRun   bool // apply everything, then exit 0 instead of executing
}

func (h helperArgs) encode() []string {
	b := func(v bool) string {
		if v {
			return "1"
		}
		return "0"
	}
	return []string{b(h.landlock), strconv.FormatUint(h.procs, 10), strconv.FormatUint(h.mem, 10), b(h.noFork), b(h.scripts), b(h.dryRun)}
}

func decodeHelperArgs(args []string) (helperArgs, error) {
	var h helperArgs
	if len(args) != 6 {
		return h, errors.New("usage: <landlock> <max processes> <max address space> <no fork> <scripts> <dry run>")
	}
	flag := func(s string) (bool, error) {
		switch s {
		case "0":
			return false, nil
		case "1":
			return true, nil
		}
		return false, fmt.Errorf("bad flag %q", s)
	}
	var err error
	if h.landlock, err = flag(args[0]); err != nil {
		return h, err
	}
	if h.procs, err = strconv.ParseUint(args[1], 10, 64); err != nil {
		return h, fmt.Errorf("max processes: %w", err)
	}
	if h.mem, err = strconv.ParseUint(args[2], 10, 64); err != nil || h.mem == 0 {
		return h, fmt.Errorf("max address space %q", args[2])
	}
	if h.noFork, err = flag(args[3]); err != nil {
		return h, err
	}
	if h.scripts, err = flag(args[4]); err != nil {
		return h, err
	}
	if h.dryRun, err = flag(args[5]); err != nil {
		return h, err
	}
	return h, nil
}

func (sb VersionSandbox) helperArgs(dryRun bool) helperArgs {
	// gnoland version starts no process: none may, and it is an ELF
	// executable (tests' shell scripts aside).
	h := helperArgs{landlock: !sb.WithoutLandlock, procs: sb.MaxProcs, mem: sb.MaxMemory, noFork: !sb.allowSameUser, scripts: sb.allowSameUser, dryRun: dryRun}
	if h.procs == 0 {
		h.procs = DefaultVersionMaxProcs
	}
	if sb.SameUser {
		h.procs = 0
	}
	if h.mem == 0 {
		h.mem = DefaultVersionMaxMemory
	}
	return h
}

// ParseVersionUser parses uid:gid, both numeric and not 0.
func ParseVersionUser(s string) (uid, gid uint32, err error) {
	u, g, ok := strings.Cut(s, ":")
	if !ok {
		return 0, 0, fmt.Errorf("%q is not uid:gid", s)
	}
	u64, err := strconv.ParseUint(u, 10, 32)
	if err != nil || u64 == 0 {
		return 0, 0, fmt.Errorf("uid %q: a number other than 0", u)
	}
	g64, err := strconv.ParseUint(g, 10, 32)
	if err != nil || g64 == 0 {
		return 0, 0, fmt.Errorf("gid %q: a number other than 0", g)
	}
	return uint32(u64), uint32(g64), nil
}

// SetNotDumpable keeps other processes of the supervisor's user, gnoland
// among them, from tracing the supervisor or reading its memory and its
// initial environment through /proc. A process it starts is dumpable again.
func SetNotDumpable() error { return setNotDumpable() }

// selfTestVersion is the version the supervisor's binary prints when the
// version sandbox's self-test runs it.
const selfTestVersion = "gnosupervisor-sandbox-self-test"

// isSelfTestRun says the process runs as the sandbox runs a release:
// `gnoland version`, with the sandbox's environment only.
func isSelfTestRun() bool {
	return len(os.Args) == 2 && os.Args[0] == "gnoland" && os.Args[1] == "version" &&
		strings.Join(os.Environ(), "\x00") == versionGoMaxProcs
}

// isHelper says the process was started as one of the helpers.
func isHelper() bool {
	if len(os.Args) < 2 {
		return false
	}
	switch os.Args[1] {
	case sandboxArg, sandboxKillArg, nodeExecArg:
		return true
	}
	return false
}

func init() {
	// A helper keeps the main thread: the parent-death signal the
	// supervisor set is the main thread's alone (a thread the runtime
	// starts has none), and the helper executes gnoland from that thread.
	// Locked in init, main runs on the main thread.
	if isHelper() {
		runtime.LockOSThread()
	}
}

// RunSandboxHelper runs the version sandbox's helpers when the process was
// started as one, and does not return then. Call it first in main (and in
// TestMain), before anything else runs.
func RunSandboxHelper() {
	if isSelfTestRun() {
		// The version sandbox's self-test (CheckVersionSandbox) ran this
		// binary as it runs a release's: it reports a version only from
		// inside the sandbox.
		if err := selfTestConfined(); err != nil {
			fmt.Fprintf(os.Stderr, "gnosupervisor self-test: the sandbox is incomplete: %v\n", err)
			os.Exit(1)
		}
		fmt.Println(versionPrefix + selfTestVersion)
		os.Exit(0)
	}
	if !isHelper() {
		return
	}
	switch os.Args[1] {
	case sandboxArg:
		h, err := decodeHelperArgs(os.Args[2:])
		if err == nil {
			err = sandboxExec(h)
		}
		if err == nil { // a dry run
			os.Exit(0)
		}
		// On the status descriptor, which the binary never gets: what it
		// prints cannot pass for a sandbox failure.
		msg := fmt.Sprintf("%s%v\n", sandboxErrPrefix, err)
		if _, werr := os.NewFile(sandboxStatusFD, "status").WriteString(msg); werr != nil {
			fmt.Fprint(os.Stderr, msg)
		}
		os.Exit(sandboxExitCode)
	case sandboxKillArg:
		// It runs as the sandbox's user: not dumpable, so the run cannot
		// reach its memory or its descriptors through /proc.
		if err := setNotDumpable(); err != nil {
			fmt.Fprintf(os.Stderr, "%s%v\n", sandboxErrPrefix, err)
			os.Exit(sandboxExitCode)
		}
		parent, life, err := parseKillArgs(os.Args[2:])
		if err == nil {
			// A helper the supervisor cannot signal (another user) ends
			// on its own.
			time.AfterFunc(life, func() { os.Exit(0) })
			err = sandboxKill(parent, os.Stdin, os.Stdout)
		}
		if err != nil {
			fmt.Fprintf(os.Stderr, "%s%v\n", sandboxErrPrefix, err)
			os.Exit(sandboxExitCode)
		}
		os.Exit(0)
	case nodeExecArg:
		// It returns only on failure, which it reports on the status
		// descriptor (see nodeCommand).
		status, err := nodeExec(os.Args[2:])
		msg := fmt.Sprintf("%s%v\n", nodeExecErrPrefix, err)
		if status == nil {
			fmt.Fprint(os.Stderr, msg)
		} else if _, werr := status.WriteString(msg); werr != nil {
			fmt.Fprint(os.Stderr, msg)
		}
		os.Exit(nodeExecExitCode)
	}
}
