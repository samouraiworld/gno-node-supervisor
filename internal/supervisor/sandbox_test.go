//go:build linux

package supervisor

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/samouraiworld/gno-node-supervisor/internal/oci/ocitest"
)

// probeEnv names a directory holding the probes already built
// (sandboxprobe-<mode>), for a test binary run where no Go toolchain is
// (scripts/test-sandbox-container.sh).
const probeEnv = "GNOSUPERVISOR_SANDBOX_PROBES"

var (
	probeOnce sync.Map // mode -> *probeBuild
	probeDir  = sync.OnceValues(func() (string, error) {
		dir, err := os.MkdirTemp("", "sandboxprobe-")
		if err == nil {
			testCleanups = append(testCleanups, func() { os.RemoveAll(dir) })
		}
		return dir, err
	})
)

type probeBuild struct {
	once sync.Once
	path string
	err  error
}

// probe returns the sandboxprobe binary for mode (see
// testdata/sandboxprobe), built static.
func probe(t *testing.T, mode string) []byte {
	t.Helper()
	if dir := os.Getenv(probeEnv); dir != "" {
		b, err := os.ReadFile(filepath.Join(dir, "sandboxprobe-"+mode))
		require.NoError(t, err)
		return b
	}
	v, _ := probeOnce.LoadOrStore(mode, &probeBuild{})
	pb := v.(*probeBuild)
	pb.once.Do(func() {
		dir, err := probeDir()
		if err != nil {
			pb.err = err
			return
		}
		pb.path = filepath.Join(dir, "sandboxprobe-"+mode)
		ldflags := "-X main.mode=" + mode
		if raceBuild {
			ldflags += " -X main.asLimit=none"
		}
		cmd := exec.Command("go", "build", "-ldflags", ldflags, "-o", pb.path, "./testdata/sandboxprobe/main.go")
		cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
		if out, err := cmd.CombinedOutput(); err != nil {
			pb.err = err
			pb.path = string(out)
		}
	})
	if pb.err != nil {
		if _, err := exec.LookPath("go"); err != nil {
			t.Skipf("no Go toolchain to build the probe, and %s is not set", probeEnv)
		}
		require.NoError(t, pb.err, pb.path)
	}
	b, err := os.ReadFile(pb.path)
	require.NoError(t, err)
	return b
}

func probeImage(t *testing.T, reg *ocitest.Registry, mode string) Leg {
	t.Helper()
	return imageLeg(t, reg, "v1.9.0", ocitest.File{Name: "usr/bin/gnoland", Body: string(probe(t, mode)), Mode: 0o755})
}

func landlockABI() int {
	abi, _, errno := unix.Syscall(unix.SYS_LANDLOCK_CREATE_RULESET, 0, 0, unix.LANDLOCK_CREATE_RULESET_VERSION)
	if errno != 0 {
		return 0
	}
	return int(abi)
}

// The binary runs with no network, no file but its own, in its process
// group, without new privileges, with the limits; as the test's own user
// (tests cannot change user: TestVersionSandboxDropsUser does, as root).
func TestVersionSandboxApplied(t *testing.T) {
	t.Parallel()
	if landlockABI() == 0 {
		t.Skip("the kernel offers no Landlock")
	}
	if os.Geteuid() == 0 {
		t.Skip("root: TestVersionSandboxDropsUser covers it")
	}
	reg := ocitest.New(t)
	leg := probeImage(t, reg, "same")
	s := newStore(t, reg)
	s.Sandbox.WithoutLandlock = false
	_, err := s.Prepare(context.Background(), leg)
	require.NoError(t, err, "the probe found the sandbox incomplete")
}

// --version-check-same-user: the binary runs as the supervisor's own user,
// with Landlock, and may not start a process nor signal another one.
func TestVersionSandboxSameUser(t *testing.T) {
	t.Parallel()
	if landlockABI() == 0 {
		t.Skip("the kernel offers no Landlock")
	}
	if os.Geteuid() == 0 {
		t.Skip("root: same-user is refused as root")
	}
	reg := ocitest.New(t)
	s := newStore(t, reg)
	s.Sandbox = VersionSandbox{SameUser: true}
	require.NoError(t, checkSandbox(t, s))
	_, err := s.Prepare(context.Background(), probeImage(t, reg, "sameuser"))
	require.NoError(t, err, "the probe found the sandbox incomplete")
}

// The startup check applies the sandbox without running a binary, and
// reports what would refuse every release.
func TestCheckVersionSandbox(t *testing.T) {
	t.Parallel()
	s := &Store{Dir: t.TempDir(), Log: discard, Sandbox: testSandbox()}
	if os.Geteuid() == 0 {
		s.Sandbox = VersionSandbox{UID: 65534, GID: 65534, WithoutLandlock: true}
	}
	require.NoError(t, checkSandbox(t, s))
	if landlockABI() > 0 {
		s.Sandbox.WithoutLandlock = false
		require.NoError(t, checkSandbox(t, s))
	}
	s.Sandbox = VersionSandbox{}
	require.ErrorContains(t, checkSandbox(t, s), "no unprivileged user is configured")
	if os.Geteuid() != 0 {
		s.Sandbox = VersionSandbox{UID: uint32(os.Getuid() + 1), GID: uint32(os.Getgid() + 1)}
		require.ErrorContains(t, checkSandbox(t, s), "operation not permitted")
	} else {
		s.Sandbox = VersionSandbox{UID: 65534, GID: 65534}
		require.NoError(t, checkSandbox(t, s))
	}
}

// Without Landlock (opted out), the probe finds files readable: the opt-out
// does what it says, and the probe detects a missing layer.
func TestVersionSandboxProbeDetectsAMissingLayer(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("root: the probe's checks are for the test's own user")
	}
	reg := ocitest.New(t)
	leg := probeImage(t, reg, "same")
	s := newStore(t, reg)
	_, err := s.Prepare(context.Background(), leg)
	require.ErrorContains(t, err, "/ not listable")
}

// As root (in a container with CAP_SETUID and CAP_SETGID only, see
// scripts/test-sandbox-container.sh), the binary runs as 65534:65534 with no
// supplementary group, cannot read a root-owned secret or signal the
// supervisor, and a run past its timeout is killed through the kill helper.
func TestVersionSandboxDropsUser(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("needs root (scripts/test-sandbox-container.sh)")
	}
	if landlockABI() == 0 {
		t.Skip("the kernel offers no Landlock")
	}
	require.NoError(t, os.WriteFile("/tmp/gnosupervisor-sandbox-secret", []byte("key"), 0o600))
	t.Cleanup(func() { os.Remove("/tmp/gnosupervisor-sandbox-secret") })
	reg := ocitest.New(t)
	sandbox := VersionSandbox{UID: 65534, GID: 65534}

	s := newStore(t, reg)
	s.Sandbox = sandbox
	_, err := s.Prepare(context.Background(), probeImage(t, reg, "drop"))
	require.NoError(t, err, "the probe found the sandbox incomplete")

	s = newStore(t, reg)
	s.Sandbox = sandbox
	s.VersionTimeout = 500 * time.Millisecond
	start := time.Now()
	_, err = s.Prepare(context.Background(), probeImage(t, reg, "sleep"))
	require.ErrorContains(t, err, "did not finish within 500ms")
	assert.Less(t, time.Since(start), 5*time.Second, "killed at the timeout, as another user")
}

// The sandbox refuses root, and the supervisor's own user unless a test
// allows it: the binary would see what the supervisor sees.
func TestVersionSandboxRefusesPrivilegedUsers(t *testing.T) {
	t.Parallel()
	reg := ocitest.New(t)
	leg := imageLeg(t, reg, "v1.9.0")
	for name, tc := range map[string]struct {
		sb   VersionSandbox
		want string
	}{
		"zero value":                 {VersionSandbox{}, "no unprivileged user is configured"},
		"root gid":                   {VersionSandbox{UID: 65534}, "no unprivileged user is configured"},
		"own user":                   {VersionSandbox{UID: uint32(max(os.Getuid(), 1)), GID: 65534}, "a user other than the supervisor's"},
		"same user without Landlock": {VersionSandbox{SameUser: true, WithoutLandlock: true}, "needs Landlock"},
		"same user as root":          {VersionSandbox{SameUser: true}, "the supervisor runs as root"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			switch {
			case name == "own user" && os.Getuid() == 0:
				t.Skip("root's own uid is refused as root")
			case name == "same user without Landlock" && os.Getuid() == 0:
				t.Skip("refused as root first")
			case name == "same user as root" && os.Getuid() != 0:
				t.Skip("needs root")
			}
			s := newStore(t, reg)
			s.Sandbox = tc.sb
			_, err := s.Prepare(context.Background(), leg)
			require.ErrorContains(t, err, tc.want)
			entries, err := os.ReadDir(s.Dir)
			require.NoError(t, err)
			for _, e := range entries {
				assert.True(t, strings.HasSuffix(e.Name(), ".lock"), "nothing cached: %s", e.Name())
			}
		})
	}
}

// A sandbox that cannot start (here: a user the test cannot switch to)
// refuses the release, and caches nothing.
func TestVersionSandboxFailureRefusesTheRelease(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("root can switch to any user")
	}
	reg := ocitest.New(t)
	s := newStore(t, reg)
	s.Sandbox = VersionSandbox{UID: uint32(os.Getuid() + 1), GID: uint32(os.Getgid() + 1)}
	_, err := s.Prepare(context.Background(), imageLeg(t, reg, "v1.9.0"))
	require.ErrorContains(t, err, "version sandbox: ")
	require.ErrorContains(t, err, "operation not permitted")
}

func init() {
	// The parent-death signal is the main thread's: read it there.
	if os.Getenv(statusEnv) == "1" {
		runtime.LockOSThread()
	}
	printStatus = func() int {
		b, err := os.ReadFile("/proc/self/status")
		if err != nil {
			return 1
		}
		os.Stdout.Write(b)
		var sig int32
		if _, _, errno := unix.RawSyscall(unix.SYS_PRCTL, unix.PR_GET_PDEATHSIG, uintptr(unsafe.Pointer(&sig)), 0); errno != 0 {
			return 1
		}
		pgid, err := unix.Getpgid(0)
		if err != nil {
			return 1
		}
		fmt.Printf("PDeathSig:\t%d\nPGID:\t%d\n", sig, pgid)
		return 0
	}
}

// The kill helper refuses to signal as root or as the user that started it,
// and refuses process groups 0, 1 and its own; it signals the groups it
// reads, one a line, until its input ends.
func TestSandboxKill(t *testing.T) {
	t.Parallel()
	for _, args := range [][]string{{"1000"}, {"", "1000"}, {"1000", "0"}, {"1000", "x"}} {
		_, _, err := parseKillArgs(args)
		require.Error(t, err, args)
	}
	parent, life, err := parseKillArgs([]string{"1000", "1500"})
	require.NoError(t, err)
	assert.Equal(t, 1000, parent)
	assert.Equal(t, 1500*time.Millisecond, life)
	require.ErrorContains(t, sandboxKill(os.Getuid(), strings.NewReader(""), new(strings.Builder)), "refusing to signal")
	if os.Getuid() == 0 {
		t.Skip("the helper refuses root")
	}

	// A process group of the test's own user, to kill.
	victim := exec.Command("sleep", "60")
	victim.SysProcAttr = sandboxAttrs()
	require.NoError(t, victim.Start())
	t.Cleanup(func() { _ = victim.Process.Kill(); _ = victim.Wait() })

	in := fmt.Sprintf("0\n1\n-5\nx\n%d\n%d\n", syscall.Getpgrp(), victim.Process.Pid)
	var out strings.Builder
	require.NoError(t, sandboxKill(os.Getuid()+1, strings.NewReader(in), &out))
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	require.Len(t, lines, 7, out.String())
	assert.Equal(t, killReady, lines[0])
	for _, l := range lines[1:6] {
		assert.Contains(t, l, "bad process group")
	}
	assert.Equal(t, "ok", lines[6])
	err = victim.Wait()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit)
	assert.Equal(t, syscall.SIGKILL, exit.Sys().(syscall.WaitStatus).Signal())

	// The supervisor's side refuses the same groups.
	k := &killer{}
	require.ErrorContains(t, k.kill(1), "refusing to signal process group 1")
	require.ErrorContains(t, k.kill(syscall.Getpgrp()), "refusing to signal process group")
}

// A run's leader stays unreaped once waitExited returns: its process group
// number cannot be reused until cmd.Wait.
func TestWaitExitedKeepsTheLeader(t *testing.T) {
	t.Parallel()
	cmd := exec.Command("true")
	cmd.SysProcAttr = sandboxAttrs()
	require.NoError(t, cmd.Start())
	require.NoError(t, waitExited(cmd.Process.Pid))
	// A zombie still holds its pid (and its group): signal 0 finds it.
	require.NoError(t, syscall.Kill(-cmd.Process.Pid, 0))
	require.NoError(t, cmd.Wait())
	require.ErrorIs(t, syscall.Kill(-cmd.Process.Pid, 0), syscall.ESRCH)
}

// On a kernel without close_range, the helper marks every descriptor it
// finds in /proc/self/fd close-on-exec.
func TestCloseOnExecListed(t *testing.T) {
	fd, err := syscall.Open("/dev/null", syscall.O_RDONLY, 0) // no O_CLOEXEC
	require.NoError(t, err)
	defer syscall.Close(fd)
	flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFD, 0)
	require.NoError(t, err)
	require.Zero(t, flags&unix.FD_CLOEXEC)
	require.NoError(t, closeOnExecListed(fd))
	flags, err = unix.FcntlInt(uintptr(fd), unix.F_GETFD, 0)
	require.NoError(t, err)
	assert.NotZero(t, flags&unix.FD_CLOEXEC)
}

// helperRun runs the version helper on file with h, and returns its error
// output.
func helperRun(t *testing.T, file string, h helperArgs, attrs *syscall.SysProcAttr) (string, error) {
	t.Helper()
	f, err := os.Open(file)
	require.NoError(t, err)
	defer f.Close()
	cmd := exec.Command(sandboxSelf, append([]string{sandboxArg}, h.encode()...)...)
	cmd.ExtraFiles = []*os.File{f}
	cmd.SysProcAttr = attrs
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// The helper runs an ELF executable only (a test's script aside), and only
// as the leader of its own process group.
func TestVersionHelperRefuses(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("the helper refuses root first")
	}
	script := filepath.Join(t.TempDir(), "gnoland")
	require.NoError(t, os.WriteFile(script, []byte("#!/bin/sh\necho 'gnoland version: v1.9.0'\n"), 0o755))
	h := helperArgs{mem: DefaultVersionMaxMemory, noFork: true, dryRun: true}
	if raceBuild {
		h.mem = ^uint64(0)
	}

	out, err := helperRun(t, script, h, sandboxAttrs())
	require.Error(t, err)
	assert.Contains(t, out, `not an ELF executable (it starts with "#!/b")`)

	_, err = helperRun(t, sandboxSelf, h, sandboxAttrs())
	require.NoError(t, err, "an ELF executable passes")
	h.scripts = true
	_, err = helperRun(t, script, h, sandboxAttrs())
	require.NoError(t, err, "a script passes in tests")

	out, err = helperRun(t, sandboxSelf, h, nil)
	require.Error(t, err)
	assert.Contains(t, out, "not the leader of its own process group")
}

// gnoland, the node, runs with no_new_privs and no capability (the relay):
// a supervisor given CAP_SETUID and CAP_SETGID, as root, does not pass them
// on (scripts/test-sandbox-container.sh runs this as root).
func TestNodeRelaySandboxDropsCapabilities(t *testing.T) {
	t.Parallel()
	exe, err := os.Executable()
	require.NoError(t, err)
	status := func(cmd *exec.Cmd) map[string]string {
		cmd.Env = append(os.Environ(), statusEnv+"=1")
		out, err := cmd.Output()
		require.NoError(t, err)
		fields := map[string]string{}
		for _, l := range strings.Split(string(out), "\n") {
			if k, v, ok := strings.Cut(l, ":"); ok {
				fields[k] = strings.TrimSpace(v)
			}
		}
		return fields
	}
	cmd, execd, err := nodeCommand(exe, []string{"start"}, nil)
	require.NoError(t, err)
	cmd.SysProcAttr = childAttrs()
	relayed := status(cmd)
	require.NoError(t, execd())
	assert.Equal(t, "1", relayed["NoNewPrivs"])
	// The parent-death signal and the process group pass through the relay.
	assert.Equal(t, strconv.Itoa(int(syscall.SIGTERM)), relayed["PDeathSig"])
	assert.Equal(t, relayed["Pid"], relayed["PGID"])
	for _, set := range []string{"CapInh", "CapPrm", "CapEff", "CapAmb"} {
		assert.Equal(t, "0000000000000000", relayed[set], set)
	}
	if os.Geteuid() == 0 {
		direct := status(exec.Command(exe, "start"))
		assert.NotEqual(t, "0000000000000000", direct["CapPrm"], "root keeps its capabilities without the relay")
	}

	// A binary that cannot execute is an error of the start, not a node
	// that ran.
	for bin, want := range map[string]string{
		"relative/gnoland":         "is not an absolute path",
		"/nonexistent/gnoland":     "no such file or directory",
		filepath.Join(t.TempDir()): "permission denied",
	} {
		cmd, execd, err := nodeCommand(bin, nil, nil)
		require.NoError(t, err)
		require.NoError(t, cmd.Start())
		require.ErrorContains(t, execd(), want, bin)
		var exit *exec.ExitError
		require.ErrorAs(t, cmd.Wait(), &exit)
		assert.Equal(t, nodeExecExitCode, exit.ExitCode())
	}
}

// The binary cannot pass its own failure for the sandbox's: only the
// status descriptor, which it never gets, reports one.
func TestVersionSandboxFailureCannotBeForged(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("the tests' script sandbox needs the test's own user")
	}
	reg := ocitest.New(t)
	s := newStore(t, reg)
	leg := imageLeg(t, reg, "v1.9.0", gnolandScript(`echo "`+sandboxErrPrefix+`the kernel offers no Landlock" >&2; exit `+strconv.Itoa(sandboxExitCode)))
	_, err := s.Prepare(context.Background(), leg)
	require.ErrorContains(t, err, "gnoland version: exit status 125")
	assert.NotContains(t, err.Error(), "): version sandbox: ", "reported as the binary's error, quoted")
}

func TestParseVersionUser(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{
		"65534:65534":  "",
		"1000:1000":    "",
		"0:65534":      "uid",
		"65534:0":      "gid",
		"65534":        "not uid:gid",
		"nobody:x":     "uid",
		"65534:-1":     "gid",
		"4294967296:1": "uid",
	} {
		uid, gid, err := ParseVersionUser(in)
		if want == "" {
			require.NoError(t, err, in)
			assert.NotZero(t, uid)
			assert.NotZero(t, gid)
			continue
		}
		require.ErrorContains(t, err, want, in)
	}
}

// The filter builds on the test's architecture, with and without the fork
// rule, and every jump lands inside the program.
func TestSeccompProgram(t *testing.T) {
	t.Parallel()
	for _, noFork := range []bool{false, true} {
		prog, err := seccompProgram(os.Getpid(), noFork)
		if _, _, aerr := seccompArch(); aerr != nil {
			require.Error(t, err)
			return
		}
		require.NoError(t, err)
		for i, ins := range prog {
			if ins.Code&0x07 == unix.BPF_JMP {
				assert.Less(t, i+1+int(ins.Jt), len(prog), "jt of %d", i)
				assert.Less(t, i+1+int(ins.Jf), len(prog), "jf of %d", i)
			}
		}
		assert.Equal(t, uint32(unix.SECCOMP_RET_KILL_PROCESS), prog[len(prog)-1].K)
	}
}

// realBinariesEnv names a directory holding real gnoland binaries,
// gnoland-<version> (extracted from ghcr.io/gnolang/gno/gnoland:<version>).
const realBinariesEnv = "GNOSUPERVISOR_REAL_GNOLAND"

// Real release binaries pass the check in the sandbox, with Landlock and
// no new process (as the test's user with --version-check-same-user, or as
// 65534 under root), and report their own version only.
func TestVersionSandboxRealReleases(t *testing.T) {
	dir := os.Getenv(realBinariesEnv)
	if dir == "" {
		t.Skipf("%s is not set", realBinariesEnv)
	}
	if landlockABI() == 0 {
		t.Skip("the kernel offers no Landlock")
	}
	for _, version := range []string{"v1.8.1", "v1.9.0"} {
		t.Run(version, func(t *testing.T) {
			b, err := os.ReadFile(filepath.Join(dir, "gnoland-"+version))
			require.NoError(t, err)
			reg := ocitest.New(t)
			s := newStore(t, reg)
			// As deployed: a switch to 65534 as root, the same user otherwise.
			s.Sandbox = VersionSandbox{SameUser: true}
			if os.Geteuid() == 0 {
				s.Sandbox = VersionSandbox{UID: 65534, GID: 65534}
			}
			leg := imageLeg(t, reg, version, ocitest.File{Name: "usr/bin/gnoland", Body: string(b), Mode: 0o755})
			_, err = s.Prepare(context.Background(), leg)
			require.NoError(t, err)

			other := imageLeg(t, reg, "v1.7.0", ocitest.File{Name: "usr/bin/gnoland", Body: string(b), Mode: 0o755})
			_, err = s.Prepare(context.Background(), other)
			require.ErrorContains(t, err, `reports version "`+version+`", the release is v1.7.0`)
		})
	}
}

// After a run that could not be stopped, every later run is refused until
// the supervisor restarts: runs of the same user must not meet.
func TestVersionSandboxRefusesAfterAStuckRun(t *testing.T) {
	t.Parallel()
	reg := ocitest.New(t)
	s := newStore(t, reg)
	if os.Geteuid() == 0 {
		s.Sandbox = VersionSandbox{UID: 65534, GID: 65534}
	}
	s.stuckRun.Store(true)
	_, err := s.Prepare(context.Background(), imageLeg(t, reg, "v1.9.0"))
	require.ErrorContains(t, err, "an earlier run could not be stopped")
}

// A run that waits for the version lock while the run holding it is marked
// stuck gives up: that run may keep the lock for ever.
func TestVersionSandboxReadsTheStuckMarkUnderTheLock(t *testing.T) {
	t.Parallel()
	for name, run := range map[string]func(s *Store, bin string) error{
		"release":   func(s *Store, bin string) error { _, err := s.binaryVersion(context.Background(), bin); return err },
		"self-test": func(s *Store, _ string) error { _, err := s.CheckVersionSandbox(context.Background()); return err },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := &Store{Dir: t.TempDir(), Log: discard, Sandbox: testSandbox()}
			if os.Geteuid() == 0 {
				s.Sandbox = VersionSandbox{UID: 65534, GID: 65534, WithoutLandlock: true}
			}
			bin := filepath.Join(t.TempDir(), "gnoland")
			require.NoError(t, os.WriteFile(bin, []byte("#!/bin/sh\necho 'gnoland version: v1.9.0'\n"), 0o755))
			lock, err := s.versionLock(context.Background())
			require.NoError(t, err)
			done := make(chan error, 1)
			go func() { done <- run(s, bin) }()
			// The run waits for the lock; meanwhile the run that holds it
			// cannot be stopped.
			time.Sleep(500 * time.Millisecond)
			select {
			case err := <-done:
				t.Fatalf("the run did not wait for the lock: %v", err)
			default:
			}
			// The stuck run keeps the lock: the waiting run gives up.
			s.stuckRun.Store(true)
			select {
			case err := <-done:
				require.ErrorContains(t, err, "an earlier run could not be stopped")
			case <-time.After(5 * time.Second):
				t.Fatal("the run still waits for the lock of a run that cannot be stopped")
			}
			require.NoError(t, lock.Close())
		})
	}
}

// checkSandbox runs the sandbox self-test; when it passes, it ran the
// binary if the test binary is static (CGO_ENABLED=0, no -race).
func checkSandbox(t *testing.T, s *Store) error {
	t.Helper()
	executed, err := s.CheckVersionSandbox(context.Background())
	if err == nil {
		static, serr := selfIsStatic()
		require.NoError(t, serr)
		assert.Equal(t, static, executed, "the self-test runs the binary when it is static")
	}
	return err
}

// Run as the sandbox runs a release, but outside the sandbox, the
// supervisor's binary reports no version: the self-test passes only inside
// it (TestCheckVersionSandbox).
func TestSelfTestRunOutsideTheSandboxFails(t *testing.T) {
	t.Parallel()
	cmd := exec.Command(os.Args[0], "version")
	cmd.Args[0] = "gnoland"
	cmd.Env = []string{versionGoMaxProcs}
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	require.Error(t, err)
	assert.Empty(t, out)
	// What is missing depends on where the test runs (a container has
	// no_new_privs and a seccomp filter of its own).
	assert.Contains(t, stderr.String(), "gnosupervisor self-test: the sandbox is incomplete: ")
}

// After a run that could not be stopped, which keeps the version lock until
// it exits, a later run fails at once instead of waiting for the lock.
func TestVersionSandboxStuckRunFailsWithoutWaiting(t *testing.T) {
	t.Parallel()
	s := &Store{Dir: t.TempDir(), Log: discard, Sandbox: testSandbox()}
	if os.Geteuid() == 0 {
		s.Sandbox = VersionSandbox{UID: 65534, GID: 65534, WithoutLandlock: true}
	}
	lock, err := s.versionLock(context.Background())
	require.NoError(t, err)
	defer lock.Close()
	s.stuckRun.Store(true)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = s.CheckVersionSandbox(ctx)
	require.ErrorContains(t, err, "an earlier run could not be stopped")
	require.NoError(t, ctx.Err(), "the self-test waited for the lock")
}

// A run that waits for the version lock held by another supervisor
// sharing the cache gives up once it has waited a run's bound: such a lock
// must not hold the release check for ever.
func TestVersionLockWaitIsBounded(t *testing.T) {
	t.Parallel()
	for name, run := range map[string]func(s *Store, bin string) error{
		"release":   func(s *Store, bin string) error { _, err := s.binaryVersion(context.Background(), bin); return err },
		"self-test": func(s *Store, _ string) error { _, err := s.CheckVersionSandbox(context.Background()); return err },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			s := &Store{Dir: dir, Log: discard, Sandbox: testSandbox(), VersionTimeout: 300 * time.Millisecond}
			if os.Geteuid() == 0 {
				s.Sandbox = VersionSandbox{UID: 65534, GID: 65534, WithoutLandlock: true}
			}
			bin := filepath.Join(t.TempDir(), "gnoland")
			require.NoError(t, os.WriteFile(bin, []byte("#!/bin/sh\necho 'gnoland version: v1.9.0'\n"), 0o755))
			// Another supervisor, on the same cache.
			other := &Store{Dir: dir, Log: discard}
			lock, err := other.versionLock(context.Background())
			require.NoError(t, err)
			defer lock.Close()
			start := time.Now()
			done := make(chan error, 1)
			go func() { done <- run(s, bin) }()
			wait := s.VersionTimeout + versionLockSlack
			select {
			case err := <-done:
				require.ErrorContains(t, err, "another supervisor sharing the cache held the version lock")
				assert.GreaterOrEqual(t, time.Since(start), wait)
			case <-time.After(wait + 5*time.Second):
				t.Fatal("the run still waits for the version lock past its bound")
			}
		})
	}
}

// This supervisor's own runs wait for each other as long as it takes: each
// is bounded already, and a wait must not fail the release check.
func TestVersionLockLocalWaitIsNotBounded(t *testing.T) {
	t.Parallel()
	s := &Store{Dir: t.TempDir(), Log: discard, VersionTimeout: time.Millisecond}
	lock, err := s.versionLock(context.Background())
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() {
		l, err := s.versionLock(context.Background())
		if err == nil {
			err = l.Close()
		}
		done <- err
	}()
	// Well past the shared lock's bound (VersionTimeout + slack) would take
	// too long here; past VersionTimeout is what failed before.
	time.Sleep(300 * time.Millisecond)
	select {
	case err := <-done:
		t.Fatalf("the second run did not wait: %v", err)
	default:
	}
	require.NoError(t, lock.Close())
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("the second run did not get the lock")
	}
}
