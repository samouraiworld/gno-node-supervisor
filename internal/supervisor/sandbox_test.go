//go:build linux

package supervisor

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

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
	require.NoError(t, s.CheckVersionSandbox(context.Background()))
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
	require.NoError(t, s.CheckVersionSandbox(context.Background()))
	if landlockABI() > 0 {
		s.Sandbox.WithoutLandlock = false
		require.NoError(t, s.CheckVersionSandbox(context.Background()))
	}
	s.Sandbox = VersionSandbox{}
	require.ErrorContains(t, s.CheckVersionSandbox(context.Background()), "no unprivileged user is configured")
	if os.Geteuid() != 0 {
		s.Sandbox = VersionSandbox{UID: uint32(os.Getuid() + 1), GID: uint32(os.Getgid() + 1)}
		require.ErrorContains(t, s.CheckVersionSandbox(context.Background()), "operation not permitted")
	} else {
		s.Sandbox = VersionSandbox{UID: 65534, GID: 65534}
		require.NoError(t, s.CheckVersionSandbox(context.Background()))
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

// The kill helper refuses to signal as root or as the user that started it,
// and refuses process groups 0 and 1.
func TestSandboxKillRefuses(t *testing.T) {
	t.Parallel()
	require.ErrorContains(t, sandboxKill([]string{"1", "1000"}), "bad process group")
	require.ErrorContains(t, sandboxKill([]string{"0", "1000"}), "bad process group")
	require.ErrorContains(t, sandboxKill([]string{"-5", "1000"}), "bad process group")
	require.ErrorContains(t, sandboxKill([]string{"12345", ""}), "bad uid")
	require.ErrorContains(t, sandboxKill([]string{"12345", strconv.Itoa(os.Getuid())}), "refusing to signal")
	require.ErrorContains(t, VersionSandbox{}.kill(1), "refusing to signal process group 1")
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
