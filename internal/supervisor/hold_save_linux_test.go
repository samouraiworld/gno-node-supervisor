package supervisor

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// failSave makes the next save of the state file in dir block, runs
// meanwhile once it does, then makes the save fail. The file the state is
// written to first is a full pipe.
func failSave(t *testing.T, dir string, meanwhile func()) (done <-chan struct{}) {
	t.Helper()
	dir, err := filepath.EvalSymlinks(dir) // as /proc/self/fd gives it
	require.NoError(t, err)
	path := filepath.Join(dir, StateFile+".tmp")
	require.NoError(t, syscall.Mkfifo(path, 0o600))
	fd, err := syscall.Open(path, syscall.O_RDWR|syscall.O_NONBLOCK|syscall.O_CLOEXEC, 0)
	require.NoError(t, err)
	for buf := make([]byte, 4096); err == nil; {
		_, err = syscall.Write(fd, buf)
	}
	require.ErrorIs(t, err, syscall.EAGAIN)
	opened := func() (n int) {
		fds, _ := os.ReadDir("/proc/self/fd")
		for _, e := range fds {
			if to, _ := os.Readlink("/proc/self/fd/" + e.Name()); to == path {
				n++
			}
		}
		return n
	}
	ch := make(chan struct{})
	go func() {
		defer close(ch)
		defer syscall.Close(fd) // no reader left: the write fails
		for end := time.Now().Add(10 * time.Second); opened() < 2; time.Sleep(5 * time.Millisecond) {
			if time.Now().After(end) {
				t.Error("the state was not saved")
				return
			}
		}
		meanwhile()
	}()
	return ch
}

// A hold set while a save of the state fails, at a halt, is confirmed: the
// run loop gets errHeld, not the error of the save, and enters waitHold. The
// state keeps nothing of what was not saved.
func TestHoldSetWhileASaveFails(t *testing.T) {
	for name, tc := range map[string]struct {
		cfg  func(c *Config)
		step func(l *live, p Pending) error
	}{
		"the start of the wait for the sentries": {
			cfg:  func(c *Config) { c.Role, c.SwitchAfter = RoleValidator, []string{"http://127.0.0.1:1"} },
			step: func(l *live, p Pending) error { return l.waitSwitchAfter(context.Background(), p) },
		},
		"the record of the switch": {
			cfg: func(*Config) {},
			step: func(l *live, _ Pending) error {
				return l.crossHalt(context.Background(), Leg{Version: "v1.2.0"}, liveHalt)
			},
		},
		"the stop of --prepare-only": {
			cfg: func(c *Config) { c.PrepareOnly = true },
			step: func(l *live, _ Pending) error {
				return l.crossHalt(context.Background(), Leg{Version: "v1.2.0"}, liveHalt)
			},
		},
	} {
		for _, held := range []bool{true, false} {
			t.Run(map[bool]string{true: "held, ", false: "no hold, "}[held]+name, func(t *testing.T) {
				c := &Config{DataDir: t.TempDir(), Artifacts: &fakeArtifacts{dir: t.TempDir()}, Releases: &fakeReleases{},
					Log: slogTo(io.Discard)}
				tc.cfg(c)
				p := Pending{Height: liveHalt, Floor: "v1.3.0", Version: "v1.3.0", Image: "ghcr.io/gnolang/gno/gnoland",
					Digest: liveDigest, Ready: true, Confirmed: true}
				l := &live{c: c, st: &State{Pending: &p}, ctx: context.Background()}
				done := failSave(t, c.DataDir, func() {
					if held {
						_, err := WriteHold(c.DataDir, Hold{At: time.Now()})
						assert.NoError(t, err)
					}
				})
				err := tc.step(l, p)
				l.prepWG.Wait()
				<-done
				if held {
					require.ErrorIs(t, err, errHeld)
				} else {
					require.ErrorIs(t, err, syscall.EPIPE)
				}
				assert.Nil(t, l.st.Switching)
				assert.Nil(t, l.st.Stopped)
				require.NotNil(t, l.st.Pending)
				assert.Zero(t, l.st.Pending.WaitSince)
			})
		}
	}
}
