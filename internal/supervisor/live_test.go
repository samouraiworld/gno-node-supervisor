package supervisor

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gnolang/gno/gno.land/pkg/upgrades"

	"github.com/samouraiworld/gno-node-supervisor/internal/oci/ocitest"
)

// The live tests run the testChain ledger (halts at 30 and 60, v1.2.0 from
// 61 on) on a chain where GovDAO schedules one more halt, at 75, with the
// floor v1.3.0. The ledger does not record it: the supervisor learns it
// from the halt params, which the proposal sets at block 65.
const (
	liveHalt  = 75
	liveFloor = "v1.3.0"
	liveVoted = 65
)

func liveChain() fakeChain {
	c := testChain
	c.Halts = append(append([]fakeHalt{}, testChain.Halts...), fakeHalt{Height: liveHalt, Floor: liveFloor})
	c.Ranges = []fakeRange{{1, 30, []string{"v1.0.0"}}, {31, 60, []string{"v1.1.0", "v1.1.1"}}, {61, liveHalt, []string{"v1.2.0"}}, {liveHalt + 1, 0, []string{liveFloor}}}
	c.SlowFrom, c.BlockMs = 61, 10
	return c
}

// fakeReleases resolves a floor to a release of that version.
type fakeReleases struct {
	mu     sync.Mutex
	err    error
	digest string // the release's image digest, if set
	calls  atomic.Int64
}

func (f *fakeReleases) Resolve(_ context.Context, floor, _ string) (Release, error) {
	f.calls.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return Release{}, f.err
	}
	digest := f.digest
	if digest == "" {
		digest = "sha256:" + strings.Repeat("f", 64)
	}
	return Release{Version: floor, Image: "ghcr.io/gnolang/gno/gnoland", Digest: digest, Bundle: []byte("{}")}, nil
}

// newLiveHarness wires the live watcher: the node's height and version from
// the fake's files, the halt params from params (by default: the halt at 75
// once the proposal executed, the last ledger halt's before).
func newLiveHarness(t *testing.T, chain fakeChain) (*harness, *fakeReleases) {
	t.Helper()
	h := newHarness(t, chain)
	rel := &fakeReleases{}
	h.cfg.Live = func(context.Context) (int64, error) { return readHeight(h.dataDir), nil }
	h.cfg.HaltParams = func(context.Context) (HaltParams, error) {
		if readHeight(h.dataDir) >= liveVoted {
			return HaltParams{Height: liveHalt, Floor: liveFloor}, nil
		}
		return HaltParams{Height: 60, Floor: "v1.2.0"}, nil
	}
	h.cfg.NodeVersion = func(context.Context) (string, error) {
		b, err := os.ReadFile(filepath.Join(h.dataDir, "rpc"))
		return string(b), err
	}
	h.cfg.Releases = rel
	h.cfg.PollInterval = 5 * time.Millisecond
	h.cfg.StuckAfter = 50 * time.Millisecond
	h.cfg.HaltConfirmAfter = 50 * time.Millisecond
	if raceBuild {
		// gnoland starts through the node relay: two race-enabled test
		// binaries start before the fake node refuses a start at the halt.
		h.cfg.HaltConfirmAfter = 500 * time.Millisecond
	}
	h.cfg.SwitchWaitAlert = time.Hour
	return h, rel
}

func (h *harness) state(t *testing.T) *State {
	t.Helper()
	st, err := LoadState(h.dataDir)
	require.NoError(t, err)
	return st
}

// A node in consensus mode stays up at the halt: the supervisor confirms it
// sits there, stops it and starts the release the floor names; the chain
// goes on, and the switch is a record of the state file.
func TestLiveSwitchAtTheTip(t *testing.T) {
	chain := liveChain()
	chain.StayAt = liveHalt
	h, _ := newLiveHarness(t, chain)
	require.NoError(t, h.run(t, chain.Tip))

	assert.Equal(t, []string{"start v1.0.0 0", "start v1.1.1 30", "start v1.2.0 60", "start v1.3.0 75"}, h.runs(t), h.logs.String())
	st := h.state(t)
	require.Len(t, st.Switches, 1)
	assert.Equal(t, int64(liveHalt), st.Switches[0].Height)
	assert.Equal(t, liveFloor, st.Switches[0].Version)
	assert.Equal(t, "v1.2.0", st.Switches[0].From)
	assert.Nil(t, st.Pending)
	assert.Nil(t, st.Switching)
	for _, alert := range []string{"halt-scheduled", "halt-ready", "switching", "switch-started", "switch-done"} {
		assert.Contains(t, h.logs.String(), "alert="+alert, alert)
	}

	// A restarted supervisor runs the switched release from the state file.
	require.NoError(t, h.runUntil(t, func() bool {
		b, _ := os.ReadFile(filepath.Join(h.dataDir, "runs.log"))
		return strings.Count(string(b), "\n") == 5
	}))
	assert.Equal(t, "start v1.3.0 90", h.runs(t)[4])
}

// A node catching up exits with code 2 at the halt: the same switch.
func TestLiveSwitchWhileCatchingUp(t *testing.T) {
	h, _ := newLiveHarness(t, liveChain())
	require.NoError(t, h.run(t, testChain.Tip))
	// Code 2 at the halt, then gnoland refuses v1.2.0 there: confirmed.
	assert.Equal(t, []string{"start v1.0.0 0", "start v1.1.1 30", "start v1.2.0 60", "start v1.2.0 75", "start v1.3.0 75"}, h.runs(t), h.logs.String())
	assert.Len(t, h.state(t).Switches, 1)
}

// A node that panics (code 2) at the halt height, and again when the
// release before it restarts there, has not shown that the halt holds: the
// supervisor stops for the operator rather than switch.
func TestLivePanicAtTheHaltIsNoConfirmation(t *testing.T) {
	chain := liveChain()
	chain.Halts = chain.Halts[:2] // the vote was cancelled; the watcher missed it
	chain.Ranges = []fakeRange{{1, 30, []string{"v1.0.0"}}, {31, 60, []string{"v1.1.0", "v1.1.1"}}, {61, 0, []string{"v1.2.0"}}}
	chain.PanicAt = liveHalt
	h, _ := newLiveHarness(t, chain)
	writeHeight(h.dataDir, 70)
	st := &State{Pending: &Pending{Height: liveHalt, Floor: liveFloor}}
	require.NoError(t, st.Save(h.dataDir))
	h.cfg.HaltParams = func(context.Context) (HaltParams, error) { return HaltParams{}, errors.New("unreadable") }
	require.ErrorIs(t, h.run(t, chain.Tip), ErrStopped)
	assert.Equal(t, []string{"start v1.2.0 70", "start v1.2.0 75"}, h.runs(t))
	assert.Equal(t, StopHaltUnknown, h.state(t).Stopped.Reason)
	assert.NotContains(t, h.logs.String(), "alert=switching")
}

// After a code 2 at the halt, only gnoland's refusal (exit 1) of the
// release before it confirms the halt: a probe that dies otherwise (a kill,
// a timeout) is no confirmation.
func TestLiveProbeKilledIsNoConfirmation(t *testing.T) {
	chain := liveChain()
	chain.Halts = chain.Halts[:2] // the vote was cancelled; the watcher missed it
	chain.Ranges = []fakeRange{{1, 30, []string{"v1.0.0"}}, {31, 60, []string{"v1.1.0", "v1.1.1"}}, {61, 0, []string{"v1.2.0"}}}
	chain.PanicAt = liveHalt
	chain.AfterPanic = 3
	h, _ := newLiveHarness(t, chain)
	writeHeight(h.dataDir, 70)
	st := &State{Pending: &Pending{Height: liveHalt, Floor: liveFloor}}
	require.NoError(t, st.Save(h.dataDir))
	h.cfg.HaltParams = func(context.Context) (HaltParams, error) { return HaltParams{}, errors.New("unreadable") }
	require.ErrorIs(t, h.run(t, chain.Tip), ErrStopped)
	assert.Equal(t, []string{"start v1.2.0 70", "start v1.2.0 75"}, h.runs(t))
	assert.Equal(t, StopHaltUnknown, h.state(t).Stopped.Reason)
	assert.NotContains(t, h.logs.String(), "alert=switching")
}

// The watcher writes the confirmation before it stops the node: a
// supervisor stopped from then on finds it, and the next run switches
// without asking gnoland again.
func TestLiveConfirmationWrittenBeforeTheStop(t *testing.T) {
	chain := liveChain()
	chain.StayAt = liveHalt
	h, _ := newLiveHarness(t, chain)
	require.NoError(t, h.runUntil(t, func() bool {
		return strings.Contains(h.logs.String(), "node is idle at the scheduled halt")
	}))
	st := h.state(t)
	require.True(t, st.Pending != nil && st.Pending.Confirmed || st.Switching != nil || len(st.Switches) == 1, "%+v", st)
	require.NoError(t, h.run(t, chain.Tip))
	assert.Equal(t, "start v1.3.0 75", h.runs(t)[len(h.runs(t))-1])
	assert.NotContains(t, h.logs.String(), "alert=halt-unconfirmed")
}

// No release (a refused signature, a downgrade, a registry down): the node
// stays stopped at the halt and preparation is retried; it never runs the
// old release past the halt nor anything unverified.
func TestLiveNoReleaseStaysAtTheHalt(t *testing.T) {
	for name, stay := range map[string]int64{"at the tip": liveHalt, "catching up": 0} {
		t.Run(name, func(t *testing.T) {
			chain := liveChain()
			chain.StayAt = stay
			h, rel := newLiveHarness(t, chain)
			rel.err = errors.New("no signature is valid")
			require.NoError(t, h.runUntil(t, func() bool {
				return strings.Contains(h.logs.String(), "the node stays stopped at the halt") && rel.calls.Load() > 3
			}))
			want := []string{"start v1.0.0 0", "start v1.1.1 30", "start v1.2.0 60"}
			if stay == 0 {
				// The release before the halt is started again to confirm the
				// code 2 (refused there, or idle there: the watcher confirms
				// and stops it, then maybe before the fake logged its start).
				assert.Contains(t, h.logs.String(), "alert=halt-unconfirmed")
				if runs := h.runs(t); len(runs) > len(want) {
					want = append(want, "start v1.2.0 75")
				}
			}
			assert.Equal(t, want, h.runs(t))
			assert.Equal(t, int64(liveHalt), readHeight(h.dataDir))
			st := h.state(t)
			assert.Empty(t, st.Switches)
			require.NotNil(t, st.Pending)
			assert.False(t, st.Pending.Ready)

			// Once the release resolves, a restarted supervisor switches.
			rel.mu.Lock()
			rel.err = nil
			rel.mu.Unlock()
			require.NoError(t, h.run(t, chain.Tip))
			assert.Equal(t, "start v1.3.0 75", h.runs(t)[len(want)])
		})
	}
}

// storeFor prepares version with a real Store (pull, signature, binary
// check) and every other release with the fake, and records the node's
// height at each failure of the Store. With fakeAll, the fake prepares
// every release (an older supervisor, without the binary check).
type storeFor struct {
	version  string
	store    *Store
	fake     Artifacts
	height   func() int64
	mu       sync.Mutex
	fakeAll  bool
	failedAt []int64
}

func (s *storeFor) Prepare(ctx context.Context, leg Leg) (Artifact, error) {
	s.mu.Lock()
	fakeAll := s.fakeAll
	s.mu.Unlock()
	if fakeAll || leg.Version != s.version {
		return s.fake.Prepare(ctx, leg)
	}
	art, err := s.store.Prepare(ctx, leg)
	if err != nil {
		s.mu.Lock()
		s.failedAt = append(s.failedAt, s.height())
		s.mu.Unlock()
	}
	return art, err
}

func (s *storeFor) failures() []int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]int64(nil), s.failedAt...)
}

// A release image whose binary does not report the floor's version is
// refused while the halt is still ahead: the preparation the scheduled halt
// starts alerts halt-not-ready with the cause and retries, hours before the
// node reaches the halt; the switch never starts the image.
func TestLiveBinaryCheckFailsBeforeTheHalt(t *testing.T) {
	reg := ocitest.New(t)
	bad := imageLeg(t, reg, liveFloor, gnolandScript(`echo "gnoland version: v1.2.0"`))
	store := newStore(t, reg)
	store.Verify = func([]byte, string, string) error { return nil }

	chain := liveChain()
	chain.StayAt = liveHalt
	chain.BlockMs = 200 // two seconds between the vote and the halt
	h, rel := newLiveHarness(t, chain)
	rel.digest = *bad.Entry.Image.Digest
	arts := &storeFor{version: liveFloor, store: store, fake: h.arts, height: func() int64 { return readHeight(h.dataDir) }}
	h.cfg.Artifacts = arts
	require.NoError(t, h.runUntil(t, func() bool {
		return len(arts.failures()) >= 3 && strings.Contains(h.logs.String(), "the node stays stopped at the halt")
	}))

	failed := arts.failures()
	assert.Less(t, failed[0], int64(liveHalt), "refused before the halt, at %v", failed)
	logs := h.logs.String()
	assert.Contains(t, logs, "alert=halt-not-ready")
	assert.Contains(t, logs, `reports version \"v1.2.0\", the release is v1.3.0`)
	assert.NotContains(t, logs, "alert=halt-ready ")
	assert.NotContains(t, logs, "alert=switching")
	assert.Equal(t, []string{"start v1.0.0 0", "start v1.1.1 30", "start v1.2.0 60"}, h.runs(t))
	st := h.state(t)
	assert.Empty(t, st.Switches)
	require.NotNil(t, st.Pending)
	assert.False(t, st.Pending.Ready)
}

// A version sandbox that cannot run the binary (here: no unprivileged user
// configured) refuses a good release as halt-not-ready before the halt,
// with retries, and the switch never starts it: the same timing rule as a
// binary that reports the wrong version.
func TestLiveSandboxFailureBeforeTheHalt(t *testing.T) {
	reg := ocitest.New(t)
	good := imageLeg(t, reg, liveFloor, gnolandScript(`echo "gnoland version: `+liveFloor+`"`))
	store := newStore(t, reg)
	store.Verify = func([]byte, string, string) error { return nil }
	store.Sandbox = VersionSandbox{}

	chain := liveChain()
	chain.StayAt = liveHalt
	chain.BlockMs = 200
	h, rel := newLiveHarness(t, chain)
	rel.digest = *good.Entry.Image.Digest
	arts := &storeFor{version: liveFloor, store: store, fake: h.arts, height: func() int64 { return readHeight(h.dataDir) }}
	h.cfg.Artifacts = arts
	require.NoError(t, h.runUntil(t, func() bool {
		return len(arts.failures()) >= 3 && strings.Contains(h.logs.String(), "the node stays stopped at the halt")
	}))

	failed := arts.failures()
	assert.Less(t, failed[0], int64(liveHalt), "refused before the halt, at %v", failed)
	logs := h.logs.String()
	assert.Contains(t, logs, "alert=halt-not-ready")
	assert.Contains(t, logs, "no unprivileged user is configured to run gnoland version")
	assert.NotContains(t, logs, "alert=halt-ready ")
	assert.NotContains(t, logs, "alert=switching")
	assert.Equal(t, []string{"start v1.0.0 0", "start v1.1.1 30", "start v1.2.0 60"}, h.runs(t))
	st := h.state(t)
	assert.Empty(t, st.Switches)
	require.NotNil(t, st.Pending)
	assert.False(t, st.Pending.Ready)
}

// A release an earlier run marked ready (here: a supervisor without the
// binary check) is checked again when the node starts: the failure is
// reported and clears Ready before the halt, and the release is prepared
// again with retries; the switch never starts it.
func TestLiveReadyReleaseCheckedAgain(t *testing.T) {
	reg := ocitest.New(t)
	bad := imageLeg(t, reg, liveFloor, gnolandScript(`echo "gnoland version: v1.2.0"`))
	store := newStore(t, reg)
	store.Verify = func([]byte, string, string) error { return nil }

	chain := liveChain()
	chain.StayAt = liveHalt
	chain.BlockMs = 200
	h, rel := newLiveHarness(t, chain)
	rel.digest = *bad.Entry.Image.Digest
	arts := &storeFor{version: liveFloor, store: store, fake: h.arts, fakeAll: true, height: func() int64 { return readHeight(h.dataDir) }}
	h.cfg.Artifacts = arts
	setTip := func(tip int64) { // the fake stops on SIGTERM only at its tip or a halt
		c := chain
		c.Tip = tip
		data, err := json.Marshal(c)
		require.NoError(t, err)
		t.Setenv(fakeChainEnv, string(data))
	}
	setTip(liveVoted + 5)
	require.NoError(t, h.runUntil(t, func() bool {
		st, err := LoadState(h.dataDir)
		return err == nil && st.Pending != nil && st.Pending.Ready
	}))
	require.Less(t, readHeight(h.dataDir), int64(liveHalt), "ready before the halt")

	// The supervisor is upgraded: the next start checks the release again.
	arts.mu.Lock()
	arts.fakeAll = false
	arts.mu.Unlock()
	setTip(chain.Tip)
	require.NoError(t, h.runUntil(t, func() bool {
		return len(arts.failures()) >= 3 && strings.Contains(h.logs.String(), "the node stays stopped at the halt")
	}))
	failed := arts.failures()
	assert.Less(t, failed[0], int64(liveHalt), "refused before the halt, at %v", failed)
	logs := h.logs.String()
	assert.Contains(t, logs, "no longer passes its checks")
	assert.Contains(t, logs, `reports version \"v1.2.0\", the release is v1.3.0`)
	assert.NotContains(t, logs, "alert=switching")
	st := h.state(t)
	assert.Empty(t, st.Switches)
	require.NotNil(t, st.Pending)
	assert.False(t, st.Pending.Ready)
}

// A supervisor started at the halt, here after prepare-only and
// gnosupervisor switch, with a release an older supervisor marked ready:
// the release is checked again before the switch is recorded, and refused
// with halt-not-ready and retries; no switch is recorded.
func TestLiveReadyReleaseCheckedAtTheHalt(t *testing.T) {
	reg := ocitest.New(t)
	bad := imageLeg(t, reg, liveFloor, gnolandScript(`echo "gnoland version: v1.2.0"`))
	store := newStore(t, reg)
	store.Verify = func([]byte, string, string) error { return nil }

	chain := liveChain()
	chain.StayAt = liveHalt
	h, rel := newLiveHarness(t, chain)
	rel.digest = *bad.Entry.Image.Digest
	arts := &storeFor{version: liveFloor, store: store, fake: h.arts, fakeAll: true, height: func() int64 { return readHeight(h.dataDir) }}
	h.cfg.Artifacts = arts
	h.cfg.PrepareOnly = true
	require.ErrorIs(t, h.run(t, chain.Tip), ErrStopped)
	st := h.state(t)
	require.NotNil(t, st.Pending)
	require.True(t, st.Pending.Ready)

	// The supervisor is upgraded, and the operator approves the switch.
	arts.mu.Lock()
	arts.fakeAll = false
	arts.mu.Unlock()
	st.Pending.Approved, st.Stopped = true, nil
	require.NoError(t, st.Save(h.dataDir))
	require.NoError(t, h.runUntil(t, func() bool { return len(arts.failures()) >= 3 }))

	logs := h.logs.String()
	assert.Contains(t, logs, "no longer passes its checks")
	assert.Contains(t, logs, `reports version \"v1.2.0\", the release is v1.3.0`)
	assert.NotContains(t, logs, "alert=switching")
	assert.Equal(t, []string{"start v1.0.0 0", "start v1.1.1 30", "start v1.2.0 60"}, h.runs(t))
	st = h.state(t)
	assert.Empty(t, st.Switches)
	assert.Nil(t, st.Switching)
	require.NotNil(t, st.Pending)
	assert.False(t, st.Pending.Ready)
}

// Halt params that cannot be read: nothing is scheduled nor confirmed. A
// node at the tip stays at the halt, untouched; a node that exits there
// stops the supervisor, which records the halt it cannot explain.
func TestLiveHaltParamsUnreadable(t *testing.T) {
	t.Run("at the tip", func(t *testing.T) {
		chain := liveChain()
		chain.StayAt = liveHalt
		h, _ := newLiveHarness(t, chain)
		h.cfg.HaltParams = func(context.Context) (HaltParams, error) { return HaltParams{}, errors.New("connection refused") }
		var at time.Time
		require.NoError(t, h.runUntil(t, func() bool {
			if readHeight(h.dataDir) == liveHalt && at.IsZero() {
				at = time.Now()
			}
			return !at.IsZero() && time.Since(at) > 20*h.cfg.HaltConfirmAfter
		}))
		assert.Equal(t, []string{"start v1.0.0 0", "start v1.1.1 30", "start v1.2.0 60"}, h.runs(t))
		assert.Contains(t, h.logs.String(), "alert=halt-params-unreadable")
		assert.Empty(t, h.state(t).Switches)
	})
	t.Run("catching up", func(t *testing.T) {
		h, _ := newLiveHarness(t, liveChain())
		h.cfg.HaltParams = func(context.Context) (HaltParams, error) { return HaltParams{}, errors.New("connection refused") }
		err := h.run(t, testChain.Tip)
		require.ErrorContains(t, err, "--continue-after-halt 75")
		assert.FileExists(t, filepath.Join(h.dataDir, HaltMarkerFile))
		assert.Empty(t, h.state(t).Switches)
	})
}

// A halt with no version floor is a pause: no switch, the halt is recorded,
// and the operator confirms the pause to go on, on the same release.
func TestLivePause(t *testing.T) {
	chain := liveChain()
	chain.Halts[len(chain.Halts)-1].Floor = ""
	chain.Ranges = []fakeRange{{1, 30, []string{"v1.0.0"}}, {31, 60, []string{"v1.1.0", "v1.1.1"}}, {61, 0, []string{"v1.2.0"}}}
	h, rel := newLiveHarness(t, chain)
	h.cfg.HaltParams = func(context.Context) (HaltParams, error) {
		if readHeight(h.dataDir) >= liveVoted {
			return HaltParams{Height: liveHalt}, nil
		}
		return HaltParams{Height: 60, Floor: "v1.2.0"}, nil
	}
	err := h.run(t, chain.Tip)
	require.ErrorContains(t, err, "--continue-after-halt 75")
	assert.Contains(t, h.logs.String(), "alert=halt-pause")
	assert.Zero(t, rel.calls.Load(), "nothing to resolve")

	h.cfg.ContinueAfterHalt = liveHalt
	require.NoError(t, h.run(t, chain.Tip))
	assert.Equal(t, []string{"start v1.0.0 0", "start v1.1.1 30", "start v1.2.0 60", "start v1.2.0 75"}, h.runs(t))
	assert.Empty(t, h.state(t).Switches)
}

// prepare-only: the release is prepared, the node is stopped at the halt,
// and nothing switches until the operator approves; then the next run does.
func TestLivePrepareOnly(t *testing.T) {
	chain := liveChain()
	chain.StayAt = liveHalt
	h, _ := newLiveHarness(t, chain)
	h.cfg.PrepareOnly = true
	err := h.run(t, chain.Tip)
	require.ErrorIs(t, err, ErrStopped)
	assert.Contains(t, h.logs.String(), "alert=halt-ready-manual")
	assert.Equal(t, []string{"start v1.0.0 0", "start v1.1.1 30", "start v1.2.0 60"}, h.runs(t))
	st := h.state(t)
	require.NotNil(t, st.Pending)
	assert.True(t, st.Pending.Ready)
	require.NotNil(t, st.Stopped)
	assert.Equal(t, StopHaltReadyManual, st.Stopped.Reason)

	require.ErrorIs(t, h.run(t, chain.Tip), ErrStopped, "sticky across restarts")
	assert.Len(t, h.runs(t), 3)

	// gnosupervisor switch
	st.Pending.Approved, st.Stopped = true, nil
	require.NoError(t, st.Save(h.dataDir))
	require.NoError(t, h.run(t, chain.Tip))
	assert.Equal(t, "start v1.3.0 75", h.runs(t)[3])
}

// A supervisor killed after it recorded the switch resumes it; one killed
// before the old node committed the halt drops it.
func TestLiveResumeAfterKill(t *testing.T) {
	t.Run("node at the halt", func(t *testing.T) {
		h, _ := newLiveHarness(t, liveChain())
		writeHeight(h.dataDir, liveHalt)
		st := &State{Switching: &Switch{Height: liveHalt, From: "v1.2.0", Version: liveFloor, Image: "ghcr.io/gnolang/gno/gnoland", Digest: "sha256:" + strings.Repeat("f", 64)}}
		require.NoError(t, st.Save(h.dataDir))
		require.NoError(t, h.run(t, testChain.Tip))
		assert.Equal(t, []string{"start v1.3.0 75"}, h.runs(t))
		assert.Len(t, h.state(t).Switches, 1)
		assert.Nil(t, h.state(t).Switching)
	})
	t.Run("node before the halt", func(t *testing.T) {
		h, _ := newLiveHarness(t, liveChain())
		writeHeight(h.dataDir, 70)
		st := &State{Switching: &Switch{Height: liveHalt, From: "v1.2.0", Version: liveFloor, Image: "ghcr.io/gnolang/gno/gnoland", Digest: "sha256:" + strings.Repeat("f", 64)}}
		require.NoError(t, st.Save(h.dataDir))
		require.NoError(t, h.run(t, testChain.Tip))
		assert.Equal(t, []string{"start v1.2.0 70", "start v1.2.0 75", "start v1.3.0 75"}, h.runs(t))
		assert.Contains(t, h.logs.String(), "dropping it")
	})
}

// A switched release that cannot run is restarted up to MaxRestarts, then
// the supervisor stops for good: there is no way back across the halt.
func TestLiveSwitchFailed(t *testing.T) {
	chain := liveChain()
	chain.Ranges[len(chain.Ranges)-1].Versions = []string{"v1.3.1"} // v1.3.0 fails block 76
	h, _ := newLiveHarness(t, chain)
	err := h.run(t, chain.Tip)
	require.ErrorIs(t, err, ErrStopped)
	st := h.state(t)
	require.NotNil(t, st.Stopped)
	assert.Equal(t, StopSwitchFailed, st.Stopped.Reason)
	require.ErrorIs(t, h.run(t, chain.Tip), ErrStopped)

	// A node that reports another version than the one switched to.
	chain = liveChain()
	chain.StayAt = liveHalt
	h, _ = newLiveHarness(t, chain)
	h.cfg.NodeVersion = func(context.Context) (string, error) { return "v1.2.0", nil }
	require.ErrorIs(t, h.run(t, chain.Tip), ErrStopped)
	assert.Contains(t, h.state(t).Stopped.Detail, `reports version "v1.2.0"`)
}

// A halt cancelled (params set back to 0) before the node reaches it is
// dropped; the node runs on.
func TestLiveHaltCancelled(t *testing.T) {
	chain := liveChain()
	chain.Halts = chain.Halts[:2]
	chain.Ranges = []fakeRange{{1, 30, []string{"v1.0.0"}}, {31, 60, []string{"v1.1.0", "v1.1.1"}}, {61, 0, []string{"v1.2.0"}}}
	h, _ := newLiveHarness(t, chain)
	h.cfg.HaltParams = func(context.Context) (HaltParams, error) {
		switch hh := readHeight(h.dataDir); {
		case hh >= liveVoted+5:
			return HaltParams{}, nil
		case hh >= liveVoted:
			return HaltParams{Height: liveHalt + 100, Floor: liveFloor}, nil
		}
		return HaltParams{Height: 60, Floor: "v1.2.0"}, nil
	}
	require.NoError(t, h.run(t, chain.Tip))
	assert.Contains(t, h.logs.String(), "alert=halt-cancelled")
	assert.Nil(t, h.state(t).Pending)
}

// The ledger and the state file must agree on a halt both record.
func TestResolveLegLedgerAndState(t *testing.T) {
	digest := "sha256:" + strings.Repeat("f", 64)
	withHalt := newPlan(fixtureLedger(t, testSHA, append(testEntries, fixtureEntry{version: "v1.3.0", halt: 75})...))
	withTwo := newPlan(fixtureLedger(t, testSHA, append(testEntries, fixtureEntry{version: "v1.3.0", halt: 75}, fixtureEntry{version: "v1.4.0", halt: 90})...))
	for name, tc := range map[string]struct {
		plan    *Plan
		sw      Switch
		height  int64
		version string
		err     string
		to      int64
	}{
		"state above the ledger":    {newPlan(fixtureLedger(t, testSHA, testEntries...)), Switch{Height: 75, Version: "v1.3.0", Digest: digest}, 80, "v1.3.0", "", 0},
		"node below the switch":     {newPlan(fixtureLedger(t, testSHA, testEntries...)), Switch{Height: 75, Version: "v1.3.0", Digest: digest}, 70, "", "went back", 0},
		"both, next halt in ledger": {withTwo, Switch{Height: 75, Version: "v1.3.0", Digest: "sha256:" + strings.Repeat("5", 64)}, 80, "v1.3.0", "", 90},
		"init, ledger caught up":    {withTwo, Switch{Height: 78, Version: "v1.3.0", Digest: "sha256:" + strings.Repeat("5", 64), Init: true}, 80, "v1.3.0", "", 90},
		"init, ledger disagrees":    {withTwo, Switch{Height: 78, Version: "v1.3.5", Digest: digest, Init: true}, 80, "", "they disagree", 0},
		"init above the ledger":     {withHalt, Switch{Height: 78, Version: "v1.3.5", Digest: digest, Init: true}, 80, "v1.3.5", "", 0},
		"both, same version":        {withHalt, Switch{Height: 75, Version: "v1.3.0", Digest: "sha256:" + strings.Repeat("5", 64)}, 80, "v1.3.0", "", 0},
		"both, other version":       {withHalt, Switch{Height: 75, Version: "v1.3.1", Digest: digest}, 80, "", "they disagree", 0},
		"both, other digest":        {withHalt, Switch{Height: 75, Version: "v1.3.0", Digest: digest}, 80, "", "they disagree", 0},
		"ledger halt elsewhere":     {withHalt, Switch{Height: 70, Version: "v1.3.0", Digest: digest}, 72, "", "they disagree", 0},
		"ledger records later one":  {withHalt, Switch{Height: 65, Version: "v1.2.5", Digest: digest}, 80, "v1.3.0", "", 0},
	} {
		t.Run(name, func(t *testing.T) {
			l := &live{c: &Config{Plan: tc.plan}, st: &State{Switches: []Switch{tc.sw}}}
			leg, err := l.resolveLeg(tc.height)
			if tc.err != "" {
				require.ErrorContains(t, err, tc.err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.version, leg.Version)
			assert.Equal(t, tc.to, leg.Range.To)
		})
	}
}

// A rolling patch the ledger adds to the release a live switch crossed to
// serves the range from then on; without one, the switch record does.
func TestResolveLegRollingAfterLiveSwitch(t *testing.T) {
	without := fixtureLedger(t, testSHA, testEntries...)
	with := fixtureLedger(t, testSHA, append(testEntries, fixtureEntry{version: "v1.2.1", halt: rolling})...)
	e, ok := without.Entry("v1.2.0")
	require.True(t, ok)
	sw := Switch{Height: 60, Version: "v1.2.0", Digest: *e.Image.Digest}

	l := &live{c: &Config{Plan: newPlan(with)}, st: &State{Switches: []Switch{sw}}}
	leg, err := l.resolveLeg(65)
	require.NoError(t, err)
	assert.Equal(t, "v1.2.1", leg.Version)
	assert.Equal(t, "v1.2.1", leg.Entry.Version)
	assert.Equal(t, int64(61), leg.Range.From)
	assert.False(t, leg.Signed, "the operator's ledger pins it")

	// The ledger pins the release the switch crossed to at another digest:
	// the patch it adds is not for what the node runs.
	crossed := sw
	crossed.Digest = "sha256:" + strings.Repeat("e", 64)
	l = &live{c: &Config{Plan: newPlan(with)}, st: &State{Switches: []Switch{crossed}}}
	_, err = l.resolveLeg(65)
	require.ErrorContains(t, err, "they disagree; stopping")

	l = &live{c: &Config{Plan: newPlan(without)}, st: &State{Switches: []Switch{sw}}}
	leg, err = l.resolveLeg(65)
	require.NoError(t, err)
	want := ReleaseLeg(sw)
	want.Range = upgrades.Range{From: 61, Version: "v1.2.0"}
	assert.Equal(t, want, leg)
}

// A node stopped at the halt height without the halt being confirmed (a
// crash there, or a supervisor stopped before it confirmed) is not
// switched: the release before the halt is started again; gnoland refuses
// it while the halt holds, and the supervisor stops for the operator, whose
// gnosupervisor switch lets the next run cross it.
func TestLiveUnconfirmedHalt(t *testing.T) {
	h, _ := newLiveHarness(t, liveChain())
	writeHeight(h.dataDir, liveHalt)
	st := &State{Pending: &Pending{Height: liveHalt, Floor: liveFloor}}
	require.NoError(t, st.Save(h.dataDir))
	require.ErrorIs(t, h.run(t, testChain.Tip), ErrStopped)
	assert.Equal(t, []string{"start v1.2.0 75"}, h.runs(t))
	assert.Contains(t, h.logs.String(), "alert=halt-unconfirmed")
	got := h.state(t)
	require.NotNil(t, got.Stopped)
	assert.Equal(t, StopHaltUnknown, got.Stopped.Reason)
	assert.NotContains(t, h.logs.String(), "alert=switching")

	// What gnosupervisor switch records.
	got.Stopped, got.Pending.Approved = nil, true
	require.NoError(t, got.Save(h.dataDir))
	require.NoError(t, h.run(t, testChain.Tip))
	assert.Equal(t, []string{"start v1.2.0 75", "start v1.3.0 75"}, h.runs(t))
	assert.Len(t, h.state(t).Switches, 1)
}

// A halt confirmed before the supervisor stopped (the watcher records it
// before it stops the node) is crossed by the next run.
func TestLiveConfirmedHaltAfterKill(t *testing.T) {
	h, _ := newLiveHarness(t, liveChain())
	writeHeight(h.dataDir, liveHalt)
	st := &State{Pending: &Pending{Height: liveHalt, Floor: liveFloor, Confirmed: true}}
	require.NoError(t, st.Save(h.dataDir))
	require.NoError(t, h.run(t, testChain.Tip))
	assert.Equal(t, []string{"start v1.3.0 75"}, h.runs(t))
}

// A halt recorded as pending that the chain no longer schedules: the node
// stopped at its height (or went past it) on the release before it. That
// release runs on, and the pending halt is dropped.
func TestLiveStalePendingHalt(t *testing.T) {
	for name, at := range map[string]int64{"node at it": liveHalt, "node past it": liveHalt + 3} {
		t.Run(name, func(t *testing.T) {
			chain := liveChain()
			chain.Halts = chain.Halts[:2]
			chain.Ranges = []fakeRange{{1, 30, []string{"v1.0.0"}}, {31, 60, []string{"v1.1.0", "v1.1.1"}}, {61, 0, []string{"v1.2.0"}}}
			h, _ := newLiveHarness(t, chain)
			h.cfg.HaltParams = func(context.Context) (HaltParams, error) { return HaltParams{}, nil }
			writeHeight(h.dataDir, at)
			st := &State{Pending: &Pending{Height: liveHalt, Floor: liveFloor}}
			require.NoError(t, st.Save(h.dataDir))
			require.NoError(t, h.run(t, chain.Tip))
			assert.Contains(t, h.logs.String(), "alert=halt-cancelled")
			assert.Nil(t, h.state(t).Pending)
			assert.Equal(t, chain.Tip, readHeight(h.dataDir))
		})
	}
}

// Halt params unreadable until the node reaches the halt: the halt is
// first seen there, and crossed; it is not an unknown halt.
func TestLiveHaltFirstSeenAtTheHalt(t *testing.T) {
	chain := liveChain()
	chain.StayAt = liveHalt
	h, _ := newLiveHarness(t, chain)
	h.cfg.HaltParams = func(context.Context) (HaltParams, error) {
		if readHeight(h.dataDir) < liveHalt {
			return HaltParams{}, errors.New("unreadable")
		}
		return HaltParams{Height: liveHalt, Floor: liveFloor}, nil
	}
	require.NoError(t, h.run(t, chain.Tip))
	assert.Equal(t, []string{"start v1.0.0 0", "start v1.1.1 30", "start v1.2.0 60", "start v1.3.0 75"}, h.runs(t))
	_, err := os.Stat(filepath.Join(h.dataDir, HaltMarkerFile))
	assert.ErrorIs(t, err, os.ErrNotExist)
}

// A halt whose floor the running release meets already: the node halts all
// the same, and restarts on that release, with nothing to resolve.
func TestLiveHaltSameRelease(t *testing.T) {
	chain := liveChain()
	chain.Halts[len(chain.Halts)-1].Floor = "v1.2.0"
	chain.Ranges = []fakeRange{{1, 30, []string{"v1.0.0"}}, {31, 60, []string{"v1.1.0", "v1.1.1"}}, {61, 0, []string{"v1.2.0"}}}
	chain.StayAt = liveHalt
	h, rel := newLiveHarness(t, chain)
	h.cfg.HaltParams = func(context.Context) (HaltParams, error) {
		if readHeight(h.dataDir) >= liveVoted {
			return HaltParams{Height: liveHalt, Floor: "v1.2.0"}, nil
		}
		return HaltParams{Height: 60, Floor: "v1.2.0"}, nil
	}
	require.NoError(t, h.run(t, chain.Tip))
	assert.Equal(t, []string{"start v1.0.0 0", "start v1.1.1 30", "start v1.2.0 60", "start v1.2.0 75"}, h.runs(t))
	assert.Zero(t, rel.calls.Load())
	st := h.state(t)
	assert.Empty(t, st.Switches)
	assert.Nil(t, st.Pending)
}

// A halt recorded as unknown (the params could not be read), then the
// release past it recorded by gnosupervisor init: the marker no longer
// stops the supervisor.
func TestLiveInitAfterUnknownHalt(t *testing.T) {
	h, _ := newLiveHarness(t, liveChain())
	writeHeight(h.dataDir, liveHalt)
	require.NoError(t, writeHaltMarker(h.dataDir, liveHalt))
	st := &State{Switches: []Switch{{Height: liveHalt, From: "v1.2.0", Version: liveFloor, Image: "ghcr.io/gnolang/gno/gnoland",
		Digest: "sha256:" + strings.Repeat("f", 64), Init: true}}}
	require.NoError(t, st.Save(h.dataDir))
	require.NoError(t, h.run(t, testChain.Tip))
	assert.Equal(t, []string{"start v1.3.0 75"}, h.runs(t))
	_, err := os.Stat(filepath.Join(h.dataDir, HaltMarkerFile))
	assert.ErrorIs(t, err, os.ErrNotExist)
}

// A halt recorded for the release that ran then, and a release that meets
// the floor runs now (a rolling patch added meanwhile): it restarts, with
// no release to prepare and no switch to record.
func TestLiveHaltSameReleasePatched(t *testing.T) {
	chain := liveChain()
	chain.Halts[len(chain.Halts)-1].Floor = "v1.2.0"
	chain.Ranges = []fakeRange{{1, 30, []string{"v1.0.0"}}, {31, 60, []string{"v1.1.0", "v1.1.1"}}, {61, 0, []string{"v1.2.0"}}}
	h, rel := newLiveHarness(t, chain)
	writeHeight(h.dataDir, liveHalt)
	st := &State{Pending: &Pending{Height: liveHalt, Floor: "v1.2.0", Version: "v1.1.9", Ready: true, Confirmed: true}}
	require.NoError(t, st.Save(h.dataDir))
	h.cfg.HaltParams = func(context.Context) (HaltParams, error) { return HaltParams{Height: liveHalt, Floor: "v1.2.0"}, nil }
	require.NoError(t, h.run(t, chain.Tip))
	assert.Equal(t, []string{"start v1.2.0 75"}, h.runs(t))
	assert.Zero(t, rel.calls.Load())
	st = h.state(t)
	assert.Empty(t, st.Switches)
	assert.Nil(t, st.Switching)
	assert.Nil(t, st.Pending)
}

// A same-release halt confirmed, then passed while the supervisor was
// stopped: no release changed, so the node goes on.
func TestLiveConfirmedSameReleaseHaltPassed(t *testing.T) {
	chain := liveChain()
	chain.Halts[len(chain.Halts)-1].Floor = "v1.2.0"
	chain.Ranges = []fakeRange{{1, 30, []string{"v1.0.0"}}, {31, 60, []string{"v1.1.0", "v1.1.1"}}, {61, 0, []string{"v1.2.0"}}}
	h, _ := newLiveHarness(t, chain)
	writeHeight(h.dataDir, liveHalt+5)
	st := &State{Pending: &Pending{Height: liveHalt, Floor: "v1.2.0", Version: "v1.2.0", Ready: true, Confirmed: true}}
	require.NoError(t, st.Save(h.dataDir))
	h.cfg.HaltParams = func(context.Context) (HaltParams, error) { return HaltParams{Height: liveHalt, Floor: "v1.2.0"}, nil }
	require.NoError(t, h.run(t, chain.Tip))
	assert.Equal(t, []string{"start v1.2.0 80"}, h.runs(t))
	assert.Nil(t, h.state(t).Pending)
}

// The release check's sandbox is tested at start, before the halt and at
// each switch. A failure raises version-sandbox-failed and changes nothing
// else: the switches go on.
func TestVersionSandboxTestedAtStartHaltAndSwitch(t *testing.T) {
	chain := liveChain()
	chain.StayAt = liveHalt
	h, _ := newLiveHarness(t, chain)
	var calls atomic.Int32
	h.cfg.VersionSandboxCheck = func(context.Context) (bool, error) {
		calls.Add(1)
		return true, errors.New("landlock refused")
	}
	require.NoError(t, h.run(t, chain.Tip))

	assert.Equal(t, []string{"start v1.0.0 0", "start v1.1.1 30", "start v1.2.0 60", "start v1.3.0 75"}, h.runs(t), h.logs.String())
	logs := h.logs.String()
	failed := func(at string) int {
		return strings.Count(logs, `msg="the release check cannot run: every release will be refused until this is fixed" at=`+at+" ")
	}
	assert.Equal(t, 1, failed("start"), logs)
	assert.GreaterOrEqual(t, failed("halt"), 1, logs)
	// The ledger's halts at 30 and 60, and the live halt at 75.
	assert.Equal(t, 3, failed("switch"), logs)
	assert.NotContains(t, logs, "release check sandbox ready")
	assert.Equal(t, int32(failed("start")+failed("halt")+failed("switch")), calls.Load())
	// Raised once: a lasting failure is raised again every AlertRepeat.
	assert.Equal(t, 1, strings.Count(logs, "alert=version-sandbox-failed"), logs)
	assert.Contains(t, logs, "alert=version-sandbox-failed at=start")

	// Passing: the start logs the line a deployment's readiness check waits
	// for, and nothing is raised.
	h2, _ := newLiveHarness(t, chain)
	h2.cfg.VersionSandboxCheck = func(context.Context) (bool, error) { return true, nil }
	h2.cfg.VersionSandboxInfo = []any{"same_user", true}
	require.NoError(t, h2.run(t, chain.Tip))
	logs = h2.logs.String()
	assert.Equal(t, 1, strings.Count(logs, `msg="release check sandbox ready" same_user=true self_test_executed=true`), logs)
	assert.NotContains(t, logs, "version-sandbox-failed")
}
