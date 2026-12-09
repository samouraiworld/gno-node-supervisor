package supervisor

import (
	"context"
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
	mu    sync.Mutex
	err   error
	calls atomic.Int64
}

func (f *fakeReleases) Resolve(_ context.Context, floor, _ string) (Release, error) {
	f.calls.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return Release{}, f.err
	}
	return Release{Version: floor, Image: "ghcr.io/gnolang/gno/gnoland", Digest: "sha256:" + strings.Repeat("f", 64), Bundle: []byte("{}")}, nil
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
	assert.Equal(t, []string{"start v1.0.0 0", "start v1.1.1 30", "start v1.2.0 60", "start v1.3.0 75"}, h.runs(t), h.logs.String())
	assert.Len(t, h.state(t).Switches, 1)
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
			assert.Equal(t, []string{"start v1.0.0 0", "start v1.1.1 30", "start v1.2.0 60"}, h.runs(t))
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
			assert.Equal(t, "start v1.3.0 75", h.runs(t)[3])
		})
	}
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
		assert.Equal(t, []string{"start v1.2.0 70", "start v1.3.0 75"}, h.runs(t))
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
