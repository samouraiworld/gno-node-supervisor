package supervisor

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const switchChain = "test-switch"

// fakeSentry serves /status: version and height from report, called with
// the number of reads so far.
func fakeSentry(t *testing.T, report func(n int64) (network, version string, height int64, catchingUp bool)) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	var reads atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/status" {
			http.NotFound(w, r)
			return
		}
		network, version, height, catching := report(reads.Add(1))
		var body struct {
			Result struct {
				NodeInfo struct {
					Network string `json:"network"`
				} `json:"node_info"`
				BuildVersion string `json:"build_version"`
				SyncInfo     struct {
					Height     string `json:"latest_block_height"`
					CatchingUp bool   `json:"catching_up"`
				} `json:"sync_info"`
			} `json:"result"`
		}
		body.Result.NodeInfo.Network = network
		body.Result.BuildVersion = version
		body.Result.SyncInfo.Height = strconv.FormatInt(height, 10)
		body.Result.SyncInfo.CatchingUp = catching
		_ = json.NewEncoder(w).Encode(body)
	}))
	t.Cleanup(srv.Close)
	return srv, &reads
}

func TestReadSwitchNode(t *testing.T) {
	for _, tc := range []struct {
		name            string
		network, ver    string
		height          int64
		catching, ready bool
		state           string
	}{
		{"ready", switchChain, "v1.3.0", liveHalt, false, true, "ready"},
		{"ready while catching up: no peer at a halt", switchChain, "v1.3.0", liveHalt, true, true, "ready"},
		{"above the floor", switchChain, "v1.3.2", liveHalt + 3, false, true, "ready"},
		{"build metadata", switchChain, "v1.3.0+abc", liveHalt, false, true, "ready"},
		{"old release", switchChain, "v1.2.0", liveHalt, false, false, "below the floor"},
		{"below the halt", switchChain, "v1.3.0", liveHalt - 1, false, false, "below the halt"},
		{"other chain", "other", "v1.3.0", liveHalt, false, false, "not \"" + switchChain + "\""},
		{"no release tag", switchChain, "master.123", liveHalt, false, false, "not a release tag"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, _ := fakeSentry(t, func(int64) (string, string, int64, bool) { return tc.network, tc.ver, tc.height, tc.catching })
			n := readSwitchNode(context.Background(), srv.Client(), srv.URL+"/", switchChain)
			assert.Equal(t, tc.ready, n.ready(liveFloor, liveHalt), n.state(liveFloor, liveHalt))
			assert.Contains(t, n.state(liveFloor, liveHalt), tc.state)
		})
	}
	t.Run("unreachable, token in the path: not quoted", func(t *testing.T) {
		n := readSwitchNode(context.Background(), http.DefaultClient, "HTTP://127.0.0.1:1/SECRET", switchChain)
		require.Error(t, n.Err)
		assert.False(t, n.ready(liveFloor, liveHalt))
		assert.NotContains(t, n.state(liveFloor, liveHalt), "SECRET")
	})
}

// newSwitchHarness is a validator at the live halt of liveChain, waiting
// for one sentry.
func newSwitchHarness(t *testing.T, sentry *httptest.Server) *harness {
	t.Helper()
	chain := liveChain()
	chain.StayAt = liveHalt
	h, _ := newLiveHarness(t, chain)
	h.cfg.Role = RoleValidator
	h.cfg.ChainID = switchChain
	h.cfg.SwitchAfter = []string{sentry.URL}
	h.cfg.switchClient = sentry.Client()
	return h
}

// The validator stays stopped at the halt until its sentry runs the new
// release, then switches.
func TestLiveSwitchWaitsForSentries(t *testing.T) {
	srv, reads := fakeSentry(t, func(n int64) (string, string, int64, bool) {
		if n < 4 {
			return switchChain, "v1.2.0", liveHalt, false
		}
		return switchChain, liveFloor, liveHalt, true
	})
	h := newSwitchHarness(t, srv)
	h.cfg.SwitchWait = time.Minute
	require.NoError(t, h.run(t, liveChain().Tip))

	assert.Equal(t, []string{"start v1.0.0 0", "start v1.1.1 30", "start v1.2.0 60", "start v1.3.0 75"}, h.runs(t), h.logs.String())
	assert.GreaterOrEqual(t, reads.Load(), int64(4))
	logs := h.logs.String()
	assert.Equal(t, 1, strings.Count(logs, "alert=switch-waiting-sentries"), logs)
	assert.Contains(t, logs, "below the floor")
	assert.NotContains(t, logs, "alert=switch-sentry-timeout")
	// The switch is recorded only after the wait.
	assert.Less(t, strings.Index(logs, "alert=switch-waiting-sentries"), strings.Index(logs, "alert=switching"))
	assert.Len(t, h.state(t).Switches, 1)
}

// A sentry that never switches holds the validator for --switch-wait,
// then it switches all the same, with an alert.
func TestLiveSwitchSentryTimeout(t *testing.T) {
	srv, _ := fakeSentry(t, func(int64) (string, string, int64, bool) { return switchChain, "v1.2.0", liveHalt, false })
	h := newSwitchHarness(t, srv)
	h.cfg.SwitchWait = 100 * time.Millisecond
	require.NoError(t, h.run(t, liveChain().Tip))
	assert.Equal(t, "start v1.3.0 75", h.runs(t)[3], h.logs.String())
	assert.Contains(t, h.logs.String(), "alert=switch-sentry-timeout")
	assert.Len(t, h.state(t).Switches, 1)
}

// --switch-wait 0 waits with no limit: the node stays stopped at the halt.
func TestLiveSwitchWaitNoLimit(t *testing.T) {
	srv, reads := fakeSentry(t, func(int64) (string, string, int64, bool) { return switchChain, "v1.2.0", liveHalt, false })
	h := newSwitchHarness(t, srv)
	h.cfg.SwitchWait = 0
	require.NoError(t, h.runUntil(t, func() bool { return reads.Load() >= 20 }))
	assert.Equal(t, []string{"start v1.0.0 0", "start v1.1.1 30", "start v1.2.0 60"}, h.runs(t))
	st := h.state(t)
	assert.Nil(t, st.Switching)
	require.NotNil(t, st.Pending, "a restarted supervisor waits again")
	assert.True(t, st.Pending.Ready)
	assert.False(t, st.Pending.WaitSince.IsZero(), "the wait start is kept")

	// A supervisor restarted at the halt waits again, then switches.
	srv2, reads2 := fakeSentry(t, func(n int64) (string, string, int64, bool) {
		if n < 4 {
			return switchChain, "v1.2.0", liveHalt, false
		}
		return switchChain, liveFloor, liveHalt, false
	})
	h.cfg.SwitchAfter, h.cfg.switchClient = []string{srv2.URL}, srv2.Client()
	require.NoError(t, h.run(t, liveChain().Tip))
	assert.Equal(t, "start v1.3.0 75", h.runs(t)[3], h.logs.String())
	assert.GreaterOrEqual(t, reads2.Load(), int64(4))
	assert.Equal(t, 2, strings.Count(h.logs.String(), "alert=switch-waiting-sentries"))
}

// --switch-wait counts from the first wait at the halt, which the state file
// keeps: a supervisor restarted past it switches at once.
func TestLiveSwitchWaitSurvivesRestarts(t *testing.T) {
	srv, reads := fakeSentry(t, func(int64) (string, string, int64, bool) { return switchChain, "v1.2.0", liveHalt, false })
	h := newSwitchHarness(t, srv)
	h.cfg.SwitchWait = 0
	require.NoError(t, h.runUntil(t, func() bool { return reads.Load() >= 5 }))
	st := h.state(t)
	require.NotNil(t, st.Pending)
	st.Pending.WaitSince = time.Now().Add(-2 * time.Hour)
	require.NoError(t, st.Save(h.dataDir))
	h.cfg.SwitchWait = time.Hour
	require.NoError(t, h.run(t, liveChain().Tip))
	assert.Equal(t, "start v1.3.0 75", h.runs(t)[3], h.logs.String())
	assert.Contains(t, h.logs.String(), "alert=switch-sentry-timeout")
}

// A sentry that never answers cannot stretch --switch-wait: each read is
// bounded by what is left of it.
func TestLiveSwitchWaitBoundsReads(t *testing.T) {
	hang := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	t.Cleanup(hang.Close)
	h := newSwitchHarness(t, hang)
	h.cfg.switchClient = &http.Client{} // no timeout of its own
	h.cfg.SwitchWait = 300 * time.Millisecond
	t0 := time.Now()
	require.NoError(t, h.run(t, liveChain().Tip))
	assert.Equal(t, "start v1.3.0 75", h.runs(t)[3], h.logs.String())
	assert.Contains(t, h.logs.String(), "alert=switch-sentry-timeout")
	assert.Less(t, time.Since(t0), 20*time.Second)
}

// newRuns counts the starts of the live halt's release.
func newRuns(h *harness) int {
	b, _ := os.ReadFile(filepath.Join(h.dataDir, "runs.log"))
	return strings.Count(string(b), "start "+liveFloor)
}

// A hold set while a validator waits for its sentries is confirmed at the
// next poll, not at the end of the wait: no switch is recorded under it. Once
// it is lifted, the validator waits for its sentries again.
func TestLiveSwitchHoldDuringWait(t *testing.T) {
	var ready atomic.Bool
	srv, reads := fakeSentry(t, func(int64) (string, string, int64, bool) {
		if ready.Load() {
			return switchChain, liveFloor, liveHalt, false
		}
		return switchChain, "v1.2.0", liveHalt, false
	})
	h := newSwitchHarness(t, srv)
	h.cfg.SwitchWait = 0 // no limit: the hold is never confirmed by the end of the wait
	var setAt, heldAt time.Time
	lifted := false
	var liftReads int64
	require.NoError(t, h.runUntil(t, func() bool {
		switch {
		case setAt.IsZero():
			if reads.Load() >= 3 {
				_, err := WriteHold(h.dataDir, Hold{Reason: "failover", At: time.Now()})
				require.NoError(t, err)
				setAt = time.Now()
			}
		case heldAt.IsZero():
			if strings.Contains(h.logs.String(), "alert=operator-hold reason=failover") {
				heldAt = time.Now()
				ready.Store(true) // the sentries switch under the hold
				time.Sleep(200 * time.Millisecond)
				require.NotContains(t, h.logs.String(), "alert=switching")
				require.Zero(t, newRuns(h), "started under the hold")
				liftReads = reads.Load()
				_, err := RemoveHold(h.dataDir)
				require.NoError(t, err)
				lifted = true
				return false
			}
			require.Less(t, time.Since(setAt), 5*time.Second, "the hold is not confirmed during the wait\n%s", h.logs.String())
		}
		return lifted && readHeight(h.dataDir) >= liveChain().Tip
	}))
	assert.Greater(t, reads.Load(), liftReads, "the sentries are read again after the hold")
	assert.Equal(t, "start v1.3.0 75", h.runs(t)[3], h.logs.String())
	assert.Len(t, h.state(t).Switches, 1)
}

// A sentry that does not answer does not delay the hold: it cuts the read.
func TestLiveSwitchHoldCutsAReadInProgress(t *testing.T) {
	var reads atomic.Int64
	hang := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reads.Add(1)
		<-r.Context().Done()
	}))
	t.Cleanup(hang.Close)
	h := newSwitchHarness(t, hang)
	h.cfg.switchClient = &http.Client{} // no timeout of its own
	h.cfg.SwitchWait = 0
	var setAt time.Time
	require.NoError(t, h.runUntil(t, func() bool {
		if setAt.IsZero() {
			if reads.Load() > 0 {
				_, err := WriteHold(h.dataDir, Hold{At: time.Now()})
				require.NoError(t, err)
				setAt = time.Now()
			}
			return false
		}
		require.Less(t, time.Since(setAt), 5*time.Second, "the hold waits for the read\n%s", h.logs.String())
		return strings.Contains(h.logs.String(), "alert=operator-hold")
	}))
	assert.NotContains(t, h.logs.String(), "alert=switching")
}

// A hold set just as the last sentry becomes ready is confirmed before the
// switch is recorded.
func TestLiveSwitchHoldAsTheSentriesAreReady(t *testing.T) {
	var h *harness
	srv, _ := fakeSentry(t, func(n int64) (string, string, int64, bool) {
		if n == 1 {
			_, err := WriteHold(h.dataDir, Hold{At: time.Now()})
			assert.NoError(t, err)
		}
		return switchChain, liveFloor, liveHalt, false
	})
	h = newSwitchHarness(t, srv)
	h.cfg.SwitchWait = time.Minute
	lifted := false
	require.NoError(t, h.runUntil(t, func() bool {
		if !lifted && strings.Contains(h.logs.String(), "alert=operator-hold") {
			assert.NotContains(t, h.logs.String(), "alert=switching")
			assert.Nil(t, h.state(t).Switching)
			_, err := RemoveHold(h.dataDir)
			require.NoError(t, err)
			lifted = true
		}
		return readHeight(h.dataDir) >= liveChain().Tip
	}))
	assert.True(t, lifted)
	assert.Equal(t, "start v1.3.0 75", h.runs(t)[3], h.logs.String())
}

// No switch is recorded under a hold set after the wait, during the last
// checks: the sentries are waited for again after it.
func TestLiveSwitchHoldDuringTheLastChecks(t *testing.T) {
	srv, reads := fakeSentry(t, func(int64) (string, string, int64, bool) { return switchChain, liveFloor, liveHalt, false })
	h := newSwitchHarness(t, srv)
	h.cfg.SwitchWait = time.Minute
	set := false
	h.cfg.CheckConfig = func() error {
		if reads.Load() > 0 && !set {
			set = true
			_, err := WriteHold(h.dataDir, Hold{At: time.Now()})
			return err
		}
		return nil
	}
	lifted := false
	require.NoError(t, h.runUntil(t, func() bool {
		if !lifted && strings.Contains(h.logs.String(), "alert=operator-hold") {
			assert.Nil(t, h.state(t).Switching)
			assert.NotNil(t, h.state(t).Pending)
			_, err := LiftHold(h.dataDir)
			require.NoError(t, err)
			lifted = true
		}
		return readHeight(h.dataDir) >= liveChain().Tip
	}))
	assert.True(t, lifted)
	assert.GreaterOrEqual(t, reads.Load(), int64(2), "waited again")
	assert.Equal(t, 1, newRuns(h))
}

// A state file that cannot be written as the hold arrives does not keep the
// supervisor from confirming it.
func TestLiveSwitchHoldStateFileNotWritable(t *testing.T) {
	srv, reads := fakeSentry(t, func(int64) (string, string, int64, bool) { return switchChain, "v1.2.0", liveHalt, false })
	h := newSwitchHarness(t, srv)
	h.cfg.SwitchWait = 0
	set := false
	require.NoError(t, h.runUntil(t, func() bool {
		if !set && reads.Load() >= 3 {
			// A directory in the way of the file the state is written to first.
			require.NoError(t, os.Mkdir(filepath.Join(h.dataDir, StateFile+".tmp"), 0o700))
			_, err := WriteHold(h.dataDir, Hold{At: time.Now()})
			require.NoError(t, err)
			set = true
		}
		return strings.Contains(h.logs.String(), "alert=operator-hold")
	}), h.logs.String())
	assert.Contains(t, h.logs.String(), "could not reset the wait")
	assert.NotContains(t, h.logs.String(), "alert=switching")
}

// The time on hold does not count in --switch-wait: a hold longer than it
// does not let the validator start before its sentries. A full wait starts
// once the hold is lifted.
func TestLiveSwitchHoldRestartsTheWait(t *testing.T) {
	const wait = 700 * time.Millisecond
	old := func(int64) (string, string, int64, bool) { return switchChain, "v1.2.0", liveHalt, false }
	// lift removes the hold once it outlasted the wait, then follows the
	// node to the tip and returns how long the switch took after it.
	follow := func(t *testing.T, h *harness, set func() bool) time.Duration {
		t.Helper()
		isSet := false
		var heldAt, liftedAt, switchedAt time.Time
		require.NoError(t, h.runUntil(t, func() bool {
			logs := h.logs.String()
			switch {
			case !isSet:
				isSet = set()
			case heldAt.IsZero():
				if strings.Contains(logs, "alert=operator-hold") {
					heldAt = time.Now()
				}
			case liftedAt.IsZero():
				if time.Since(heldAt) > 2*wait {
					require.NotContains(t, logs, "alert=switching")
					require.NotContains(t, logs, "alert=switch-sentry-timeout")
					_, err := RemoveHold(h.dataDir)
					require.NoError(t, err)
					liftedAt = time.Now()
				}
			case switchedAt.IsZero():
				if strings.Contains(logs, "alert=switching") {
					switchedAt = time.Now()
				}
			}
			return !switchedAt.IsZero() && readHeight(h.dataDir) >= liveChain().Tip
		}))
		assert.Contains(t, h.logs.String(), "alert=switch-sentry-timeout")
		assert.Equal(t, 1, newRuns(h))
		return switchedAt.Sub(liftedAt)
	}
	t.Run("held during the wait", func(t *testing.T) {
		srv, reads := fakeSentry(t, old)
		h := newSwitchHarness(t, srv)
		h.cfg.SwitchWait = wait
		took := follow(t, h, func() bool {
			if reads.Load() == 0 {
				return false
			}
			_, err := WriteHold(h.dataDir, Hold{At: time.Now()})
			require.NoError(t, err)
			return true
		})
		assert.GreaterOrEqual(t, took, wait*9/10)
	})
	t.Run("supervisor started under the hold", func(t *testing.T) {
		srv, _ := fakeSentry(t, old)
		h := newSwitchHarness(t, srv)
		writeHeight(h.dataDir, liveHalt)
		require.NoError(t, (&State{Pending: &Pending{Height: liveHalt, Floor: liveFloor, Confirmed: true,
			WaitSince: time.Now().Add(-time.Hour)}}).Save(h.dataDir))
		h.cfg.SwitchWait = wait
		_, err := WriteHold(h.dataDir, Hold{At: time.Now()})
		require.NoError(t, err)
		took := follow(t, h, func() bool { return true })
		assert.GreaterOrEqual(t, took, wait*9/10)
	})
}

// The same for a hold no supervisor saw: set and lifted while none ran, or
// lifted as one started, which has the data directory lock already but has not
// read the hold yet.
func TestLiveSwitchHoldNoSupervisorSaw(t *testing.T) {
	for name, starting := range map[string]bool{"down": false, "starting": true} {
		t.Run(name, func(t *testing.T) {
			const wait = 700 * time.Millisecond
			srv, _ := fakeSentry(t, func(int64) (string, string, int64, bool) { return switchChain, "v1.2.0", liveHalt, false })
			h := newSwitchHarness(t, srv)
			h.cfg.SwitchWait = wait
			writeHeight(h.dataDir, liveHalt)
			require.NoError(t, (&State{Pending: &Pending{Height: liveHalt, Floor: liveFloor, Confirmed: true,
				WaitSince: time.Now().Add(-time.Hour)}}).Save(h.dataDir))
			_, err := WriteHold(h.dataDir, Hold{At: time.Now()})
			require.NoError(t, err)
			if starting {
				lock, err := Lock(h.dataDir)
				require.NoError(t, err)
				defer lock.Close()
			}
			t0 := time.Now()
			lifted, err := LiftHold(h.dataDir)
			require.NoError(t, err)
			require.True(t, lifted)
			require.NoError(t, h.runUntil(t, func() bool { return strings.Contains(h.logs.String(), "alert=switching") }))
			assert.GreaterOrEqual(t, time.Since(t0), wait*9/10)
		})
	}
}

// A hold shorter than a poll of the supervisor that waits restarts the wait
// too.
func TestLiveSwitchHoldShorterThanAPoll(t *testing.T) {
	const wait = time.Second
	srv, reads := fakeSentry(t, func(int64) (string, string, int64, bool) { return switchChain, "v1.2.0", liveHalt, false })
	h := newSwitchHarness(t, srv)
	h.cfg.SwitchWait = wait
	h.cfg.PollInterval = 100 * time.Millisecond
	var liftedAt time.Time
	require.NoError(t, h.runUntil(t, func() bool {
		if liftedAt.IsZero() && reads.Load() >= 5 {
			_, err := WriteHold(h.dataDir, Hold{At: time.Now()})
			require.NoError(t, err)
			liftedAt = time.Now()
			_, err = LiftHold(h.dataDir)
			require.NoError(t, err)
		}
		return strings.Contains(h.logs.String(), "alert=switching")
	}))
	require.False(t, liftedAt.IsZero())
	assert.GreaterOrEqual(t, time.Since(liftedAt), wait*9/10)
}

func TestLiftHold(t *testing.T) {
	dir := t.TempDir()
	lifted, err := LiftHold(dir)
	require.NoError(t, err)
	assert.False(t, lifted)
	assert.True(t, holdLiftedAt(dir).IsZero(), "no hold: nothing recorded")

	// Whatever the state file is worth, and a second time.
	require.NoError(t, os.WriteFile(filepath.Join(dir, StateFile), []byte("garbage"), 0o600))
	var last time.Time
	for range 2 {
		_, err = WriteHold(dir, Hold{At: time.Now()})
		require.NoError(t, err)
		lifted, err = LiftHold(dir)
		require.NoError(t, err)
		assert.True(t, lifted)
		h, err := ReadHold(dir)
		require.NoError(t, err)
		assert.Nil(t, h)
		at := holdLiftedAt(dir)
		assert.True(t, at.After(last))
		assert.WithinDuration(t, time.Now(), at, 5*time.Second)
		last = at
		time.Sleep(20 * time.Millisecond)
	}
}

// A hold is confirmed in the other waits at the halt too: for a release that
// is not ready, or not approved. A wait for the sentries an earlier run
// started does not run out meanwhile.
func TestLiveSwitchHoldWhileTheReleaseIsNotReady(t *testing.T) {
	const wait = 700 * time.Millisecond
	srv, _ := fakeSentry(t, func(int64) (string, string, int64, bool) { return switchChain, "v1.2.0", liveHalt, false })
	chain := liveChain()
	chain.StayAt = liveHalt
	h, rel := newLiveHarness(t, chain)
	h.cfg.Role, h.cfg.ChainID = RoleValidator, switchChain
	h.cfg.SwitchAfter, h.cfg.switchClient = []string{srv.URL}, srv.Client()
	h.cfg.SwitchWait = wait
	h.cfg.BackoffMin, h.cfg.BackoffMax = time.Hour, time.Hour // the hold cuts the pause between two tries
	rel.err = errors.New("the registry is down")
	writeHeight(h.dataDir, liveHalt)
	require.NoError(t, (&State{Pending: &Pending{Height: liveHalt, Floor: liveFloor, Confirmed: true,
		WaitSince: time.Now()}}).Save(h.dataDir))
	var setAt, heldAt, liftedAt time.Time
	require.NoError(t, h.runUntil(t, func() bool {
		logs := h.logs.String()
		switch {
		case setAt.IsZero():
			if strings.Contains(logs, "alert=halt-not-ready") {
				_, err := WriteHold(h.dataDir, Hold{At: time.Now()})
				require.NoError(t, err)
				setAt = time.Now()
			}
		case heldAt.IsZero():
			if strings.Contains(logs, "alert=operator-hold") {
				heldAt = time.Now()
				break
			}
			require.Less(t, time.Since(setAt), 5*time.Second, "the hold is not confirmed\n%s", logs)
		case liftedAt.IsZero():
			if time.Since(heldAt) > 2*wait {
				rel.mu.Lock()
				rel.err = nil
				rel.mu.Unlock()
				_, err := RemoveHold(h.dataDir)
				require.NoError(t, err)
				liftedAt = time.Now()
			}
		}
		return strings.Contains(logs, "alert=switching")
	}))
	require.False(t, liftedAt.IsZero(), "switched under the hold")
	assert.GreaterOrEqual(t, time.Since(liftedAt), wait*9/10)
}

// A sentry, and a validator in prepare-only mode (the operator's switch is
// the go-ahead), do not wait.
func TestLiveSwitchAfterOnlyAutomaticValidator(t *testing.T) {
	never := func(int64) (string, string, int64, bool) { return switchChain, "v1.2.0", liveHalt, false }
	t.Run("sentry", func(t *testing.T) {
		srv, reads := fakeSentry(t, never)
		h := newSwitchHarness(t, srv)
		h.cfg.Role = RoleSentry
		h.cfg.SwitchWait = time.Hour
		require.NoError(t, h.run(t, liveChain().Tip))
		assert.Equal(t, "start v1.3.0 75", h.runs(t)[3])
		assert.Zero(t, reads.Load())
	})
	t.Run("prepare-only", func(t *testing.T) {
		srv, reads := fakeSentry(t, never)
		h := newSwitchHarness(t, srv)
		h.cfg.PrepareOnly = true
		h.cfg.SwitchWait = time.Hour
		require.ErrorIs(t, h.run(t, liveChain().Tip), ErrStopped)
		st := h.state(t)
		st.Pending.Approved, st.Stopped = true, nil
		require.NoError(t, st.Save(h.dataDir))
		require.NoError(t, h.run(t, liveChain().Tip))
		assert.Equal(t, "start v1.3.0 75", h.runs(t)[3])
		assert.Zero(t, reads.Load())
	})
}

// fakeSigner reports an external signer (or not), a local key path and a
// tmkms socket.
func fakeSigner(external bool, key, socket string) func() (SignerInfo, error) {
	return func() (SignerInfo, error) { return SignerInfo{External: external, LocalKey: key, Socket: socket}, nil }
}

func TestLiveSwitchSignerCheck(t *testing.T) {
	// newNode is a node at the live halt of liveChain, with no --role: an
	// external signer makes it a validator to the check. at: where it
	// starts (0: genesis).
	newNode := func(t *testing.T, at int64) *harness {
		t.Helper()
		chain := liveChain()
		chain.StayAt = liveHalt
		h, _ := newLiveHarness(t, chain)
		if at > 0 {
			writeHeight(h.dataDir, at)
		}
		return h
	}
	keyFile := func(t *testing.T, h *harness) string {
		t.Helper()
		key := filepath.Join(h.dataDir, defaultKeyFile)
		require.NoError(t, os.MkdirAll(filepath.Dir(key), 0o700))
		require.NoError(t, os.WriteFile(key, []byte("{}"), 0o600))
		return key
	}
	refused := func(t *testing.T, h *harness, reason string, height int64) {
		t.Helper()
		st := h.state(t)
		require.NotNil(t, st.Stopped, h.logs.String())
		assert.Equal(t, reason, st.Stopped.Reason)
		assert.Equal(t, height, st.Stopped.Height)
		assert.Contains(t, h.logs.String(), "alert="+reason)
	}

	t.Run("external signer, no key file: every release starts, recorded", func(t *testing.T) {
		h := newNode(t, 0)
		h.cfg.Signer = fakeSigner(true, filepath.Join(h.dataDir, defaultKeyFile), "")
		require.NoError(t, h.run(t, liveChain().Tip))
		assert.Equal(t, []string{"start v1.0.0 0", "start v1.1.1 30", "start v1.2.0 60", "start v1.3.0 75"}, h.runs(t))
		assert.True(t, h.state(t).ExternalSigner)
	})
	t.Run("key file: the first start runs, alerted; a ledger release is refused, also after resume", func(t *testing.T) {
		h := newNode(t, 0)
		h.cfg.Signer = fakeSigner(true, keyFile(t, h), "")
		require.ErrorIs(t, h.run(t, liveChain().Tip), ErrStopped)
		assert.Equal(t, []string{"start v1.0.0 0"}, h.runs(t))
		assert.Contains(t, h.logs.String(), "alert=signer-refusal-ahead")
		refused(t, h, StopSwitchRefusedKeyFile, 30)
		assert.Equal(t, "v1.0.0", h.state(t).LastStarted)

		// gnosupervisor resume, key file still there: refused again.
		st := h.state(t)
		st.Stopped = nil
		require.NoError(t, st.Save(h.dataDir))
		require.ErrorIs(t, h.run(t, liveChain().Tip), ErrStopped)
		assert.Equal(t, []string{"start v1.0.0 0"}, h.runs(t))
		refused(t, h, StopSwitchRefusedKeyFile, 30)
	})
	t.Run("key file: refused before the wait for the sentries", func(t *testing.T) {
		srv, reads := fakeSentry(t, func(int64) (string, string, int64, bool) { return switchChain, "v1.2.0", liveHalt, false })
		h := newSwitchHarness(t, srv)
		writeHeight(h.dataDir, 70)
		h.cfg.SwitchWait = time.Hour
		h.cfg.Signer = fakeSigner(true, keyFile(t, h), "")
		require.ErrorIs(t, h.run(t, liveChain().Tip), ErrStopped)
		refused(t, h, StopSwitchRefusedKeyFile, liveHalt)
		assert.Zero(t, reads.Load())
	})
	t.Run("key file: the live switch is refused before it is recorded", func(t *testing.T) {
		h := newNode(t, 70)
		h.cfg.Signer = fakeSigner(true, keyFile(t, h), "")
		require.ErrorIs(t, h.run(t, liveChain().Tip), ErrStopped)
		assert.Equal(t, []string{"start v1.2.0 70"}, h.runs(t))
		refused(t, h, StopSwitchRefusedKeyFile, liveHalt)
		assert.Nil(t, h.state(t).Switching)
	})
	t.Run("default key file beside another local_signer", func(t *testing.T) {
		h := newNode(t, 70)
		keyFile(t, h)
		h.cfg.Signer = fakeSigner(true, filepath.Join(h.dataDir, "secrets", "other.json"), "")
		require.ErrorIs(t, h.run(t, liveChain().Tip), ErrStopped)
		refused(t, h, StopSwitchRefusedKeyFile, liveHalt)
	})
	t.Run("dangling symlink as key file", func(t *testing.T) {
		h := newNode(t, 70)
		key := filepath.Join(h.dataDir, "pv.json")
		require.NoError(t, os.Symlink(filepath.Join(h.dataDir, "missing"), key))
		h.cfg.Signer = fakeSigner(true, key, "")
		require.ErrorIs(t, h.run(t, liveChain().Tip), ErrStopped)
		refused(t, h, StopSwitchRefusedKeyFile, liveHalt)
	})
	t.Run("key file back after the switch was recorded: refused at the start", func(t *testing.T) {
		h := newNode(t, liveHalt)
		st := &State{ExternalSigner: true, Switching: &Switch{Height: liveHalt, From: "v1.2.0", Version: liveFloor,
			Image: "ghcr.io/gnolang/gno/gnoland", Digest: "sha256:" + strings.Repeat("f", 64)}}
		require.NoError(t, st.Save(h.dataDir))
		h.cfg.Signer = fakeSigner(true, keyFile(t, h), "")
		require.ErrorIs(t, h.run(t, liveChain().Tip), ErrStopped)
		_, err := os.Stat(filepath.Join(h.dataDir, "runs.log"))
		assert.ErrorIs(t, err, os.ErrNotExist, "gnoland never started")
		refused(t, h, StopSwitchRefusedKeyFile, liveHalt)
	})
	t.Run("external signer gone: refused at any start", func(t *testing.T) {
		h := newNode(t, 70)
		require.NoError(t, (&State{ExternalSigner: true, LastStarted: "v1.2.0"}).Save(h.dataDir))
		h.cfg.Signer = fakeSigner(false, filepath.Join(h.dataDir, "nokey"), "")
		require.ErrorIs(t, h.run(t, liveChain().Tip), ErrStopped)
		_, err := os.Stat(filepath.Join(h.dataDir, "runs.log"))
		assert.ErrorIs(t, err, os.ErrNotExist, "gnoland never started")
		refused(t, h, StopSwitchRefusedSigner, 70)
	})
	t.Run("local signer from the start: switches", func(t *testing.T) {
		h := newNode(t, 0)
		h.cfg.Signer = fakeSigner(false, keyFile(t, h), "")
		require.NoError(t, h.run(t, liveChain().Tip))
		assert.Equal(t, "start v1.3.0 75", h.runs(t)[3])
	})
	t.Run("prepare-only: the operator decides, nothing refused", func(t *testing.T) {
		h := newNode(t, 70)
		h.cfg.PrepareOnly = true
		h.cfg.Signer = fakeSigner(true, keyFile(t, h), "")
		require.ErrorIs(t, h.run(t, liveChain().Tip), ErrStopped)
		st := h.state(t)
		require.Equal(t, StopHaltReadyManual, st.Stopped.Reason)
		st.Pending.Approved, st.Stopped = true, nil
		require.NoError(t, st.Save(h.dataDir))
		require.NoError(t, h.run(t, liveChain().Tip))
		assert.Equal(t, "start v1.3.0 75", h.runs(t)[1])
	})
	// v1.2.0, the release of the ledger at 70, as a patch of v1.2.0-rc.
	for name, p := range map[string]PatchState{
		"being applied":         {Version: "v1.2.0", Applying: true, AppliedAt: time.Now()},
		"applying, out of date": {Version: "v1.2.0", Applying: true, AppliedAt: time.Now().Add(-2 * patchApplyBound)},
		"applying expired":      {Version: "v1.2.0", AppliedAt: time.Now().Add(-2 * patchApplyBound)},
	} {
		t.Run("prepare-only, patch "+name+": refused, no operator starts it", func(t *testing.T) {
			h := newNode(t, 70)
			h.cfg.PrepareOnly = true
			h.cfg.Signer = fakeSigner(true, keyFile(t, h), "")
			require.NoError(t, (&State{ExternalSigner: true, LastStarted: "v1.2.0-rc", Patch: &p}).Save(h.dataDir))
			require.ErrorIs(t, h.run(t, liveChain().Tip), ErrStopped)
			assert.NoFileExists(t, filepath.Join(h.dataDir, "runs.log"), "gnoland never started")
			refused(t, h, StopSwitchRefusedKeyFile, 70)
		})
	}
	t.Run("prepare-only, patch started before: a restart is not refused", func(t *testing.T) {
		h := newNode(t, 70)
		h.cfg.PrepareOnly = true
		h.cfg.Signer = fakeSigner(true, keyFile(t, h), "")
		require.NoError(t, (&State{ExternalSigner: true, LastStarted: "v1.2.0",
			Patch: &PatchState{Version: "v1.2.0", AppliedAt: time.Now()}}).Save(h.dataDir))
		require.ErrorIs(t, h.run(t, liveChain().Tip), ErrStopped)
		assert.Equal(t, []string{"start v1.2.0 70"}, h.runs(t))
		assert.Equal(t, StopHaltReadyManual, h.state(t).Stopped.Reason)
	})
	t.Run("stale tmkms socket removed before the start", func(t *testing.T) {
		h := newNode(t, 70)
		sock := filepath.Join(shortSocketDir(t), "pv.sock")
		ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: sock, Net: "unix"})
		require.NoError(t, err)
		ln.SetUnlinkOnClose(false)
		require.NoError(t, ln.Close())
		h.cfg.Signer = fakeSigner(true, filepath.Join(h.dataDir, defaultKeyFile), sock)
		require.NoError(t, h.run(t, liveChain().Tip))
		_, err = os.Lstat(sock)
		assert.ErrorIs(t, err, os.ErrNotExist)
		assert.Contains(t, h.logs.String(), "removed a stale signer socket")
	})
}

func TestOperatorDecides(t *testing.T) {
	expired := &PatchState{Version: "v1.2.1", AppliedAt: time.Now().Add(-2 * patchApplyBound)}
	for name, tc := range map[string]struct {
		automatic bool // no --prepare-only
		st        State
		want      bool
	}{
		"automatic mode":                       {automatic: true},
		"no patch":                             {want: true},
		"patch of another release":             {st: State{Patch: &PatchState{Version: "v1.2.2"}}, want: true},
		"patch being applied":                  {st: State{Patch: &PatchState{Version: "v1.2.1", Applying: true}}},
		"expired patch, never started":         {st: State{LastStarted: "v1.2.0", Patch: expired}},
		"expired patch, started":               {st: State{LastStarted: "v1.2.1", Patch: expired}, want: true},
		"expired patch, switch to it":          {st: State{Patch: expired, Switching: &Switch{Version: "v1.2.1"}}, want: true},
		"expired patch, switch to another one": {st: State{Patch: expired, Switching: &Switch{Version: "v1.2.0"}}},
	} {
		t.Run(name, func(t *testing.T) {
			l := &live{c: &Config{PrepareOnly: !tc.automatic}, st: &tc.st}
			assert.Equal(t, tc.want, l.operatorDecides("v1.2.1"))
		})
	}
}

// shortSocketDir is a directory whose paths fit a unix socket address.
func shortSocketDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "gs")
	require.NoError(t, err)
	t.Cleanup(func() { os.RemoveAll(dir) })
	return dir
}

func TestRemoveStaleSocket(t *testing.T) {
	c := &Config{Log: slogTo(&syncBuffer{})}
	t.Run("stale: removed", func(t *testing.T) {
		path := filepath.Join(shortSocketDir(t), "pv.sock")
		ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
		require.NoError(t, err)
		ln.SetUnlinkOnClose(false)
		require.NoError(t, ln.Close())
		_, err = os.Lstat(path)
		require.NoError(t, err, "a closed listener left its socket, as a SIGKILL does")
		removeStaleSocket(c, path)
		_, err = os.Lstat(path)
		assert.ErrorIs(t, err, os.ErrNotExist)
	})
	t.Run("listening: kept", func(t *testing.T) {
		path := filepath.Join(shortSocketDir(t), "pv.sock")
		ln, err := net.Listen("unix", path)
		require.NoError(t, err)
		defer ln.Close()
		go func() {
			for {
				conn, err := ln.Accept()
				if err != nil {
					return
				}
				conn.Close()
			}
		}()
		removeStaleSocket(c, path)
		_, err = os.Lstat(path)
		assert.NoError(t, err)
	})
	t.Run("regular file: kept", func(t *testing.T) {
		path := filepath.Join(shortSocketDir(t), "pv.sock")
		require.NoError(t, os.WriteFile(path, nil, 0o600))
		removeStaleSocket(c, path)
		_, err := os.Lstat(path)
		assert.NoError(t, err)
	})
}

func TestNodeSigner(t *testing.T) {
	for _, tc := range []struct {
		name, toml string
		want       SignerInfo
	}{
		{"local", "", SignerInfo{}},
		{"tmkms unix", "[consensus.priv_validator.tmkms_listener]\nlisten_addr = \"unix:///run/gnoland/privval.sock\"\nchain_id = \"test\"\n",
			SignerInfo{External: true, Socket: "/run/gnoland/privval.sock"}},
		{"tmkms tcp", "[consensus.priv_validator.tmkms_listener]\nlisten_addr = \"tcp://127.0.0.1:26659\"\nchain_id = \"test\"\nallowed_kms_pubkeys = [\"" + strings.Repeat("ab", 32) + "\"]\n",
			SignerInfo{External: true}},
		{"gnokms", "[consensus.priv_validator.remote_signer]\nserver_address = \"tcp://127.0.0.1:26659\"\n",
			SignerInfo{External: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			require.NoError(t, os.MkdirAll(filepath.Join(dir, "config"), 0o700))
			require.NoError(t, os.WriteFile(filepath.Join(dir, "config", "config.toml"), []byte("db_backend = \"pebbledb\"\n"+tc.toml), 0o600))
			n, err := OpenNode(dir)
			require.NoError(t, err)
			got := n.Signer()
			assert.Equal(t, tc.want.External, got.External)
			assert.Equal(t, tc.want.Socket, got.Socket)
			assert.Equal(t, filepath.Join(dir, "secrets", "priv_validator_key.json"), got.LocalKey)
		})
	}
}
