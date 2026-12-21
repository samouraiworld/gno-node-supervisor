package supervisor

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestHoldFile(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	h, err := ReadHold(dir)
	require.NoError(t, err)
	assert.Nil(t, h)

	at := time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC)
	old, err := WriteHold(dir, Hold{Reason: "failover", At: at})
	require.NoError(t, err)
	assert.Nil(t, old)
	fi, err := os.Stat(filepath.Join(dir, HoldFile))
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), fi.Mode().Perm())

	// A hold set already is kept, with its reason.
	old, err = WriteHold(dir, Hold{Reason: "other", At: at.Add(time.Hour)})
	require.NoError(t, err)
	require.NotNil(t, old)
	assert.Equal(t, "failover", old.Reason)
	h, err = ReadHold(dir)
	require.NoError(t, err)
	assert.Equal(t, Hold{Reason: "failover", At: at}, *h)

	removed, err := RemoveHold(dir)
	require.NoError(t, err)
	assert.True(t, removed)
	removed, err = RemoveHold(dir)
	require.NoError(t, err)
	assert.False(t, removed)
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	assert.Empty(t, entries, "no temporary file left")

	// A hold file that cannot be parsed or trusted holds all the same.
	for name, mode := range map[string]os.FileMode{"garbage": 0o600, "group-writable": 0o620} {
		path := filepath.Join(dir, HoldFile)
		require.NoError(t, os.WriteFile(path, []byte("garbage"), mode))
		require.NoError(t, os.Chmod(path, mode))
		h, err = ReadHold(dir)
		assert.NotNil(t, h, name)
		assert.Error(t, err, name)
		require.NoError(t, os.Remove(path))
	}
}

// A hold set before the supervisor starts (after a reboot, say) keeps
// gnoland stopped; lifted, the node starts from the data directory.
func TestHoldAtStartRunsNoGnoland(t *testing.T) {
	h := newHarness(t, testChain)
	h.cfg.PollInterval = 10 * time.Millisecond
	_, err := WriteHold(h.dataDir, Hold{Reason: "failover", At: time.Now()})
	require.NoError(t, err)
	go func() {
		time.Sleep(500 * time.Millisecond)
		if _, err := os.Stat(filepath.Join(h.dataDir, "runs.log")); err == nil {
			t.Errorf("gnoland started under the hold")
		}
		_, _ = RemoveHold(h.dataDir)
	}()
	require.NoError(t, h.run(t, testChain.Tip))
	logs := h.logs.String()
	assert.Contains(t, logs, "alert=operator-hold reason=failover")
	assert.Contains(t, logs, "operator hold lifted; starting gnoland again")
	assert.Equal(t, []string{"start v1.0.0 0", "start v1.1.1 30", "start v1.2.0 60"}, h.runs(t))
}

// A hold set while gnoland runs stops it at the next poll; the supervisor
// keeps running, starts no gnoland, and starts it again once lifted.
func TestHoldStopsARunningNode(t *testing.T) {
	h := newHarness(t, testChain)
	h.cfg.PollInterval = 10 * time.Millisecond
	starts := func() int {
		b, _ := os.ReadFile(filepath.Join(h.dataDir, "runs.log"))
		return strings.Count(string(b), "start v1.2.0")
	}
	held, lifted := false, false
	err := h.runUntil(t, func() bool {
		switch {
		case !held && readHeight(h.dataDir) >= testChain.Tip:
			_, err := WriteHold(h.dataDir, Hold{Reason: "failover", At: time.Now()})
			require.NoError(t, err)
			held = true
		case held && !lifted && strings.Contains(h.logs.String(), "gnoland stopped for the operator's hold"):
			// Stays stopped: no start for a while.
			time.Sleep(300 * time.Millisecond)
			require.Equal(t, 1, starts(), "started under the hold: %v\n%s", h.runs(t), h.logs.String())
			_, err := RemoveHold(h.dataDir)
			require.NoError(t, err)
			lifted = true
		case lifted && starts() == 2:
			return true
		}
		return false
	})
	require.NoError(t, err)
	logs := h.logs.String()
	assert.Contains(t, logs, "operator hold set; stopping gnoland")
	assert.Contains(t, logs, "alert=operator-hold")
	assert.NotContains(t, logs, "exited unexpectedly", "a stop for the hold is no crash")
}

// A hold that stops the run of the release before a halt, started to test
// the halt after a code 2, is no test of it: once the hold is lifted, the
// halt is tested again, never confirmed from the earlier panic alone.
func TestHoldDuringAHaltTestIsNoConfirmation(t *testing.T) {
	chain := liveChain()
	chain.Halts = chain.Halts[:2] // the vote was cancelled; the watcher missed it
	chain.Ranges = []fakeRange{{1, 30, []string{"v1.0.0"}}, {31, 60, []string{"v1.1.0", "v1.1.1"}}, {61, 0, []string{"v1.2.0"}}}
	chain.PanicAt = liveHalt
	chain.AfterPanicWaitMs = 1000
	h, _ := newLiveHarness(t, chain)
	h.cfg.PollInterval = 10 * time.Millisecond
	writeHeight(h.dataDir, 70)
	st := &State{Pending: &Pending{Height: liveHalt, Floor: liveFloor}}
	require.NoError(t, st.Save(h.dataDir))
	h.cfg.HaltParams = func(context.Context) (HaltParams, error) { return HaltParams{}, errors.New("unreadable") }
	held, lifted := false, false
	err := h.runUntil(t, func() bool {
		b, _ := os.ReadFile(filepath.Join(h.dataDir, "runs.log"))
		switch {
		case !held && strings.Contains(string(b), "start v1.2.0 75"):
			_, err := WriteHold(h.dataDir, Hold{Reason: "failover", At: time.Now()})
			require.NoError(t, err)
			held = true
		case held && !lifted && strings.Contains(h.logs.String(), "gnoland stopped for the operator's hold"):
			_, err := RemoveHold(h.dataDir)
			require.NoError(t, err)
			lifted = true
		}
		return false
	})
	require.ErrorIs(t, err, ErrStopped, h.logs.String())
	assert.Equal(t, []string{"start v1.2.0 70", "start v1.2.0 75", "start v1.2.0 75"}, h.runs(t))
	assert.Equal(t, StopHaltUnknown, h.state(t).Stopped.Reason)
	assert.NotContains(t, h.logs.String(), "halt confirmed")
	assert.NotContains(t, h.logs.String(), "alert=switching")
}

// watchHold looks at once: a hold set just before gnoland started stops it
// at once, not a poll later.
func TestWatchHoldLooksAtOnce(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	_, err := WriteHold(dir, Hold{At: time.Now()})
	require.NoError(t, err)
	c := Config{DataDir: dir, Log: discard, PollInterval: time.Hour}
	events := make(chan childEvent, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go c.watchHold(ctx, events)
	select {
	case ev := <-events:
		assert.True(t, ev.held)
	case <-time.After(5 * time.Second):
		t.Fatal("watchHold waited for its first poll")
	}
}
