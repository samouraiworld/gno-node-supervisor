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
	assert.NotEmpty(t, h.ID)
	assert.Equal(t, Hold{Reason: "failover", At: at, ID: h.ID}, *h)
	// Confirmed, it gets a new ID: an unhold run before does not lift it.
	_, err = WriteHold(dir, Hold{At: at})
	require.NoError(t, err)
	again, err := ReadHold(dir)
	require.NoError(t, err)
	assert.NotEqual(t, h.ID, again.ID)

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

// An unhold lifts the hold it was run for, never one that gnosupervisor hold
// set or confirmed meanwhile, however long the unhold takes (its fsync may
// block).
func TestUnholdLiftsNoNewerHold(t *testing.T) {
	t.Parallel()
	held := func(t *testing.T, reason string) string {
		t.Helper()
		dir := t.TempDir()
		_, err := WriteHold(dir, Hold{Reason: reason, At: time.Now()})
		require.NoError(t, err)
		return dir
	}
	inPlace := func(t *testing.T, dir, reason string) {
		t.Helper()
		h, err := ReadHold(dir)
		require.NoError(t, err)
		require.NotNil(t, h, "the hold was lost")
		assert.Equal(t, reason, h.Reason)
	}
	// blocked runs an unhold that stops right before it looks at the hold a
	// last time, until resume is called; resume returns how it ended.
	blocked := func(t *testing.T, dir string) (resume func() (bool, error)) {
		t.Helper()
		type result struct {
			lifted bool
			err    error
		}
		reached, goOn, done := make(chan struct{}), make(chan struct{}), make(chan result, 1)
		go func() {
			seen, _ := holdFile(dir)
			lifted, err := liftHold(dir, seen, func() { close(reached); <-goOn })
			done <- result{lifted, err}
		}()
		<-reached
		return func() (bool, error) {
			close(goOn)
			r := <-done
			return r.lifted, r.err
		}
	}

	t.Run("a hold waits for the unhold, then is set", func(t *testing.T) {
		t.Parallel()
		dir := held(t, "first")
		resume := blocked(t, dir)
		done := make(chan error, 1)
		go func() {
			old, err := WriteHold(dir, Hold{Reason: "second", At: time.Now()})
			if err == nil && old != nil {
				err = errors.New("kept the hold the unhold lifts")
			}
			done <- err
		}()
		select {
		case err := <-done:
			t.Fatalf("hold did not wait for the unhold: %v", err)
		case <-time.After(300 * time.Millisecond):
		}
		lifted, err := resume()
		require.NoError(t, err)
		assert.True(t, lifted)
		require.NoError(t, <-done)
		inPlace(t, dir, "second")
	})
	t.Run("a second unhold, queued, gets its turn after the new hold", func(t *testing.T) {
		t.Parallel()
		dir := held(t, "first")
		queued, err := holdFile(dir) // what the second unhold saw
		require.NoError(t, err)
		_, err = LiftHold(dir)
		require.NoError(t, err)
		_, err = WriteHold(dir, Hold{Reason: "second", At: time.Now()})
		require.NoError(t, err)
		lifted, err := liftHold(dir, queued, nil)
		require.Error(t, err)
		assert.False(t, lifted)
		inPlace(t, dir, "second")
	})
	t.Run("a hold that keeps the one in place", func(t *testing.T) {
		t.Parallel()
		dir := held(t, "first")
		queued, err := holdFile(dir)
		require.NoError(t, err)
		old, err := WriteHold(dir, Hold{Reason: "second", At: time.Now()})
		require.NoError(t, err)
		require.NotNil(t, old)
		_, err = liftHold(dir, queued, nil)
		require.Error(t, err)
		inPlace(t, dir, "first")
	})
	// A file system may give the new file the inode of the old one, and its
	// clock may be too coarse to tell their times apart.
	t.Run("a new hold with the inode and the time of the old one", func(t *testing.T) {
		t.Parallel()
		dir, other := held(t, "first"), held(t, "second")
		second, err := os.ReadFile(filepath.Join(other, HoldFile))
		require.NoError(t, err)
		path := filepath.Join(dir, HoldFile)
		fi, err := os.Stat(path)
		require.NoError(t, err)
		queued, err := holdFile(dir)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(path, second, 0o600))
		require.NoError(t, os.Chtimes(path, fi.ModTime(), fi.ModTime()))
		_, err = liftHold(dir, queued, nil)
		require.Error(t, err)
		inPlace(t, dir, "second")
	})
	t.Run("an unhold blocked for long: the hold fails, but stays", func(t *testing.T) {
		t.Parallel()
		dir := held(t, "first")
		resume := blocked(t, dir)
		_, err := WriteHold(dir, Hold{Reason: "second", At: time.Now()})
		require.ErrorContains(t, err, "until gnosupervisor hold succeeds")
		_, err = LiftHold(dir)
		require.ErrorIs(t, err, context.DeadlineExceeded, "a second unhold waits too")
		_, err = resume()
		require.Error(t, err)
		inPlace(t, dir, "first")
	})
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

// A hold with no identifier (written by v0.4.1 or before, or by hand), or
// that cannot be parsed or trusted, holds, and an unhold lifts it.
func TestUnholdLiftsAHoldWithNoID(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		content string
		mode    os.FileMode
		bad     bool
	}{
		"v0.4.1":         {content: `{"reason":"failover","at":"2026-12-21T10:00:00Z"}`, mode: 0o600},
		"empty":          {mode: 0o600, bad: true},
		"garbage":        {content: "garbage", mode: 0o600, bad: true},
		"id not a text":  {content: `{"at":"2026-12-21T10:00:00Z","id":1}`, mode: 0o600, bad: true},
		"unreadable":     {content: `{"at":"2026-12-21T10:00:00Z"}`, mode: 0, bad: os.Geteuid() != 0},
		"group-writable": {content: `{"at":"2026-12-21T10:00:00Z"}`, mode: 0o620, bad: true},
	} {
		dir := t.TempDir()
		path := filepath.Join(dir, HoldFile)
		require.NoError(t, os.WriteFile(path, []byte(tc.content), 0o600), name)
		require.NoError(t, os.Chmod(path, tc.mode), name)
		h, err := ReadHold(dir)
		require.NotNil(t, h, name)
		assert.Equal(t, tc.bad, err != nil, name)
		lifted, err := LiftHold(dir)
		require.NoError(t, err, name)
		assert.True(t, lifted, name)
		h, err = ReadHold(dir)
		require.NoError(t, err, name)
		assert.Nil(t, h, name)
	}
}
