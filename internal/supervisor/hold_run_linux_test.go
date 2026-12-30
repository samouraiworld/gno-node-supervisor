package supervisor

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests below go through Run: the operator's hold lands as a save of the
// state fails, with gnoland stopped.

// breakSaves makes every save of the state file in dir fail, until fixSaves:
// a directory is in the way of the file the state is written to first.
func breakSaves(dir string) error { return os.Mkdir(filepath.Join(dir, StateFile+".tmp"), 0o700) }

func fixSaves(t *testing.T, dir string) {
	t.Helper()
	require.NoError(t, os.Remove(filepath.Join(dir, StateFile+".tmp")))
}

// holdAndBreakSaves is what an operator and a full disk do at one moment.
func holdAndBreakSaves(dir string) error {
	_, err := WriteHold(dir, Hold{Reason: "failover", At: time.Now()})
	return errors.Join(err, breakSaves(dir))
}

func liftHoldNow(t *testing.T, dir string) {
	t.Helper()
	lifted, err := LiftHold(dir)
	require.NoError(t, err)
	require.True(t, lifted)
}

// allStarts counts the starts the supervisor logged, right before each: a
// gnoland stopped at once for the hold may not have come to write runs.log.
func allStarts(h *harness) int { return strings.Count(h.logs.String(), `msg="starting gnoland"`) }

// runHeld runs the supervisor until it confirms the hold, and checks that it
// then waits: Run goes on, one alert, no gnoland, nothing of the failed save
// on disk. It calls lift, then runs on until stop, or until Run returns.
// before, if any, is called at every poll until then.
func (h *harness) runHeld(t *testing.T, starts int, before, lift func(), stop func() bool) error {
	t.Helper()
	h.cfg.Heal.AlertRepeat = time.Hour
	const alert = "alert=operator-hold"
	raised := strings.Count(h.logs.String(), alert)
	held := false
	err := h.runUntil(t, func() bool {
		if held {
			return stop()
		}
		if before != nil {
			before()
		}
		if strings.Count(h.logs.String(), alert) == raised {
			return false
		}
		time.Sleep(200 * time.Millisecond) // many polls
		assert.Equal(t, raised+1, strings.Count(h.logs.String(), alert), "raised once")
		assert.Equal(t, starts, allStarts(h), "started under the hold")
		assert.NoFileExists(t, filepath.Join(h.dataDir, "rpc"), "gnoland runs under the hold")
		assert.Nil(t, h.state(t).Stopped)
		held = true
		lift()
		return false
	})
	require.True(t, held, "Run ended before it confirmed the hold: %v\n%s", err, h.logs.String())
	assert.Contains(t, h.logs.String(), "could not save the state; the operator's hold stands")
	return err
}

// Run through a save that fails under a hold, at a live halt: it does not
// end, the hold is confirmed, gnoland stays stopped. Once the state can be
// saved and the hold is lifted, the switch is made, once.
func TestRunFailedSaveUnderAHold(t *testing.T) {
	// The node runs v1.2.0 from 70 to the halt.
	newNode := func(t *testing.T) *harness {
		t.Helper()
		chain := liveChain()
		chain.StayAt = liveHalt
		h, _ := newLiveHarness(t, chain)
		writeHeight(h.dataDir, 70)
		return h
	}
	check := func(t *testing.T, h *harness, before func()) {
		t.Helper()
		require.NoError(t, h.runHeld(t, 1, before, func() {
			st := h.state(t)
			assert.Nil(t, st.Switching)
			assert.Empty(t, st.Switches)
			require.NotNil(t, st.Pending)
			assert.True(t, st.Pending.WaitSince.IsZero())
			fixSaves(t, h.dataDir)
			liftHoldNow(t, h.dataDir)
		}, func() bool { return readHeight(h.dataDir) >= liveChain().Tip }), h.logs.String())
		assert.Equal(t, []string{"start v1.2.0 70", "start v1.3.0 75"}, h.runs(t), h.logs.String())
		assert.Equal(t, 1, strings.Count(h.logs.String(), "alert=switching"))
		st := h.state(t)
		require.Len(t, st.Switches, 1)
		assert.Equal(t, liveFloor, st.Switches[0].Version)
		assert.Nil(t, st.Pending)
		assert.Nil(t, st.Switching)
	}

	t.Run("the start of the wait for the sentries", func(t *testing.T) {
		srv, _ := fakeSentry(t, func(int64) (string, string, int64, bool) { return switchChain, liveFloor, liveHalt, false })
		h := newSwitchHarness(t, srv)
		writeHeight(h.dataDir, 70)
		set := false
		h.cfg.CheckConfig = func() error { // right before the wait
			if set {
				return nil
			}
			set = true
			return holdAndBreakSaves(h.dataDir)
		}
		check(t, h, nil)
	})

	t.Run("the record of the switch", func(t *testing.T) {
		h := newNode(t)
		// The hold is read right before the save: it must land during it.
		// The last CheckConfig is the last step before both.
		atLastCheck, armed := make(chan struct{}), make(chan struct{})
		checks := 0
		h.cfg.CheckConfig = func() error {
			if checks++; checks == 2 {
				close(atLastCheck)
				<-armed
			}
			return nil
		}
		var done <-chan struct{}
		check(t, h, func() {
			if done != nil {
				return
			}
			select {
			case <-atLastCheck:
			default:
				return
			}
			done = failSave(t, h.dataDir, func() {
				// This save fails, and those after it.
				assert.NoError(t, os.Remove(filepath.Join(h.dataDir, StateFile+".tmp")))
				assert.NoError(t, holdAndBreakSaves(h.dataDir))
			})
			close(armed)
		})
		<-done
	})
}

// The halt is crossed on the same release (it meets the floor, or a pause
// the operator confirmed): the save that drops the pending halt fails. Under
// a hold, the hold is confirmed and the release starts once it is lifted;
// with none, Run returns the error of the save.
func TestRunFailedSaveAfterAHaltOnTheSameRelease(t *testing.T) {
	for name, tc := range map[string]struct {
		pending Pending
		cfg     func(c *Config)
	}{
		"the release meets the floor": {
			pending: Pending{Height: liveHalt, Floor: "v1.2.0", Version: "v1.2.0", Ready: true},
			cfg:     func(*Config) {},
		},
		"a pause": {
			pending: Pending{Height: liveHalt},
			cfg:     func(c *Config) { c.ContinueAfterHalt = liveHalt },
		},
	} {
		// The node is stopped at the halt. meanwhile runs once the run loop
		// is past its look at the hold, before the save.
		newNode := func(t *testing.T, meanwhile func(dir string) error) *harness {
			t.Helper()
			chain := liveChain()
			chain.Halts = testChain.Halts
			chain.Ranges = testChain.Ranges
			h, _ := newLiveHarness(t, chain)
			h.cfg.HaltParams = func(context.Context) (HaltParams, error) { return HaltParams{Height: 60, Floor: "v1.2.0"}, nil }
			tc.cfg(&h.cfg)
			writeHeight(h.dataDir, liveHalt)
			require.NoError(t, (&State{Pending: &tc.pending}).Save(h.dataDir))
			h.cfg.Node = &heightsOnce{Heights: h.cfg.Node, first: func() error { return meanwhile(h.dataDir) }}
			return h
		}
		t.Run("held, "+name, func(t *testing.T) {
			h := newNode(t, holdAndBreakSaves)
			require.NoError(t, h.runHeld(t, 0, nil, func() {
				assert.NotNil(t, h.state(t).Pending)
				fixSaves(t, h.dataDir)
				liftHoldNow(t, h.dataDir)
			}, func() bool { return readHeight(h.dataDir) >= testChain.Tip }), h.logs.String())
			assert.Equal(t, []string{"start v1.2.0 75"}, h.runs(t))
			assert.Nil(t, h.state(t).Pending)
		})
		t.Run("no hold, "+name, func(t *testing.T) {
			h := newNode(t, breakSaves)
			err := h.runUntil(t, func() bool { return allStarts(h) > 0 })
			require.ErrorIs(t, err, syscall.EISDIR)
			assert.Zero(t, allStarts(h))
			assert.NotNil(t, h.state(t).Pending)
		})
	}
}

// heightsOnce runs first at the first read of the height.
type heightsOnce struct {
	Heights
	first func() error
}

func (o *heightsOnce) CommittedHeight() (int64, error) {
	if f := o.first; f != nil {
		o.first = nil
		if err := f(); err != nil {
			return 0, err
		}
	}
	return o.Heights.CommittedHeight()
}

// A start the signer settings refuse stays refused when the stop cannot be
// saved: gnoland does not start under the hold, nor once it is lifted, nor
// after a restart of the supervisor, until the settings are fixed. With no
// hold, Run returns the error of the save.
func TestRunSignerRefusalNotSaved(t *testing.T) {
	external := func(h *harness) SignerInfo {
		return SignerInfo{External: true, LocalKey: filepath.Join(h.dataDir, defaultKeyFile)}
	}
	switching := &Switch{Height: liveHalt, From: "v1.2.0", Version: liveFloor,
		Image: "ghcr.io/gnolang/gno/gnoland", Digest: "sha256:" + strings.Repeat("f", 64)}
	for name, tc := range map[string]struct {
		reason string
		at     int64 // where the node starts
		starts int   // before the refusal
		state  State
		signer func(h *harness) SignerInfo // refused
	}{
		"at the live switch, a key file": {reason: StopSwitchRefusedKeyFile, at: 70, starts: 1,
			state: State{LastStarted: "v1.2.0"}, signer: external},
		"at the live switch, the external signer gone": {reason: StopSwitchRefusedSigner, at: 70, starts: 1,
			state: State{LastStarted: "v1.2.0"}, signer: func(*harness) SignerInfo { return SignerInfo{} }},
		"at the start of the new release, a key file": {reason: StopSwitchRefusedKeyFile, at: liveHalt,
			state: State{ExternalSigner: true, LastStarted: "v1.2.0", Switching: switching}, signer: external},
		"at a restart, the external signer gone": {reason: StopSwitchRefusedSigner, at: 70,
			state:  State{ExternalSigner: true, LastStarted: "v1.2.0"},
			signer: func(*harness) SignerInfo { return SignerInfo{} }},
	} {
		// The settings go bad at the refusal: meanwhile runs then, once.
		newNode := func(t *testing.T, meanwhile func(dir string) error) (h *harness, fix func()) {
			t.Helper()
			chain := liveChain()
			chain.StayAt = liveHalt
			h, _ = newLiveHarness(t, chain)
			writeHeight(h.dataDir, tc.at)
			st := tc.state
			require.NoError(t, st.Save(h.dataDir))
			var bad atomic.Bool
			var once sync.Once
			h.cfg.Signer = func() (SignerInfo, error) {
				var err error
				if allStarts(h) == tc.starts {
					once.Do(func() {
						bad.Store(true)
						if tc.reason == StopSwitchRefusedKeyFile {
							signerKeyFile(t, h)
						}
						err = meanwhile(h.dataDir)
					})
				}
				if bad.Load() {
					return tc.signer(h), err
				}
				return external(h), err
			}
			return h, func() {
				os.Remove(filepath.Join(h.dataDir, defaultKeyFile))
				bad.Store(false)
			}
		}
		started := func(h *harness) func() bool { return func() bool { return allStarts(h) > tc.starts } }
		// refused: the stop is recorded and alerted, nothing started.
		refused := func(t *testing.T, h *harness, err error) {
			t.Helper()
			require.ErrorIs(t, err, ErrStopped, h.logs.String())
			assert.Equal(t, tc.starts, allStarts(h), h.logs.String())
			require.NotNil(t, h.state(t).Stopped)
			assert.Equal(t, tc.reason, h.state(t).Stopped.Reason)
			assert.Contains(t, h.logs.String(), "alert="+tc.reason)
		}

		t.Run("held, saved once lifted, "+name, func(t *testing.T) {
			h, _ := newNode(t, holdAndBreakSaves)
			refused(t, h, h.runHeld(t, tc.starts, nil, func() {
				fixSaves(t, h.dataDir)
				liftHoldNow(t, h.dataDir)
			}, started(h)))
			refused(t, h, h.runUntil(t, started(h)))
		})
		t.Run("held, still not saved once lifted, "+name, func(t *testing.T) {
			h, _ := newNode(t, holdAndBreakSaves)
			err := h.runHeld(t, tc.starts, nil, func() { liftHoldNow(t, h.dataDir) }, started(h))
			require.ErrorIs(t, err, syscall.EISDIR)
			assert.Equal(t, tc.starts, allStarts(h))
			fixSaves(t, h.dataDir)
			refused(t, h, h.runUntil(t, started(h)))
		})
		t.Run("held, restarted under the hold, "+name, func(t *testing.T) {
			h, _ := newNode(t, holdAndBreakSaves)
			ended := false
			require.NoError(t, h.runHeld(t, tc.starts, nil, func() { ended = true }, func() bool { return ended }))
			fixSaves(t, h.dataDir)
			refused(t, h, h.runHeld(t, tc.starts, nil, func() { liftHoldNow(t, h.dataDir) }, started(h)))
		})
		t.Run("held, saved under the hold, "+name, func(t *testing.T) {
			h, _ := newNode(t, holdAndBreakSaves)
			saved := func() bool { return strings.Contains(h.logs.String(), "alert="+tc.reason) }
			// Killed under the hold once saved: the next run ends on the stop.
			require.NoError(t, h.runHeld(t, tc.starts, nil, func() { fixSaves(t, h.dataDir) }, func() bool {
				if !saved() {
					return false
				}
				time.Sleep(50 * time.Millisecond) // many polls
				return true
			}))
			assert.Equal(t, 1, strings.Count(h.logs.String(), "msg=\"alert: "+tc.reason), "saved and alerted once")
			refused(t, h, h.runUntil(t, started(h)))
			liftHoldNow(t, h.dataDir)
			refused(t, h, h.runUntil(t, started(h)))
		})
		t.Run("held, settings fixed before it is lifted: starts after a resume, "+name, func(t *testing.T) {
			h, fix := newNode(t, holdAndBreakSaves)
			refused(t, h, h.runHeld(t, tc.starts, nil, func() {
				fix()
				fixSaves(t, h.dataDir)
				liftHoldNow(t, h.dataDir)
			}, started(h)))
			st := h.state(t)
			st.Stopped = nil
			require.NoError(t, st.Save(h.dataDir))
			require.NoError(t, h.run(t, liveChain().Tip), h.logs.String())
			assert.Equal(t, 1, startsOf(h, liveFloor))
		})
		t.Run("no hold, "+name, func(t *testing.T) {
			h, _ := newNode(t, breakSaves)
			require.ErrorIs(t, h.runUntil(t, started(h)), syscall.EISDIR)
			assert.Equal(t, tc.starts, allStarts(h))
			assert.NotContains(t, h.logs.String(), "alert=operator-hold")
			fixSaves(t, h.dataDir)
			refused(t, h, h.runUntil(t, started(h)))
		})
	}
}

// The first start of a rolling patch, whose record may expire
// (patchApplyBound): refused before the hold, it is refused after it. With
// --prepare-only too, as no operator starts a patch.
func TestRunSignerRefusalOfAPatchNotSaved(t *testing.T) {
	for name, tc := range map[string]struct {
		state       State
		prepareOnly bool
		external    bool // else the external signer is gone
		reason      string
	}{
		"a state file with no last release": {external: true, reason: StopSwitchRefusedKeyFile},
		"prepare-only": {state: State{ExternalSigner: true, LastStarted: "v1.2.0"}, prepareOnly: true,
			reason: StopSwitchRefusedSigner},
	} {
		t.Run(name, func(t *testing.T) {
			h, _ := newLiveHarness(t, liveChain())
			writeHeight(h.dataDir, 70)
			key := signerKeyFile(t, h)
			h.cfg.PrepareOnly = tc.prepareOnly
			var once sync.Once
			h.cfg.Signer = func() (SignerInfo, error) {
				var err error
				once.Do(func() { err = holdAndBreakSaves(h.dataDir) })
				return SignerInfo{External: tc.external, LocalKey: key}, err
			}
			st := tc.state
			st.Patch = &PatchState{Version: "v1.2.0", From: "v1.1.1", Applying: true, AppliedAt: time.Now().Add(-2 * patchApplyBound)}
			require.NoError(t, st.Save(h.dataDir))
			err := h.runHeld(t, 0, nil, func() {
				fixSaves(t, h.dataDir)
				liftHoldNow(t, h.dataDir)
			}, func() bool { return allStarts(h) > 0 })
			require.ErrorIs(t, err, ErrStopped, h.logs.String())
			assert.Zero(t, allStarts(h))
			assert.Equal(t, tc.reason, h.state(t).Stopped.Reason)
		})
	}
}

// The stop reaches the disk, but the sync of the directory fails: gnoland does
// not start in this run either, even with the settings fixed, so that the
// file never says stopped beside a node that runs.
func TestRunSignerRefusalSavedNotSynced(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root opens the directory all the same")
	}
	h, _ := newLiveHarness(t, liveChain())
	h.cfg.Heal.AlertRepeat = time.Hour
	writeHeight(h.dataDir, 70)
	require.NoError(t, (&State{ExternalSigner: true, LastStarted: "v1.2.0"}).Save(h.dataDir))
	t.Cleanup(func() { os.Chmod(h.dataDir, 0o700) })
	var fixed atomic.Bool
	var once sync.Once
	h.cfg.Signer = func() (SignerInfo, error) {
		var err error
		once.Do(func() {
			_, err = WriteHold(h.dataDir, Hold{At: time.Now()})
			// Files can be made and renamed in it; it cannot be opened.
			err = errors.Join(err, os.Chmod(h.dataDir, 0o300))
		})
		return SignerInfo{External: fixed.Load(), LocalKey: filepath.Join(h.dataDir, defaultKeyFile)}, err
	}
	lifted := false
	err := h.runUntil(t, func() bool {
		if !lifted && strings.Contains(h.logs.String(), "alert=operator-hold") {
			assert.NotNil(t, h.state(t).Stopped, "on disk")
			fixed.Store(true)
			require.NoError(t, os.Chmod(h.dataDir, 0o700))
			liftHoldNow(t, h.dataDir)
			lifted = true
		}
		return allStarts(h) > 0
	})
	require.ErrorIs(t, err, ErrStopped, h.logs.String())
	assert.True(t, lifted)
	assert.Zero(t, allStarts(h))
	assert.NotContains(t, h.logs.String(), "starting gnoland again")
	assert.Equal(t, StopSwitchRefusedSigner, h.state(t).Stopped.Reason)
}

// A hold lifted before the run loop reads it changes nothing to a refusal
// that could not be saved, and what was not tested at a halt is not taken for
// tested.
func TestRunSignerRefusalHoldGoneAtOnce(t *testing.T) {
	h, _ := newLiveHarness(t, liveChain())
	writeHeight(h.dataDir, liveHalt)
	require.NoError(t, (&State{ExternalSigner: true, LastStarted: "v1.2.0", Pending: &Pending{Height: liveHalt, Floor: liveFloor,
		Version: liveFloor, Image: "ghcr.io/gnolang/gno/gnoland", Digest: liveDigest, Ready: true}}).Save(h.dataDir))
	var once sync.Once
	h.cfg.Signer = func() (SignerInfo, error) {
		var err error
		once.Do(func() { err = holdAndBreakSaves(h.dataDir) })
		return SignerInfo{}, err
	}
	h.cfg.Log = slog.New(&onLog{Handler: h.cfg.Log.Handler(), prefix: "the signer settings refuse", do: func() {
		_, err := RemoveHold(h.dataDir)
		assert.NoError(t, errors.Join(err, os.Remove(filepath.Join(h.dataDir, StateFile+".tmp"))))
	}})
	require.ErrorIs(t, h.runUntil(t, func() bool { return allStarts(h) > 0 }), ErrStopped)
	st := h.state(t)
	assert.Equal(t, StopSwitchRefusedSigner, st.Stopped.Reason)
	assert.False(t, st.Pending.Confirmed)
	assert.NotContains(t, h.logs.String(), "alert=operator-hold", "the hold was gone")
}

// onLog calls do as a message with prefix is logged.
type onLog struct {
	slog.Handler
	prefix string
	do     func()
}

func (o *onLog) Handle(ctx context.Context, r slog.Record) error {
	if strings.HasPrefix(r.Message, o.prefix) {
		o.do()
	}
	return o.Handler.Handle(ctx, r)
}
