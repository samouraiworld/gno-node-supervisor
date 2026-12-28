package supervisor

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// These tests follow LastStarted: the release that started and ran, whose
// restart a local key file beside the external signer does not refuse. A
// start that failed before the release ran leaves it as it was, so the next
// start of that release is still the start of a new release.

func signerKeyFile(t *testing.T, h *harness) string {
	t.Helper()
	key := filepath.Join(h.dataDir, defaultKeyFile)
	require.NoError(t, os.MkdirAll(filepath.Dir(key), 0o700))
	require.NoError(t, os.WriteFile(key, []byte("{}"), 0o600))
	return key
}

func startsOf(h *harness, version string) int {
	b, _ := os.ReadFile(filepath.Join(h.dataDir, "runs.log"))
	return strings.Count(string(b), "start "+version+" ")
}

// refusedAfter runs the supervisor again with a local key file back, and
// checks that the start of version is refused.
func refusedAfter(t *testing.T, h *harness, version string) {
	t.Helper()
	signerKeyFile(t, h)
	before := startsOf(h, version)
	require.ErrorIs(t, h.runUntil(t, func() bool { return startsOf(h, version) > before }), ErrStopped,
		"%s started with a local key file; logs:\n%s", version, h.logs.String())
	assert.Equal(t, before, startsOf(h, version))
	assert.Equal(t, StopSwitchRefusedKeyFile, h.state(t).Stopped.Reason)
}

// brokenArtifacts hands out a binary of version that cannot be executed.
type brokenArtifacts struct {
	*fakeArtifacts
	version, binary string
}

func (b brokenArtifacts) Prepare(ctx context.Context, leg Leg) (Artifact, error) {
	a, err := b.fakeArtifacts.Prepare(ctx, leg)
	if leg.Version == b.version {
		a.Binary = b.binary
	}
	return a, err
}

func TestLastStartedNeedsARealRun(t *testing.T) {
	// ledgerNode is a node at the ledger halt at 60: v1.1.1 ran, v1.2.0 is
	// next.
	ledgerNode := func(t *testing.T, chain fakeChain) *harness {
		t.Helper()
		h, _ := newLiveHarness(t, chain)
		writeHeight(h.dataDir, 60)
		require.NoError(t, (&State{LastStarted: "v1.1.1", ExternalSigner: true}).Save(h.dataDir))
		h.cfg.Signer = fakeSigner(true, filepath.Join(h.dataDir, defaultKeyFile), "")
		return h
	}

	t.Run("ledger halt, crash before the first block", func(t *testing.T) {
		chain := liveChain()
		chain.CrashVersion = "v1.2.0"
		h := ledgerNode(t, chain)
		require.Error(t, h.run(t, chain.Tip))
		require.Positive(t, startsOf(h, "v1.2.0"))
		assert.Equal(t, "v1.1.1", h.state(t).LastStarted)
		refusedAfter(t, h, "v1.2.0")
	})
	t.Run("crash after the block it had in store", func(t *testing.T) {
		// The start replays a block stored before it: one block shows no
		// more than the start itself.
		chain := liveChain()
		chain.CrashVersion, chain.CrashBlocks = "v1.2.0", 1
		h := ledgerNode(t, chain)
		h.cfg.MaxRestarts = 0
		require.Error(t, h.run(t, chain.Tip))
		assert.Equal(t, "v1.1.1", h.state(t).LastStarted)
	})
	t.Run("binary that cannot be executed", func(t *testing.T) {
		chain := liveChain()
		h := ledgerNode(t, chain)
		bad := filepath.Join(t.TempDir(), "gnoland")
		require.NoError(t, os.WriteFile(bad, []byte("not a binary"), 0o700))
		h.cfg.Artifacts = brokenArtifacts{h.arts, "v1.2.0", bad}
		require.ErrorContains(t, h.run(t, chain.Tip), "start gnoland v1.2.0")
		assert.Equal(t, "v1.1.1", h.state(t).LastStarted)
		h.cfg.Artifacts = h.arts
		refusedAfter(t, h, "v1.2.0")
	})
	t.Run("supervisor killed before the start", func(t *testing.T) {
		h := ledgerNode(t, liveChain())
		l := &live{c: &h.cfg, st: h.state(t)}
		require.NoError(t, l.beforeStart(Leg{Version: "v1.2.0"}, 60))
		assert.Equal(t, "v1.1.1", h.state(t).LastStarted)
		refusedAfter(t, h, "v1.2.0")
	})
	t.Run("live switch, up but no block yet", func(t *testing.T) {
		// The RPC answers, so the switch is done; the network has not
		// resumed.
		chain := liveChain()
		chain.StayAt, chain.Tip = liveHalt, liveHalt
		h := ledgerNode(t, chain)
		require.NoError(t, h.runUntil(t, func() bool { return strings.Contains(h.logs.String(), "alert=switch-started") }))
		st := h.state(t)
		assert.Nil(t, st.Switching)
		assert.Equal(t, "v1.2.0", st.LastStarted)
		refusedAfter(t, h, liveFloor)
	})
	t.Run("live switch, state file with no last release", func(t *testing.T) {
		chain := liveChain()
		chain.StayAt, chain.Tip = liveHalt, liveHalt
		h, _ := newLiveHarness(t, chain)
		writeHeight(h.dataDir, liveHalt)
		require.NoError(t, (&State{ExternalSigner: true, Switching: &Switch{Height: liveHalt, From: "v1.2.0", Version: liveFloor,
			Image: "ghcr.io/gnolang/gno/gnoland", Digest: "sha256:" + strings.Repeat("f", 64)}}).Save(h.dataDir))
		h.cfg.Signer = fakeSigner(true, filepath.Join(h.dataDir, defaultKeyFile), "")
		require.NoError(t, h.runUntil(t, func() bool { return strings.Contains(h.logs.String(), "alert=switch-started") }))
		assert.Equal(t, "v1.2.0", h.state(t).LastStarted, "the release it switched from")
		refusedAfter(t, h, liveFloor)
	})
}

// A release that ran is recorded while it runs, so that a supervisor killed
// later finds it: a key file that comes back is alerted at its restart, and
// the validator starts.
func TestLastStartedRecordedWhileRunning(t *testing.T) {
	chain := liveChain()
	chain.BlockMs, chain.StopWhileSlow, chain.Tip = 100, true, 74
	h, _ := newLiveHarness(t, chain)
	writeHeight(h.dataDir, 60)
	require.NoError(t, (&State{LastStarted: "v1.1.1", ExternalSigner: true}).Save(h.dataDir))
	h.cfg.Signer = fakeSigner(true, filepath.Join(h.dataDir, defaultKeyFile), "")
	require.NoError(t, h.runUntil(t, func() bool {
		if h.state(t).LastStarted != "v1.2.0" {
			return false
		}
		assert.FileExists(t, filepath.Join(h.dataDir, "rpc"), "recorded once gnoland stopped only")
		return true
	}))

	require.Less(t, readHeight(h.dataDir), chain.Tip)
	signerKeyFile(t, h)
	require.NoError(t, h.run(t, chain.Tip), h.logs.String())
	assert.Equal(t, 2, startsOf(h, "v1.2.0"))
	assert.Contains(t, h.logs.String(), "alert=signer-refusal-ahead")
	assert.Nil(t, h.state(t).Stopped)
}

// Without an RPC on TCP the height is read once gnoland stopped.
func TestLastStartedWithoutRPC(t *testing.T) {
	h := newHarness(t, testChain)
	writeHeight(h.dataDir, 60)
	require.NoError(t, (&State{LastStarted: "v1.1.1"}).Save(h.dataDir))
	h.cfg.Signer = fakeSigner(true, filepath.Join(h.dataDir, defaultKeyFile), "")
	require.NoError(t, h.run(t, testChain.Tip))
	assert.Equal(t, "v1.2.0", h.state(t).LastStarted)
}

// A rolling patch that is up but has committed nothing is still a new
// release once its restart is confirmed, also in prepare-only mode, where
// no operator starts it.
func TestLastStartedRollingPatch(t *testing.T) {
	for name, prepareOnly := range map[string]bool{"automatic": false, "prepare-only": true} {
		t.Run(name, func(t *testing.T) {
			chain := liveChain()
			chain.Tip = 70
			h, _ := newLiveHarness(t, chain)
			writeHeight(h.dataDir, 70)
			h.cfg.PrepareOnly = prepareOnly
			h.cfg.Signer = fakeSigner(true, filepath.Join(h.dataDir, defaultKeyFile), "")
			require.NoError(t, (&State{ExternalSigner: true, LastStarted: "v1.2.0-rc",
				Patch: &PatchState{Version: "v1.2.0", From: "v1.2.0-rc", Ready: true, AppliedAt: time.Now()}}).Save(h.dataDir))
			require.NoError(t, h.runUntil(t, func() bool { return startsOf(h, "v1.2.0") == 1 }))
			assert.Equal(t, "v1.2.0-rc", h.state(t).LastStarted)
			refusedAfter(t, h, "v1.2.0")
		})
	}
}

// A state file with no last release: the release that starts first is taken
// for the one that ran before, and not refused; another one that starts
// before the first committed a block is.
func TestLastStartedOldStateFile(t *testing.T) {
	chain := liveChain()
	chain.Tip = 60
	h, _ := newLiveHarness(t, chain)
	writeHeight(h.dataDir, 59)
	key := signerKeyFile(t, h)
	h.cfg.Signer = fakeSigner(true, key, "")
	l := &live{c: &h.cfg, st: h.state(t)}
	require.NoError(t, l.beforeStart(Leg{Version: "v1.1.1"}, 59))
	assert.Equal(t, "v1.1.1", h.state(t).LastStarted)

	l = &live{c: &h.cfg, st: h.state(t)}
	require.NoError(t, l.beforeStart(Leg{Version: "v1.1.1"}, 59), "a restart")
	require.ErrorIs(t, l.beforeStart(Leg{Version: "v1.2.0"}, 60), ErrStopped)
}

// The external signer is recorded before gnoland starts, whatever the start
// gives: a config that loses it after a failed start is refused.
func TestExternalSignerRecordedBeforeAFailedStart(t *testing.T) {
	chain := liveChain()
	chain.CrashVersion = "v1.2.0"
	h, _ := newLiveHarness(t, chain)
	writeHeight(h.dataDir, 60)
	require.NoError(t, (&State{LastStarted: "v1.1.1"}).Save(h.dataDir))
	h.cfg.Signer = fakeSigner(true, filepath.Join(h.dataDir, defaultKeyFile), "")
	require.Error(t, h.run(t, chain.Tip))
	assert.True(t, h.state(t).ExternalSigner)

	h.cfg.Signer = fakeSigner(false, filepath.Join(h.dataDir, defaultKeyFile), "")
	starts := startsOf(h, "v1.2.0")
	require.ErrorIs(t, h.run(t, chain.Tip), ErrStopped)
	assert.Equal(t, StopSwitchRefusedSigner, h.state(t).Stopped.Reason)
	assert.Equal(t, starts, startsOf(h, "v1.2.0"))
}

// v040State is the part of the state file of v0.4.0 this release writes
// differently, as that release decodes it.
type v040State struct {
	Schema  int `json:"schema"`
	Pending *struct {
		Height    int64     `json:"height"`
		Floor     string    `json:"floor"`
		Version   string    `json:"version,omitempty"`
		Image     string    `json:"image,omitempty"`
		Digest    string    `json:"digest,omitempty"`
		Ready     bool      `json:"ready,omitempty"`
		Confirmed bool      `json:"confirmed,omitempty"`
		Approved  bool      `json:"approved,omitempty"`
		SeenAt    time.Time `json:"seen_at"`
		WaitSince time.Time `json:"wait_since,omitzero"`
	} `json:"pending,omitempty"`
	Switches       []Switch `json:"switches,omitempty"`
	ExternalSigner bool     `json:"external_signer,omitempty"`
	LastStarted    string   `json:"last_started,omitempty"`
}

// A state file v0.4.0 wrote during a wait for the sentries, held, is read
// here; what is written back holds no field v0.4.0 does not know, so the
// supervisor can be rolled back to it.
func TestStateFileOfV040(t *testing.T) {
	const old = `{
  "schema": 1,
  "pending": {
    "height": 75,
    "floor": "v1.3.0",
    "version": "v1.3.0",
    "image": "ghcr.io/gnolang/gno/gnoland",
    "digest": "sha256:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
    "ready": true,
    "confirmed": true,
    "seen_at": "2026-12-28T10:00:00Z",
    "wait_since": "2026-12-28T10:05:00Z"
  },
  "external_signer": true,
  "last_started": "v1.2.0"
}
`
	decode := func(t *testing.T, h *harness) v040State {
		t.Helper()
		b, err := os.ReadFile(filepath.Join(h.dataDir, StateFile))
		require.NoError(t, err)
		dec := json.NewDecoder(strings.NewReader(string(b)))
		dec.DisallowUnknownFields()
		var st v040State
		require.NoError(t, dec.Decode(&st), string(b))
		return st
	}
	srv, reads := fakeSentry(t, func(int64) (string, string, int64, bool) { return switchChain, "v1.2.0", liveHalt, false })
	h := newSwitchHarness(t, srv)
	h.cfg.SwitchWait = time.Hour
	writeHeight(h.dataDir, liveHalt)
	h.cfg.Signer = fakeSigner(true, filepath.Join(h.dataDir, defaultKeyFile), "")
	require.NoError(t, os.WriteFile(filepath.Join(h.dataDir, StateFile), []byte(old), 0o600))
	_, err := WriteHold(h.dataDir, Hold{At: time.Now()})
	require.NoError(t, err)

	// Held: the wait v0.4.0 started is forgotten.
	require.NoError(t, h.runUntil(t, func() bool { return strings.Contains(h.logs.String(), "alert=operator-hold") }))
	st := decode(t, h)
	require.NotNil(t, st.Pending)
	assert.True(t, st.Pending.WaitSince.IsZero())
	assert.True(t, st.Pending.Ready && st.Pending.Confirmed)

	// Lifted: it waits again, from now.
	_, err = RemoveHold(h.dataDir)
	require.NoError(t, err)
	require.NoError(t, h.runUntil(t, func() bool { return reads.Load() > 2 }))
	st = decode(t, h)
	require.NotNil(t, st.Pending)
	assert.Less(t, time.Since(st.Pending.WaitSince), time.Minute)

	// Switched, and stopped before the new release ran: v0.4.0 finds the
	// release before it as the last started, and checks the next start.
	h.cfg.SwitchWait = time.Millisecond
	require.NoError(t, h.runUntil(t, func() bool { return strings.Contains(h.logs.String(), "alert=switch-done") }))
	st = decode(t, h)
	assert.Equal(t, liveFloor, st.LastStarted)
	assert.Len(t, st.Switches, 1)
	assert.True(t, st.ExternalSigner)
}

// A run is recorded two blocks past the start: the first may be the replay of
// a block stored before it.
func TestRanHeight(t *testing.T) {
	h := newHarness(t, testChain)
	h.cfg.Signer = fakeSigner(true, "nokey", "")
	leg := Leg{Version: "v1.2.0"}
	start := func(t *testing.T, at int64) *live {
		t.Helper()
		l := &live{c: &h.cfg, st: &State{LastStarted: "v1.1.1"}}
		require.NoError(t, l.beforeStart(leg, at))
		return l
	}
	l := start(t, 60)
	for _, height := range []int64{0, 60, 61} {
		l.ran(leg, height)
		assert.Equal(t, "v1.1.1", l.st.LastStarted, height)
	}
	l.ran(leg, 62)
	assert.Equal(t, "v1.2.0", h.state(t).LastStarted)

	// An empty db: gnoland first sets the height before the genesis block,
	// 999 for a chain that starts at 1000.
	l = start(t, 0)
	l.ran(leg, 999)
	l.ran(leg, 1000)
	assert.Equal(t, "v1.1.1", l.st.LastStarted)
	l.ran(leg, 1001)
	assert.Equal(t, "v1.2.0", l.st.LastStarted)
}

// A height is taken from the RPC only if the release that was started
// answers: another node on the port shows nothing of it.
func TestLastStartedFromAnotherNodesRPC(t *testing.T) {
	chain := liveChain()
	chain.Tip = 60
	h, _ := newLiveHarness(t, chain)
	writeHeight(h.dataDir, 60)
	require.NoError(t, (&State{LastStarted: "v1.1.1"}).Save(h.dataDir))
	h.cfg.Signer = fakeSigner(true, filepath.Join(h.dataDir, defaultKeyFile), "")
	h.cfg.Live = func(context.Context) (int64, error) { return 64, nil }
	var asked atomic.Int64
	h.cfg.NodeVersion = func(context.Context) (string, error) { asked.Add(1); return "v1.1.1", nil }
	require.NoError(t, h.runUntil(t, func() bool { return asked.Load() > 3 || h.state(t).LastStarted != "v1.1.1" }))
	assert.Equal(t, "v1.1.1", h.state(t).LastStarted)
}
