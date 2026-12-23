package supervisor

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/samouraiworld/gno-node-supervisor/internal/alert"
	"github.com/samouraiworld/gno-node-supervisor/internal/heal"
)

// fakeProbe reads the fake gnoland's height; the peers' working heights
// come from peers, given ours. The RPC answers while the process runs.
type fakeProbe struct {
	dir string
	mu  sync.Mutex
	// peers returns the trusted peers' working heights for our committed
	// height.
	peers  func(h int64) []heal.Peer
	signed func(h int64) (bool, bool)
	power  int64
	// catching, when set, reports catching_up (block sync).
	catching func() bool
	// signedErr, when set, fails every read of a commit.
	signedErr error
}

func (p *fakeProbe) Sample(context.Context) heal.Sample {
	s := heal.Sample{At: time.Now()}
	if _, err := os.Stat(filepath.Join(p.dir, "rpc")); err != nil {
		s.Err = errors.New("connection refused")
		return s
	}
	s.Height = readHeight(p.dir)
	s.Working = s.Height + 1
	s.Validator = "g1me"
	p.mu.Lock()
	defer p.mu.Unlock()
	s.VotingPower = p.power
	if p.peers != nil {
		s.Peers = p.peers(s.Height)
	}
	if p.catching != nil {
		s.CatchingUp = p.catching()
	}
	return s
}

func (p *fakeProbe) Signed(_ context.Context, h int64, _ string) (bool, bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.signedErr != nil {
		return false, false, p.signedErr
	}
	if p.signed == nil {
		return true, true, nil
	}
	s, in := p.signed(h)
	return s, in, nil
}

func ahead(n int64) func(h int64) []heal.Peer {
	return func(h int64) []heal.Peer {
		return []heal.Peer{{ID: "a", Working: h + 1 + n}, {ID: "b", Working: h + 1 + n}, {ID: "c", Working: h + 1}}
	}
}

// fakeAlerts records the webhook's events.
type fakeAlerts struct {
	mu     sync.Mutex
	events []alert.Event
}

func (f *fakeAlerts) Send(e alert.Event) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = append(f.events, e)
}

func (f *fakeAlerts) named(name string) []alert.Event {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []alert.Event
	for _, e := range f.events {
		if e.Event == name {
			out = append(out, e)
		}
	}
	return out
}

// newHealHarness runs testChain (no live halt: the params keep the last
// ledger halt, behind the node) with heal on and a node idle at the tip.
func newHealHarness(t *testing.T, chain fakeChain) (*harness, *fakeProbe, *fakeAlerts) {
	t.Helper()
	h, _ := newLiveHarness(t, chain)
	h.cfg.HaltParams = func(context.Context) (HaltParams, error) { return HaltParams{Height: 60, Floor: "v1.2.0"}, nil }
	p := &fakeProbe{dir: h.dataDir}
	al := &fakeAlerts{}
	h.cfg.Probe = p
	h.cfg.Alerts = al
	h.cfg.NodeName, h.cfg.Role, h.cfg.ChainID = "node-1", RoleSentry, testChainID
	h.cfg.Heal = HealConfig{
		Enabled:            true,
		StuckAfter:         50 * time.Millisecond,
		MaxRestarts:        3,
		Window:             time.Hour,
		MaxPlausibleGap:    10000,
		Trusted:            map[string]bool{"a": true, "b": true, "c": true},
		AlertRepeat:        time.Hour,
		MissedBlocksAlert:  3,
		DowntimeAlertAfter: time.Hour,
	}
	return h, p, al
}

func (h *harness) startsAt(t *testing.T, line string) int {
	t.Helper()
	n := 0
	b, err := os.ReadFile(filepath.Join(h.dataDir, "runs.log"))
	if err != nil {
		return 0
	}
	for _, r := range strings.Split(strings.TrimSpace(string(b)), "\n") {
		if r == line {
			n++
		}
	}
	return n
}

func (h *harness) logged(s string) func() bool {
	return func() bool { return strings.Contains(h.logs.String(), s) }
}

// after waits d once cond holds, so that a wrong restart has time to show.
func after(cond func() bool, d time.Duration) func() bool {
	var since time.Time
	return func() bool {
		if !cond() {
			return false
		}
		if since.IsZero() {
			since = time.Now()
		}
		return time.Since(since) >= d
	}
}

// A node idle at the tip while a majority of its trusted peers work two
// blocks ahead is behind-stuck: heal records the restart, then restarts it.
func TestHealRestartsANodeBehind(t *testing.T) {
	h, p, al := newHealHarness(t, testChain)
	p.peers = ahead(5)
	require.NoError(t, h.runUntil(t, func() bool { return h.startsAt(t, "start v1.2.0 90") == 1 }))

	st := h.state(t)
	require.NotNil(t, st.Heal)
	require.Len(t, st.Heal.Restarts, 1)
	assert.Equal(t, "behind-stuck", st.Heal.Restarts[0].Reason)
	assert.Equal(t, int64(90), st.Heal.Restarts[0].Height)
	assert.Equal(t, 3, st.Heal.MaxRestarts)
	assert.Equal(t, int64(3600), st.Heal.WindowSeconds)

	events := al.named("heal-restart")
	require.Len(t, events, 1)
	e := events[0]
	assert.Equal(t, "node-1", e.Node)
	assert.Equal(t, RoleSentry, e.Role)
	assert.Equal(t, testChainID, e.ChainID)
	assert.Equal(t, int64(90), e.Height)
	assert.Equal(t, "v1.2.0", e.Version)
	assert.Contains(t, e.Detail, "condition=behind-stuck")
}

// Heal off (the default): the stuck node is reported, not restarted.
func TestHealOffOnlyAlerts(t *testing.T) {
	h, p, al := newHealHarness(t, testChain)
	h.cfg.Heal.Enabled = false
	p.peers = ahead(5)
	require.NoError(t, h.runUntil(t, after(h.logged("alert=node-stuck"), 300*time.Millisecond)))
	assert.Equal(t, 0, h.startsAt(t, "start v1.2.0 90"), "no restart")
	assert.Nil(t, h.state(t).Heal, "nothing counted against the budget")
	require.NotEmpty(t, al.named("node-stuck"))
	assert.Contains(t, al.named("node-stuck")[0].Detail, "heal is off")
}

// Trusted peers at our height: the network stalls, not the node.
func TestHealNetworkStallNoRestart(t *testing.T) {
	h, p, al := newHealHarness(t, testChain)
	p.peers = ahead(0)
	require.NoError(t, h.runUntil(t, after(h.logged("alert=network-stall"), 300*time.Millisecond)))
	assert.Equal(t, 0, h.startsAt(t, "start v1.2.0 90"), "no restart")
	assert.Len(t, al.named("network-stall"), 1, "repeated only every AlertRepeat")
	assert.Empty(t, al.named("heal-restart"))
}

// Peers that are not trusted prove nothing, however far ahead they claim
// to be: no-peers, a restart (spec 4.1), never a restore.
func TestHealUntrustedPeersAreNoEvidence(t *testing.T) {
	h, p, _ := newHealHarness(t, testChain)
	p.peers = func(h int64) []heal.Peer { return []heal.Peer{{ID: "evil", Working: h + 100}} }
	require.NoError(t, h.runUntil(t, func() bool { return h.startsAt(t, "start v1.2.0 90") == 1 }))
	assert.Equal(t, "no-peers", h.state(t).Heal.Restarts[0].Reason)
}

// At a voted halt the node sits at H while upgraded peers work on H+2:
// that looks like behind-stuck, and heal must not touch it (spec 4.2). The
// halt is not confirmed here (a long HaltConfirmAfter), so only the guard
// stands between the node and a restart.
func TestHealNeverActsAtAVotedHalt(t *testing.T) {
	chain := liveChain()
	chain.StayAt = liveHalt
	h, p, al := newHealHarness(t, chain)
	h.cfg.HaltParams = func(context.Context) (HaltParams, error) {
		if readHeight(h.dataDir) >= liveVoted {
			return HaltParams{Height: liveHalt, Floor: liveFloor}, nil
		}
		return HaltParams{Height: 60, Floor: "v1.2.0"}, nil
	}
	h.cfg.HaltConfirmAfter = time.Hour
	p.peers = ahead(5)
	require.NoError(t, h.runUntil(t, after(func() bool {
		return readHeight(h.dataDir) == liveHalt && h.logged("heal does not act")()
	}, 300*time.Millisecond)))
	assert.Equal(t, 0, h.startsAt(t, "start v1.2.0 75"), h.logs.String())
	assert.Empty(t, al.named("heal-restart"))
	assert.Empty(t, h.state(t).Heal.Restarts)
}

// Halt params that cannot be read: the halt state is unknown, and heal
// alerts but restarts nothing, whatever the role (Lours, 2026-12-10).
func TestHealNeverActsOnAnUnknownHaltState(t *testing.T) {
	for _, role := range []string{RoleValidator, RoleSentry, RoleSnapshotter} {
		t.Run(role, func(t *testing.T) {
			h, p, al := newHealHarness(t, testChain)
			h.cfg.Role = role
			h.cfg.HaltParams = func(context.Context) (HaltParams, error) { return HaltParams{}, errors.New("abci_query timeout") }
			p.peers = ahead(5)
			require.NoError(t, h.runUntil(t, after(h.logged("alert=halt-unknown"), 300*time.Millisecond)))
			assert.Equal(t, 0, h.startsAt(t, "start v1.2.0 90"), "no restart")
			assert.Empty(t, al.named("heal-restart"))
			require.NotEmpty(t, al.named("halt-unknown"))
			assert.Contains(t, al.named("halt-unknown")[0].Detail, "no restart while the halt state is unknown")
		})
	}
}

// A hung RPC leaves the halt state unknown too: alert only.
func TestHealRPCHungOnlyAlerts(t *testing.T) {
	h, _, al := newHealHarness(t, testChain)
	h.cfg.Probe = &hungProbe{}
	require.NoError(t, h.runUntil(t, after(h.logged("alert=halt-unknown"), 300*time.Millisecond)))
	assert.Equal(t, 0, h.startsAt(t, "start v1.2.0 90"), "no restart")
	assert.Contains(t, al.named("halt-unknown")[0].Detail, "condition=rpc-hung")
}

type hungProbe struct{}

func (hungProbe) Sample(context.Context) heal.Sample {
	return heal.Sample{At: time.Now(), Err: errors.New("context deadline exceeded")}
}

func (hungProbe) Signed(context.Context, int64, string) (bool, bool, error) {
	return false, false, errors.New("hung")
}

// The budget allows MaxRestarts in its window, each after a longer hold;
// then heal stops acting and leaves the node running (spec 4.3 step 3),
// across restarts of the supervisor, until gnosupervisor resume.
func TestHealBudgetExhausted(t *testing.T) {
	h, p, al := newHealHarness(t, testChain)
	h.cfg.Heal.MaxRestarts = 2
	p.peers = ahead(5)
	require.NoError(t, h.runUntil(t, after(h.logged("alert=heal-exhausted"), 300*time.Millisecond)))
	assert.Equal(t, 2, h.startsAt(t, "start v1.2.0 90"), "two restarts")
	st := h.state(t)
	require.Len(t, st.Heal.Restarts, 2)
	require.NotNil(t, st.Heal.Exhausted)
	assert.Equal(t, HealExhausted, st.Heal.Exhausted.Reason)
	assert.Nil(t, st.Stopped, "the node is left running: no sticky stop")
	assert.Len(t, al.named(HealExhausted), 1)

	// A restarted supervisor runs the node, reports the heal stop, and
	// still does not heal.
	h.logs.mu.Lock()
	h.logs.b.Reset()
	h.logs.mu.Unlock()
	require.NoError(t, h.runUntil(t, after(h.logged("alert=heal-exhausted"), 300*time.Millisecond)))
	assert.Equal(t, 3, h.startsAt(t, "start v1.2.0 90"), "started once, not healed")
	assert.Len(t, h.state(t).Heal.Restarts, 2)
}

// With heal on, a gnoland that keeps exiting is restarted within the
// budget, then stopped for good (crash-loop): the stop survives a restart of
// the supervisor, which a restart counter in memory would not.
func TestHealCrashLoopStops(t *testing.T) {
	chain := testChain
	chain.CrashFrom = 60
	h, _, al := newHealHarness(t, chain)
	h.cfg.Heal.MaxRestarts = 2
	h.cfg.MaxRestarts = 10
	err := h.runUntil(t, func() bool { return false })
	require.ErrorIs(t, err, ErrStopped)
	st := h.state(t)
	require.NotNil(t, st.Stopped)
	assert.Equal(t, StopCrashLoop, st.Stopped.Reason)
	require.Len(t, st.Heal.Restarts, 2)
	assert.Equal(t, "crash", st.Heal.Restarts[0].Reason)
	assert.Equal(t, 3, h.startsAt(t, "start v1.2.0 60"))
	assert.Len(t, al.named(StopCrashLoop), 1)

	require.ErrorIs(t, h.runUntil(t, func() bool { return false }), ErrStopped)
	assert.Equal(t, 3, h.startsAt(t, "start v1.2.0 60"), "no start while stopped")
}

// The budget is read from the state file: restarts a previous supervisor
// made count.
func TestHealBudgetSurvivesTheSupervisor(t *testing.T) {
	chain := testChain
	chain.CrashFrom = 90
	h, _, _ := newHealHarness(t, chain)
	h.cfg.MaxRestarts = 10
	writeHeight(h.dataDir, 90)
	now := time.Now().UTC()
	st := &State{Heal: &HealState{Restarts: []Restart{
		{At: now.Add(-2 * time.Hour), Reason: "crash", Height: 80}, // out of the window
		{At: now.Add(-10 * time.Minute), Reason: "crash", Height: 90},
		{At: now.Add(-5 * time.Minute), Reason: "behind-stuck", Height: 90},
	}}}
	require.NoError(t, st.Save(h.dataDir))
	require.ErrorIs(t, h.runUntil(t, func() bool { return false }), ErrStopped)
	assert.Equal(t, 2, h.startsAt(t, "start v1.2.0 90"), "one restart left in the window")
	assert.Len(t, h.state(t).Heal.Restarts, 3)
}

// Heal off: crashes keep the milestone 2 rule (MaxRestarts in a row, then
// an error, no sticky stop, no budget).
func TestHealOffCrashKeepsTheOldRule(t *testing.T) {
	chain := testChain
	chain.CrashFrom = 60
	h, _, _ := newHealHarness(t, chain)
	h.cfg.Heal.Enabled = false
	err := h.runUntil(t, func() bool { return false })
	require.Error(t, err)
	assert.NotErrorIs(t, err, ErrStopped)
	assert.Contains(t, err.Error(), "giving up")
	assert.Nil(t, h.state(t).Heal)
	assert.Nil(t, h.state(t).Stopped)
}

func TestCheckSignatures(t *testing.T) {
	logs := &syncBuffer{}
	al := &fakeAlerts{}
	missFrom := int64(10)
	p := &fakeProbe{signed: func(h int64) (bool, bool) { return h < missFrom, true }}
	c := Config{Probe: p, Alerts: al, Log: slogTo(logs), Role: RoleValidator,
		Heal: HealConfig{MissedBlocksAlert: 3, AlertRepeat: time.Hour}}
	rep := newRepeater(&c)
	sig := &signatures{}
	sample := func(h int64) heal.Sample { return heal.Sample{Height: h, Validator: "g1me"} }

	c.checkSignatures(context.Background(), rep, sig, sample(5)) // starts from here
	assert.Equal(t, int64(4), sig.last)
	c.checkSignatures(context.Background(), rep, sig, sample(12)) // 10, 11 missed
	assert.Equal(t, 2, sig.missed)
	assert.Empty(t, al.named("validator-missing-signatures"))
	c.checkSignatures(context.Background(), rep, sig, sample(13)) // 12 missed
	require.Len(t, al.named("validator-missing-signatures"), 1)
	assert.Equal(t, int64(12), al.named("validator-missing-signatures")[0].Height)

	// Signing again resets the count; out of the validator set is no miss.
	missFrom = 1000
	c.checkSignatures(context.Background(), rep, sig, sample(14))
	assert.Zero(t, sig.missed)
	assert.Empty(t, al.named("validator-not-in-set"))
	p.signed = func(int64) (bool, bool) { return false, false }
	c.checkSignatures(context.Background(), rep, sig, sample(20))
	assert.Zero(t, sig.missed)
	// Out of the set is an alert of its own, raised once per AlertRepeat.
	require.Len(t, al.named("validator-not-in-set"), 1)
	assert.Equal(t, int64(19), al.named("validator-not-in-set")[0].Height)
	c.checkSignatures(context.Background(), rep, sig, sample(21))
	assert.Len(t, al.named("validator-not-in-set"), 1)
	// Back in the set: cleared, and raised again the next time.
	p.signed = func(int64) (bool, bool) { return true, true }
	c.checkSignatures(context.Background(), rep, sig, sample(22))
	p.signed = func(int64) (bool, bool) { return false, false }
	c.checkSignatures(context.Background(), rep, sig, sample(23))
	assert.Len(t, al.named("validator-not-in-set"), 2)

	// Far behind: start again near the top, not from the history.
	c.checkSignatures(context.Background(), rep, sig, sample(5000))
	assert.Equal(t, int64(4999), sig.last)
}

func TestWatchDown(t *testing.T) {
	logs := &syncBuffer{}
	al := &fakeAlerts{}
	c := Config{Alerts: al, Log: slogTo(logs), PollInterval: 5 * time.Millisecond,
		Heal: HealConfig{DowntimeAlertAfter: 20 * time.Millisecond, AlertRepeat: time.Hour}}
	d := &downtime{}
	d.set(true)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { c.watchDown(ctx, d, nil); close(done) }()
	time.Sleep(60 * time.Millisecond)
	assert.Empty(t, al.named("validator-down"), "up")
	d.set(false)
	require.Eventually(t, func() bool { return len(al.named("validator-down")) == 1 }, 5*time.Second, 5*time.Millisecond)
	cancel()
	<-done
}

func TestAlertEvent(t *testing.T) {
	c := Config{NodeName: "n", Role: RoleValidator, ChainID: "gnoland-1"}
	e := c.alertEvent("switching", []any{"halt_height", int64(75), "from", "v1.2.0", "to", "v1.3.0"})
	assert.Equal(t, int64(75), e.Height)
	assert.Equal(t, "halt_height=75 from=v1.2.0 to=v1.3.0", e.Detail)
	e = c.alertEvent("heal-restart", []any{"height", int64(90), "version", "v1.2.0", "condition", "behind-stuck"})
	assert.Equal(t, int64(90), e.Height)
	assert.Equal(t, "v1.2.0", e.Version)
	assert.Equal(t, "condition=behind-stuck", e.Detail)
	assert.Equal(t, "gnoland-1", e.ChainID)
	assert.False(t, e.Time.IsZero())
}

// A halt voted for a height still ahead blocks heal from the vote on: a
// node stuck below it is left to the upgrade path.
func TestHealNeverActsBeforeAVotedHalt(t *testing.T) {
	h, p, al := newHealHarness(t, testChain)
	h.cfg.HaltParams = func(context.Context) (HaltParams, error) { return HaltParams{Height: 500, Floor: "v1.3.0"}, nil }
	p.peers = ahead(5)
	require.NoError(t, h.runUntil(t, after(h.logged("heal does not act"), 300*time.Millisecond)))
	assert.Equal(t, 0, h.startsAt(t, "start v1.2.0 90"), "no restart")
	assert.Empty(t, al.named("heal-restart"))
	assert.Contains(t, h.logs.String(), "the guard ends at 502")
}

// A validator with no trusted peer connected has no evidence that its
// network runs: no restart.
func TestHealValidatorWithNoPeersOnlyAlerts(t *testing.T) {
	h, _, al := newHealHarness(t, testChain)
	h.cfg.Role = RoleValidator
	require.NoError(t, h.runUntil(t, after(h.logged("alert=node-stuck"), 300*time.Millisecond)))
	assert.Equal(t, 0, h.startsAt(t, "start v1.2.0 90"), "no restart")
	assert.Contains(t, al.named("node-stuck")[0].Detail, "no trusted peer")
}

// The guard is checked again under the state lock: a halt the live watcher
// recorded after the guard ran blocks the restart; a crash restart is not
// heal's and is not blocked.
func TestRecordRestartRechecksTheState(t *testing.T) {
	dir := t.TempDir()
	c := &Config{DataDir: dir, Heal: HealConfig{MaxRestarts: 3, Window: time.Hour}}
	l := &live{c: c, st: &State{Pending: &Pending{Height: 100, Floor: "v2.0.0"}}}
	out, err := l.recordRestart("behind-stuck", 90)
	require.NoError(t, err)
	assert.Equal(t, restartBlocked, out)
	assert.Nil(t, l.st.Heal)

	out, err = l.recordRestart(restartCrash, 90)
	require.NoError(t, err)
	assert.Equal(t, restartAllowed, out)

	l.st.Pending, l.st.Switching = nil, &Switch{Height: 100}
	out, err = l.recordRestart("no-peers", 90)
	require.NoError(t, err)
	assert.Equal(t, restartBlocked, out)
}

// A node in the validator set run without --role validator is not healed:
// the validator rules depend on the role.
func TestHealRoleMismatchBlocksHeal(t *testing.T) {
	h, p, al := newHealHarness(t, testChain)
	p.peers = ahead(5)
	p.power = 10
	require.NoError(t, h.runUntil(t, after(h.logged("alert=node-stuck"), 300*time.Millisecond)))
	assert.Equal(t, 0, h.startsAt(t, "start v1.2.0 90"), "no restart")
	require.Len(t, al.named("role-mismatch"), 1)
	assert.Contains(t, al.named("node-stuck")[0].Detail, "voting power")
}

// Heal off: no role-mismatch noise, and a stall is still alerted.
func TestHealOffWithVotingPowerStillAlerts(t *testing.T) {
	h, p, al := newHealHarness(t, testChain)
	h.cfg.Heal.Enabled = false
	h.cfg.Role = ""
	p.peers = ahead(0)
	p.power = 10
	require.NoError(t, h.runUntil(t, after(h.logged("alert=network-stall"), 300*time.Millisecond)))
	assert.Empty(t, al.named("role-mismatch"))
}

// A height that stops moving adds no block to check: the alerts already
// raised are still raised again every AlertRepeat.
func TestCheckSignaturesRepeatsAlertsOnAFrozenHeight(t *testing.T) {
	al := &fakeAlerts{}
	p := &fakeProbe{signed: func(int64) (bool, bool) { return false, true }}
	c := Config{Probe: p, Alerts: al, Log: discard, Role: RoleValidator,
		Heal: HealConfig{MissedBlocksAlert: 2, AlertRepeat: time.Millisecond}}
	rep := newRepeater(&c)
	sig := &signatures{}
	sample := func(h int64) heal.Sample { return heal.Sample{Height: h, Validator: "g1me"} }

	c.checkSignatures(context.Background(), rep, sig, sample(5))
	c.checkSignatures(context.Background(), rep, sig, sample(8)) // 5, 6, 7 missed
	require.Len(t, al.named("validator-missing-signatures"), 1)
	time.Sleep(5 * time.Millisecond)
	c.checkSignatures(context.Background(), rep, sig, sample(8)) // frozen
	assert.Len(t, al.named("validator-missing-signatures"), 2, "reminded on a frozen height")

	p.signed = func(int64) (bool, bool) { return false, false }
	c.checkSignatures(context.Background(), rep, sig, sample(9))
	require.Len(t, al.named("validator-not-in-set"), 1)
	time.Sleep(5 * time.Millisecond)
	c.checkSignatures(context.Background(), rep, sig, sample(9)) // frozen
	assert.Len(t, al.named("validator-not-in-set"), 2, "reminded on a frozen height")

	// No block checked yet: nothing is known, nothing is raised.
	al2 := &fakeAlerts{}
	c2 := c
	c2.Alerts = al2
	c2.Probe = &fakeProbe{signedErr: errors.New("down")}
	c2.checkSignatures(context.Background(), newRepeater(&c2), &signatures{}, sample(9))
	assert.Empty(t, al2.named("validator-not-in-set"))
}
