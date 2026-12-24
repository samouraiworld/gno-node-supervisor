package supervisor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gnolang/gno/gno.land/pkg/upgrades"

	"github.com/samouraiworld/gno-node-supervisor/internal/alert"
	"github.com/samouraiworld/gno-node-supervisor/internal/heal"
	"github.com/samouraiworld/gno-node-supervisor/internal/metrics"
)

// The patch tests run testChain at its tip on v1.2.0; the ledger server adds
// the rolling patch v1.2.1, whose fixture digest is patchDigest.
var patchDigest = "sha256:" + strings.Repeat("5", 64)

// patchNow is the watcher's clock in these tests: inside the default window.
var patchNow = time.Date(2026, 12, 22, 8, 0, 0, 0, time.UTC)

func patchLedger(t *testing.T, extra ...fixtureEntry) *upgrades.Ledger {
	t.Helper()
	return fixtureLedger(t, testSHA, slices.Concat(testEntries, extra)...)
}

// ledgerServer serves the ledger the test sets.
type ledgerServer struct {
	mu   sync.Mutex
	body []byte
	hits int
}

func (s *ledgerServer) set(t *testing.T, l *upgrades.Ledger) {
	t.Helper()
	b, err := json.Marshal(l)
	require.NoError(t, err)
	s.mu.Lock()
	s.body = b
	s.mu.Unlock()
}

func (s *ledgerServer) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hits++
	w.Write(s.body)
}

// fakeTags resolves a release tag to the digest the test sets, by default
// the fixture's.
type fakeTags struct {
	mu      sync.Mutex
	digests map[string]string
	refs    []string // the repositories asked for
}

func (f *fakeTags) resolve(_ context.Context, ref, version string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.refs = append(f.refs, ref)
	if d, ok := f.digests[version]; ok {
		return d, nil
	}
	if version == "v1.2.1" {
		return patchDigest, nil
	}
	return "", errors.New("no such tag")
}

// newPatchHarness is the live harness at the tip of testChain on v1.2.0,
// with auto-patch on and its ledger server serving testEntries plus v1.2.1.
func newPatchHarness(t *testing.T, chain fakeChain) (*harness, *ledgerServer, *fakeAlerts, *fakeTags) {
	t.Helper()
	h, _ := newLiveHarness(t, chain)
	h.cfg.HaltParams = func(context.Context) (HaltParams, error) { return HaltParams{Height: 60, Floor: "v1.2.0"}, nil }
	al := &fakeAlerts{}
	h.cfg.Alerts = al
	h.cfg.NodeName, h.cfg.Role, h.cfg.ChainID = "node-1", RoleSentry, testChainID
	writeHeight(h.dataDir, 85)

	ls := &ledgerServer{}
	ls.set(t, patchLedger(t, fixtureEntry{version: "v1.2.1", halt: rolling}))
	srv := httptest.NewServer(ls)
	t.Cleanup(srv.Close)
	tags := &fakeTags{digests: map[string]string{}}
	h.cfg.Patch = PatchConfig{
		Enabled:    true,
		URL:        srv.URL,
		Interval:   10 * time.Millisecond,
		Delay:      24 * time.Hour,
		Window:     PatchWindow{Start: 7 * time.Hour, End: 11 * time.Hour},
		Soak:       2 * time.Hour,
		ResolveTag: tags.resolve,
		now:        func() time.Time { return patchNow },
	}
	return h, ls, al, tags
}

func (f *fakeAlerts) names() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for _, e := range f.events {
		out = append(out, e.Event)
	}
	return out
}

func (f *fakeAlerts) sent(name string) func() bool {
	return func() bool { return len(f.named(name)) > 0 }
}

// startedAnd is stop once the child has started too.
func (h *harness) startedAnd(stop func() bool) func() bool {
	return func() bool {
		_, err := os.Stat(filepath.Join(h.dataDir, "runs.log"))
		return err == nil && stop()
	}
}

func (f *fakeArtifacts) didPrepare(version string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Contains(f.prepared, version)
}

func TestWatchPatchAnnouncesAndPrepares(t *testing.T) {
	h, _, al, tags := newPatchHarness(t, testChain)
	require.NoError(t, h.runUntil(t, h.startedAnd(al.sent("patch-ready"))))

	names := al.names()
	avail, ready := slices.Index(names, "patch-available"), slices.Index(names, "patch-ready")
	require.GreaterOrEqual(t, avail, 0, "%v", names)
	assert.Less(t, avail, ready, "%v", names)
	e := al.named("patch-available")[0]
	assert.Equal(t, "v1.2.1", e.Version)
	assert.Contains(t, e.Detail, "digest="+patchDigest)
	assert.Contains(t, e.Detail, "from=v1.2.0")
	assert.Contains(t, e.Detail, "apply_after=2026-12-23T08:00:00Z")
	assert.Contains(t, e.Detail, "veto=gnosupervisor patch-veto --data-dir "+h.dataDir+" --version v1.2.1")
	assert.Len(t, al.named("patch-available"), 1, "announced once")

	st := h.state(t)
	require.NotNil(t, st.Patch)
	assert.Equal(t, PatchState{Version: "v1.2.1", Digest: patchDigest, RangeVersion: "v1.2.0", From: "v1.2.0", SeenAt: patchNow, Ready: true}, *st.Patch)
	require.NotNil(t, st.Source)
	assert.Equal(t, h.cfg.Patch.URL, st.Source.URL)
	assert.Equal(t, patchNow, st.Source.LastOK)
	assert.True(t, h.arts.didPrepare("v1.2.1"))
	// The patch is not the operator's: its signature is checked, from a
	// bundle the store fetches.
	for _, leg := range h.arts.legsOf("v1.2.1") {
		assert.True(t, leg.Signed, "the patch leg is prepared Signed")
		assert.Nil(t, leg.Bundle)
		assert.Equal(t, patchDigest, *leg.Entry.Image.Digest)
	}
	// The tag is resolved in the repository of the entry's own image.
	tags.mu.Lock()
	assert.Equal(t, "ghcr.io/gnolang/gno/gnoland", tags.refs[0])
	tags.mu.Unlock()
	// Announced and prepared, not applied: the node was not restarted.
	assert.Equal(t, []string{"start v1.2.0 85"}, h.runs(t))

	// A restarted supervisor keeps the candidate and its announcement time:
	// no second patch-available, no second patch-ready.
	require.NoError(t, h.runUntil(t, func() bool { return h.arts.countPrepared("v1.2.1") >= 2 }))
	assert.Len(t, al.named("patch-available"), 1)
	assert.Len(t, al.named("patch-ready"), 1)
	assert.Equal(t, patchNow, h.state(t).Patch.SeenAt)
}

func (f *fakeArtifacts) legsOf(version string) []Leg {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []Leg
	for _, leg := range f.legs {
		if leg.Version == version {
			out = append(out, leg)
		}
	}
	return out
}

func (f *fakeArtifacts) countPrepared(version string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, v := range f.prepared {
		if v == version {
			n++
		}
	}
	return n
}

// patchRefused waits for patch-refused and checks the patch never became
// ready.
func patchRefused(t *testing.T, h *harness, al *fakeAlerts, reason string) {
	t.Helper()
	require.NoError(t, h.runUntil(t, h.startedAnd(al.sent("patch-refused"))))
	e := al.named("patch-refused")[0]
	assert.Equal(t, "v1.2.1", e.Version)
	assert.Contains(t, e.Detail, "reason="+reason)
	assert.Empty(t, al.named("patch-ready"))
	st := h.state(t)
	require.NotNil(t, st.Patch)
	assert.False(t, st.Patch.Ready)
	assert.Equal(t, []string{"start v1.2.0 85"}, h.runs(t))
}

func TestWatchPatchRefusesDigestMismatch(t *testing.T) {
	h, _, al, tags := newPatchHarness(t, testChain)
	tags.digests["v1.2.1"] = "sha256:" + strings.Repeat("e", 64)
	patchRefused(t, h, al, "digest")
	assert.False(t, h.arts.didPrepare("v1.2.1"), "nothing pulled")
}

func TestWatchPatchRefusesBadSignature(t *testing.T) {
	h, _, al, _ := newPatchHarness(t, testChain)
	h.arts.fail = map[string]error{"v1.2.1": errors.New("signature: no signature of the release policy")}
	patchRefused(t, h, al, "prepare")
	assert.Contains(t, al.named("patch-refused")[0].Detail, "no signature of the release policy")
}

func TestWatchPatchNotApproved(t *testing.T) {
	h, _, al, _ := newPatchHarness(t, testChain)
	path := filepath.Join(t.TempDir(), "approved")
	writeApprovals(t, path, "v1.2.0@sha256:"+strings.Repeat("9", 64))
	h.cfg.Approvals = &Approvals{Path: path}
	patchRefused(t, h, al, "not-approved")
	assert.False(t, h.arts.didPrepare("v1.2.1"), "an unapproved patch is never pulled")

	// Retried: approved later, it gets ready.
	writeApprovals(t, path, "v1.2.1@"+patchDigest)
	require.NoError(t, h.runUntil(t, h.startedAnd(al.sent("patch-ready"))))
	assert.True(t, h.state(t).Patch.Ready)
}

func TestWatchPatchWithdrawnBeforeApply(t *testing.T) {
	h, ls, al, _ := newPatchHarness(t, testChain)
	require.NoError(t, h.runUntil(t, h.startedAnd(func() bool {
		if len(al.named("patch-available")) > 0 {
			ls.set(t, patchLedger(t))
		}
		return len(al.named("patch-withdrawn")) > 0
	})))
	e := al.named("patch-withdrawn")[0]
	assert.Equal(t, "v1.2.1", e.Version)
	st := h.state(t)
	assert.True(t, st.Patch == nil || st.Patch.Version == "", "%+v", st.Patch)
	assert.Len(t, al.named("patch-available"), 1)
	assert.Equal(t, []string{"start v1.2.0 85"}, h.runs(t))
}

// R6: a patch the node runs that the remote ledger drops stays; the
// supervisor says so once and skips every fetch that lacks it.
func TestWatchPatchWithdrawnAfterApply(t *testing.T) {
	chain := testChain
	chain.Ranges = []fakeRange{{1, 30, []string{"v1.0.0"}}, {31, 60, []string{"v1.1.0", "v1.1.1"}}, {61, 0, []string{"v1.2.0", "v1.2.1"}}}
	h, ls, al, _ := newPatchHarness(t, chain)
	require.NoError(t, SaveStoredLedger(h.dataDir, patchLedger(t, fixtureEntry{version: "v1.2.1", halt: rolling})))
	st := &State{Patch: &PatchState{Version: "v1.2.1", Digest: patchDigest, RangeVersion: "v1.2.0", From: "v1.2.0",
		SeenAt: patchNow.Add(-48 * time.Hour), Ready: true, ApplyHeight: 80, AppliedAt: patchNow.Add(-24 * time.Hour)}}
	require.NoError(t, st.Save(h.dataDir))
	ls.set(t, patchLedger(t))

	require.NoError(t, h.runUntil(t, h.startedAnd(func() bool {
		ls.mu.Lock()
		defer ls.mu.Unlock()
		return ls.hits >= 4
	})))
	require.Len(t, al.named("patch-withdrawn"), 1)
	assert.Contains(t, al.named("patch-withdrawn")[0].Detail, "the node keeps it; gnosupervisor resume --patch drops it")
	assert.Empty(t, al.named("patch-source-refused"))
	got := h.state(t).Patch
	assert.Equal(t, "v1.2.1", got.Withdrawn)
	assert.Equal(t, "v1.2.1", got.Version)
	assert.Equal(t, []string{"start v1.2.1 85"}, h.runs(t))
}

// A patch this node rolled back that the remote ledger then drops: the
// alert and the fetch result say the node rolled it back, not that it runs
// it.
func TestWatchPatchWithdrawnAfterRollback(t *testing.T) {
	h, ls, al, _ := newPatchHarness(t, patchChain())
	require.NoError(t, SaveStoredLedger(h.dataDir, patchLedger(t, fixtureEntry{version: "v1.2.1", halt: rolling})))
	st := &State{Patch: &PatchState{Version: "v1.2.1", Digest: patchDigest, RangeVersion: "v1.2.0", From: "v1.2.0",
		SeenAt: patchNow.Add(-48 * time.Hour), Ready: true, ApplyHeight: 80, AppliedAt: patchNow.Add(-24 * time.Hour),
		Refused: []string{"v1.2.1"}}}
	require.NoError(t, st.Save(h.dataDir))
	ls.set(t, patchLedger(t))

	require.NoError(t, h.runUntil(t, h.startedAnd(func() bool { return ls.hitCount() >= 4 })))
	require.Len(t, al.named("patch-withdrawn"), 1)
	detail := al.named("patch-withdrawn")[0].Detail
	assert.Contains(t, detail, "this node rolled back: the node keeps v1.2.0")
	assert.NotContains(t, detail, "the node keeps it")
	got := h.state(t)
	assert.Equal(t, "v1.2.1", got.Patch.Withdrawn)
	assert.Contains(t, got.Source.LastResult, "which this node rolled back")
	assert.Equal(t, []string{"start v1.2.0"}, slices.Compact(trimHeights(h.runs(t))))
}

func TestWatchPatchSourceRefused(t *testing.T) {
	h, ls, al, _ := newPatchHarness(t, testChain)
	other := patchLedger(t, fixtureEntry{version: "v1.2.1", halt: rolling})
	other.ChainID = "other-1"
	ls.set(t, other)
	require.NoError(t, h.runUntil(t, h.startedAnd(func() bool {
		ls.mu.Lock()
		defer ls.mu.Unlock()
		return ls.hits >= 4
	})), "the supervisor goes on")
	refused := al.named("patch-source-refused")
	require.Len(t, refused, 1, "once per reason")
	assert.Contains(t, refused[0].Detail, `chain id "other-1"`)
	assert.Contains(t, refused[0].Detail, "reason=chain-id")
	assert.Empty(t, al.named("patch-available"))
	st := h.state(t)
	assert.Nil(t, st.Stopped)
	assert.Nil(t, st.Patch)
	require.NotNil(t, st.Source)
	assert.True(t, st.Source.LastOK.IsZero())
	assert.Contains(t, st.Source.LastResult, "refused")
	assert.Equal(t, []string{"start v1.2.0 85"}, h.runs(t))
}

// gnosupervisor init recorded v1.2.2 at the last halt (the operator's
// ledger lists it, pending its build); the remote ledger offers v1.2.1
// instead: below what runs, it is refused.
func TestWatchPatchDowngradeRefused(t *testing.T) {
	chain := testChain
	chain.Ranges = []fakeRange{{1, 30, []string{"v1.0.0"}}, {31, 60, []string{"v1.1.0", "v1.1.1"}}, {61, 0, []string{"v1.2.0", "v1.2.1", "v1.2.2"}}}
	h, _, al, _ := newPatchHarness(t, chain)
	require.NoError(t, SaveStoredLedger(h.dataDir, patchLedger(t, fixtureEntry{version: "v1.2.2", halt: rolling, pending: true})))
	initDigest := "sha256:" + strings.Repeat("c", 64)
	st := &State{Switches: []Switch{{Height: 60, Version: "v1.2.2", Image: "ghcr.io/gnolang/gno/gnoland", Digest: initDigest, Init: true}}}
	require.NoError(t, st.Save(h.dataDir))

	require.NoError(t, h.runUntil(t, h.startedAnd(al.sent("patch-refused"))))
	e := al.named("patch-refused")[0]
	assert.Equal(t, "v1.2.1", e.Version)
	assert.Contains(t, e.Detail, "reason=downgrade")
	assert.Empty(t, al.named("patch-available"))
	assert.Nil(t, h.state(t).Patch)
	assert.False(t, h.arts.didPrepare("v1.2.1"))
	assert.Equal(t, []string{"start v1.2.2 85"}, h.runs(t))
}

// The node runs v1.2.2, a later patch of the last range that a live switch
// at its halt recorded. Every fetched ledger records v1.2.0 as the upgrade at
// that halt, so it is refused once (switches), no candidate is tracked and
// the node is not restarted. The downgrade refusal of v1.2.1 cannot be
// reached from here, because no fetched ledger is accepted:
// TestWatchPatchDowngradeRefused reaches it through gnosupervisor init.
func TestWatchPatchAfterLiveSwitchToALaterPatch(t *testing.T) {
	chain := testChain
	chain.Ranges = []fakeRange{{1, 30, []string{"v1.0.0"}}, {31, 60, []string{"v1.1.0", "v1.1.1"}}, {61, 0, []string{"v1.2.0", "v1.2.1", "v1.2.2"}}}
	h, ls, al, _ := newPatchHarness(t, chain)
	entries := slices.Concat(testEntries, []fixtureEntry{{version: "v1.2.1", halt: rolling}, {version: "v1.2.2", halt: rolling, pending: true}})
	h.cfg.Plan = newPlan(fixtureLedger(t, testSHA, entries...))
	ls.set(t, fixtureLedger(t, testSHA, entries...))
	st := &State{Switches: []Switch{{Height: 60, From: "v1.1.1", Version: "v1.2.2", Image: "ghcr.io/gnolang/gno/gnoland",
		Digest: "sha256:" + strings.Repeat("c", 64), At: patchNow.Add(-72 * time.Hour)}}}
	require.NoError(t, st.Save(h.dataDir))

	require.NoError(t, h.runUntil(t, h.startedAnd(func() bool {
		ls.mu.Lock()
		defer ls.mu.Unlock()
		return ls.hits >= 4
	})), "the supervisor goes on")
	refused := al.named("patch-source-refused")
	require.Len(t, refused, 1, "once per reason over several fetches")
	assert.Contains(t, refused[0].Detail, "reason=switches")
	assert.Contains(t, refused[0].Detail, "the upgrade at height 60 is v1.2.0, but this node switched to v1.2.2 there")
	assert.Empty(t, al.named("patch-refused"))
	assert.Empty(t, al.named("patch-available"))
	assert.Nil(t, h.state(t).Patch)
	assert.False(t, h.arts.didPrepare("v1.2.1"))
	assert.Equal(t, []string{"start v1.2.2 85"}, h.runs(t), "no restart")
}

// The node replays history: no fetch until it runs the open last range.
func TestWatchPatchIdleBelowTheLastRange(t *testing.T) {
	chain := testChain
	chain.Tip = 55 // idle inside the range 31-60
	h, ls, _, _ := newPatchHarness(t, chain)
	writeHeight(h.dataDir, 0)
	start := time.Now()
	require.NoError(t, h.runUntil(t, func() bool {
		return readHeight(h.dataDir) >= 55 && time.Since(start) > 200*time.Millisecond
	}))
	ls.mu.Lock()
	defer ls.mu.Unlock()
	assert.Zero(t, ls.hits)
}

// The gate, tick by tick, on a live built by hand: no child, no sleep.

// staticProbe reports a node at height 1000, in sync, its last block a
// second old on the test's clock.
type staticProbe struct {
	mu    sync.Mutex
	clock func() time.Time
	s     heal.Sample
}

func (p *staticProbe) Sample(context.Context) heal.Sample {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.s
	s.BlockTime = p.clock().Add(-time.Second)
	return s
}

func (p *staticProbe) Signed(context.Context, int64, string) (bool, bool, error) {
	return true, true, nil
}

type testClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *testClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *testClock) add(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

type gateHarness struct {
	l      *live
	w      *patchWatch
	al     *fakeAlerts
	ls     *ledgerServer
	tags   *fakeTags
	logs   *syncBuffer
	clock  *testClock
	params HaltParams
	pmu    sync.Mutex
	cancel context.CancelFunc
}

func newGateHarness(t *testing.T) *gateHarness {
	t.Helper()
	return newGateHarnessWith(t, testEntries, patchLedger(t, fixtureEntry{version: "v1.2.1", halt: rolling}), &State{})
}

// newGateHarnessWith runs the operator's ledger at height 1000, with served
// as the remote ledger and st as the state on disk.
func newGateHarnessWith(t *testing.T, operator []fixtureEntry, served *upgrades.Ledger, st *State) *gateHarness {
	t.Helper()
	ls := &ledgerServer{}
	ls.set(t, served)
	srv := httptest.NewServer(ls)
	t.Cleanup(srv.Close)
	g := &gateHarness{al: &fakeAlerts{}, ls: ls, tags: &fakeTags{digests: map[string]string{}}, logs: &syncBuffer{},
		clock: &testClock{t: patchNow}, params: HaltParams{Height: 60, Floor: "v1.2.0"}}
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, LockFile), nil, 0o600))
	require.NoError(t, st.Save(dir))
	cfg := &Config{
		Plan:       newPlan(fixtureLedger(t, testSHA, operator...)),
		Artifacts:  &fakeArtifacts{dir: t.TempDir()},
		DataDir:    dir,
		BackoffMin: time.Millisecond,
		BackoffMax: 10 * time.Millisecond,
		Log:        slogTo(g.logs),
		Alerts:     g.al,
		NodeName:   "node-1", Role: RoleSentry, ChainID: testChainID,
		HaltParams: func(context.Context) (HaltParams, error) {
			g.pmu.Lock()
			defer g.pmu.Unlock()
			return g.params, nil
		},
		Probe: &staticProbe{clock: g.clock.now, s: heal.Sample{Height: 1000, Working: 1001}},
		Heal:  HealConfig{StuckAfter: 2 * time.Minute},
		Patch: PatchConfig{Enabled: true, URL: srv.URL, Interval: time.Hour, Window: PatchWindow{},
			ResolveTag: g.tags.resolve, now: g.clock.now},
	}
	g.start(t, cfg)
	t.Cleanup(func() { g.cancel(); g.w.wg.Wait() })
	return g
}

// start builds the live and its watcher from the state on disk, as Run does.
func (g *gateHarness) start(t *testing.T, cfg *Config) {
	t.Helper()
	st, err := LoadState(cfg.DataDir)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	l := &live{c: cfg, st: st, down: &downtime{}, ctx: ctx, patchApply: make(chan *upgrades.Ledger, 1)}
	leg, err := cfg.Plan.Resolve(1001)
	require.NoError(t, err)
	l.setRunning(leg)
	g.l, g.w, g.cancel = l, newPatchWatch(l), cancel
}

// restart stops the watcher and starts a new one from the state file: a
// restarted supervisor.
func (g *gateHarness) restart(t *testing.T) {
	t.Helper()
	g.cancel()
	g.w.wg.Wait()
	g.start(t, g.l.c)
}

// ready ticks until the candidate is prepared.
func (g *gateHarness) ready(t *testing.T) {
	t.Helper()
	require.True(t, g.w.tick(g.l.ctx))
	require.Eventually(t, func() bool { return g.w.readyFor() != "" }, 5*time.Second, time.Millisecond)
}

func (g *gateHarness) sent() *upgrades.Ledger {
	select {
	case l := <-g.l.patchApply:
		return l
	default:
		return nil
	}
}

func TestWatchPatchSendsWhenTheGateOpens(t *testing.T) {
	g := newGateHarness(t)
	g.ready(t)
	assert.Nil(t, g.sent(), "the gate is evaluated at the next fetch")
	g.w.tick(g.l.ctx)
	got := g.sent()
	require.NotNil(t, got)
	e, ok := got.Entry("v1.2.1")
	require.True(t, ok)
	assert.Equal(t, patchDigest, *e.Image.Digest)
	// Again at every gate tick until the run loop applies it: a ledger it
	// found stale, or ignored, is not the last word.
	g.w.tick(g.l.ctx)
	assert.NotNil(t, g.sent())
	require.NoError(t, g.l.update(func(st *State) bool { st.Patch.Applying = true; return true }))
	g.w.tick(g.l.ctx)
	assert.Nil(t, g.sent(), "the run loop applies it")
	assert.Empty(t, g.al.named("patch-deferred"))
}

func TestWatchPatchDeferred(t *testing.T) {
	g := newGateHarness(t)
	g.pmu.Lock()
	g.params = HaltParams{Height: 5000, Floor: "v1.3.0"}
	g.pmu.Unlock()
	g.ready(t)
	for range 3 {
		g.w.tick(g.l.ctx)
	}
	assert.Nil(t, g.sent())
	deferred := g.al.named("patch-deferred")
	require.Len(t, deferred, 1, "once per reason")
	assert.Contains(t, deferred[0].Detail, "reason=halt-scheduled")

	// The halt passed: the patch goes.
	g.pmu.Lock()
	g.params = HaltParams{Height: 900, Floor: "v1.3.0"}
	g.pmu.Unlock()
	g.w.tick(g.l.ctx)
	assert.NotNil(t, g.sent())
}

// levelPeersProbe is a node whose trusted peer works at its height: the
// evidence a validator's gate needs.
type levelPeersProbe struct{ staticProbe }

func (p *levelPeersProbe) SampleWithPeers(ctx context.Context) heal.Sample {
	s := p.Sample(ctx)
	s.Peers = []heal.Peer{{ID: "g1sentry", Working: s.Working}}
	return s
}

// A validator whose trusted peers give no height waits: its own fresh
// block does not show it is not behind the network.
func TestWatchPatchValidatorWithoutWitnessWaits(t *testing.T) {
	g := newGateHarness(t)
	g.l.c.Role = RoleValidator
	g.l.c.Heal.Trusted = map[string]bool{"g1sentry": true}
	g.restart(t)
	g.ready(t)
	for range 3 {
		g.w.tick(g.l.ctx)
	}
	assert.Nil(t, g.sent())
	deferred := g.al.named("patch-deferred")
	require.Len(t, deferred, 1)
	assert.Contains(t, deferred[0].Detail, "reason=not-in-sync")

	g.l.c.Probe = &levelPeersProbe{staticProbe{clock: g.clock.now, s: heal.Sample{Height: 1000, Working: 1001}}}
	g.restart(t)
	g.ready(t)
	g.w.tick(g.l.ctx)
	assert.NotNil(t, g.sent(), "a trusted peer at its height")
}

// A node in the validator set run as a sentry never takes the patch: it
// would restart with no wait for its sentries.
func TestWatchPatchRoleMismatchWaits(t *testing.T) {
	g := newGateHarness(t)
	g.l.c.Probe = &staticProbe{clock: g.clock.now, s: heal.Sample{Height: 1000, Working: 1001, VotingPower: 10}}
	g.restart(t)
	g.ready(t)
	for range 3 {
		g.w.tick(g.l.ctx)
	}
	assert.Nil(t, g.sent())
	deferred := g.al.named("patch-deferred")
	require.Len(t, deferred, 1)
	assert.Contains(t, deferred[0].Detail, "reason=role-mismatch")
}

// peersProbe is a node that commits blocks, so heal's sample reads no peer
// evidence, while most of its trusted peers work ahead of it.
type peersProbe struct{ staticProbe }

func (p *peersProbe) SampleWithPeers(ctx context.Context) heal.Sample {
	s := p.Sample(ctx)
	s.Peers = []heal.Peer{{ID: "g1peer1", Working: 1010}, {ID: "g1peer2", Working: 1010}}
	return s
}

// The gate's "not behind its trusted peers" check reads the peers on every
// sample: a node that commits blocks while lagging its peers waits.
func TestWatchPatchBehindItsPeersWaits(t *testing.T) {
	g := newGateHarness(t)
	g.l.c.Probe = &peersProbe{staticProbe{clock: g.clock.now, s: heal.Sample{Height: 1000, Working: 1001}}}
	g.l.c.Heal.Trusted = map[string]bool{"g1peer1": true, "g1peer2": true}
	g.restart(t)
	g.ready(t)
	for range 3 {
		g.w.tick(g.l.ctx)
	}
	assert.Nil(t, g.sent())
	deferred := g.al.named("patch-deferred")
	require.Len(t, deferred, 1)
	assert.Contains(t, deferred[0].Detail, "reason=not-in-sync")
}

func TestWatchPatchVetoed(t *testing.T) {
	g := newGateHarness(t)
	require.NoError(t, WritePatchVeto(g.l.c.DataDir, PatchVeto{Version: "v1.2.1", Reason: "checking", At: patchNow}))
	g.ready(t)
	for range 3 {
		g.w.tick(g.l.ctx)
	}
	assert.Nil(t, g.sent())
	require.Len(t, g.al.named("patch-vetoed"), 1, "once per veto")
	assert.Contains(t, g.al.named("patch-vetoed")[0].Detail, "gnosupervisor patch-veto --data-dir "+g.l.c.DataDir+" --cancel")
	assert.Empty(t, g.al.named("patch-deferred"))

	_, err := RemovePatchVeto(g.l.c.DataDir)
	require.NoError(t, err)
	g.w.tick(g.l.ctx)
	assert.NotNil(t, g.sent())
}

// A validator follows its sentries: all of them on the patch and in sync,
// for the soak, before it restarts.
func TestWatchPatchWaitsForSentries(t *testing.T) {
	g := newGateHarness(t)
	var mu sync.Mutex
	versions := map[string]string{"/a": "v1.2.0", "/b": "v1.2.1"}
	stale := map[string]bool{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		path := strings.TrimSuffix(r.URL.Path, "/status")
		bt := g.clock.now().Add(-time.Second)
		if stale[path] {
			bt = bt.Add(-10 * time.Minute)
		}
		w.Write([]byte(`{"result":{"node_info":{"network":"` + testChainID + `"},"build_version":"` + versions[path] +
			`","sync_info":{"catching_up":false,"latest_block_time":"` + bt.Format(time.RFC3339Nano) + `"}}}`))
	}))
	defer srv.Close()
	g.l.c.Role = RoleValidator
	g.l.c.Probe = &levelPeersProbe{staticProbe{clock: g.clock.now, s: heal.Sample{Height: 1000, Working: 1001}}}
	g.l.c.Heal.Trusted = map[string]bool{"g1sentry": true}
	g.l.c.Patch.Followers = []string{srv.URL + "/a", srv.URL + "/b"}
	g.l.c.Patch.Soak = 2 * time.Hour
	g.w = newPatchWatch(g.l)
	g.ready(t)

	g.w.tick(g.l.ctx)
	assert.Nil(t, g.sent())
	require.Len(t, g.al.named("patch-waiting"), 1)
	assert.Contains(t, g.al.named("patch-waiting")[0].Detail, srv.URL+"/a")

	// On the patch, but its last block is older than --stuck-after: a
	// sentry stalled with no peers still says catching_up false.
	mu.Lock()
	versions["/a"], stale["/a"] = "v1.2.1", true
	mu.Unlock()
	g.clock.add(3 * time.Hour)
	g.w.tick(g.l.ctx)
	assert.Nil(t, g.sent(), "a stalled sentry")
	g.clock.add(time.Hour) // no soak ran meanwhile

	mu.Lock()
	stale["/a"] = false
	mu.Unlock()
	g.w.tick(g.l.ctx) // the soak starts
	assert.Nil(t, g.sent())
	g.clock.add(time.Hour)
	g.w.tick(g.l.ctx)
	assert.Nil(t, g.sent())
	g.clock.add(time.Hour)
	g.w.tick(g.l.ctx)
	assert.NotNil(t, g.sent(), "the soak is over")
	assert.Len(t, g.al.named("patch-waiting"), 1, "every 6 h at most")
}

// 24 h without a good fetch: patch-source-unreachable, once in 6 h.
func TestWatchPatchSourceUnreachable(t *testing.T) {
	g := newGateHarness(t)
	g.l.c.Patch.URL = "http://127.0.0.1:1/upgrades.json"
	g.w = newPatchWatch(g.l)
	g.w.tick(g.l.ctx)
	assert.Empty(t, g.al.named("patch-source-unreachable"))
	g.clock.add(25 * time.Hour)
	g.w.tick(g.l.ctx)
	g.w.tick(g.l.ctx)
	require.Len(t, g.al.named("patch-source-unreachable"), 1)
	st := g.l.patchView()
	assert.Contains(t, st.source.LastResult, "unreachable")
	assert.True(t, st.source.LastOK.IsZero())
}

// A token in the ledger URL's query reaches no alert, log line, state file
// or status: they all show the URL without it.
func TestWatchPatchURLQueryRedacted(t *testing.T) {
	const secret = "s3cret"
	g := newGateHarness(t)
	notFound := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(notFound.Close)
	other := patchLedger(t, fixtureEntry{version: "v1.2.1", halt: rolling})
	other.ChainID = "other-1"
	g.ls.set(t, other)
	for _, u := range []string{
		"http://127.0.0.1:1/upgrades.json?token=" + secret,                // unreachable
		notFound.URL + "/upgrades.json?token=" + secret,                   // a status error
		g.l.c.Patch.URL + "/upgrades.json?token=" + secret + "#" + secret, // refused
	} {
		g.l.c.Patch.URL = u
		g.w = newPatchWatch(g.l)
		g.clock.add(25 * time.Hour)
		g.w.tick(g.l.ctx)
		g.w.tick(g.l.ctx)
	}
	require.NotEmpty(t, g.al.named("patch-source-unreachable"))
	require.NotEmpty(t, g.al.named("patch-source-refused"))
	g.al.mu.Lock()
	for _, e := range g.al.events {
		assert.NotContains(t, e.Detail, secret, e.Event)
	}
	g.al.mu.Unlock()
	assert.Contains(t, g.logs.String(), "status 404")
	assert.NotContains(t, g.logs.String(), secret)
	b, err := os.ReadFile(filepath.Join(g.l.c.DataDir, StateFile))
	require.NoError(t, err)
	assert.NotContains(t, string(b), secret)
	assert.Contains(t, g.l.patchView().source.URL, "/upgrades.json?xxxxx")
}

// A hostile ledger's validation error quotes its fields, several times
// each: what the state file, the logs and the alert keep of it is bounded,
// on one line.
func TestWatchPatchRefusalErrorBounded(t *testing.T) {
	g := newGateHarness(t)
	hostile := patchLedger(t, fixtureEntry{version: "v1.2.1", halt: rolling})
	hostile.Upgrades[4].Version = "v1.2.1\n" + strings.Repeat("A", 200_000)
	g.ls.set(t, hostile)
	g.w.tick(g.l.ctx)

	refused := g.al.named("patch-source-refused")
	require.Len(t, refused, 1)
	assert.Contains(t, refused[0].Detail, "reason=invalid")
	assert.Less(t, len(refused[0].Detail), 2*maxReportedErr)
	assert.NotContains(t, refused[0].Detail, "\n")
	result := g.l.patchView().source.LastResult
	assert.True(t, strings.HasPrefix(result, "refused: ledger is invalid"), result)
	assert.LessOrEqual(t, len(result), maxReportedErr+len("refused: ")+64)
	assert.NotContains(t, result, "\n")
	assert.Less(t, len(g.logs.String()), 8*maxReportedErr)
}

// Between fetches the gate is asked every minute while a prepared patch
// waits: it goes when the window opens, with no new fetch. The delay and
// the window are logged, not alerted.
func TestWatchPatchGateBetweenFetches(t *testing.T) {
	g := newGateHarness(t)
	g.l.c.Patch.Window = PatchWindow{Start: 7 * time.Hour, End: 11 * time.Hour}
	g.l.c.Patch.Delay = 30 * time.Minute
	g.clock.add(-2 * time.Hour) // 06:00
	assert.Equal(t, time.Hour, g.w.gateWait(time.Hour), "nothing waits for the gate yet")
	g.ready(t)
	assert.Equal(t, patchGateEvery, g.w.gateWait(time.Hour))
	assert.Equal(t, 10*time.Second, g.w.gateWait(10*time.Second))

	g.w.regate(g.l.ctx)
	assert.Nil(t, g.sent())
	assert.Contains(t, g.logs.String(), "reason=delay")
	g.clock.add(45 * time.Minute)
	g.w.regate(g.l.ctx)
	assert.Nil(t, g.sent())
	assert.Contains(t, g.logs.String(), "reason=window")
	g.clock.add(15 * time.Minute) // 07:00
	g.w.regate(g.l.ctx)
	assert.NotNil(t, g.sent())
	assert.Empty(t, g.al.named("patch-deferred"))
	g.ls.mu.Lock()
	assert.Equal(t, 1, g.ls.hits, "no fetch for the gate")
	g.ls.mu.Unlock()
	assert.Equal(t, patchGateEvery, g.w.gateWait(time.Hour), "sent, not applied yet: sent again at the next gate tick")
	require.NoError(t, g.l.update(func(st *State) bool { st.Patch.Applying = true; return true }))
	assert.Equal(t, patchGateEvery, g.w.gateWait(time.Hour), "applying: confirmed at the next gate tick")
	require.NoError(t, g.l.update(func(st *State) bool {
		st.Patch.Applying, st.Patch.AppliedAt = false, patchNow
		return true
	}))
	assert.Equal(t, time.Hour, g.w.gateWait(time.Hour), "applied: back to the fetch interval")
}

// N1: right after a fetch the preparation runs in the background; the
// watcher looks again within a minute, not a full interval later.
func TestWatchPatchGateWaitWhilePreparing(t *testing.T) {
	g := newGateHarness(t)
	g.tags.digests["v1.2.1"] = "sha256:" + strings.Repeat("e", 64) // retried: never ready
	assert.Equal(t, time.Hour, g.w.gateWait(time.Hour))
	require.True(t, g.w.tick(g.l.ctx))
	assert.Equal(t, patchGateEvery, g.w.gateWait(time.Hour), "a preparation runs")
	assert.Equal(t, 10*time.Second, g.w.gateWait(10*time.Second))
}

// R7: what the run loop checks again once it stopped the node for a patch.
func TestPatchRecheckOnReceipt(t *testing.T) {
	g := newGateHarness(t)
	g.ready(t)
	dir := g.l.c.DataDir
	served := patchLedger(t, fixtureEntry{version: "v1.2.1", halt: rolling})
	p, why := g.l.patchRecheck(served, 1000)
	assert.Empty(t, why)
	assert.Equal(t, "v1.2.1", p.Version)

	_, why = g.l.patchRecheck(patchLedger(t), 1000)
	assert.NotEmpty(t, why, "the ledger no longer has it")
	_, why = g.l.patchRecheck(served, 50)
	assert.NotEmpty(t, why, "another range")

	require.NoError(t, WritePatchVeto(dir, PatchVeto{Version: "v1.2.1", Reason: "checking", At: patchNow}))
	_, why = g.l.patchRecheck(served, 1000)
	assert.Contains(t, why, "veto")
	_, err := RemovePatchVeto(dir)
	require.NoError(t, err)

	_, err = WriteHold(dir, Hold{Reason: "failover", At: patchNow})
	require.NoError(t, err)
	_, why = g.l.patchRecheck(served, 1000)
	assert.Contains(t, why, "hold")
	_, err = RemoveHold(dir)
	require.NoError(t, err)

	require.NoError(t, g.l.update(func(st *State) bool { st.Patch.Ready = false; return true }))
	_, why = g.l.patchRecheck(served, 1000)
	assert.Contains(t, why, "not ready")
}

// A ledger that ends the patch's range with a coordinated upgrade overtakes
// the patch. A candidate the state still holds (its drop could not be
// written) is then neither sent between fetches nor applied: the halt is
// not the operator's.
func TestPatchOvertakenByAHaltIsNotApplied(t *testing.T) {
	g := newGateHarness(t)
	g.ready(t)
	halted := patchLedger(t, fixtureEntry{version: "v1.2.1", halt: rolling}, fixtureEntry{version: "v1.3.0", halt: 2000})
	p, why := g.l.patchRecheck(halted, 1000)
	assert.Equal(t, "v1.2.1", p.Version)
	assert.Contains(t, why, "halt")

	g.w.accepted = halted
	g.w.regate(g.l.ctx)
	assert.Nil(t, g.sent())
	g.w.accepted = patchLedger(t, fixtureEntry{version: "v1.2.1", halt: rolling})
	g.w.regate(g.l.ctx)
	assert.NotNil(t, g.sent(), "on the last range it goes")
}

// The apply tests run the node at the tip of patchChain, a block every
// 20 ms, with no delay and an all-day window: the gate opens at once.

func patchChain() fakeChain {
	chain := testChain
	chain.Ranges = []fakeRange{{1, 30, []string{"v1.0.0"}}, {31, 60, []string{"v1.1.0", "v1.1.1"}}, {61, 0, []string{"v1.2.0", "v1.2.1"}}}
	chain.Tip = 1 << 40
	chain.SlowFrom, chain.BlockMs, chain.StopWhileSlow = 86, 20, true
	return chain
}

// heightProbe reports the fake node's height, in sync, its last block new,
// while it runs: its RPC is down otherwise.
type heightProbe struct{ dir string }

func (p heightProbe) Sample(context.Context) heal.Sample {
	if _, err := os.Stat(filepath.Join(p.dir, "rpc")); err != nil {
		return heal.Sample{Err: err}
	}
	h := readHeight(p.dir)
	return heal.Sample{Height: h, Working: h + 1, BlockTime: patchNow}
}

func (heightProbe) Signed(context.Context, int64, string) (bool, bool, error) { return true, true, nil }

// witnessProbe is heightProbe with a trusted peer at the node's height on
// the patch gate's sample: a validator's evidence. Heal's own sample has no
// peer.
type witnessProbe struct{ heightProbe }

func (p witnessProbe) SampleWithPeers(ctx context.Context) heal.Sample {
	s := p.Sample(ctx)
	if s.Err == nil {
		s.Peers = []heal.Peer{{ID: "g1sentry", Working: s.Working}}
	}
	return s
}

func newApplyHarness(t *testing.T, chain fakeChain) (*harness, *ledgerServer, *fakeAlerts) {
	t.Helper()
	h, ls, al, _ := newPatchHarness(t, chain)
	h.cfg.Patch.Delay = 0
	h.cfg.Patch.Window = PatchWindow{}
	h.cfg.Probe = heightProbe{h.dataDir}
	return h, ls, al
}

func (s *ledgerServer) hitCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hits
}

func countStarts(runs []string, version string) int {
	n := 0
	for _, r := range runs {
		if strings.HasPrefix(r, "start "+version+" ") {
			n++
		}
	}
	return n
}

func TestPatchAppliedEndToEnd(t *testing.T) {
	h, _, al := newApplyHarness(t, patchChain())
	require.NoError(t, h.runUntil(t, al.sent("patch-applied")))

	names := al.names()
	applying, applied := slices.Index(names, "patch-applying"), slices.Index(names, "patch-applied")
	require.GreaterOrEqual(t, applying, 0, "%v", names)
	assert.Less(t, applying, applied, "%v", names)
	e := al.named("patch-applying")[0]
	assert.Equal(t, "v1.2.1", e.Version)
	assert.Contains(t, e.Detail, "from=v1.2.0")
	assert.Equal(t, "v1.2.1", al.named("patch-applied")[0].Version)

	runs := h.runs(t)
	require.Len(t, runs, 2, "one restart, on the patch: %v\n%s", runs, h.logs.String())
	assert.Equal(t, "start v1.2.0 85", runs[0])
	assert.True(t, strings.HasPrefix(runs[1], "start v1.2.1 "), runs[1])

	stored, err := LoadStoredLedger(h.dataDir, patchLedger(t), nil)
	require.NoError(t, err)
	require.NotNil(t, stored, "the accepted ledger is stored")
	_, ok := stored.Entry("v1.2.1")
	assert.True(t, ok)

	st := h.state(t)
	require.NotNil(t, st.Patch)
	p := st.Patch
	assert.False(t, p.Applying)
	assert.Equal(t, "v1.2.1", p.Version)
	assert.Equal(t, patchNow, p.AppliedAt)
	assert.Equal(t, patchNow, p.LastRestart)
	assert.Equal(t, "start v1.2.1 "+strconv.FormatInt(p.ApplyHeight, 10), runs[1], "applied at the committed height")
	assert.Empty(t, al.named("patch-failed"))
}

// A patch the signer check refuses is not applied and the running release is
// not stopped; it is applied once the refusal is gone. No operator starts a
// patch, so prepare-only mode does not exempt it.
func TestPatchSignerRefusal(t *testing.T) {
	for _, prepareOnly := range []bool{false, true} {
		t.Run(fmt.Sprintf("key file, prepare-only %t", prepareOnly), func(t *testing.T) {
			h, _, al := newApplyHarness(t, patchChain())
			h.cfg.PrepareOnly = prepareOnly
			key := filepath.Join(h.dataDir, defaultKeyFile)
			require.NoError(t, os.MkdirAll(filepath.Dir(key), 0o700))
			require.NoError(t, os.WriteFile(key, []byte("{}"), 0o600))
			h.cfg.Signer = fakeSigner(true, key, "")
			startsAtRefusal := -1
			require.NoError(t, h.runUntil(t, func() bool {
				if startsAtRefusal < 0 && al.sent("patch-signer-refused")() {
					startsAtRefusal = len(h.runs(t))
					assert.Empty(t, al.named("patch-applying"))
					assert.NoError(t, os.Remove(key))
				}
				return al.sent("patch-applied")()
			}))
			assert.Equal(t, 1, startsAtRefusal, "the running release was not stopped")
			assert.Len(t, h.runs(t), 2, "one restart, on the patch")
			assert.Contains(t, al.named("patch-signer-refused")[0].Detail, StopSwitchRefusedKeyFile)
		})
		t.Run(fmt.Sprintf("external signer gone, prepare-only %t", prepareOnly), func(t *testing.T) {
			h, _, al := newApplyHarness(t, patchChain())
			h.cfg.PrepareOnly = prepareOnly
			// Gone once the first start is recorded, so before any patch check.
			h.cfg.Signer = func() (SignerInfo, error) {
				st, err := LoadState(h.dataDir)
				if err != nil {
					return SignerInfo{}, err
				}
				return SignerInfo{External: st.LastStarted == "", LocalKey: filepath.Join(h.dataDir, "nokey")}, nil
			}
			require.NoError(t, h.runUntil(t, al.sent("patch-signer-refused")))
			assert.Len(t, h.runs(t), 1)
			assert.Empty(t, al.named("patch-applying"))
			assert.Contains(t, al.named("patch-signer-refused")[0].Detail, StopSwitchRefusedSigner)
		})
	}
}

// A halt the chain schedules while the node is being stopped for the patch,
// after the gate let it through, is seen once it has stopped: the release
// that ran starts again, and the patch is neither stored nor applied.
func TestPatchHaltScheduledAsTheNodeStops(t *testing.T) {
	chain := patchChain()
	chain.StopWhileSlow = false // SIGTERM is read at the tip only: the stop lasts StopTimeout
	h, _, al := newApplyHarness(t, chain)
	h.cfg.StopTimeout = 500 * time.Millisecond
	h.cfg.HaltParams = func(context.Context) (HaltParams, error) {
		if strings.Contains(h.logs.String(), "auto-patch: stopping gnoland for the patch") {
			return HaltParams{Height: 1 << 30, Floor: "v1.2.0"}, nil
		}
		return HaltParams{Height: 60, Floor: "v1.2.0"}, nil
	}
	require.NoError(t, h.runUntil(t, func() bool {
		b, _ := os.ReadFile(filepath.Join(h.dataDir, "runs.log"))
		return strings.Contains(h.logs.String(), "why="+patchHaltScheduled) && countStarts(strings.Split(strings.TrimSpace(string(b)), "\n"), "v1.2.0") >= 2
	}))

	runs := h.runs(t)
	assert.Zero(t, countStarts(runs, "v1.2.1"), "the patch never starts: %v", runs)
	assert.Empty(t, al.named("patch-applying"))
	assert.True(t, slices.ContainsFunc(al.named("patch-deferred"), func(e alert.Event) bool {
		return strings.Contains(e.Detail, "reason="+patchHaltScheduled)
	}), "%v", al.named("patch-deferred"))
	assert.Contains(t, h.logs.String(), "why="+patchHaltScheduled, "refused once the node stopped")
	assert.NoFileExists(t, filepath.Join(h.dataDir, StoredLedgerFile), "the ledger is not stored")
	p := h.state(t).Patch
	require.NotNil(t, p)
	assert.False(t, p.Applying)
	assert.True(t, p.AppliedAt.IsZero(), "not applied")
	assert.True(t, p.LastRestart.IsZero(), "no patch restart counted")
}

// Review Focus 3: a supervisor stopped right after patch-applying starts the
// patch again from the stored ledger, and confirms it.
func TestPatchResumesAfterSupervisorRestart(t *testing.T) {
	h, _, al := newApplyHarness(t, patchChain())
	require.NoError(t, h.runUntil(t, al.sent("patch-applying")))
	st := h.state(t)
	require.NotNil(t, st.Patch)
	assert.True(t, st.Patch.Applying)
	n := len(h.runs(t))

	// A new process: only the operator's ledger in memory.
	h.cfg.Plan = newPlan(fixtureLedger(t, testSHA, testEntries...))
	require.NoError(t, h.runUntil(t, al.sent("patch-applied")))
	runs := h.runs(t)
	require.Greater(t, len(runs), n)
	assert.True(t, strings.HasPrefix(runs[n], "start v1.2.1 "), "%v", runs)
	assert.Equal(t, 1, countStarts(runs, "v1.2.0"), "%v", runs)
	assert.Len(t, al.named("patch-applying"), 1)
	assert.False(t, h.state(t).Patch.Applying)
}

func TestPatchFailedRollsBack(t *testing.T) {
	chain := patchChain()
	chain.CrashVersion = "v1.2.1"
	h, ls, al := newApplyHarness(t, chain)
	failedAt := -1
	require.NoError(t, h.runUntil(t, func() bool {
		if !al.sent("patch-failed")() {
			return false
		}
		if failedAt < 0 {
			failedAt = ls.hitCount()
		}
		b, _ := os.ReadFile(filepath.Join(h.dataDir, "runs.log"))
		runs := strings.Split(strings.TrimSpace(string(b)), "\n")
		return ls.hitCount() >= failedAt+3 && strings.HasPrefix(runs[len(runs)-1], "start v1.2.0 ")
	}))

	runs := h.runs(t)
	assert.Equal(t, h.cfg.MaxRestarts+1, countStarts(runs, "v1.2.1"), "%v", runs)
	assert.True(t, strings.HasPrefix(runs[len(runs)-1], "start v1.2.0 "), "back on the release before: %v", runs)
	require.Len(t, al.named("patch-failed"), 1)
	e := al.named("patch-failed")[0]
	assert.Equal(t, "v1.2.1", e.Version)
	assert.Contains(t, e.Detail, "exit_code=1")
	assert.Contains(t, e.Detail, "back_to=v1.2.0")

	st := h.state(t)
	assert.Nil(t, st.Stopped, "no stop")
	require.NotNil(t, st.Patch)
	assert.Equal(t, []string{"v1.2.1"}, st.Patch.Refused)
	assert.False(t, st.Patch.Applying)
	assert.Len(t, al.named("patch-available"), 1, "a later fetch does not announce it again")
	assert.Len(t, al.named("patch-applying"), 1)

	// A restarted supervisor keeps it refused.
	n := len(runs)
	h.cfg.Plan = newPlan(fixtureLedger(t, testSHA, testEntries...))
	hits := ls.hitCount()
	require.NoError(t, h.runUntil(t, h.startedAnd(func() bool {
		b, _ := os.ReadFile(filepath.Join(h.dataDir, "runs.log"))
		return len(strings.Split(strings.TrimSpace(string(b)), "\n")) > n && ls.hitCount() >= hits+3
	})))
	runs = h.runs(t)
	require.Greater(t, len(runs), n)
	assert.Equal(t, []string{"start v1.2.0"}, slices.Compact(trimHeights(runs[n:])), "%v", runs)
	assert.Len(t, al.named("patch-available"), 1)
}

// A rollback goes back to the release the node ran before the patch, not to
// an older patch of the range that was never the candidate: v1.2.0 runs, the
// ledger adds v1.2.1 and v1.2.2, v1.2.2 is applied and fails, and v1.2.0, not
// v1.2.1, runs next.
func TestPatchFailedRollsBackToTheReleaseBefore(t *testing.T) {
	chain := patchChain()
	chain.Ranges[2].Versions = []string{"v1.2.0", "v1.2.1", "v1.2.2"}
	chain.CrashVersion = "v1.2.2"
	h, ls, al, tags := newPatchHarness(t, chain)
	h.cfg.Patch.Delay = 0
	h.cfg.Patch.Window = PatchWindow{}
	h.cfg.Probe = heightProbe{h.dataDir}
	served := patchLedger(t, fixtureEntry{version: "v1.2.1", halt: rolling}, fixtureEntry{version: "v1.2.2", halt: rolling})
	e, ok := served.Entry("v1.2.2")
	require.True(t, ok)
	tags.digests["v1.2.2"] = *e.Image.Digest
	ls.set(t, served)

	require.NoError(t, h.runUntil(t, func() bool {
		b, _ := os.ReadFile(filepath.Join(h.dataDir, "runs.log"))
		runs := strings.Split(strings.TrimSpace(string(b)), "\n")
		return al.sent("patch-failed")() && strings.HasPrefix(runs[len(runs)-1], "start v1.2.0 ")
	}))

	runs := h.runs(t)
	assert.Equal(t, h.cfg.MaxRestarts+1, countStarts(runs, "v1.2.2"), "%v", runs)
	assert.Zero(t, countStarts(runs, "v1.2.1"), "the intermediate patch never starts: %v", runs)
	assert.True(t, strings.HasPrefix(runs[len(runs)-1], "start v1.2.0 "), "back on the release before: %v", runs)
	require.Len(t, al.named("patch-failed"), 1)
	ev := al.named("patch-failed")[0]
	assert.Equal(t, "v1.2.2", ev.Version)
	assert.Contains(t, ev.Detail, "back_to=v1.2.0")

	leg, err := h.cfg.Plan.Resolve(1 << 30)
	require.NoError(t, err)
	assert.Equal(t, "v1.2.0", leg.Version, "the next leg is the release before the patch")
	st := h.state(t)
	require.NotNil(t, st.Patch)
	assert.ElementsMatch(t, []string{"v1.2.1", "v1.2.2"}, st.Patch.Refused)
	assert.Len(t, al.named("patch-available"), 1, "v1.2.1 is not announced in its turn")
}

// With heal on, the restart budget ends the crash loop first: the patch is
// rolled back all the same, no crash-loop stop.
func TestPatchFailedRollsBackOnTheHealBudget(t *testing.T) {
	chain := patchChain()
	chain.CrashVersion = "v1.2.1"
	h, _, al := newApplyHarness(t, chain)
	h.cfg.Role = RoleValidator // no-peers is no heal restart for a validator
	h.cfg.MaxRestarts = 10
	h.cfg.Heal = HealConfig{Enabled: true, MaxRestarts: 2, Window: time.Hour, StuckAfter: time.Hour, AlertRepeat: time.Hour,
		Trusted: map[string]bool{"g1sentry": true}}
	// The gate's witness; heal's own sample still sees no peer.
	h.cfg.Probe = witnessProbe{heightProbe{h.dataDir}}
	require.NoError(t, h.runUntil(t, func() bool {
		b, _ := os.ReadFile(filepath.Join(h.dataDir, "runs.log"))
		runs := strings.Split(strings.TrimSpace(string(b)), "\n")
		return al.sent("patch-failed")() && strings.HasPrefix(runs[len(runs)-1], "start v1.2.0 ")
	}))
	runs := h.runs(t)
	assert.Equal(t, 3, countStarts(runs, "v1.2.1"), "the third exit spends the budget: %v", runs)
	st := h.state(t)
	assert.Nil(t, st.Stopped)
	assert.Equal(t, []string{"v1.2.1"}, st.Patch.Refused)
	assert.Contains(t, al.named("patch-failed")[0].Detail, "back_to=v1.2.0")
}

// rolledBackAfterPanics runs chain, whose patch exits with code 2, until the
// patch is rolled back, and checks that no stop was recorded on the way.
func rolledBackAfterPanics(t *testing.T, chain fakeChain) {
	t.Helper()
	chain.CrashVersion, chain.CrashCode = "v1.2.1", 2
	h, _, al := newApplyHarness(t, chain)
	require.NoError(t, h.runUntil(t, func() bool {
		b, _ := os.ReadFile(filepath.Join(h.dataDir, "runs.log"))
		runs := strings.Split(strings.TrimSpace(string(b)), "\n")
		return al.sent("patch-failed")() && strings.HasPrefix(runs[len(runs)-1], "start v1.2.0 ")
	}))
	runs := h.runs(t)
	assert.Equal(t, h.cfg.MaxRestarts+1, countStarts(runs, "v1.2.1"), "%v", runs)
	require.Len(t, al.named("patch-failed"), 1)
	assert.Contains(t, al.named("patch-failed")[0].Detail, "exit_code=2")
	st := h.state(t)
	assert.Nil(t, st.Stopped, "no stop")
	assert.Equal(t, []string{"v1.2.1"}, st.Patch.Refused)
	assert.NoFileExists(t, filepath.Join(h.dataDir, HaltMarkerFile))
}

// A patch that panics (code 2) as it starts is rolled back like any patch
// that keeps exiting.
func TestPatchPanicAtStartRollsBack(t *testing.T) {
	rolledBackAfterPanics(t, patchChain())
}

// A patch that panics after committing blocks is rolled back too, not
// stopped as a halt the ledger does not record: the chain's params show no
// halt there, and the release before it serves the same blocks. Its progress
// does not reset the count, or a patch that commits a block before each panic
// would restart for ever.
func TestPatchPanicAfterBlocksRollsBack(t *testing.T) {
	chain := patchChain()
	chain.CrashBlocks = 1
	rolledBackAfterPanics(t, chain)
}

// patch-applied does not end the patch's trial: a patch confirmed, that
// then panics after more blocks within the hour of its restart, is rolled
// back all the same.
func TestPatchPanicAfterConfirmationRollsBack(t *testing.T) {
	chain := patchChain()
	chain.CrashVersion, chain.CrashCode, chain.CrashBlocks = "v1.2.1", 2, 30
	h, _, al := newApplyHarness(t, chain)
	require.NoError(t, h.runUntil(t, func() bool {
		b, _ := os.ReadFile(filepath.Join(h.dataDir, "runs.log"))
		runs := strings.Split(strings.TrimSpace(string(b)), "\n")
		return al.sent("patch-failed")() && strings.HasPrefix(runs[len(runs)-1], "start v1.2.0 ")
	}))
	names := al.names()
	applied, failed := slices.Index(names, "patch-applied"), slices.Index(names, "patch-failed")
	require.GreaterOrEqual(t, applied, 0, "confirmed first: %v", names)
	assert.Less(t, applied, failed, "%v", names)
	runs := h.runs(t)
	assert.Equal(t, h.cfg.MaxRestarts+1, countStarts(runs, "v1.2.1"), "%v", runs)
	assert.Contains(t, al.named("patch-failed")[0].Detail, "exit_code=2")
	st := h.state(t)
	assert.Nil(t, st.Stopped, "no stop")
	assert.Equal(t, []string{"v1.2.1"}, st.Patch.Refused)
	assert.NoFileExists(t, filepath.Join(h.dataDir, HaltMarkerFile))
}

// A newer patch published while the patch the node runs is on trial,
// confirmed or not, waits for the end of the trial: announcing it would
// replace the record whose apply time the rollback depends on.
func TestWatchPatchNoNewCandidateDuringTrial(t *testing.T) {
	applied := patchNow.Add(-10 * time.Minute)
	st := &State{Patch: &PatchState{Version: "v1.2.1", Digest: patchDigest, RangeVersion: "v1.2.0", From: "v1.2.0",
		SeenAt: applied.Add(-25 * time.Hour), Ready: true, ApplyHeight: 990, AppliedAt: applied}}
	g := newGateHarnessWith(t, slices.Concat(testEntries, []fixtureEntry{{version: "v1.2.1", halt: rolling}}),
		patchLedger(t, fixtureEntry{version: "v1.2.1", halt: rolling}, fixtureEntry{version: "v1.2.2", halt: rolling}), st)
	require.Equal(t, "v1.2.1", g.l.runningLeg().Version)

	g.w.tick(g.l.ctx)
	assert.Empty(t, g.al.named("patch-available"), "the trial of v1.2.1 is not over")
	got := g.l.patchView().patch
	require.NotNil(t, got)
	assert.Equal(t, "v1.2.1", got.Version)
	assert.Equal(t, applied, got.AppliedAt, "the rollback still has its apply time")
	assert.True(t, g.l.patchOnTrial(g.l.runningLeg()))
	assert.Contains(t, g.logs.String(), "is on trial: no new candidate before its end")

	// The trial is over: v1.2.2 is the next candidate, and the restart of
	// v1.2.1 still counts toward the daily limit.
	g.clock.add(patchApplyBound)
	g.w.tick(g.l.ctx)
	require.Len(t, g.al.named("patch-available"), 1)
	assert.Equal(t, "v1.2.2", g.al.named("patch-available")[0].Version)
	got = g.l.patchView().patch
	assert.Equal(t, "v1.2.2", got.Version)
	assert.Equal(t, "v1.2.1", got.From)
	assert.Equal(t, applied, got.LastRestart)
}

// An hour after its restart the patch is an ordinary release: its panic
// after blocks is a halt the ledger does not record, as before.
func TestPatchPanicAfterTheHourStops(t *testing.T) {
	chain := patchChain()
	chain.CrashVersion, chain.CrashCode, chain.CrashBlocks = "v1.2.1", 2, 1
	h, _, al := newApplyHarness(t, chain)
	require.NoError(t, SaveStoredLedger(h.dataDir, patchLedger(t, fixtureEntry{version: "v1.2.1", halt: rolling})))
	applied := patchNow.Add(-patchApplyBound - time.Minute)
	st := &State{Patch: &PatchState{Version: "v1.2.1", Digest: patchDigest, RangeVersion: "v1.2.0", From: "v1.2.0",
		SeenAt: applied.Add(-time.Hour), Ready: true, ApplyHeight: 80, AppliedAt: applied, LastRestart: applied}}
	require.NoError(t, st.Save(h.dataDir))

	err := h.runUntil(t, func() bool { return false })
	require.Error(t, err)
	assert.Contains(t, err.Error(), "which the ledger does not record as a halt")
	assert.FileExists(t, filepath.Join(h.dataDir, HaltMarkerFile))
	assert.Empty(t, al.named("patch-failed"))
	assert.Equal(t, 1, countStarts(h.runs(t), "v1.2.1"))
	assert.Empty(t, h.state(t).Patch.Refused)
}

// For a patch on trial, its code 2 is a halt only when the chain's halt
// params put one at the height it stopped at. Params that cannot be read now
// (the node is gone) are taken from the last read while it ran; with none,
// the exit is a halt, as before.
func TestPatchPanicUnlessTheParamsHaltThere(t *testing.T) {
	g := newGateHarness(t)
	ctx := context.Background()
	leg := Leg{Version: "v1.2.1", Range: upgrades.Range{From: 61, Version: "v1.2.0"}}
	set := func(params HaltParams) {
		g.pmu.Lock()
		g.params = params
		g.pmu.Unlock()
	}
	assert.False(t, g.l.patchPanicked(ctx, leg, 90), "no patch on trial")

	require.NoError(t, g.l.update(func(st *State) bool {
		st.Patch = &PatchState{Version: "v1.2.1", Digest: patchDigest, RangeVersion: "v1.2.0", From: "v1.2.0",
			Ready: true, Applying: true, ApplyHeight: 88, AppliedAt: patchNow, LastRestart: patchNow}
		return true
	}))
	assert.True(t, g.l.patchPanicked(ctx, leg, 90), "the params show the old halt only")
	assert.False(t, g.l.patchPanicked(ctx, Leg{Version: "v1.2.0", Range: leg.Range}, 90), "not the patch")
	assert.False(t, g.l.patchPanicked(ctx, Leg{Version: "v1.2.1", Range: upgrades.Range{From: 31, To: 60}}, 50), "not the last range")
	require.NoError(t, g.l.update(func(st *State) bool { st.Patch.Applying = false; return true }))
	assert.True(t, g.l.patchPanicked(ctx, leg, 90), "confirmed, still on trial")
	g.clock.add(patchApplyBound)
	assert.False(t, g.l.patchPanicked(ctx, leg, 90), "an hour after its restart")
	g.clock.add(-patchApplyBound)
	set(HaltParams{Height: 90, Floor: "v1.3.0"})
	assert.False(t, g.l.patchPanicked(ctx, leg, 90), "a halt at that height")
	set(HaltParams{Height: 90})
	assert.False(t, g.l.patchPanicked(ctx, leg, 90), "a pause at that height")

	// The node's RPC is gone with it.
	g.l.c.HaltParams = func(context.Context) (HaltParams, error) { return HaltParams{}, errors.New("connection refused") }
	g.l.setRunning(leg)
	assert.False(t, g.l.patchPanicked(ctx, leg, 90), "never read while it ran")
	g.l.sawParams(HaltParams{Height: 60, Floor: "v1.2.0"})
	assert.True(t, g.l.patchPanicked(ctx, leg, 90), "the last read shows no halt there")
	g.l.sawParams(HaltParams{Height: 90, Floor: "v1.3.0"})
	assert.False(t, g.l.patchPanicked(ctx, leg, 90), "the last read shows a halt there")
	g.l.setRunning(leg)
	assert.False(t, g.l.patchPanicked(ctx, leg, 90), "a new run forgets the last read")
}

// The run loop cannot prepare the patch it just applied (the cached
// artifact gone, the registry down): the patch is rolled back, as one that
// keeps exiting, rather than the supervisor stopping. A restarted supervisor
// would resolve the same patch from the stored ledger.
func TestPatchPrepareFailureRollsBack(t *testing.T) {
	h, _, al := newApplyHarness(t, patchChain())
	h.cfg.Patch.Enabled = false
	require.NoError(t, SaveStoredLedger(h.dataDir, patchLedger(t, fixtureEntry{version: "v1.2.1", halt: rolling})))
	st := &State{Patch: &PatchState{Version: "v1.2.1", Digest: patchDigest, RangeVersion: "v1.2.0", From: "v1.2.0",
		SeenAt: patchNow.Add(-time.Hour), Ready: true, Applying: true, ApplyHeight: 85, AppliedAt: patchNow, LastRestart: patchNow}}
	require.NoError(t, st.Save(h.dataDir))
	h.arts.fail = map[string]error{"v1.2.1": errors.New("registry unreachable")}

	require.NoError(t, h.runUntil(t, h.startedAnd(al.sent("patch-failed"))))
	require.Len(t, al.named("patch-failed"), 1)
	e := al.named("patch-failed")[0]
	assert.Contains(t, e.Detail, "registry unreachable")
	assert.Contains(t, e.Detail, "back_to=v1.2.0")
	assert.Equal(t, []string{"start v1.2.0 85"}, h.runs(t))
	got := h.state(t)
	assert.Nil(t, got.Stopped)
	assert.Equal(t, []string{"v1.2.1"}, got.Patch.Refused)
	assert.False(t, got.Patch.Applying)
}

// I1: an Applying older than patchApplyBound is no patch restart any more:
// a crash loop of the patch then is a crash loop, and Applying is cleared.
// The same without --auto-patch.
func TestPatchApplyingExpiresBeforeACrashLoop(t *testing.T) {
	chain := patchChain()
	chain.CrashVersion = "v1.2.1"
	h, _, al := newApplyHarness(t, chain)
	h.cfg.Patch.Enabled = false
	require.NoError(t, SaveStoredLedger(h.dataDir, patchLedger(t, fixtureEntry{version: "v1.2.1", halt: rolling})))
	applied := patchNow.Add(-2 * time.Hour)
	st := &State{Patch: &PatchState{Version: "v1.2.1", Digest: patchDigest, RangeVersion: "v1.2.0", From: "v1.2.0",
		SeenAt: applied.Add(-time.Hour), Ready: true, Applying: true, ApplyHeight: 80, AppliedAt: applied, LastRestart: applied}}
	require.NoError(t, st.Save(h.dataDir))

	err := h.runUntil(t, func() bool { return false })
	require.Error(t, err)
	assert.Contains(t, err.Error(), "giving up")
	assert.Empty(t, al.named("patch-failed"))
	runs := h.runs(t)
	assert.Equal(t, h.cfg.MaxRestarts+1, countStarts(runs, "v1.2.1"), "%v", runs)
	assert.Zero(t, countStarts(runs, "v1.2.0"), "no rollback: %v", runs)
	got := h.state(t).Patch
	assert.False(t, got.Applying, "cleared")
	assert.Empty(t, got.Refused)
	assert.Contains(t, h.logs.String(), "no longer counted as a patch restart")
}

// I1: the validator-down grace lasts patchApplyBound at most.
func TestValidatorDownAfterTheApplyBound(t *testing.T) {
	g := newGateHarness(t)
	set := func(at time.Time) {
		require.NoError(t, g.l.update(func(st *State) bool {
			st.Patch = &PatchState{Version: "v1.2.1", Digest: patchDigest, RangeVersion: "v1.2.0", From: "v1.2.0",
				Ready: true, Applying: true, ApplyHeight: 1000, AppliedAt: at, LastRestart: at}
			return true
		}))
	}
	set(patchNow.Add(-30 * time.Minute))
	assert.True(t, g.l.patchApplying())
	set(patchNow.Add(-patchApplyBound))
	assert.False(t, g.l.patchApplying())
	assert.False(t, g.l.patchView().patch.Applying, "cleared")

	// End to end: past the bound, validator-down is sent as for any outage.
	c := *g.l.c
	c.PollInterval = 5 * time.Millisecond
	c.Heal.DowntimeAlertAfter, c.Heal.AlertRepeat = 20*time.Millisecond, time.Hour
	set(patchNow.Add(-2 * time.Hour))
	d := &downtime{}
	d.set(false)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { c.watchDown(ctx, d, g.l.patchApplying); close(done) }()
	require.Eventually(t, func() bool { return len(g.al.named("validator-down")) == 1 }, 5*time.Second, 5*time.Millisecond)
	cancel()
	<-done
}

// M3: a ledger the run loop refused once the node stopped is not sent
// again until the next accepted fetch.
func TestWatchPatchNoResendAfterARecheckRefusal(t *testing.T) {
	g := newGateHarness(t)
	g.ready(t)
	// The ledger the run loop got no longer runs the patch at that height.
	require.NoError(t, g.l.applyPatch(patchLedger(t), 1000, "v1.2.0"))
	g.w.regate(g.l.ctx)
	assert.Nil(t, g.sent(), "not between fetches")
	g.w.regate(g.l.ctx)
	assert.Nil(t, g.sent())
	g.w.tick(g.l.ctx) // an accepted fetch
	assert.NotNil(t, g.sent())
	assert.False(t, g.l.patchView().patch.Applying)
}

func trimHeights(runs []string) []string {
	out := make([]string, len(runs))
	for i, r := range runs {
		out[i] = r[:strings.LastIndex(r, " ")]
	}
	return out
}

func TestPatchDeferredNearHalt(t *testing.T) {
	h, _, al := newApplyHarness(t, testChain)
	h.cfg.HaltParams = func(context.Context) (HaltParams, error) { return HaltParams{Height: 200, Floor: "v1.3.0"}, nil }
	// The first deferral may be not-in-sync: the node's RPC comes up after
	// its start.
	halt := func() []alert.Event {
		var out []alert.Event
		for _, e := range al.named("patch-deferred") {
			if strings.Contains(e.Detail, "reason=halt-scheduled") {
				out = append(out, e)
			}
		}
		return out
	}
	require.NoError(t, h.runUntil(t, h.startedAnd(func() bool { return len(halt()) > 0 })))
	assert.Equal(t, "v1.2.1", halt()[0].Version)
	assert.Empty(t, al.named("patch-applying"))
	assert.Equal(t, []string{"start v1.2.0 85"}, h.runs(t))
}

// A stored ledger that cannot be written: the patch is not applied, the
// node goes on with its release, and the watcher stops asking.
func TestPatchStoreFailedKeepsTheRelease(t *testing.T) {
	h, ls, al := newApplyHarness(t, patchChain())
	// A directory, not empty: SaveStoredLedger cannot remove it.
	tmp := filepath.Join(h.dataDir, StoredLedgerFile+".tmp")
	require.NoError(t, os.Mkdir(tmp, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(tmp, "x"), nil, 0o600))
	refusedAt := -1
	require.NoError(t, h.runUntil(t, func() bool {
		if !al.sent("patch-refused")() {
			return false
		}
		if refusedAt < 0 {
			refusedAt = ls.hitCount()
		}
		return ls.hitCount() >= refusedAt+5
	}))
	require.Len(t, al.named("patch-refused"), 1)
	assert.Contains(t, al.named("patch-refused")[0].Detail, "reason=store")
	assert.Empty(t, al.named("patch-applying"))
	runs := h.runs(t)
	assert.Zero(t, countStarts(runs, "v1.2.1"), "%v", runs)
	assert.LessOrEqual(t, countStarts(runs, "v1.2.0"), 2, "%v", runs)
	st := h.state(t)
	assert.False(t, st.Patch.Applying)
	assert.True(t, st.Patch.AppliedAt.IsZero())
	// M4: the restart was recorded before the store, which then failed.
	assert.Equal(t, patchNow, st.Patch.LastRestart)
	_, err := os.Stat(filepath.Join(h.dataDir, StoredLedgerFile))
	assert.ErrorIs(t, err, os.ErrNotExist)
}

// The stored ledger was renamed into place but its directory not synced: a
// new start reads the patch from it, so the patch is applied, with its
// trial, rather than recorded as not applied under a ledger that runs it.
func TestPatchStoreUnsyncedApplies(t *testing.T) {
	storedLedgerSyncDir = func(string) error { return errors.New("fsync: input/output error") }
	t.Cleanup(func() { storedLedgerSyncDir = syncDir })
	h, _, al := newApplyHarness(t, patchChain())
	require.NoError(t, h.runUntil(t, al.sent("patch-applied")))
	assert.Empty(t, al.named("patch-refused"))
	assert.Contains(t, h.logs.String(), "the stored ledger may not survive a power loss")
	runs := h.runs(t)
	require.Len(t, runs, 2, "%v", runs)
	assert.True(t, strings.HasPrefix(runs[1], "start v1.2.1 "), runs[1])
	st := h.state(t)
	assert.Equal(t, patchNow, st.Patch.AppliedAt)
	stored, err := LoadStoredLedger(h.dataDir, patchLedger(t), nil)
	require.NoError(t, err)
	require.NotNil(t, stored)
	_, ok := stored.Entry("v1.2.1")
	assert.True(t, ok)
}

func TestNoValidatorDownDuringPatch(t *testing.T) {
	after := 20 * time.Millisecond
	assert.False(t, validatorDownDue(true, 25*time.Millisecond, after, true), "a planned patch restart")
	assert.True(t, validatorDownDue(true, after+patchDownGrace, after, true), "a patch restart that lasts")
	assert.True(t, validatorDownDue(true, 25*time.Millisecond, after, false))
	assert.False(t, validatorDownDue(true, 10*time.Millisecond, after, false))
	assert.False(t, validatorDownDue(false, time.Hour, after, false))

	al := &fakeAlerts{}
	c := Config{Alerts: al, Log: slogTo(&syncBuffer{}), PollInterval: 5 * time.Millisecond,
		Heal: HealConfig{DowntimeAlertAfter: after, AlertRepeat: time.Hour}}
	d := &downtime{}
	d.set(false)
	var applying atomic.Bool
	applying.Store(true)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { c.watchDown(ctx, d, applying.Load); close(done) }()
	time.Sleep(100 * time.Millisecond)
	assert.Empty(t, al.named("validator-down"), "patch-applying is sent instead")
	applying.Store(false)
	require.Eventually(t, func() bool { return len(al.named("validator-down")) == 1 }, 5*time.Second, 5*time.Millisecond)
	cancel()
	<-done
}

// The last patch restart is in the state file: a new candidate keeps it,
// and a restarted supervisor still waits 24 h from it.
func TestWatchPatchDailyLimitAcrossRestart(t *testing.T) {
	applied := patchNow.Add(-time.Hour)
	st := &State{Patch: &PatchState{Version: "v1.2.1", Digest: patchDigest, RangeVersion: "v1.2.0", From: "v1.2.0",
		SeenAt: applied.Add(-time.Hour), Ready: true, ApplyHeight: 900, AppliedAt: applied, LastRestart: applied}}
	operator := slices.Concat(testEntries, []fixtureEntry{{version: "v1.2.1", halt: rolling}})
	served := patchLedger(t, fixtureEntry{version: "v1.2.1", halt: rolling}, fixtureEntry{version: "v1.2.2", halt: rolling})
	g := newGateHarnessWith(t, operator, served, st)
	g.tags.digests["v1.2.2"] = "sha256:" + strings.Repeat("6", 64)
	g.ready(t)
	rec := g.l.patchView().patch
	require.NotNil(t, rec)
	assert.Equal(t, "v1.2.2", rec.Version)
	assert.Equal(t, applied, rec.LastRestart, "kept by the new candidate")

	g.restart(t)
	g.ready(t)
	g.w.regate(g.l.ctx)
	assert.Nil(t, g.sent())
	deferred := g.al.named("patch-deferred")
	require.Len(t, deferred, 1)
	assert.Contains(t, deferred[0].Detail, "reason=daily-limit")
	g.clock.add(22 * time.Hour)
	g.w.regate(g.l.ctx)
	assert.Nil(t, g.sent())
	g.clock.add(time.Hour) // 24 h after the last restart
	g.w.regate(g.l.ctx)
	assert.NotNil(t, g.sent())
}

func TestPatchCandidatePreReleaseOnGnoland1(t *testing.T) {
	g := newGateHarness(t)
	running := g.l.runningLeg()
	rc := patchLedger(t, fixtureEntry{version: "v1.2.1-rc.1", halt: rolling})
	leg, ok := g.w.candidate(running, rc, nil)
	require.True(t, ok, "a test chain may run a pre-release")
	assert.Equal(t, "v1.2.1-rc.1", leg.Version)

	rc.ChainID = "gnoland-1"
	_, ok = g.w.candidate(running, rc, nil)
	assert.False(t, ok)
	refused := g.al.named("patch-refused")
	require.Len(t, refused, 1)
	assert.Contains(t, refused[0].Detail, "reason=version")
}

// An approval withdrawn at the gate is reported once; restored, the patch
// is ready again without a second patch-ready.
func TestWatchPatchApprovalWithdrawnAtTheGate(t *testing.T) {
	g := newGateHarness(t)
	path := filepath.Join(t.TempDir(), "approved")
	writeApprovals(t, path, "v1.2.1@"+patchDigest)
	g.l.c.Approvals = &Approvals{Path: path}
	g.ready(t)
	require.Eventually(t, g.al.sent("patch-ready"), 5*time.Second, time.Millisecond)

	writeApprovals(t, path, "v1.2.0@sha256:"+strings.Repeat("9", 64))
	g.w.tick(g.l.ctx)
	assert.Nil(t, g.sent())
	assert.Len(t, g.al.named("patch-refused"), 1)
	assert.False(t, g.l.patchView().patch.Ready)
	g.w.tick(g.l.ctx) // prepared again: still not approved
	require.Eventually(t, func() bool { return strings.Contains(g.logs.String(), "the patch is not ready; retrying") },
		5*time.Second, time.Millisecond)

	writeApprovals(t, path, "v1.2.1@"+patchDigest)
	require.Eventually(t, func() bool { return g.w.readyFor() != "" }, 5*time.Second, time.Millisecond)
	g.w.tick(g.l.ctx)
	assert.NotNil(t, g.sent())
	assert.Len(t, g.al.named("patch-refused"), 1)
	assert.Len(t, g.al.named("patch-ready"), 1)
}

// An approval withdrawn after the gate let the patch through, while the node
// stopped, is seen once it has: the patch is not applied, the same release
// starts again.
func TestPatchApprovalWithdrawnAsTheNodeStops(t *testing.T) {
	g := newGateHarness(t)
	path := filepath.Join(t.TempDir(), "approved")
	writeApprovals(t, path, "v1.2.1@"+patchDigest)
	g.l.c.Approvals = &Approvals{Path: path}
	g.ready(t)
	g.w.tick(g.l.ctx)
	ledger := g.sent()
	require.NotNil(t, ledger, "the gate let it through")

	writeApprovals(t, path, "v1.2.0@sha256:"+strings.Repeat("9", 64))
	_, why := g.l.patchRecheck(ledger, 1000)
	assert.Contains(t, why, "not approved")
	require.NoError(t, g.l.applyPatch(ledger, 1000, "v1.2.0"))
	p := g.l.patchView().patch
	assert.False(t, p.Applying)
	assert.True(t, p.AppliedAt.IsZero(), "not applied")
	leg, err := g.l.c.Plan.Resolve(1001)
	require.NoError(t, err)
	assert.Equal(t, "v1.2.0", leg.Version)
	assert.Empty(t, g.al.named("patch-applying"))
}

// The repeat key of patch-source-refused does not carry the error's
// details.
func TestPatchSourceRefusalCategory(t *testing.T) {
	base := patchLedger(t)
	accept := func(edit func(l *upgrades.Ledger), switches ...Switch) error {
		l := patchLedger(t)
		edit(l)
		b, err := json.Marshal(l)
		require.NoError(t, err)
		_, err = AcceptLedger(base, b, switches)
		require.Error(t, err)
		return err
	}
	_, err := AcceptLedger(base, []byte("not json"), nil)
	require.Error(t, err)
	assert.Equal(t, "parse", refusalCategory(err))
	assert.Equal(t, "invalid", refusalCategory(accept(func(l *upgrades.Ledger) { l.Upgrades[1].Commit = "x" })))
	assert.Equal(t, "chain-id", refusalCategory(accept(func(l *upgrades.Ledger) { l.ChainID = "other-1" })))
	assert.Equal(t, "genesis", refusalCategory(accept(func(l *upgrades.Ledger) { l.GenesisSHA256 = strings.Repeat("b", 64) })))
	assert.Equal(t, "history", refusalCategory(accept(func(l *upgrades.Ledger) { l.Upgrades[1].Commit = strings.Repeat("e", 40) })))
	assert.Equal(t, "history", refusalCategory(accept(func(l *upgrades.Ledger) { l.Upgrades = l.Upgrades[:2] })))
	assert.Equal(t, "switches", refusalCategory(accept(func(*upgrades.Ledger) {},
		Switch{Height: 60, Version: "v1.2.5", Digest: "sha256:" + strings.Repeat("a", 64)})))
}

// The patch gauges follow the watcher and the run loop: the candidate, when
// it may apply, what it waits for, and the last good fetch.
// The rollback goes back to the release that ran when the patch was
// applied, not to the one that ran when it was announced: here the operator
// pinned v1.2.1 in --ledger and restarted the supervisor during the delay.
func TestPatchRollbackTargetIsTheReleaseAtApply(t *testing.T) {
	served := patchLedger(t, fixtureEntry{version: "v1.2.1", halt: rolling}, fixtureEntry{version: "v1.2.2", halt: rolling})
	g := newGateHarnessWith(t, testEntries, served, &State{})
	e, ok := served.Entry("v1.2.2")
	require.True(t, ok)
	g.tags.digests["v1.2.2"] = *e.Image.Digest
	g.ready(t)
	require.Equal(t, "v1.2.0", g.l.patchView().patch.From, "announced from v1.2.0")

	g.l.c.Plan = newPlan(patchLedger(t, fixtureEntry{version: "v1.2.1", halt: rolling}))
	g.restart(t)
	require.Equal(t, "v1.2.1", g.l.runningLeg().Version)
	g.ready(t)
	g.w.tick(g.l.ctx)
	ledger := g.sent()
	require.NotNil(t, ledger)
	require.NoError(t, g.l.applyPatch(ledger, 1000, "v1.2.1"))
	assert.Equal(t, "v1.2.1", g.l.patchView().patch.From)
	assert.Contains(t, g.al.named("patch-applying")[0].Detail, "from=v1.2.1")

	leg, err := g.l.c.Plan.Resolve(1001)
	require.NoError(t, err)
	require.Equal(t, "v1.2.2", leg.Version)
	rolled, err := g.l.rollBackPatch(leg, "exit_code", 1)
	require.NoError(t, err)
	require.True(t, rolled)
	assert.Equal(t, []string{"v1.2.2"}, g.l.patchView().patch.Refused, "v1.2.1 ran before: not refused")
	leg, err = g.l.c.Plan.Resolve(1001)
	require.NoError(t, err)
	assert.Equal(t, "v1.2.1", leg.Version)
	assert.Contains(t, g.al.named("patch-failed")[0].Detail, "back_to=v1.2.1")
}

func TestPatchMetricsFollowTheWatcher(t *testing.T) {
	g := newGateHarness(t)
	m := metrics.New()
	g.l.c.Metrics = m
	g.l.c.Patch.Delay = time.Hour
	unix := func(at time.Time) string { return strconv.FormatFloat(float64(at.Unix()), 'g', -1, 64) }
	g.ready(t)
	g.w.tick(g.l.ctx)
	out := scrapeMetrics(t, m)
	for _, want := range []string{
		`gnosupervisor_patch_candidate_info{version="v1.2.1"} 1`,
		"gnosupervisor_patch_apply_after_seconds " + unix(patchNow.Add(time.Hour)) + "\n",
		`gnosupervisor_patch_state{state="waiting"} 1`,
		"gnosupervisor_patch_source_last_ok_seconds " + unix(patchNow) + "\n",
	} {
		assert.Contains(t, out, want)
	}

	g.clock.add(time.Hour)
	require.NoError(t, WritePatchVeto(g.l.c.DataDir, PatchVeto{Version: "v1.2.1", At: patchNow}))
	g.w.regate(g.l.ctx)
	assert.Contains(t, scrapeMetrics(t, m), `gnosupervisor_patch_state{state="vetoed"} 1`)

	_, err := RemovePatchVeto(g.l.c.DataDir)
	require.NoError(t, err)
	g.pmu.Lock()
	g.params = HaltParams{Height: 5000, Floor: "v1.3.0"}
	g.pmu.Unlock()
	g.w.regate(g.l.ctx)
	out = scrapeMetrics(t, m)
	assert.Contains(t, out, `gnosupervisor_patch_state{state="deferred"} 1`)
	assert.NotContains(t, out, `state="vetoed"`)

	g.pmu.Lock()
	g.params = HaltParams{Height: 900, Floor: "v1.3.0"}
	g.pmu.Unlock()
	g.w.regate(g.l.ctx)
	ledger := g.sent()
	require.NotNil(t, ledger)
	assert.Contains(t, scrapeMetrics(t, m), `gnosupervisor_patch_state{state="waiting"} 1`, "sent, not applied yet")

	require.NoError(t, g.l.applyPatch(ledger, 1000, "v1.2.0"))
	out = scrapeMetrics(t, m)
	assert.Contains(t, out, `gnosupervisor_patch_state{state="applying"} 1`)
	assert.Contains(t, out, "gnosupervisor_patch_apply_after_seconds 0\n", "applied: no apply time")

	leg, err := g.l.c.Plan.Resolve(1001)
	require.NoError(t, err)
	require.Equal(t, "v1.2.1", leg.Version)
	rolled, err := g.l.rollBackPatch(leg, "exit_code", 1)
	require.NoError(t, err)
	require.True(t, rolled)
	out = scrapeMetrics(t, m)
	assert.Contains(t, out, `gnosupervisor_patch_state{state="failed"} 1`)
	assert.Contains(t, out, `gnosupervisor_patch_candidate_info{version="v1.2.1"} 1`)
}

func TestPatchMetricState(t *testing.T) {
	t.Parallel()
	applied := PatchState{Version: "v1.2.1", AppliedAt: patchNow}
	failed := applied
	failed.Refused = []string{"v1.2.1"}
	waiting := PatchState{Version: "v1.2.1", SeenAt: patchNow}
	applying := applied
	applying.Applying = true
	for _, tc := range []struct {
		p      *PatchState
		why    string
		vetoed bool
		want   string
	}{
		{nil, "", false, "none"},
		{&PatchState{Refused: []string{"v1.2.1"}}, "", false, "none"},
		{&applied, "", false, "none"},
		{&applied, "", true, "none"},
		{&failed, "", false, "failed"},
		{&applying, "", false, "applying"},
		{&waiting, "", false, "waiting"},
		{&waiting, patchDelay, false, "waiting"},
		{&waiting, patchWindow, false, "waiting"},
		{&waiting, patchWaitSentries, false, "waiting"},
		{&waiting, "", true, "vetoed"},
		{&waiting, patchVetoed, false, "vetoed"},
		{&waiting, patchHaltScheduled, false, "deferred"},
		{&waiting, patchNotInSync, false, "deferred"},
		{&waiting, patchDailyLimit, true, "vetoed"},
	} {
		assert.Equal(t, tc.want, patchMetricState(tc.p, tc.why, tc.vetoed), "%+v why=%q vetoed=%t", tc.p, tc.why, tc.vetoed)
	}
}
