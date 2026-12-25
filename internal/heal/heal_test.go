package heal

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

var t0 = time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

func params() Params {
	return Params{StuckAfter: 10 * time.Minute, MaxPlausibleGap: 10000, Trusted: map[string]bool{"a": true, "b": true, "c": true}}
}

// at returns a sample of a node that committed height and works on the
// next one, with the given trusted peers' working heights.
func at(minute int, height int64, peers ...Peer) Sample {
	return Sample{At: t0.Add(time.Duration(minute) * time.Minute), Height: height, Working: height + 1, Peers: peers}
}

func TestClassify(t *testing.T) {
	d := NewDetector(params())
	for _, tc := range []struct {
		name string
		s    Sample
		want Condition
	}{
		{"majority ahead by 2", at(0, 100, Peer{ID: "a", Working: 103}, Peer{ID: "b", Working: 103}, Peer{ID: "c", Working: 101}), BehindStuck},
		{"working heights compared, not committed", at(0, 100, Peer{ID: "a", Working: 102}, Peer{ID: "b", Working: 102}), NetworkStall},
		{"ahead by 1 is no evidence", at(0, 100, Peer{ID: "a", Working: 102}, Peer{ID: "b", Working: 101}, Peer{ID: "c", Working: 101}), NetworkStall},
		{"level", at(0, 100, Peer{ID: "a", Working: 101}, Peer{ID: "b", Working: 101}, Peer{ID: "c", Working: 100}), NetworkStall},
		{"split", at(0, 100, Peer{ID: "a", Working: 110}, Peer{ID: "b", Working: 101}), Unclear},
		{"untrusted peers ignored", at(0, 100, Peer{ID: "x", Working: 500}, Peer{ID: "y", Working: 500}, Peer{ID: "a", Working: 101}), NetworkStall},
		{"only untrusted peers", at(0, 100, Peer{ID: "x", Working: 500}), NoPeers},
		{"no peers", at(0, 100), NoPeers},
		{"implausible jump ignored", at(0, 100, Peer{ID: "a", Working: 20000}, Peer{ID: "b", Working: 20000}, Peer{ID: "c", Working: 101}), NetworkStall},
		{"peer without state ignored", at(0, 100, Peer{ID: "a"}), NoPeers},
		{"unreadable trusted peer is no evidence of being alone", at(0, 100, Peer{ID: "a", Unreadable: true}), Unclear},
		{"unreadable peer dilutes a majority", at(0, 100, Peer{ID: "a", Working: 110}, Peer{ID: "b", Unreadable: true}), Unclear},
		{"catching up", Sample{At: t0, Height: 100, CatchingUp: true, Peers: []Peer{{ID: "a", Working: 101}}}, SyncStuck},
		{"catching up far: gap from the synced height", Sample{At: t0, Height: 20000, Working: 5, CatchingUp: true, Peers: []Peer{{ID: "a", Working: 25000}}}, SyncStuck},
		{"catching up, no trusted peer", Sample{At: t0, Height: 100, CatchingUp: true}, NoPeers},
		{"rpc down", Sample{At: t0, Err: errors.New("timeout")}, RPCHung},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, d.Classify(tc.s))
		})
	}
}

func TestRestartable(t *testing.T) {
	for c, want := range map[Condition]bool{
		Healthy: false, BehindStuck: true, NetworkStall: false, SyncStuck: true, RPCHung: false, NoPeers: true, Unclear: false,
	} {
		assert.Equal(t, want, c.Restartable(), c)
	}
}

func TestObserveHoldsAndResets(t *testing.T) {
	d := NewDetector(params())
	ahead := []Peer{{ID: "a", Working: 110}, {ID: "b", Working: 110}}
	o := d.Observe(at(0, 100, ahead...))
	assert.Equal(t, Healthy, o.Cond, "the first sample is a start, not evidence")

	o = d.Observe(at(1, 100, ahead...))
	assert.Equal(t, BehindStuck, o.Cond)
	assert.Equal(t, time.Minute, o.Idle)
	assert.Zero(t, o.Held)
	o = d.Observe(at(11, 100, ahead...))
	assert.Equal(t, 10*time.Minute, o.Held)

	// A peer drops: no-peers, still restartable: the hold goes on.
	o = d.Observe(at(12, 100))
	assert.Equal(t, NoPeers, o.Cond)
	assert.Equal(t, 11*time.Minute, o.Held)

	// A stall breaks the hold; idle time goes on for alerts.
	o = d.Observe(at(13, 100, Peer{ID: "a", Working: 101}, Peer{ID: "b", Working: 101}))
	assert.Equal(t, NetworkStall, o.Cond)
	assert.Zero(t, o.Held)
	assert.Equal(t, 13*time.Minute, o.Idle)
	o = d.Observe(at(14, 100, ahead...))
	assert.Equal(t, BehindStuck, o.Cond)
	assert.Zero(t, o.Held)

	// A new block: healthy, and the next stall starts from zero.
	o = d.Observe(at(15, 101, ahead...))
	assert.Equal(t, Healthy, o.Cond)
	o = d.Observe(at(16, 101, ahead...))
	assert.Equal(t, time.Minute, o.Idle)
	assert.Zero(t, o.Held)
}

func TestObserveRPCHung(t *testing.T) {
	d := NewDetector(params())
	d.Observe(at(0, 100))
	o := d.Observe(Sample{At: t0.Add(20 * time.Minute), Err: errors.New("timeout")})
	assert.Equal(t, RPCHung, o.Cond)
	assert.Equal(t, 20*time.Minute, o.Idle)
	assert.Zero(t, o.Held, "never restartable")
	// The RPC answers again at the same height: no block yet.
	o = d.Observe(at(21, 100))
	assert.Equal(t, NoPeers, o.Cond)
	assert.Equal(t, 21*time.Minute, o.Idle)
	assert.Zero(t, o.Held)
}

func TestStatelessPeersAreNotAbsence(t *testing.T) {
	d := NewDetector(params())
	s := at(0, 100)
	s.Stateless = 1
	assert.Equal(t, Unclear, d.Classify(s))
}

func TestGuard(t *testing.T) {
	ok := HaltView{Committed: 100}
	assert.Empty(t, Guard(ok))
	for name, v := range map[string]HaltView{
		"params unreadable":         {Committed: 100, ParamsErr: errors.New("timeout")},
		"switching":                 {Committed: 100, Switching: true},
		"halt marker":               {Committed: 100, HaltMarker: true},
		"pending, at it":            {Committed: 100, PendingHeight: 100},
		"pending ahead":             {Committed: 99, PendingHeight: 100},
		"halt param ahead":          {Committed: 50, ParamsHeight: 100},
		"pending, past it":          {Committed: 101, PendingHeight: 100},
		"voted halt H":              {Committed: 100, ParamsHeight: 100},
		"voted halt H+1":            {Committed: 101, ParamsHeight: 100},
		"after switch, before H+2":  {Committed: 101, LastSwitch: 100},
		"after switch, at the halt": {Committed: 100, LastSwitch: 100},
	} {
		assert.NotEmpty(t, Guard(v), name)
	}
	for name, v := range map[string]HaltView{
		"halt param left set, H+2": {Committed: 102, ParamsHeight: 100},
		"switch done":              {Committed: 102, LastSwitch: 100},
	} {
		assert.Empty(t, Guard(v), name)
	}
}

func TestBudget(t *testing.T) {
	b := Budget{Max: 3, Window: time.Hour}
	now := t0
	var at []time.Time
	assert.Equal(t, 3, b.Left(at, now))
	assert.Equal(t, 10*time.Minute, b.HoldFor(10*time.Minute, at, now))

	at = []time.Time{now.Add(-61 * time.Minute), now.Add(-30 * time.Minute), now.Add(-5 * time.Minute)}
	assert.Len(t, b.InWindow(at, now), 2, "a restart older than the window no longer counts")
	assert.Equal(t, 1, b.Left(at, now))
	assert.Equal(t, 40*time.Minute, b.HoldFor(10*time.Minute, at, now), "doubled per restart in the window")

	at = append(at, now.Add(-time.Minute))
	assert.Equal(t, 0, b.Left(at, now))
	assert.Equal(t, time.Hour, b.HoldFor(10*time.Minute, at, now), "capped at the window")

	// A restart dated in the future (clock moved back) still counts.
	assert.Equal(t, 2, b.Left([]time.Time{now.Add(time.Minute)}, now))
}

// On a validator no-peers is not restartable, so time spent in it does not
// count toward a later restart.
func TestValidatorNoPeersHoldsNothing(t *testing.T) {
	p := params()
	p.Validator = true
	d := NewDetector(p)
	d.Observe(at(0, 100))
	o := d.Observe(at(15, 100))
	assert.Equal(t, NoPeers, o.Cond)
	assert.Zero(t, o.Held)
	o = d.Observe(at(16, 100, Peer{ID: "a", Working: 110}))
	assert.Equal(t, BehindStuck, o.Cond)
	assert.Zero(t, o.Held, "the hold starts at behind-stuck")
	assert.Equal(t, 16*time.Minute, o.Idle)
}

func TestMostAhead(t *testing.T) {
	d := NewDetector(Params{MaxPlausibleGap: 100, Trusted: map[string]bool{"a": true, "b": true, "c": true}})
	syncing := Sample{Height: 90, Working: 50, CatchingUp: true}
	syncing.Peers = []Peer{{ID: "a", Working: 96}, {ID: "b", Working: 96}, {ID: "c", Working: 91}}
	if !d.MostAhead(syncing) {
		t.Fatal("two of three trusted peers ahead: most ahead")
	}
	syncing.Peers = []Peer{{ID: "a", Working: 96}, {ID: "b", Working: 91}, {ID: "c", Working: 91}}
	if d.MostAhead(syncing) {
		t.Fatal("one of three ahead")
	}
	if d.MostAhead(Sample{Height: 90, Peers: []Peer{{ID: "evil", Working: 99}}}) {
		t.Fatal("untrusted peers prove nothing")
	}
}

func TestWitnesses(t *testing.T) {
	d := NewDetector(Params{MaxPlausibleGap: 100, Trusted: map[string]bool{"a": true, "b": true, "c": true}})
	s := Sample{Height: 90, Working: 91, Peers: []Peer{
		{ID: "a", Working: 91},      // level
		{ID: "b", Unreadable: true}, // no height
		{ID: "c", Working: 500},     // beyond the plausible gap
		{ID: "evil", Working: 91},   // not trusted
	}}
	if got := d.Witnesses(s); got != 1 {
		t.Fatalf("one trusted peer with a plausible height, got %d", got)
	}
	lagging := Sample{Height: 90, Working: 91, Peers: []Peer{{ID: "a", Working: 60}, {ID: "b", Working: 89}}}
	if got := d.Witnesses(lagging); got != 0 {
		t.Fatalf("peers behind the node see nothing ahead of it, got %d", got)
	}
	ahead := Sample{Height: 90, Working: 91, Peers: []Peer{{ID: "a", Working: 90}, {ID: "b", Working: 95}}}
	if got := d.Witnesses(ahead); got != 1 {
		t.Fatalf("one block behind is a witness, ahead is not, got %d", got)
	}
	// One peer ahead is not most of two, and nothing shows it wrong.
	for name, other := range map[string]Peer{
		"unreadable": {ID: "b", Unreadable: true},
		"lagging":    {ID: "b", Working: 60},
	} {
		tie := Sample{Height: 90, Working: 91, Peers: []Peer{{ID: "a", Working: 95}, other}}
		if d.MostAhead(tie) {
			t.Fatalf("%s: one of two is not most", name)
		}
		if got := d.Witnesses(tie); got != 0 {
			t.Fatalf("%s: a peer ahead does not show the node is in sync, got %d", name, got)
		}
	}
	s.Peers = s.Peers[1:]
	if got := d.Witnesses(s); got != 0 {
		t.Fatalf("no witness, got %d", got)
	}
	s.Err = errors.New("down")
	s.Peers = []Peer{{ID: "a", Working: 91}}
	if got := d.Witnesses(s); got != 0 {
		t.Fatalf("a failed sample has no witness, got %d", got)
	}
}
