// Package heal tells a stuck node from a healthy one, a halted chain and a
// stalled network, from what the node's own RPC reports, and decides when a
// restart is allowed. It never acts itself: the supervisor restarts the node,
// after the halt guard (Guard) and the restart budget (Budget) allow it.
//
// The signals are local only (design spec 4.1): the node's committed height
// and sync mode (/status), and the working height of the node and of each
// connected peer (/dump_consensus_state). Peer heights are self-reported and
// unauthenticated, so only trusted peers count, a majority of them is needed,
// and an implausible jump is ignored.
package heal

import (
	"fmt"
	"time"
)

// Condition is what a node that commits no block is doing.
type Condition string

const (
	// Healthy: the node committed a block since the condition was last
	// classified.
	Healthy Condition = "healthy"
	// BehindStuck: committed height unchanged, not catching up, and a
	// majority of the trusted peers work on a height at least two above
	// ours. A restart may unstick it.
	BehindStuck Condition = "behind-stuck"
	// NetworkStall: a majority of the trusted peers work on our height
	// (± 1). The network is stalled, not the node: never restarted (a
	// restarted validator loses its round state, then its signer refuses
	// the round regression).
	NetworkStall Condition = "network-stall"
	// SyncStuck: catching up, and no progress.
	SyncStuck Condition = "sync-stuck"
	// RPCHung: the process runs, the RPC does not answer. /status and
	// /dump_consensus_state both take the consensus lock, so a consensus
	// deadlock looks like this. The halt state is then unknown: alert only.
	RPCHung Condition = "rpc-hung"
	// NoPeers: no trusted peer connected, so no evidence either way.
	NoPeers Condition = "no-peers"
	// Unclear: trusted peers neither mostly ahead nor mostly level.
	Unclear Condition = "unclear"
)

// Restartable reports whether a restart may heal the condition (spec 4.1):
// a stalled network is not the node's fault, a hung RPC leaves the halt
// state unknown, and split evidence proves nothing.
func (c Condition) Restartable() bool {
	switch c {
	case BehindStuck, SyncStuck, NoPeers:
		return true
	}
	return false
}

// Peer is a connected peer's consensus state, as the node reports it.
type Peer struct {
	ID string
	// Working is the height the peer works on (its committed height + 1).
	Working int64
	// Unreadable: the node reported a state for the peer that could not be
	// read. A trusted peer in that case counts as evidence of nothing: it
	// is neither ahead nor level, so it cannot make the node look alone.
	Unreadable bool
}

// Sample is one reading of the node's RPC.
type Sample struct {
	At time.Time
	// Err is set when the node's RPC failed or timed out; the other fields
	// are then meaningless.
	Err error
	// Height is the last committed block, from /status.
	Height     int64
	CatchingUp bool
	BlockTime  time.Time // time of block Height
	// Working is the height the node's consensus works on (committed + 1),
	// from the same /dump_consensus_state as Peers: compare like with like.
	Working int64
	Peers   []Peer
	// Stateless counts connected peers the node reports with no consensus
	// state yet (and no ID).
	Stateless int
	// Validator is the node's validator address, from /status ("" if
	// none), and VotingPower its power in the validator set (0: not a
	// validator).
	Validator   string
	VotingPower int64
}

// Params tune the detector.
type Params struct {
	// StuckAfter is how long a condition must hold, with no new block,
	// before it is acted on.
	StuckAfter time.Duration
	// MaxPlausibleGap: a trusted peer that claims to be further ahead than
	// this is ignored.
	MaxPlausibleGap int64
	// Trusted are the peer IDs whose heights count.
	Trusted map[string]bool
	// Validator: no-peers is not restartable (a validator is never
	// restarted without evidence that its network runs).
	Validator bool
}

// Restartable reports whether a restart may heal c on a node of these
// params: Condition.Restartable, except no-peers on a validator.
func (p Params) Restartable(c Condition) bool {
	return c.Restartable() && !(p.Validator && c == NoPeers)
}

// Detector follows the node's samples. A new block resets it.
type Detector struct {
	p          Params
	lastHeight int64
	started    bool
	idleSince  time.Time // the first sample with no new block
	restart    bool      // the condition of the last sample is restartable
	heldSince  time.Time // since when the conditions have been restartable
}

// Observation is what Observe reports.
type Observation struct {
	Cond Condition
	// Idle is how long the node has committed no block, whatever the
	// condition (alerts).
	Idle time.Duration
	// Held is how long the conditions have been restartable without a
	// break: a change between restartable conditions (behind-stuck and
	// no-peers, as a peer reconnects, on a node that is not a validator)
	// does not start it again, a non-restartable one (a stall, a hung RPC,
	// no-peers on a validator) does.
	Held time.Duration
}

// NewDetector returns a detector with no history.
func NewDetector(p Params) *Detector { return &Detector{p: p} }

// Observe records s and returns the node's condition.
func (d *Detector) Observe(s Sample) Observation {
	if s.Err == nil && (!d.started || s.Height != d.lastHeight) {
		// First reading, or a new block: healthy from now on.
		d.started, d.lastHeight = true, s.Height
		d.idleSince, d.restart = s.At, false
		return Observation{Cond: Healthy}
	}
	if !d.started {
		d.started, d.idleSince = true, s.At
	}
	c := d.Classify(s)
	r := d.p.Restartable(c)
	if r && !d.restart {
		d.heldSince = s.At
	}
	d.restart = r
	o := Observation{Cond: c, Idle: s.At.Sub(d.idleSince)}
	if r {
		o.Held = s.At.Sub(d.heldSince)
	}
	return o
}

// Classify returns the condition of a node that committed no block since
// the last sample.
func (d *Detector) Classify(s Sample) Condition {
	if s.Err != nil {
		return RPCHung
	}
	n, ahead, level := d.count(s)
	switch {
	case s.CatchingUp && n > 0:
		// Block sync makes no progress although a trusted peer is
		// connected. With none, tm2's block sync never reports caught up:
		// that is no-peers.
		return SyncStuck
	case n == 0 && s.Stateless > 0:
		// Connected peers whose consensus state is not known yet (their
		// IDs are not reported then): not alone, but no evidence either.
		return Unclear
	case n == 0:
		return NoPeers
	case 2*ahead > n:
		return BehindStuck
	case 2*level > n:
		return NetworkStall
	}
	return Unclear
}

// count returns, among the trusted peers that give evidence, how many
// there are, how many work two or more blocks ahead of the node, and how
// many at its height (± 1).
func (d *Detector) count(s Sample) (n, ahead, level int) {
	// Block sync leaves the consensus height where block sync started:
	// compare with the height it has reached.
	our := s.Working
	if s.CatchingUp && s.Height+1 > our {
		our = s.Height + 1
	}
	for _, p := range s.Peers {
		if !d.p.Trusted[p.ID] {
			continue
		}
		if p.Unreadable {
			n++
			continue
		}
		if p.Working <= 0 {
			continue
		}
		gap := p.Working - our
		if d.p.MaxPlausibleGap > 0 && gap > d.p.MaxPlausibleGap {
			continue // a lie, or a different chain: no evidence
		}
		n++
		switch {
		case gap >= 2:
			ahead++
		case gap >= -1 && gap <= 1:
			level++
		}
	}
	return n, ahead, level
}

// MostAhead reports whether most of the trusted peers that give evidence
// work two or more blocks ahead of the node: behind-stuck's evidence, also
// asked of a node in block sync (sync-stuck) before a restore.
func (d *Detector) MostAhead(s Sample) bool {
	if s.Err != nil {
		return false
	}
	n, ahead, _ := d.count(s)
	return n > 0 && 2*ahead > n
}

// Witnesses is how many trusted peers in s work at the node's height (± 1):
// the peers that can show the node is not behind. A peer ahead is none: it
// shows the opposite, also when too few are ahead for MostAhead. A peer
// whose state cannot be read, or that lags the node, is none either: it
// would not see a network ahead of both. With 0, MostAhead's false proves
// nothing.
func (d *Detector) Witnesses(s Sample) int {
	if s.Err != nil {
		return 0
	}
	_, _, level := d.count(s)
	return level
}

// TrustedMax is the highest committed height a trusted peer reports in s
// (its working height - 1), within MaxPlausibleGap of ours; 0 when no
// trusted peer gives one. A snapshot above it holds a block no trusted peer
// committed: it is refused (spec 4.3 step 2.4).
func (d *Detector) TrustedMax(s Sample) int64 {
	if s.Err != nil {
		return 0
	}
	our := max(s.Working, s.Height+1)
	var top int64
	for _, p := range s.Peers {
		if !d.p.Trusted[p.ID] || p.Unreadable || p.Working <= 0 {
			continue
		}
		if d.p.MaxPlausibleGap > 0 && p.Working-our > d.p.MaxPlausibleGap {
			continue
		}
		top = max(top, p.Working-1)
	}
	return top
}

// HaltView is what the supervisor knows of the chain's halts when the heal
// watcher considers a restart.
type HaltView struct {
	// ParamsErr is set when the chain's halt params could not be read now.
	ParamsErr error
	// ParamsHeight is node:p:halt_height as read now (0: none).
	ParamsHeight int64
	// Committed is the node's committed height, from the same poll.
	Committed int64
	// PendingHeight is the halt the state file has pending (0: none).
	PendingHeight int64
	// LastSwitch is the height of the last live switch recorded (0: none).
	LastSwitch int64
	// Switching: a switch is in progress.
	Switching bool
	// HaltMarker: the data directory records a halt nothing explains.
	HaltMarker bool
}

// Guard reports why heal must not act now, or "" if it may. It fails
// closed: an unknown halt state blocks every restart, on every role. A halt
// voted for a height still ahead blocks it too: from the vote on, nothing
// but the upgrade path touches the node.
//
// The halt guard ends only once the node itself has committed H+2 (spec
// 4.2): a halt param stays set after the network resumes, and upgraded
// peers work on H+2 long before the network has switched.
func Guard(v HaltView) string {
	switch {
	case v.Switching:
		return "a release switch is in progress"
	case v.HaltMarker:
		return "the data directory records a halt the ledger does not explain"
	case v.ParamsErr != nil:
		return "halt state unknown: " + v.ParamsErr.Error()
	case v.PendingHeight > 0 && v.Committed < v.PendingHeight+2:
		return fmt.Sprintf("a halt is pending at %d (the guard ends at %d)", v.PendingHeight, v.PendingHeight+2)
	case v.PendingHeight > 0:
		return fmt.Sprintf("the halt pending at %d is not cleared yet", v.PendingHeight)
	case v.ParamsHeight > 0 && v.Committed < v.ParamsHeight+2:
		return fmt.Sprintf("the chain's params schedule a halt at %d (the guard ends at %d)", v.ParamsHeight, v.ParamsHeight+2)
	case v.LastSwitch > 0 && v.Committed < v.LastSwitch+2:
		return fmt.Sprintf("the network has not resumed after the switch at %d", v.LastSwitch)
	}
	return ""
}

// Budget bounds restarts in a sliding window. The restarts are kept in the
// supervisor's state file, so a supervisor that crash-loops does not reset
// them.
type Budget struct {
	Max    int
	Window time.Duration
}

// InWindow returns the restarts of at that fall inside the window ending at
// now.
func (b Budget) InWindow(at []time.Time, now time.Time) []time.Time {
	var kept []time.Time
	for _, t := range at {
		// A restart dated after now (the clock went back) still counts.
		if now.Sub(t) < b.Window {
			kept = append(kept, t)
		}
	}
	return kept
}

// Left is how many restarts the budget still allows at now.
func (b Budget) Left(at []time.Time, now time.Time) int {
	return max(b.Max-len(b.InWindow(at, now)), 0)
}

// HoldFor is how long a condition must hold before the next restart: it
// doubles with each restart already made in the window (a backoff), up to
// the window.
func (b Budget) HoldFor(stuckAfter time.Duration, at []time.Time, now time.Time) time.Duration {
	d := stuckAfter
	for range b.InWindow(at, now) {
		if d >= b.Window {
			break
		}
		d *= 2
	}
	return min(d, max(b.Window, stuckAfter))
}
