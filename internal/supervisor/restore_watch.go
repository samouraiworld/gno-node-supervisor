package supervisor

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/samouraiworld/gno-node-supervisor/internal/heal"
)

// confirmation follows a restored node until it has caught up (spec 4.3
// step 2.7): catching_up false, then one more block, within ConfirmAfter of
// the swap (kept in the state file: a restarted supervisor does not extend
// it).
type confirmation struct {
	caught int64 // the height seen caught up (0: not yet)
}

// Outcomes of confirmTick.
type confirmOutcome int

const (
	confirmWaiting confirmOutcome = iota
	confirmDone
	confirmLate
)

func (l *live) confirmTick(r *Restore, det *heal.Detector, s heal.Sample, now time.Time) confirmOutcome {
	l.mu.Lock()
	defer l.mu.Unlock()
	cf := &l.confirming
	// Caught up: out of block sync, at least one trusted peer reporting its
	// height, and not behind most of them (tm2 leaves block sync at once when
	// no peer has reported its height: no trusted peer, no evidence).
	if s.Err == nil && !s.CatchingUp && det.TrustedMax(s) > 0 && !det.MostAhead(s) {
		switch {
		case cf.caught == 0:
			cf.caught = s.Height
		case s.Height > cf.caught:
			*cf = confirmation{}
			return confirmDone
		}
	}
	if now.After(r.SwappedAt.Add(l.c.Restore.ConfirmAfter)) {
		*cf = confirmation{}
		return confirmLate
	}
	return confirmWaiting
}

// watchConfirm handles a sample while a restore waits for its confirmation;
// it reports whether it stopped the child (a rollback).
func (c Config) watchConfirm(ctx context.Context, l *live, r *Restore, det *heal.Detector, s heal.Sample, events chan<- childEvent) bool {
	switch l.confirmTick(r, det, s, time.Now()) {
	case confirmDone:
		if err := l.confirmRestore(s.Height); err != nil {
			c.Log.Error("restore: could not record the confirmation", "err", err)
		}
	case confirmLate:
		why := fmt.Sprintf("the node did not catch up within %s (height %d)", c.Restore.ConfirmAfter, s.Height)
		return sendEvent(ctx, events, childEvent{rollback: why})
	}
	return false
}

// requestPeerWait is how long gnosupervisor restore's request waits for a
// trusted peer to report its height.
const requestPeerWait = 10 * time.Minute

// requestMaxAge: an older request is refused, not run hours after the
// operator left.
const requestMaxAge = 30 * time.Minute

// Outcomes of operatorRestore.
type requestOutcome int

const (
	requestDone    requestOutcome = iota // refused, or failed before the swap
	requestStopped                       // the child is stopped for the swap
	requestWaiting                       // put back: no trusted peer height yet
)

// operatorRestore acts on gnosupervisor restore's request: the same checks
// as heal's restore, on every role, but no budget, and a network stall is
// refused unless the operator forced it (spec 4.3).
func (c Config) operatorRestore(ctx context.Context, l *live, det *heal.Detector, o heal.Observation, s heal.Sample,
	req RestoreRequest, events chan<- childEvent) requestOutcome {
	// The request is claimed before anything is done with it: a request
	// withdrawn meanwhile is dropped unanswered.
	claim := func() bool {
		ok, err := c.claimRestoreRequest(req.At)
		if err != nil {
			c.Log.Error("restore: could not claim the request", "err", err)
		}
		return ok
	}
	refuse := func(why string) requestOutcome {
		if claim() {
			l.refuseRestore(true, why)
		}
		return requestDone
	}
	switch {
	case time.Since(req.At) > requestMaxAge:
		return refuse(fmt.Sprintf("the request is older than %s: run gnosupervisor restore again", requestMaxAge))
	case !c.Restore.enabled():
		return refuse("restores are not configured (--snapshot-source)")
	case l.restoring() != nil:
		return refuse("a restore is in progress already")
	case s.Err != nil:
		return refuse("the node's RPC does not answer: " + s.Err.Error())
	}
	if why := heal.Guard(l.haltView(ctx, s)); why != "" {
		return refuse("halt guard: " + why)
	}
	switch {
	case o.Cond == heal.Healthy:
		return refuse("the node commits blocks: no restore needed")
	case o.Cond == heal.NetworkStall && !req.ForceNetworkStall:
		return refuse("the trusted peers are at the node's height (network-stall): a node restored now waits like the others, " +
			"and a validator's signer would refuse the round it lost; give --force-network-stall to restore anyway")
	}
	peersMax := det.TrustedMax(s)
	if peersMax == 0 {
		// Often brief (a trusted peer reconnecting): the request waits for
		// one, up to requestPeerWait, then is refused.
		if time.Since(req.At) < requestPeerWait {
			c.Log.Info("restore: waiting for a trusted peer to report its height", "requested_at", req.At)
			return requestWaiting
		}
		return refuse("no trusted peer reported its height for " + requestPeerWait.String() + ": the snapshot's height cannot be checked")
	}
	if !claim() {
		return requestDone
	}
	if c.runRestore(ctx, l, s, string(o.Cond), true, peersMax, events) {
		return requestStopped
	}
	return requestDone
}

// proposeRestore alerts heal-restore-proposed on a validator that a restart
// did not heal: a validator is restored by its operator only (Lours,
// 2026-11-30).
func (c Config) proposeRestore(ctx context.Context, rep *repeater, s heal.Sample, peersMax int64, args []any) {
	if !rep.due("heal-restore-proposed") {
		return
	}
	a := append(args, "peers_max", peersMax, "note", "a validator is restored by its operator only: run gnosupervisor restore on the host")
	if e, err := c.Restore.Source.Latest(ctx, c.ChainID); err != nil {
		a = append(a, "snapshot_err", err)
	} else {
		a = append(a, "snapshot", e.Name(), "snapshot_height", e.Height)
		if e.Height > peersMax {
			a = append(a, "check", "the snapshot is above the trusted peers: it would be refused")
		}
	}
	c.alert("heal-restore-proposed", a...)
}

// runRestore begins a restore, runs its steps that leave the node running,
// and hands the checked snapshot to Run for the swap. It reports whether it
// stopped the child.
func (c Config) runRestore(ctx context.Context, l *live, s heal.Sample, cond string, operator bool, peersMax int64,
	events chan<- childEvent) bool {
	e, err := c.Restore.Source.Latest(ctx, c.ChainID)
	if err != nil {
		l.refuseRestore(operator, "snapshot source "+c.Restore.Source.String()+": "+err.Error())
		return false
	}
	// Checks that need no download come before the budget is spent.
	unpacked, err := c.precheckRestore(e, peersMax)
	if err != nil {
		l.refuseRestore(operator, err.Error())
		return false
	}
	err = l.beginRestore(Restore{Step: RestoreDownload, Snapshot: e.Name(), Height: e.Height, SHA256: e.SHA256,
		Operator: operator, Condition: cond, PrevHeight: s.Height})
	switch {
	case errors.Is(err, errRestoreBudget):
		c.restoreBudgetSpent(l, s.Height)
		return false
	case err != nil:
		l.refuseRestore(operator, err.Error())
		return false
	}
	c.alert("heal-restore-started", "height", s.Height, "condition", cond, "operator", operator, "snapshot", e.Name(),
		"snapshot_height", e.Height, "bytes", e.Size, "peers_max", peersMax)
	plan, err := c.prepareRestore(ctx, l, e, peersMax, unpacked)
	if err != nil {
		result := RestoreFailed
		if isRefusal(err) {
			result = RestoreRefused
		}
		if ctx.Err() != nil {
			err = fmt.Errorf("interrupted (gnoland stopped meanwhile): %w", err)
		}
		if eerr := l.endRestore(result, err.Error()); eerr != nil {
			c.Log.Error("restore: could not clean up", "err", eerr)
		}
		return false
	}
	// One more look before the node is stopped: a block committed, or a
	// halt recorded, during the download makes the decision stale.
	fresh := c.Probe.Sample(ctx)
	why := ""
	switch {
	case fresh.Err != nil:
		why = "the node's RPC does not answer now: " + fresh.Err.Error()
	case fresh.Height != s.Height:
		why = fmt.Sprintf("the node committed block %d meanwhile", fresh.Height)
	default:
		if g := heal.Guard(l.haltView(ctx, fresh)); g != "" {
			why = "halt guard: " + g
		}
	}
	if why != "" {
		if eerr := l.endRestore(RestoreRefused, why); eerr != nil {
			c.Log.Error("restore: could not clean up", "err", eerr)
		}
		return false
	}
	if !sendEvent(ctx, events, childEvent{restore: plan}) {
		// gnoland stopped meanwhile: Run does not swap.
		if eerr := l.endRestore(RestoreFailed, "gnoland stopped before the swap: the node's db is untouched"); eerr != nil {
			c.Log.Error("restore: could not clean up", "err", eerr)
		}
		return false
	}
	return true
}

// restoreBudgetSpent stops healing: an automatic restore was due, but the
// day's budget is spent (spec 4.5).
func (c Config) restoreBudgetSpent(l *live, height int64) {
	now := time.Now().UTC()
	detail := fmt.Sprintf("an automatic restore was due, but %d restores in %s were made already; heal stops until gnosupervisor resume",
		c.Restore.MaxPerDay, restoreWindow)
	if err := l.update(func(st *State) bool {
		if st.Heal == nil {
			st.Heal = &HealState{}
		}
		if st.Heal.Exhausted != nil {
			return false
		}
		st.Heal.Exhausted = &Stop{Reason: HealExhausted, Height: height, At: now, Detail: detail}
		return true
	}); err != nil {
		c.Log.Error("could not record the heal stop", "err", err)
	}
	c.reportState(l, true)
	c.alert(HealExhausted, "height", height, "detail", detail)
}
