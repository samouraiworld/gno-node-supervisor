package supervisor

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/samouraiworld/gno-node-supervisor/internal/alert"
	"github.com/samouraiworld/gno-node-supervisor/internal/heal"
	"github.com/samouraiworld/gno-node-supervisor/internal/metrics"
)

// Roles (spec 2.4). The role sets which alerts apply: a validator is
// alerted when it is down or not signing.
const (
	RoleValidator   = "validator"
	RoleSentry      = "sentry"
	RoleSnapshotter = "snapshotter"
)

// HealConfig is heal's part of Config (spec 4). With Enabled false, heal
// detects, alerts and reports metrics, but restarts nothing and the restarts
// after a crash keep the milestone 2 rules.
type HealConfig struct {
	Enabled bool
	// StuckAfter is how long a condition must hold, with no new block,
	// before it is acted on or alerted.
	StuckAfter time.Duration
	// MaxRestarts in Window: heal restarts and restarts after a crash
	// together (spec 4.5: max_restarts_per_hour).
	MaxRestarts int
	Window      time.Duration
	// MaxPlausibleGap: a trusted peer further ahead than this is ignored.
	MaxPlausibleGap int64
	// Trusted are the peer IDs whose heights count.
	Trusted map[string]bool
	// AlertRepeat is how often a lasting condition is alerted again.
	AlertRepeat time.Duration
	// MissedBlocksAlert is how many consecutive blocks a validator may miss
	// before validator-missing-signatures.
	MissedBlocksAlert int
	// DowntimeAlertAfter is how long a validator's gnoland may be down
	// before validator-down.
	DowntimeAlertAfter time.Duration
}

func (h HealConfig) budget() heal.Budget { return heal.Budget{Max: h.MaxRestarts, Window: h.Window} }

// Alerter receives every alert the supervisor raises.
type Alerter interface {
	Send(alert.Event)
}

// alertEvent turns an alert's log arguments into the webhook's event: the
// height and version get their own fields, the rest is the detail.
func (c *Config) alertEvent(name string, args []any) alert.Event {
	e := alert.Event{Event: name, Node: c.NodeName, Role: c.Role, ChainID: c.ChainID, Time: time.Now().UTC()}
	var detail []string
	for i := 0; i+1 < len(args); i += 2 {
		k, _ := args[i].(string)
		v := args[i+1]
		switch k {
		case "height", "halt_height":
			if h, ok := v.(int64); ok && e.Height == 0 {
				e.Height = h
				if k == "height" {
					continue
				}
			}
		case "version":
			if s, ok := v.(string); ok && e.Version == "" {
				e.Version = s
				continue
			}
		}
		detail = append(detail, fmt.Sprintf("%s=%v", k, v))
	}
	e.Detail = strings.Join(detail, " ")
	return e
}

// repeater raises an alert at once, then again only every so often while
// it lasts.
type repeater struct {
	c     *Config
	every time.Duration
	last  map[string]time.Time
}

func newRepeater(c *Config) *repeater {
	return &repeater{c: c, every: c.Heal.AlertRepeat, last: map[string]time.Time{}}
}

func (r *repeater) due(key string) bool {
	if t, ok := r.last[key]; ok && time.Since(t) < r.every {
		return false
	}
	r.last[key] = time.Now()
	return true
}

func (r *repeater) alert(name string, args ...any) {
	if r.due(name) {
		r.c.alert(name, args...)
	}
}

func (r *repeater) info(key, msg string, args ...any) {
	if r.due(key) {
		r.c.Log.Info(msg, args...)
	}
}

func (r *repeater) clear(keys ...string) {
	for _, k := range keys {
		delete(r.last, k)
	}
}

// restartTimes are the restarts the state file records.
func (l *live) restartTimes() []time.Time {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.st.Heal.RestartTimes()
}

func (l *live) healExhausted() *Stop {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.st.Heal == nil || l.st.Heal.Exhausted == nil {
		return nil
	}
	s := *l.st.Heal.Exhausted
	return &s
}

// Outcomes of recordRestart.
type restartOutcome int

const (
	restartAllowed restartOutcome = iota
	restartSpent                  // the budget is spent
	restartBlocked                // a halt or a switch appeared meanwhile: heal only
)

// recordRestart counts a restart against the budget, in the state file,
// before it is made. It records nothing when the budget is spent (for a
// heal restart it then records the heal stop) or, for a heal restart, when
// the state file has a halt pending or a switch in progress: checked again
// here, under the state lock, since the live watcher may have recorded one
// after the halt guard ran.
func (l *live) recordRestart(reason string, height int64) (restartOutcome, error) {
	b := l.c.Heal.budget()
	now := time.Now().UTC()
	out, left := restartSpent, 0
	isHeal := reason != restartCrash
	err := l.update(func(st *State) bool {
		if isHeal && (st.Pending != nil || st.Switching != nil) {
			out = restartBlocked
			return false
		}
		if st.Heal == nil {
			st.Heal = &HealState{}
		}
		h := st.Heal
		var kept []Restart
		for _, r := range h.Restarts {
			if len(b.InWindow([]time.Time{r.At}, now)) == 1 {
				kept = append(kept, r)
			}
		}
		h.Restarts = kept
		if len(kept) < b.Max {
			h.Restarts = append(h.Restarts, Restart{At: now, Reason: reason, Height: height})
			out, left = restartAllowed, b.Max-len(h.Restarts)
			return true
		}
		if isHeal && h.Exhausted == nil {
			h.Exhausted = &Stop{Reason: HealExhausted, Height: height, At: now,
				Detail: fmt.Sprintf("%s: %d restarts in %s already; heal stops until gnosupervisor resume", reason, len(kept), b.Window)}
		}
		return true
	})
	if err != nil {
		return restartSpent, err
	}
	switch out {
	case restartAllowed:
		l.c.Metrics.Restart(reason, left)
	case restartSpent:
		l.c.Metrics.BudgetLeft(0)
	}
	return out, nil
}

// restartCrash is the reason of a restart after gnoland exited by itself.
const restartCrash = "crash"

// haltView gathers what the halt guard needs. A sample that failed leaves
// the halt state unknown.
func (l *live) haltView(ctx context.Context, s heal.Sample) heal.HaltView {
	v := heal.HaltView{Committed: s.Height}
	switch {
	case s.Err != nil:
		v.ParamsErr = fmt.Errorf("the node's RPC does not answer: %w", s.Err)
	case l.c.HaltParams == nil:
		v.ParamsErr = errors.New("the node's RPC does not listen on TCP")
	default:
		p, err := l.c.HaltParams(ctx)
		v.ParamsErr, v.ParamsHeight = err, p.Height
	}
	l.mu.Lock()
	if p := l.st.Pending; p != nil {
		v.PendingHeight = p.Height
	}
	for i := len(l.st.Switches) - 1; i >= 0; i-- {
		if !l.st.Switches[i].Init {
			v.LastSwitch = l.st.Switches[i].Height
			break
		}
	}
	v.Switching = l.st.Switching != nil
	l.mu.Unlock()
	if _, err := os.Stat(filepath.Join(l.c.DataDir, HaltMarkerFile)); !errors.Is(err, os.ErrNotExist) {
		v.HaltMarker = true // present, or unreadable: fail closed
	}
	return v
}

// watchHeal follows the health of a node at the chain's tip (spec 4.1) and
// restarts it when it is stuck, the halt guard allows it and the budget is
// not spent. It reports a restart on events once the restart is recorded in
// the state file.
func (c Config) watchHeal(ctx context.Context, l *live, leg Leg, events chan<- childEvent) {
	h := c.Heal
	det := heal.NewDetector(heal.Params{StuckAfter: h.StuckAfter, MaxPlausibleGap: h.MaxPlausibleGap, Trusted: h.Trusted,
		Validator: c.Role == RoleValidator})
	// mismatch: the node has voting power but was not declared a validator.
	// Heal then never restarts it: the validator rules depend on the role.
	mismatch := false
	rep := newRepeater(&c)
	sig := &signatures{}
	var lastHeight int64 // the last height the node reported, for alerts
	samples := 0
	// An automatic restore that did not stop the child (refused, failed)
	// is tried again at the same height only After later.
	var retryHeight int64
	var retryAt time.Time
	var lastRequest time.Time // the operator request last logged
	t := time.NewTicker(c.PollInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		s := c.Probe.Sample(ctx)
		if ctx.Err() != nil {
			return
		}
		if c.Role == RoleValidator {
			// At every poll, whether or not the signatures are checked: the
			// metric and the alerts show the planned removal.
			c.plannedRemoval(rep, sig)
		}
		if s.Err == nil {
			was := mismatch
			mismatch = s.VotingPower > 0 && c.Role != RoleValidator
			if mismatch && !was && h.Enabled {
				c.alert("role-mismatch", "height", s.Height, "role", c.Role, "voting_power", s.VotingPower,
					"note", "the node is in the validator set: run it with --role validator; heal does not restart it until then")
			}
		}
		if s.Err == nil {
			lastHeight = s.Height
			c.Metrics.Node(s.Height, s.BlockTime)
			if c.Role == RoleValidator && s.Validator != "" {
				c.checkSignatures(ctx, rep, sig, s)
			}
		}
		o := det.Observe(s)
		cond := o.Cond
		if h.Enabled {
			c.Metrics.BudgetLeft(h.budget().Left(l.restartTimes(), time.Now()))
		}
		if c.Restore.enabled() {
			c.Metrics.RestoreBudgetLeft(c.restoreBudget().Left(l.restoreTimes(), time.Now()))
		}
		if s.Err == nil {
			samples++
		}
		if s.Err != nil || samples < 2 {
			// gnosupervisor restore's request waits for a node whose RPC
			// answers, seen twice: the first sample tells nothing of its
			// progress.
		} else if req, err := c.readRestoreRequest(); err != nil {
			c.Log.Error("restore: unreadable request from gnosupervisor restore", "err", err)
		} else if req != nil {
			if !req.At.Equal(lastRequest) {
				lastRequest = req.At
				c.Log.Info("restore: gnosupervisor restore asks for a restore", "force_network_stall", req.ForceNetworkStall)
			}
			switch c.operatorRestore(ctx, l, det, o, s, *req, events) {
			case requestStopped:
				return
			case requestDone:
				continue
			}
		}
		if r := l.restoring(); r != nil {
			// The restored node runs: nothing but the confirmation acts.
			if r.Step == RestoreConfirm && c.watchConfirm(ctx, l, r, det, s, events) {
				return
			}
			continue
		}
		if cond == heal.Healthy {
			c.Metrics.Condition(string(cond), false)
			rep.clear("network-stall", "node-stuck", "halt-unknown", HealExhausted, "guard")
			continue
		}
		view := l.haltView(ctx, s)
		why := heal.Guard(view)
		c.Metrics.Condition(string(cond), why != "")
		if o.Idle < h.StuckAfter {
			continue
		}
		args := []any{"height", lastHeight, "version", leg.Version, "condition", string(cond), "for", o.Idle.Round(time.Second)}
		switch {
		case view.ParamsErr != nil:
			// Fail closed, every role (Lours, 2026-12-10).
			a := append(args, "err", view.ParamsErr, "note", "no restart while the halt state is unknown")
			if view.PendingHeight > 0 {
				// gnoland at a halt answers abci_query with an internal error.
				a = append(a, "pending_halt", view.PendingHeight)
			}
			rep.alert("halt-unknown", a...)
			continue
		case why != "":
			rep.info("guard", "the node commits no block, but heal does not act", append(args, "why", why)...)
			continue
		case cond == heal.NetworkStall:
			rep.alert("network-stall", append(args, "note", "the trusted peers are at our height: no restart")...)
			continue
		case cond == heal.NoPeers && c.Role == RoleValidator: // not restartable on a validator
			// No evidence that the network runs: a validator restarted during
			// a stall loses its round state, then its signer refuses the
			// round regression (spec 4.1, 5.2).
			rep.alert("node-stuck", append(args, "note", "a validator with no trusted peer connected is not restarted")...)
			continue
		case !cond.Restartable():
			rep.alert("node-stuck", append(args, "note", "the trusted peers' heights prove nothing: no restart")...)
			continue
		case !h.Enabled:
			rep.alert("node-stuck", append(args, "note", "heal is off (--heal): no restart")...)
			continue
		case mismatch:
			rep.alert("node-stuck", append(args, "note", "the node has voting power but --role is "+c.Role+": no restart")...)
			continue
		}
		if ex := l.healExhausted(); ex != nil {
			rep.alert(HealExhausted, append(args, "detail", ex.Detail)...)
			continue
		}
		stillBehind := cond == heal.BehindStuck || cond == heal.SyncStuck && det.MostAhead(s)
		if stillBehind && c.Restore.enabled() && (c.Role == RoleValidator || c.Role == RoleSentry && c.Restore.Auto) {
			// The ladder's second rung (spec 4.3): still stuck, at the same
			// height, After a restart made for behind-stuck. A node restarted
			// behind its peers enters block sync: stuck there with most
			// trusted peers ahead counts too (Lours, 2026-12-11). No more
			// restarts meanwhile.
			if at, ok := l.restartAt(string(heal.BehindStuck), s.Height); ok {
				if time.Since(at) < c.Restore.After {
					continue
				}
				peersMax := det.TrustedMax(s)
				if c.Role == RoleValidator {
					c.proposeRestore(ctx, rep, s, peersMax, args)
					continue
				}
				if s.Height == retryHeight && time.Now().Before(retryAt) {
					continue
				}
				if fresh := c.Probe.Sample(ctx); fresh.Err != nil || fresh.Height != s.Height {
					det.Observe(fresh)
					continue
				}
				if c.runRestore(ctx, l, s, string(cond), false, peersMax, events) {
					return
				}
				retryHeight, retryAt = s.Height, time.Now().Add(c.Restore.After)
				continue
			}
		}
		if o.Held < h.budget().HoldFor(h.StuckAfter, l.restartTimes(), time.Now()) {
			continue // backoff after earlier restarts
		}
		// One more look right before acting: a block committed since the
		// sample makes the decision stale.
		if fresh := c.Probe.Sample(ctx); fresh.Err != nil || fresh.Height != s.Height {
			det.Observe(fresh) // keep the detector in step with the probe
			continue
		}
		out, err := l.recordRestart(string(cond), s.Height)
		switch {
		case err != nil:
			c.Log.Error("could not record the restart; not restarting", "err", err)
			continue
		case out == restartBlocked:
			rep.info("guard", "the node commits no block, but heal does not act", append(args, "why", "a halt or a switch was recorded meanwhile")...)
			continue
		case out == restartSpent:
			c.reportState(l, true)
			ex := l.healExhausted()
			detail := ""
			if ex != nil {
				detail = ex.Detail
			}
			rep.alert(HealExhausted, append(args, "detail", detail)...)
			continue
		}
		c.alert("heal-restart", args...)
		sendEvent(ctx, events, childEvent{heal: string(cond), healHeight: s.Height})
		return
	}
}

// signatures follows a validator's signatures in the commits of new blocks.
type signatures struct {
	last   int64 // the last height checked
	missed int   // consecutive blocks without our signature
	inSet  bool  // the node's key is in the validator set of block last
	known  bool  // at least one block was checked: missed and inSet hold
	// expired is the end of the planned removal whose expiry was alerted.
	expired time.Time
	// announced is the planned removal whose grace was alerted.
	announced PlannedRemoval
}

// maxCommitsPerPoll bounds the commits read in one poll; a node far behind
// starts again from its latest blocks.
const maxCommitsPerPoll = 20

// checkSignatures reads the canonical commit of each block since the last
// poll (spec 4.5: our address in each block's LastCommit) and alerts after
// MissedBlocksAlert consecutive misses. It also alerts while the node's key
// is not in the validator set of the latest block checked: such a node
// signs nothing, and misses none.
func (c Config) checkSignatures(ctx context.Context, rep *repeater, sig *signatures, s heal.Sample) {
	top := s.Height - 1 // the commit of the latest block may still gain votes
	if s.CatchingUp || top < 1 {
		return
	}
	if sig.last == 0 || top-sig.last > maxCommitsPerPoll {
		sig.last = top - 1
	}
	fresh := false // a block was checked in this poll
	for h := sig.last + 1; h <= top; h++ {
		signed, inSet, err := c.Probe.Signed(ctx, h, s.Validator)
		if err != nil {
			break // try again at the next poll
		}
		switch {
		case !inSet || signed:
			sig.missed = 0
		default:
			sig.missed++
		}
		sig.last, sig.inSet, sig.known, fresh = h, inSet, true, true
	}
	// No new block checked (a frozen height, a failed read): the state of
	// the last block checked still holds, and its alerts are raised again
	// every AlertRepeat.
	if !sig.known {
		return
	}
	c.Metrics.InValidatorSet(sig.inSet)
	c.checkInSet(rep, sig, s, fresh)
	c.Metrics.Missed(sig.missed)
	if c.Heal.MissedBlocksAlert > 0 && sig.missed >= c.Heal.MissedBlocksAlert {
		rep.alert("validator-missing-signatures", "height", sig.last, "new_blocks_checked", fresh, "missed", sig.missed, "validator", s.Validator)
	} else {
		rep.clear("validator-missing-signatures")
	}
}

// checkInSet alerts while the node's key is out of the validator set
// (validator-not-in-set), except during the operator's planned removal
// (PlannedRemovalFile), when it is only logged. When the planned removal
// expires with the key still out, planned-removal-expired is raised once
// (again after a restart of gnoland or of the supervisor within
// expiredAlertWindow), and validator-not-in-set at once. A planned removal file that cannot be
// read gives no grace (planned-removal-invalid).
func (c Config) checkInSet(rep *repeater, sig *signatures, s heal.Sample, fresh bool) {
	plan := c.plannedRemoval(rep, sig)
	args := []any{"height", sig.last, "new_blocks_checked", fresh, "validator", s.Validator}
	switch {
	case sig.inSet:
		rep.clear("validator-not-in-set", "planned-removal")
		return
	case plan != nil && time.Now().Before(plan.Until):
		// Cleared, so that it is raised at once when the grace ends.
		rep.clear("validator-not-in-set")
		rep.info("planned-removal", "the node's key is out of the validator set, as the operator planned: no alert until the planned removal ends",
			append(args, "until", plan.Until, "reason", truncate(plan.Reason, MaxHoldReason))...)
		return
	case plan != nil && !sig.expired.Equal(plan.Until) && time.Since(plan.Until) < c.expiredAlertWindow():
		sig.expired = plan.Until
		c.alert("planned-removal-expired", append(args, "until", plan.Until, "reason", truncate(plan.Reason, MaxHoldReason),
			"note", "the planned removal ended with the key still out of the validator set; extend it or cancel it with gnosupervisor plan-removal")...)
	}
	rep.alert("validator-not-in-set", append(args,
		"note", "the node runs with --role validator, but its key is not in the validator set: it signs no block")...)
}

// expiredAlertWindow is how long after a planned removal ends
// planned-removal-expired may be raised: once a grace ended long ago (a
// supervisor started later, a key that left the set again weeks after),
// validator-not-in-set alone says what is wrong.
func (c Config) expiredAlertWindow() time.Duration {
	if c.Heal.AlertRepeat > 0 {
		return c.Heal.AlertRepeat
	}
	return 30 * time.Minute
}

// plannedRemoval reads the operator's planned removal and shows it in the
// metrics; a file that cannot be read or trusted is none, and alerted. A
// grace not announced yet in this watch (a new plan, a changed end) is
// alerted once (planned-removal-set): a plan set on the wrong node, or by
// mistake, silences validator-not-in-set, so it must be seen where that
// alert would be.
func (c Config) plannedRemoval(rep *repeater, sig *signatures) *PlannedRemoval {
	plan, err := ReadPlannedRemoval(c.DataDir)
	if err != nil {
		plan = nil
		rep.alert("planned-removal-invalid", "err", err,
			"note", "no grace for a planned removal: validator-not-in-set is raised as usual; fix or cancel it with gnosupervisor plan-removal")
	} else {
		rep.clear("planned-removal-invalid")
	}
	var until time.Time
	if plan != nil {
		until = plan.Until
	}
	c.Metrics.PlannedRemoval(until)
	if plan != nil && time.Now().Before(plan.Until) && !(sig.announced.At.Equal(plan.At) && sig.announced.Until.Equal(plan.Until)) {
		sig.announced = *plan
		c.alert("planned-removal-set", "until", plan.Until, "reason", truncate(plan.Reason, MaxHoldReason),
			"note", "validator-not-in-set is only logged until then; cancel with gnosupervisor plan-removal --cancel")
	}
	return plan
}

// downtime tracks whether gnoland runs, for validator-down and metrics.
type downtime struct {
	mu    sync.Mutex
	up    bool
	since time.Time
	known atomic.Bool
}

func (d *downtime) set(up bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.up != up || !d.known.Load() {
		d.up, d.since = up, time.Now()
		d.known.Store(true)
	}
}

// restart counts a downtime under way from now.
func (d *downtime) restart() {
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.up {
		d.since = time.Now()
	}
}

func (d *downtime) down() (bool, time.Duration) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.up {
		return false, 0
	}
	return true, time.Since(d.since)
}

// patchDownGrace is how much longer than DowntimeAlertAfter a planned patch
// restart may keep a validator down before validator-down: patch-applying
// said it goes down.
const patchDownGrace = 10 * time.Minute

// validatorDownDue reports whether a validator down for downFor is worth
// validator-down, after is DowntimeAlertAfter; applying: a patch restart is
// under way.
func validatorDownDue(down bool, downFor, after time.Duration, applying bool) bool {
	if applying {
		after += patchDownGrace
	}
	return down && downFor >= after
}

// watchDown alerts validator-down while a validator's gnoland has not run
// for DowntimeAlertAfter, again every AlertRepeat (spec 4.5). applying, when
// set, reports whether a patch restart is under way.
func (c Config) watchDown(ctx context.Context, d *downtime, applying func() bool) {
	rep := newRepeater(&c)
	t := time.NewTicker(c.PollInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		down, downFor := d.down()
		if h, _ := ReadHold(c.DataDir); h != nil {
			down = false // stopped by the operator's hold, which alerted operator-hold
		}
		if !validatorDownDue(down, downFor, c.Heal.DowntimeAlertAfter, down && applying != nil && applying()) {
			rep.clear("validator-down")
			continue
		}
		rep.alert("validator-down", "for", downFor.Round(time.Second), "note", "gnoland is not running: no signature")
	}
}

// sendEvent reports ev unless the watch ended meanwhile; it reports whether
// ev was sent.
func sendEvent(ctx context.Context, events chan<- childEvent, ev childEvent) bool {
	select {
	case events <- ev:
		return true
	case <-ctx.Done():
		return false
	}
}

// reportState sets the supervisor state metric.
func (c Config) reportState(l *live, up bool) {
	switch {
	case l.healExhausted() != nil:
		c.Metrics.State(metrics.StateHealExhausted)
	case up:
		c.Metrics.State(metrics.StateRunning)
	default:
		c.Metrics.State(metrics.StateWaiting)
	}
}

// startHeal records the budget the run is given, so that status can tell
// what is left, and reports a heal stop recorded by an earlier run.
func (l *live) startHeal() error {
	c := l.c
	l.mu.Lock()
	if p := l.st.Pending; p != nil {
		c.Metrics.Pending(p.Height, p.Version)
	}
	l.mu.Unlock()
	if c.Heal.Enabled {
		windowSeconds := int64(c.Heal.Window / time.Second)
		if err := l.update(func(st *State) bool {
			if st.Heal == nil {
				st.Heal = &HealState{}
			}
			if st.Heal.MaxRestarts == c.Heal.MaxRestarts && st.Heal.WindowSeconds == windowSeconds {
				return false
			}
			st.Heal.MaxRestarts, st.Heal.WindowSeconds = c.Heal.MaxRestarts, windowSeconds
			return true
		}); err != nil {
			return err
		}
		c.Metrics.BudgetLeft(c.Heal.budget().Left(l.restartTimes(), time.Now()))
	}
	if ex := l.healExhausted(); ex != nil {
		c.alert(HealExhausted, "height", ex.Height, "detail", ex.Detail, "note", "heal stays off until gnosupervisor resume")
	}
	l.down.set(false) // down from now on, until gnoland starts
	c.reportState(l, false)
	return nil
}
