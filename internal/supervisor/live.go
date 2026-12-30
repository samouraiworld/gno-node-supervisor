package supervisor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/gnolang/gno/gno.land/pkg/upgrades"
	"golang.org/x/mod/semver"
)

// Release is a release resolved for a halt's version floor (source A): an
// image digest whose signature was verified, and the signature bundle the
// artifact store keeps to verify it again before each start.
type Release struct {
	Version string
	Image   string // repository reference, without tag or digest
	Digest  string
	Bundle  []byte
}

// Releases resolves a version floor to a verified release. running is the
// version the node runs now; a target that is not above it is refused.
type Releases interface {
	Resolve(ctx context.Context, floor, running string) (Release, error)
}

// live holds the state file and what reads and writes it while the node
// runs: the param watcher and the preparation of the next release run
// beside the child.
type live struct {
	c  *Config
	mu sync.Mutex
	st *State

	// ctx is Run's: a preparation outlives the child it started beside.
	ctx     context.Context
	prepMu  sync.Mutex
	prepKey string // "H/floor" being prepared
	prepWG  sync.WaitGroup
	// checked is the release this run prepared or checked, under prepMu
	// (checkedKey): the switch does not check it again.
	checked string
	// notApproved is when each halt-not-approved alert was last sent,
	// under prepMu (prepFailed).
	notApproved map[string]time.Time
	// prepErr is the last failure of the background preparation running
	// now, under prepMu: the switch, waiting for it, names its cause.
	prepErr error

	// restartedAt is the halt the running release was restarted past (its
	// floor met already), under mu: it is not scheduled again.
	restartedAt int64
	// signerWarned: a refusal of the next new release was alerted;
	// patchSignerWarned: a patch it refuses was.
	signerWarned      bool
	patchSignerWarned bool
	// refusal is a stop for the signer settings that could not be saved, as
	// the operator's hold was in place: gnoland starts no more in this run.
	// Run loop only (refuse).
	refusal *Stop

	// down tracks whether gnoland runs (validator-down, metrics).
	down *downtime

	// confirm follows a restored node until it caught up, under mu.
	confirming confirmation

	// running is the leg the child runs, under mu; unset (no Version)
	// while none runs. The patch watcher compares candidates with it.
	running Leg
	// startedFrom is the committed height the last start of gnoland went
	// from, under mu (runs).
	startedFrom int64
	// patchApply carries, from the patch watcher to the run loop, the
	// accepted ledger whose patch may restart the node now.
	patchApply chan *upgrades.Ledger
	// storeFailed is the patch (patchKey) whose ledger could not be stored,
	// under mu: it is not handed to the run loop again in this run.
	storeFailed string
	// recheckRefused is the patch (patchKey) the run loop refused once the
	// node stopped, under mu: it is not handed over again before the next
	// accepted fetch.
	recheckRefused string
	// lastParams is the chain's halt params as the watcher last read them
	// while the child runs, under mu; nil before the first read of a run.
	lastParams *HaltParams
}

func prepKey(p Pending) string { return fmt.Sprintf("%d/%s", p.Height, p.Floor) }

// checkedKey names the release p is ready for.
func checkedKey(p Pending) string {
	return fmt.Sprintf("%d/%s/%s/%s", p.Height, p.Floor, p.Version, p.Digest)
}

func (l *live) setChecked(key string) {
	l.prepMu.Lock()
	l.checked = key
	l.prepMu.Unlock()
}

func (l *live) wasChecked(p Pending) bool {
	l.prepMu.Lock()
	defer l.prepMu.Unlock()
	return l.checked == checkedKey(p)
}

// lastPrepErr is the last failure of the background preparation, if one
// runs.
func (l *live) lastPrepErr() error {
	l.prepMu.Lock()
	defer l.prepMu.Unlock()
	return l.prepErr
}

// preparing reports whether a background preparation for p runs.
func (l *live) preparing(p Pending) bool {
	l.prepMu.Lock()
	defer l.prepMu.Unlock()
	return l.prepKey == prepKey(p)
}

func (l *live) save() error {
	if err := l.st.Save(l.c.DataDir); err != nil {
		return err
	}
	if p := l.st.Pending; p != nil {
		l.c.Metrics.Pending(p.Height, p.Version)
	} else {
		l.c.Metrics.Pending(0, "")
	}
	return nil
}

// update changes the state under the lock and saves it.
// A state that could not be saved is not kept in memory either: the
// supervisor never acts on a decision its state file does not hold.
func (l *live) update(f func(st *State) bool) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	before, err := json.Marshal(l.st)
	if err != nil {
		return err
	}
	if !f(l.st) {
		return nil
	}
	if err := l.save(); err != nil {
		var prev State
		if uerr := json.Unmarshal(before, &prev); uerr == nil {
			*l.st = prev
		}
		return err
	}
	return nil
}

func (l *live) pending() *Pending {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.st.Pending == nil {
		return nil
	}
	p := *l.st.Pending
	return &p
}

// alert logs an alert and sends it to the webhook, if any.
func (c *Config) alert(name string, args ...any) {
	c.Log.Warn("alert: "+name, append([]any{"alert", name}, args...)...)
	c.Metrics.Alert(name)
	if c.Alerts != nil {
		c.Alerts.Send(c.alertEvent(name, args))
	}
}

// meetsFloor is gnoland's startup rule (node_params.go meetsMinVersion) for
// the release tags the supervisor deals in: vMAJOR.MINOR.PATCH[-PRE].
func meetsFloor(version, floor string) bool {
	if floor == "" {
		return true
	}
	v, okV := upgrades.ParseVersion(version)
	f, okF := upgrades.ParseVersion(floor)
	if okV && okF {
		return semver.Compare(v, f) >= 0
	}
	return version == floor
}

// versionAbove reports whether version is a release tag above running, also
// a release tag.
func versionAbove(version, running string) bool {
	v, okV := upgrades.ParseVersion(version)
	r, okR := upgrades.ParseVersion(running)
	return okV && okR && v == version && semver.Compare(v, r) > 0
}

// observe records what the chain's halt params say while leg runs at
// height h: a new halt, a changed one, or a cancelled one. It starts the
// preparation of the release a new halt names.
func (l *live) observe(leg Leg, h int64, p HaltParams) {
	cur := l.pending()
	// A halt the node sits at, first seen now (the supervisor started at
	// the halt): schedule it as well, so it can be confirmed and crossed.
	atHalt := p.Height > 0 && p.Floor != "" && p.Height >= leg.Range.From && p.Height >= h-1 && p.Height <= h
	// A pending halt the params, read now, no longer schedule was cancelled
	// (params set back to 0), moved or given another floor: the halt at a
	// height keeps its params, so this holds whether the node is before
	// the recorded height, at it or past it.
	stale := cur != nil && (cur.Height != p.Height || cur.Floor != p.Floor)
	switch {
	case (p.Height == 0 || p.Height <= h) && !atHalt:
		// No halt ahead.
		switch {
		case stale:
			l.dropPending(*cur, "the params no longer schedule it")
		case cur != nil && h > cur.Height+1:
			// Crossed on the release that meets its floor.
			_ = l.update(func(st *State) bool {
				if st.Pending == nil || st.Pending.Height != cur.Height {
					return false
				}
				st.Pending = nil
				return true
			})
		}
		return
	case p.Floor != "" && meetsFloor(leg.Version, p.Floor):
		// The running release meets the floor already (it ran before the
		// vote, or the floor names it): the node halts at H all the same,
		// and restarts on the same release after it.
		l.mu.Lock()
		restarted := l.restartedAt == p.Height
		l.mu.Unlock()
		if cur != nil && !stale || restarted {
			return
		}
		np := Pending{Height: p.Height, Floor: p.Floor, Version: leg.Version, Ready: true, SeenAt: time.Now().UTC()}
		if err := l.update(func(st *State) bool { st.Pending = &np; return true }); err != nil {
			l.c.Log.Error("could not record the scheduled halt", "err", err)
			return
		}
		l.c.alert("halt-scheduled", "halt_height", p.Height, "floor", p.Floor, "running", leg.Version,
			"note", "the running release meets the floor: it restarts after the halt")
		return
	}
	if cur != nil && cur.Height == p.Height && cur.Floor == p.Floor {
		if !cur.Ready && p.Floor != "" {
			l.prepare(leg.Version, *cur)
		}
		return
	}
	np := Pending{Height: p.Height, Floor: p.Floor, SeenAt: time.Now().UTC()}
	if err := l.update(func(st *State) bool { st.Pending = &np; return true }); err != nil {
		l.c.Log.Error("could not record the scheduled halt", "err", err)
		return
	}
	if p.Floor == "" {
		l.c.alert("halt-scheduled", "halt_height", p.Height, "floor", "", "note", "empty floor: a pause, the node will not be switched")
		return
	}
	l.c.alert("halt-scheduled", "halt_height", p.Height, "floor", p.Floor, "running", leg.Version)
	l.prepare(leg.Version, np)
}

// dropPending forgets the pending halt p, if it is still the one recorded.
func (l *live) dropPending(p Pending, why string) {
	dropped := false
	if err := l.update(func(st *State) bool {
		cur := st.Pending
		if cur == nil || cur.Height != p.Height || cur.Floor != p.Floor {
			return false
		}
		st.Pending, dropped = nil, true
		return true
	}); err != nil {
		l.c.Log.Error("could not drop the cancelled halt", "err", err)
		return
	}
	if dropped {
		l.c.alert("halt-cancelled", "halt_height", p.Height, "floor", p.Floor, "note", why)
	}
}

// confirm records that the node halted at the pending halt p: only a
// confirmed halt is crossed without the operator.
func (l *live) confirm(p Pending) error {
	return l.update(func(st *State) bool {
		cur := st.Pending
		if cur == nil || cur.Height != p.Height || cur.Floor != p.Floor || cur.Confirmed {
			return false
		}
		cur.Confirmed = true
		return true
	})
}

// sameRelease reports whether the pending halt p restarts the release leg
// runs: a halt recorded while a release that meets its floor ran (ready,
// with no image to pull), and the release that runs now meets it too.
func sameRelease(leg Leg, p Pending) bool {
	return p.Ready && p.Digest == "" && p.Floor != "" && meetsFloor(leg.Version, p.Floor)
}

// unconfirmed reports whether the pending halt p needs a confirmation it
// does not have before it is crossed: a pause stops anyway, and the same
// release can always restart.
func (l *live) unconfirmed(leg Leg, p Pending) bool {
	return p.Floor != "" && !p.Confirmed && !p.Approved && !sameRelease(leg, p)
}

// switchAt reports whether the state file records a switch at exactly h.
func (l *live) switchAt(h int64) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	sw, ok := l.st.SwitchFor(h)
	return ok && sw.Height == h
}

// prepare resolves and pulls the release for p in the background, retrying
// until it is ready, the halt changes, or ctx ends. One preparation runs at
// a time.
func (l *live) prepare(running string, p Pending) {
	if l.c.Releases == nil {
		l.c.alert("halt-not-ready", "halt_height", p.Height, "floor", p.Floor, "err", "no release source configured")
		return
	}
	ctx := l.ctx
	key := prepKey(p)
	l.prepMu.Lock()
	if l.prepKey == key {
		l.prepMu.Unlock()
		return
	}
	l.prepKey = key
	l.prepMu.Unlock()

	l.prepWG.Go(func() {
		defer func() {
			l.prepMu.Lock()
			if l.prepKey == key {
				l.prepKey, l.prepErr = "", nil
			}
			l.prepMu.Unlock()
		}()
		for attempt := 1; ; attempt++ {
			if cur := l.pending(); cur == nil || prepKey(*cur) != key {
				return // the halt was cancelled or changed meanwhile
			}
			err := l.prepareOnce(ctx, running, p)
			if attempt == 1 {
				// After the first attempt, which it must not delay (both
				// take the version lock).
				l.c.checkVersionSandbox(ctx, sandboxAtHalt)
			}
			if err == nil || ctx.Err() != nil {
				return
			}
			if errors.Is(err, errHaltChanged) {
				return
			}
			l.prepMu.Lock()
			if l.prepKey == key {
				l.prepErr = err
			}
			l.prepMu.Unlock()
			wait := l.c.prepareBackoff(attempt)
			l.prepFailed(false, err, "halt_height", p.Height, "floor", p.Floor, "err", err, "retry_in", wait)
			select {
			case <-ctx.Done():
				return
			case <-time.After(wait):
			}
		}
	})
}

// recheck verifies again, in the background, the release an earlier run
// marked ready for p: the cache may have lost it, or an older supervisor may
// have prepared it without the checks this one runs. A failure is reported
// and clears Ready, so that the release is prepared again, with retries,
// before the node reaches the halt rather than at the switch.
func (l *live) recheck(running string, p Pending) {
	if l.c.Artifacts == nil || p.Digest == "" {
		return
	}
	l.prepWG.Go(func() {
		err := l.recheckOnce(l.ctx, p)
		l.c.checkVersionSandbox(l.ctx, sandboxAtHalt) // after the check, which it must not delay
		if err == nil || l.ctx.Err() != nil {
			return
		}
		if cur := l.pending(); cur != nil && !cur.Ready {
			l.prepare(running, *cur)
		}
	})
}

// recheckOnce prepares the release p is ready for again. On a failure it
// alerts and clears Ready (if p is still the pending halt), and returns the
// error.
func (l *live) recheckOnce(ctx context.Context, p Pending) error {
	err := l.c.approved(p.Version, p.Digest)
	if err == nil {
		leg := ReleaseLeg(Switch{Height: p.Height, Version: p.Version, Image: p.Image, Digest: p.Digest})
		_, err = l.c.Artifacts.Prepare(ctx, leg)
	}
	if err == nil {
		l.setChecked(checkedKey(p))
		return nil
	}
	if ctx.Err() != nil {
		return err
	}
	l.prepFailed(false, err, "halt_height", p.Height, "floor", p.Floor, "version", p.Version, "err", err,
		"note", "the release prepared for this halt no longer passes its checks; preparing it again")
	l.clearReady(p)
	return err
}

// clearReady records that the release prepared for p is not ready, if p is
// still the pending halt and ready for that release.
func (l *live) clearReady(p Pending) {
	if err := l.update(func(st *State) bool {
		cur := st.Pending
		if cur == nil || cur.Height != p.Height || cur.Floor != p.Floor || cur.Digest != p.Digest || !cur.Ready {
			return false
		}
		cur.Ready = false
		return true
	}); err != nil {
		l.c.Log.Error("could not record that the release is not ready", "halt_height", p.Height, "err", err)
	}
}

var errHaltChanged = errors.New("the scheduled halt changed")

func (l *live) prepareOnce(ctx context.Context, running string, p Pending) error {
	rel, err := l.c.Releases.Resolve(ctx, p.Floor, running)
	if err != nil {
		return err
	}
	// Before the pull: a release the operator did not approve is not
	// downloaded, and its binary never runs, not even sandboxed.
	if err := l.c.approved(rel.Version, rel.Digest); err != nil {
		return err
	}
	leg := ReleaseLeg(Switch{Height: p.Height, Version: rel.Version, Image: rel.Image, Digest: rel.Digest})
	leg.Bundle = rel.Bundle
	if _, err := l.c.Artifacts.Prepare(ctx, leg); err != nil {
		return err
	}
	changed := false
	err = l.update(func(st *State) bool {
		cur := st.Pending
		if cur == nil || cur.Height != p.Height || cur.Floor != p.Floor {
			changed = true
			return false
		}
		cur.Version, cur.Image, cur.Digest, cur.Ready = rel.Version, rel.Image, rel.Digest, true
		return true
	})
	if err != nil {
		return err
	}
	if changed {
		return errHaltChanged
	}
	l.setChecked(checkedKey(Pending{Height: p.Height, Floor: p.Floor, Version: rel.Version, Digest: rel.Digest}))
	l.c.alert("halt-ready", "halt_height", p.Height, "version", rel.Version, "image", rel.Image, "digest", rel.Digest, "source", "A")
	return nil
}

// approved checks a halt's release against the operator's approved
// releases, read again now; without them every release passes.
func (c *Config) approved(version, digest string) error {
	if c.Approvals == nil {
		return nil
	}
	return c.Approvals.Check(version, digest)
}

// notApprovedEvery is how often halt-not-approved is alerted again for the
// same release while preparation retries.
const notApprovedEvery = 15 * time.Minute

// prepFailed reports a preparation of a halt's release that failed with
// err; args name the halt, atHalt says the node stays stopped at it. A
// release the operator has not approved yet is the expected wait for the
// operator, possibly days before the halt: it is alerted
// (halt-not-approved) once per release, once more when the node reaches
// the halt, then every notApprovedEvery, and only logged in between. Any
// other failure is alerted as halt-not-ready at every attempt.
func (l *live) prepFailed(atHalt bool, err error, args ...any) {
	if !errors.Is(err, ErrNotApproved) {
		l.c.alert("halt-not-ready", args...)
		return
	}
	key, now := fmt.Sprintf("%t %v", atHalt, err), time.Now()
	l.prepMu.Lock()
	last, seen := l.notApproved[key]
	quiet := seen && now.Sub(last) < notApprovedEvery
	if !quiet {
		if l.notApproved == nil {
			l.notApproved = map[string]time.Time{}
		}
		l.notApproved[key] = now
	}
	l.prepMu.Unlock()
	if quiet {
		l.c.Log.Info("release not approved yet; retrying", args...)
		return
	}
	l.c.alert("halt-not-approved", args...)
}

func (c *Config) prepareBackoff(attempt int) time.Duration {
	d := c.BackoffMin
	for i := 1; i < attempt && d < c.BackoffMax; i++ {
		d *= 2
	}
	return min(d, c.BackoffMax)
}

// ReleaseLeg is the leg a live switch record runs: from the block after its
// halt on, with no end the supervisor knows of.
func ReleaseLeg(s Switch) Leg {
	digest := s.Digest
	return Leg{
		Range:   upgrades.Range{From: s.Height + 1, Version: s.Version},
		Version: s.Version,
		Entry: upgrades.Entry{
			Version: s.Version,
			Image:   upgrades.Image{Ref: s.Image + ":" + s.Version, Digest: &digest},
		},
		Signed: true,
	}
}

// resolveLeg returns the leg that runs block height+1: from the ledger for
// the heights it covers, from the state file above the last halt the ledger
// records. A ledger and a state file that disagree on a halt both record
// stop the supervisor (spec 3.8).
func (l *live) resolveLeg(height int64) (Leg, error) {
	ledger, err := l.c.Plan.Resolve(height + 1)
	if err != nil {
		return Leg{}, err
	}
	l.mu.Lock()
	sw, ok := l.st.SwitchFor(height)
	last, _ := l.st.LastSwitch()
	if s := l.st.Switching; s != nil && height >= s.Height && (!ok || s.Height > sw.Height) {
		sw, ok = *s, true
	}
	l.mu.Unlock()
	if last.Height > height {
		// A switch is recorded only once the node has committed its halt:
		// the data directory went back (restored, or damaged). Running the
		// ledger's release here could cross that halt again to another
		// digest. The supervisor's own restore refuses such a snapshot
		// (swapRefusal).
		return Leg{}, fmt.Errorf("the node's committed height %d is below the switch at %d the state file records: "+
			"the data directory went back; stopping", height, last.Height)
	}
	if !ok {
		return ledger, nil
	}
	ledgerHalt := ledger.Range.From - 1
	agree := func() error {
		if ledger.Range.Version != sw.Version && !contains(ledger.Range.Rolling, sw.Version) {
			return fmt.Errorf("the ledger runs %s from block %d, the state file %s from block %d: they disagree; stopping",
				ledger.Range.Version, ledger.Range.From, sw.Version, sw.Height+1)
		}
		if ledger.Version == sw.Version && *ledger.Entry.Image.Digest != sw.Digest {
			return fmt.Errorf("the ledger pins %s at %s, the state file at %s: they disagree; stopping",
				sw.Version, *ledger.Entry.Image.Digest, sw.Digest)
		}
		return nil
	}
	switch {
	case ledgerHalt > sw.Height:
		// The ledger now records a later halt: it covers this height.
		return ledger, nil
	case ledgerHalt == sw.Height:
		if err := agree(); err != nil {
			return Leg{}, err
		}
		// Resolve returns the range's version or one of its rolling
		// patches, in increasing order: a version above the switch's is a
		// rolling patch of the release the switch crossed to. It fixes that
		// release, so it serves the range from now on, if the ledger pins
		// that release where the node crossed with it.
		if ledger.Version != sw.Version && versionAbove(ledger.Version, sw.Version) {
			if e, ok := l.c.Plan.Ledger().Entry(sw.Version); ok && e.Version == sw.Version &&
				e.Image.Digest != nil && *e.Image.Digest != sw.Digest {
				return Leg{}, fmt.Errorf("the ledger pins %s at %s, the state file at %s: they disagree; stopping",
					sw.Version, *e.Image.Digest, sw.Digest)
			}
			return ledger, nil
		}
		// Keep the ledger's range: it may record the next halt.
		leg := ReleaseLeg(sw)
		leg.Range = ledger.Range
		return leg, nil
	case sw.Init && !ledger.Last():
		// gnosupervisor init recorded the release at a height, not at a
		// halt: a ledger that now records a later halt has caught up with
		// the one the node crossed before init.
		if err := agree(); err != nil {
			return Leg{}, err
		}
		return ledger, nil
	case !ledger.Last():
		return Leg{}, fmt.Errorf("the state file records a switch at %d, but the ledger records no halt there and a later one at %d: they disagree; stopping",
			sw.Height, ledger.Range.To)
	}
	return ReleaseLeg(sw), nil
}

func contains(s []string, v string) bool {
	for _, x := range s {
		if x == v {
			return true
		}
	}
	return false
}

// crossHalt handles a node stopped at or past the pending halt, before the
// next start. It returns nil once the state holds the switch to make (the
// next leg runs it), errContinue when the halt is a confirmed pause, or why
// the node must stay stopped. Once ctx ends it returns its cause: errHeld
// under the operator's hold (untilHold).
func (l *live) crossHalt(ctx context.Context, leg Leg, height int64) error {
	p := l.pending()
	c := l.c
	if p.Floor == "" {
		if c.ContinueAfterHalt == p.Height {
			c.Log.Info("pause confirmed by the operator; going on on the same release", "halt_height", p.Height)
			return errContinue
		}
		c.alert("halt-pause", "halt_height", p.Height, "version", leg.Version)
		if err := writeHaltMarker(c.DataDir, p.Height); err != nil {
			return err
		}
		return fmt.Errorf("the chain paused at %d (halt with no version floor); run again with --continue-after-halt %d once the network resumes",
			p.Height, p.Height)
	}

	if sameRelease(leg, *p) {
		c.Log.Info("halt reached; the running release meets its floor: restarting it", "version", leg.Version, "halt_height", p.Height)
		l.mu.Lock()
		l.restartedAt = p.Height
		l.mu.Unlock()
		return errContinue
	}
	if c.Releases == nil {
		return fmt.Errorf("the chain halted at %d for %s, and no release source is configured", p.Height, p.Floor)
	}
	waiting := false
	waitedFor := "" // the release the sentries were waited for: height, floor, version
	for {
		// A release an earlier run marked ready is checked again before the
		// switch is recorded (a supervisor started at the halt has not checked
		// it), and so is every release when the operator approves releases (the
		// approval may have been withdrawn since): a failure clears Ready and
		// goes through the retries below.
		if p.Ready && p.Digest != "" && (!l.wasChecked(*p) || c.Approvals != nil) {
			if err := l.recheckOnce(ctx, *p); err != nil {
				if ctx.Err() != nil {
					return context.Cause(ctx)
				}
				failed := p.Digest
				if p = l.pending(); p == nil {
					return errContinue
				}
				if p.Ready && p.Digest == failed {
					// Ready could not be cleared on disk: not ready all the same.
					cur := *p
					cur.Ready = false
					p = &cur
				}
			}
		}
		// Make sure the release is in the cache and verified; at the halt, a
		// node without it stays stopped while preparation is retried.
		// A halt recorded for the release that ran then has no image: prepare
		// one if the release that runs now does not meet the floor.
		for attempt := 0; !p.Ready || p.Digest == ""; {
			if l.preparing(*p) {
				if !waiting {
					if err := l.lastPrepErr(); errors.Is(err, ErrNotApproved) {
						l.prepFailed(true, err, "halt_height", p.Height, "floor", p.Floor, "err", err, "note", "the node stays stopped at the halt")
					} else {
						c.alert("halt-not-ready", "halt_height", p.Height, "floor", p.Floor, "note", "the node stays stopped at the halt until its release is ready")
					}
					waiting = true
				}
				// A background preparation runs: wait for it rather than race it.
				select {
				case <-ctx.Done():
					return context.Cause(ctx)
				case <-time.After(c.PollInterval):
				}
				if p = l.pending(); p == nil {
					return errContinue // the halt was dropped meanwhile; resolve again
				}
				continue
			}
			attempt++
			err := l.prepareOnce(ctx, leg.Version, *p)
			if err == nil {
				p = l.pending()
				break
			}
			if ctx.Err() != nil {
				return context.Cause(ctx)
			}
			wait := c.prepareBackoff(attempt)
			l.prepFailed(true, err, "halt_height", p.Height, "floor", p.Floor, "err", err, "retry_in", wait, "note", "the node stays stopped at the halt")
			select {
			case <-ctx.Done():
				return context.Cause(ctx)
			case <-time.After(wait):
			}
		}

		// A validator waits for its sentries once the release is ready, so
		// that it does not start the new release before them; the approval
		// below is read after the wait.
		// The checks the switch needs come first: a switch they refuse is
		// refused now, not after the wait.
		if key := fmt.Sprintf("%d %s %s", p.Height, p.Floor, p.Version); waitedFor != key && !c.PrepareOnly {
			if err := l.switchChecks(leg, *p); err != nil {
				return err
			}
			if err := l.waitSwitchAfter(ctx, *p); err != nil {
				return err
			}
			if p = l.pending(); p == nil {
				return errContinue // the halt was dropped meanwhile; resolve again
			}
			if fmt.Sprintf("%d %s %s", p.Height, p.Floor, p.Version) != key {
				continue // the halt changed during the wait: wait for it
			}
			waitedFor = key
			if !p.Ready || p.Digest == "" {
				continue
			}
		}

		// The approval is read again right before the switch is decided:
		// one withdrawn while the release was prepared, or while a
		// background preparation was waited for, stops the switch.
		err := c.approved(p.Version, p.Digest)
		if err == nil {
			break
		}
		l.prepFailed(true, err, "halt_height", p.Height, "floor", p.Floor, "version", p.Version, "err", err,
			"note", "the node stays stopped at the halt")
		l.clearReady(*p)
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-time.After(c.prepareBackoff(1)):
		}
		if p = l.pending(); p == nil {
			return errContinue
		}
		if p.Ready {
			// Ready could not be cleared on disk: not ready all the same.
			cur := *p
			cur.Ready = false
			p = &cur
		}
	}

	// In the background: the release was checked; the switch does not wait.
	l.prepWG.Go(func() { c.checkVersionSandbox(l.ctx, sandboxAtSwitch) })

	// No downgrade: the floor was above the running release when it was
	// resolved; the release recorded for it must still be.
	if !versionAbove(p.Version, leg.Version) {
		return fmt.Errorf("release %s for the halt at %d is not above the running release %s (no downgrade); stopping",
			p.Version, p.Height, leg.Version)
	}
	if c.PrepareOnly && !p.Approved {
		err := l.update(func(st *State) bool {
			st.Stopped = &Stop{Reason: StopHaltReadyManual, Height: p.Height, At: time.Now().UTC(),
				Detail: fmt.Sprintf("prepare-only: %s@%s is ready; run gnosupervisor switch to start it", p.Version, p.Digest)}
			return true
		})
		if err != nil {
			return l.unsaved(err)
		}
		c.alert("halt-ready-manual", "halt_height", p.Height, "version", p.Version, "digest", p.Digest)
		return l.stoppedError()
	}

	if err := l.switchChecks(leg, *p); err != nil {
		return err
	}
	if p.Digest == "" {
		return fmt.Errorf("release %s for the halt at %d has no digest; stopping", p.Version, p.Height)
	}
	if h, _ := ReadHold(c.DataDir); h != nil {
		return errHeld // set during the last checks: no switch is recorded under it
	}
	sw := Switch{Height: p.Height, From: leg.Version, Version: p.Version, Image: p.Image, Digest: p.Digest, At: time.Now().UTC()}
	if err := l.update(func(st *State) bool { st.Switching, st.Pending = &sw, nil; return true }); err != nil {
		return l.unsaved(err)
	}
	c.alert("switching", "halt_height", sw.Height, "from", sw.From, "to", sw.Version, "digest", sw.Digest)
	return nil
}

// switchChecks are the checks of a switch to the release of p from leg:
// no downgrade; the startup gates, as gnoland checks them
// (checkNodeStartupParams): the new release meets the floor and the node
// has committed the halt; the node's config; its signer settings.
func (l *live) switchChecks(leg Leg, p Pending) error {
	c := l.c
	if !versionAbove(p.Version, leg.Version) {
		return fmt.Errorf("release %s for the halt at %d is not above the running release %s (no downgrade); stopping",
			p.Version, p.Height, leg.Version)
	}
	if !meetsFloor(p.Version, p.Floor) {
		return fmt.Errorf("release %s does not meet the floor %s", p.Version, p.Floor)
	}
	if c.CheckConfig != nil {
		if err := c.CheckConfig(); err != nil {
			return err
		}
	}
	return l.checkSigner(p.Height)
}

var errContinue = errors.New("continue")

// started confirms a switch: the new release runs, reports its version,
// and answers RPC. The switch becomes a record of the state file.
func (l *live) started(leg Leg) error {
	var sw Switch
	err := l.update(func(st *State) bool {
		if st.Switching == nil || st.Switching.Version != leg.Version {
			return false
		}
		sw = *st.Switching
		st.Switches = append(st.Switches, sw)
		st.Switching = nil
		return true
	})
	if err == nil && sw.Version != "" {
		l.c.alert("switch-started", "halt_height", sw.Height, "version", sw.Version, "digest", sw.Digest)
	}
	return err
}

func (l *live) switching() *Switch {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.st.Switching == nil {
		return nil
	}
	s := *l.st.Switching
	return &s
}

func (l *live) stoppedError() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	s := l.st.Stopped
	return fmt.Errorf("%w: %s at height %d: %s", ErrStopped, s.Reason, s.Height, s.Detail)
}

// stop records a sticky stop and returns it as an error.
func (l *live) stop(reason string, height int64, detail string) error {
	if err := l.update(func(st *State) bool {
		st.Stopped = &Stop{Reason: reason, Height: height, Detail: detail, At: time.Now().UTC()}
		return true
	}); err != nil {
		return err
	}
	l.c.alert(reason, "height", height, "detail", detail)
	return l.stoppedError()
}

// versionLabel trims build metadata for comparisons with a node's report.
func versionLabel(v string) string {
	v, _, _ = strings.Cut(v, "+")
	return v
}

// scheduledAt reports whether h is the halt the state file has pending,
// within leg.
func (l *live) scheduledAt(leg Leg, h int64) bool {
	p := l.pending()
	return p != nil && p.Height == h && leg.Range.From <= h
}

// justSwitched returns the switch that leg runs if it is not done yet: the
// node has not committed two blocks past the halt. A release that fails
// then cannot fall back (spec 3.5).
func (l *live) justSwitched(leg Leg, height int64) (Switch, bool) {
	if !leg.Signed {
		return Switch{}, false
	}
	if sw := l.switching(); sw != nil && sw.Version == leg.Version {
		return *sw, true
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	sw, ok := l.st.LastSwitch()
	// An init record is not a halt: no release refuses to run below it.
	if ok && !sw.Init && sw.Version == leg.Version && sw.Height == leg.Range.From-1 && height < sw.Height+2 {
		return sw, true
	}
	return Switch{}, false
}
