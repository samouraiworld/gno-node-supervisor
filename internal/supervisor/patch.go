package supervisor

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/gnolang/gno/gno.land/pkg/upgrades"
	"golang.org/x/mod/semver"

	"github.com/samouraiworld/gno-node-supervisor/internal/heal"
)

// PatchConfig is the rolling patch watcher's part of Config (--auto-patch):
// it fetches the chain's ledger, announces and prepares the rolling patch of
// the release the node runs, and hands it to the run loop once the gate
// (patchBlocked) lets it restart the node.
type PatchConfig struct {
	Enabled bool
	// URL is the remote ledger (ValidPatchURL); Client fetches it, nil:
	// NewPatchClient.
	URL    string
	Client *http.Client
	// Interval is how often the ledger is fetched, plus up to 10 % jitter.
	Interval time.Duration
	// Delay is how long after its announcement a patch may restart the
	// node: the time the operator has to veto it.
	Delay time.Duration
	// Window is the time of day a patch may restart the node in.
	Window PatchWindow
	// Followers are the RPC URLs of the nodes a validator patches after,
	// its sentries; Soak is how long they must all run the patch, in sync,
	// before it does.
	Followers []string
	Soak      time.Duration
	// ResolveTag resolves the tag version of the image repository ref (the
	// ledger entry's image.ref, without its tag) in the registry: the
	// ledger's digest must be the one the tag names.
	ResolveTag func(ctx context.Context, ref, version string) (string, error)

	// now, when set, replaces the clock (tests).
	now func() time.Time
}

const (
	// patchAlertRepeat is how often a lasting deferral, wait or source
	// refusal is alerted again.
	patchAlertRepeat = 6 * time.Hour
	// patchUnreachableAfter without a good fetch, the source is reported.
	patchUnreachableAfter = 24 * time.Hour
	followerTimeout       = 10 * time.Second
	defaultPatchInterval  = time.Hour
	// patchGateEvery is how often the gate is asked again, between fetches,
	// while a prepared patch waits: it goes at the first moment every check
	// holds.
	patchGateEvery = time.Minute
)

// patchKey names a candidate: a version at a digest.
func patchKey(p PatchState) string { return p.Version + "@" + p.Digest }

// setRunning records the leg the child runs (Leg{}: none runs).
func (l *live) setRunning(leg Leg) {
	l.mu.Lock()
	l.running = leg
	l.mu.Unlock()
}

func (l *live) runningLeg() Leg {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.running
}

// patchView is a copy of what the watcher reads from the state.
type patchView struct {
	patch    *PatchState
	source   PatchSource
	switches []Switch
}

func (l *live) patchView() patchView {
	l.mu.Lock()
	defer l.mu.Unlock()
	v := patchView{switches: slices.Clone(l.st.Switches)}
	if p := l.st.Patch; p != nil {
		c := *p
		c.Refused = slices.Clone(p.Refused)
		v.patch = &c
	}
	if s := l.st.Source; s != nil {
		v.source = *s
	}
	return v
}

// patchWatch is the watcher's memory: what this run already did, so that
// each alert and preparation happens once.
type patchWatch struct {
	l   *live
	c   *Config
	now func() time.Time
	rep *repeater
	det *heal.Detector

	ledgerClient, followerClient *http.Client
	// start is when the watcher started: until a first good fetch, the
	// source is unreachable since then.
	start time.Time

	// wg tracks the preparation; the watcher waits for it before it
	// returns.
	wg sync.WaitGroup

	// Under mu, shared with the preparation: the candidate prepared or
	// being prepared, the one this run prepared successfully, and the
	// alerts sent once per candidate ("<candidate> <alert>").
	mu         sync.Mutex
	prepKey    string
	prepCancel context.CancelFunc
	readyKey   string
	sentOnce   map[string]bool

	// The watcher's goroutine only.
	accepted   *upgrades.Ledger // the last ledger accepted
	sent       string           // the candidate handed to the run loop
	soakKey    string           // the candidate soakStart is for
	soakStart  time.Time        // since when every follower runs it, in sync
	vetoKey    string           // the veto patch-vetoed was sent for
	refusedKey string           // the candidate a downgrade or version refusal was sent for
}

func newPatchWatch(l *live) *patchWatch {
	c := l.c
	w := &patchWatch{l: l, c: c, now: c.Patch.now, ledgerClient: c.Patch.Client,
		followerClient: &http.Client{Timeout: followerTimeout},
		rep:            &repeater{c: c, every: patchAlertRepeat, last: map[string]time.Time{}},
		sentOnce:       map[string]bool{},
		det: heal.NewDetector(heal.Params{StuckAfter: c.Heal.StuckAfter, MaxPlausibleGap: c.Heal.MaxPlausibleGap,
			Trusted: c.Heal.Trusted, Validator: c.Role == RoleValidator}),
	}
	if w.now == nil {
		w.now = time.Now
	}
	if w.ledgerClient == nil {
		w.ledgerClient = NewPatchClient()
	}
	w.start = w.now()
	return w
}

// watchPatch fetches the ledger every Interval (plus jitter) and acts on it
// until ctx ends. It lives across restarts of the child.
func (l *live) watchPatch(ctx context.Context) {
	c := l.c
	if c.Patch.URL == "" {
		c.Log.Error("auto-patch: no ledger URL; no patch is watched")
		return
	}
	w := newPatchWatch(l)
	interval := c.Patch.Interval
	if interval <= 0 {
		interval = defaultPatchInterval
	}
	retry := c.PollInterval
	if retry <= 0 {
		retry = time.Second
	}
	next := time.Now()
	for {
		if time.Now().Before(next) {
			w.regate(ctx)
		} else if w.tick(ctx) {
			// The jitter only spreads the fetches of many nodes: the
			// clock's nanoseconds vary enough for it.
			next = time.Now().Add(interval + time.Duration(time.Now().UnixNano())%(interval/10+1))
		} else {
			next = time.Now().Add(retry) // the node does not run the last range yet
		}
		select {
		case <-ctx.Done():
			w.stopPrep()
			w.wg.Wait()
			return
		case <-time.After(w.gateWait(time.Until(next))):
		}
	}
}

// gateWait is how long the watcher sleeps when the next fetch is
// untilFetch away: at most patchGateEvery while a prepared patch waits for
// the gate.
func (w *patchWatch) gateWait(untilFetch time.Duration) time.Duration {
	if r := w.readyFor(); r != "" && r != w.sent && untilFetch > patchGateEvery {
		return patchGateEvery
	}
	return untilFetch
}

// regate asks the gate again between fetches, against the last accepted
// ledger, for the candidate the state holds.
func (w *patchWatch) regate(ctx context.Context) {
	running, p := w.l.runningLeg(), w.l.patchView().patch
	if w.accepted == nil || running.Version == "" || !running.Last() || p == nil || p.Applying ||
		!p.AppliedAt.IsZero() || p.RangeVersion != running.Range.Version || !hasEntry(w.accepted, p.Version, p.Digest) {
		return
	}
	w.gate(ctx, w.now(), w.accepted, *p)
}

// tick fetches the ledger once and acts on it. It fetches nothing, and
// reports false, unless the node runs the open last range: a node replaying
// history takes no patch.
func (w *patchWatch) tick(ctx context.Context) bool {
	running := w.l.runningLeg()
	if running.Version == "" || !running.Last() {
		return false
	}
	c := w.c
	data, err := fetchLedger(ctx, w.ledgerClient, c.Patch.URL)
	if ctx.Err() != nil {
		return true
	}
	now := w.now()
	if err != nil {
		w.fetched(now, false, "unreachable: "+err.Error())
		return true
	}
	v := w.l.patchView()
	if w.withdrawnAfterApply(now, data, v.patch) {
		return true
	}
	accepted, err := AcceptLedger(c.Plan.Ledger(), data, v.switches)
	if err != nil {
		w.fetched(now, false, "refused: "+err.Error())
		category := refusalCategory(err)
		if w.rep.due("source-refused " + category) {
			c.alert("patch-source-refused", "url", c.Patch.URL, "reason", category, "err", err.Error(),
				"note", "the node keeps running on the ledger it trusts")
		}
		return true
	}
	w.fetched(now, true, "accepted")
	w.accepted = accepted
	if p := w.track(ctx, now, running, accepted); p != nil {
		w.gate(ctx, now, accepted, *p)
	}
	return true
}

// refusalCategory names what AcceptLedger refused a ledger for, in words
// that do not change from one fetch to the next: the alert's repeat key.
func refusalCategory(err error) string {
	msg := err.Error()
	switch {
	case strings.HasPrefix(msg, "parse "):
		return "parse"
	case strings.HasPrefix(msg, "ledger is invalid"):
		return "invalid"
	case strings.HasPrefix(msg, "chain id "):
		return "chain-id"
	case strings.HasPrefix(msg, "genesis sha256 "):
		return "genesis"
	case strings.Contains(msg, "the trusted ledger"):
		return "history"
	}
	return "switches"
}

// fetched records the outcome of a fetch. Without a good fetch (an accepted
// ledger) for patchUnreachableAfter, the source is reported.
func (w *patchWatch) fetched(now time.Time, ok bool, result string) {
	c := w.c
	var src PatchSource
	if err := w.l.update(func(st *State) bool {
		if st.Source == nil || st.Source.URL != c.Patch.URL {
			st.Source = &PatchSource{URL: c.Patch.URL}
		}
		st.Source.LastTry, st.Source.LastResult = now.UTC(), result
		if ok {
			st.Source.LastOK = now.UTC()
		}
		src = *st.Source
		return true
	}); err != nil {
		c.Log.Error("auto-patch: could not record the fetch", "err", err)
	}
	if ok {
		for k := range w.rep.last {
			if strings.HasPrefix(k, "source-refused ") {
				delete(w.rep.last, k)
			}
		}
		w.rep.clear("unreachable")
		return
	}
	c.Log.Warn("auto-patch: ledger not accepted", "url", c.Patch.URL, "result", result)
	since, lastOK := src.LastOK, src.LastOK.Format(time.RFC3339)
	if since.IsZero() {
		since, lastOK = w.start, "never"
	}
	if now.Sub(since) > patchUnreachableAfter && w.rep.due("unreachable") {
		c.alert("patch-source-unreachable", "url", c.Patch.URL, "last_ok", lastOK, "last_result", result)
	}
}

// withdrawnAfterApply handles a fetched ledger of this chain that no longer
// has the patch the node runs: AcceptLedger would refuse it. The node keeps
// the patch; the fetch is skipped until the operator drops it.
func (w *patchWatch) withdrawnAfterApply(now time.Time, data []byte, p *PatchState) bool {
	if p == nil || p.Version == "" || p.AppliedAt.IsZero() || p.Applying {
		return false
	}
	l, err := upgrades.Parse(data)
	if err != nil || l.Validate() != nil || l.ChainID != w.c.Plan.ChainID() ||
		l.GenesisSHA256 != w.c.Plan.Ledger().GenesisSHA256 || hasEntry(l, p.Version, "") {
		return false // AcceptLedger says why, or accepts it
	}
	if p.Withdrawn != p.Version {
		if err := w.l.update(func(st *State) bool {
			if st.Patch == nil || st.Patch.Version != p.Version {
				return false
			}
			st.Patch.Withdrawn = p.Version
			return true
		}); err != nil {
			w.c.Log.Error("auto-patch: could not record the withdrawn patch", "err", err)
		} else {
			w.c.alert("patch-withdrawn", "version", p.Version, "digest", p.Digest,
				"note", "the ledger no longer has the patch this node runs: the node keeps it; gnosupervisor resume --patch drops it")
		}
	}
	w.fetched(now, false, "withdrawn: the ledger no longer has "+p.Version+", which the node runs")
	return true
}

// hasEntry reports whether l has an entry for exactly version, at digest
// when digest is set.
func hasEntry(l *upgrades.Ledger, version, digest string) bool {
	for _, e := range l.Upgrades {
		if e.Version == version {
			return digest == "" || (e.Image.Digest != nil && *e.Image.Digest == digest)
		}
	}
	return false
}

// candidate returns the patch the accepted ledger offers the running leg:
// the last built rolling entry of its range, not refused, strictly above
// the running release.
func (w *patchWatch) candidate(running Leg, accepted *upgrades.Ledger, cur *PatchState) (Leg, bool) {
	tmp := newPlan(accepted)
	if cur != nil {
		tmp.SetRefused(cur.Refused)
	}
	leg, err := tmp.Resolve(running.Range.From)
	// A range the ledger now ends is overtaken by its halt: the next range
	// has its own release.
	if err != nil || !leg.Last() || leg.Range.Version != running.Range.Version ||
		leg.Entry.Kind != upgrades.KindRolling || leg.Version == running.Version {
		return Leg{}, false
	}
	key := leg.Version + "@" + *leg.Entry.Image.Digest
	refuse := func(reason, why string) {
		if w.refusedKey != key {
			w.refusedKey = key
			w.c.alert("patch-refused", "version", leg.Version, "digest", *leg.Entry.Image.Digest, "reason", reason, "err", why)
		}
	}
	switch {
	case !versionAbove(leg.Version, running.Version):
		refuse("downgrade", fmt.Sprintf("%s is not above the running release %s", leg.Version, running.Version))
		return Leg{}, false
	case accepted.ChainID == "gnoland-1" && semver.Prerelease(leg.Version) != "":
		refuse("version", leg.Version+" is a pre-release, which gnoland-1 does not run")
		return Leg{}, false
	}
	// Not the operator's: its signature is checked against the release
	// policy, from a bundle fetched now.
	leg.Signed, leg.Bundle = true, nil
	return leg, true
}

// track keeps the state's candidate in line with the accepted ledger: it
// announces a new one, drops one the ledger no longer offers, and starts
// the preparation. It returns the candidate to gate, if any.
func (w *patchWatch) track(ctx context.Context, now time.Time, running Leg, accepted *upgrades.Ledger) *PatchState {
	c := w.c
	cur := w.l.patchView().patch
	if cur != nil && cur.Applying {
		return nil // the run loop applies it
	}
	leg, ok := w.candidate(running, accepted, cur)
	tracked := cur != nil && cur.Version != "" && cur.AppliedAt.IsZero()
	if tracked && ok && leg.Version == cur.Version && *leg.Entry.Image.Digest == cur.Digest && leg.Range.Version == cur.RangeVersion {
		w.prepare(ctx, *cur, leg)
		return cur
	}
	if tracked && !w.drop(accepted, *cur) {
		return nil
	}
	if !ok {
		return nil
	}
	next := PatchState{Version: leg.Version, Digest: *leg.Entry.Image.Digest, RangeVersion: leg.Range.Version,
		From: running.Version, SeenAt: now.UTC()}
	recorded := false
	if err := w.l.update(func(st *State) bool {
		if st.Patch != nil && st.Patch.Applying {
			return false
		}
		if p := st.Patch; p != nil {
			next.Refused, next.Withdrawn, next.LastRestart = slices.Clone(p.Refused), p.Withdrawn, lastRestart(*p)
		}
		rec := next // the state's own copy: the preparation changes it
		st.Patch, recorded = &rec, true
		return true
	}); err != nil || !recorded {
		if err != nil {
			c.Log.Error("auto-patch: could not record the patch", "version", next.Version, "err", err)
		}
		return nil
	}
	c.alert("patch-available", "version", next.Version, "digest", next.Digest, "from", next.From,
		"apply_after", w.applyAfter(next),
		"veto", "gnosupervisor patch-veto --data-dir "+c.DataDir+" --version "+next.Version)
	w.prepare(ctx, next, leg)
	return &next
}

// lastRestart is the last patch restart a record holds: its own apply, or
// the one it kept from the record before it.
func lastRestart(p PatchState) time.Time {
	if p.AppliedAt.After(p.LastRestart) {
		return p.AppliedAt
	}
	return p.LastRestart
}

func (w *patchWatch) applyAfter(p PatchState) string {
	return p.SeenAt.Add(w.c.Patch.Delay).UTC().Format(time.RFC3339)
}

// drop clears cur, a candidate not applied that the accepted ledger no
// longer offers: withdrawn when its entry is gone, else overtaken (a later
// patch, or a halt). It reports whether the state no longer holds it.
func (w *patchWatch) drop(accepted *upgrades.Ledger, cur PatchState) bool {
	w.forget()
	dropped := false
	if err := w.l.update(func(st *State) bool {
		p := st.Patch
		if p == nil || patchKey(*p) != patchKey(cur) || p.Applying || !p.AppliedAt.IsZero() {
			return false
		}
		dropped = true
		if len(p.Refused) == 0 && p.Withdrawn == "" && p.LastRestart.IsZero() {
			st.Patch = nil
		} else {
			st.Patch = &PatchState{Refused: p.Refused, Withdrawn: p.Withdrawn, LastRestart: p.LastRestart}
		}
		return true
	}); err != nil {
		w.c.Log.Error("auto-patch: could not drop the patch", "version", cur.Version, "err", err)
		return false
	}
	if !dropped {
		return false
	}
	if !hasEntry(accepted, cur.Version, cur.Digest) {
		w.c.alert("patch-withdrawn", "version", cur.Version, "digest", cur.Digest,
			"note", "the ledger no longer offers it: cancelled before this node applied it")
	} else {
		w.c.Log.Info("auto-patch: the patch is overtaken; dropped", "version", cur.Version)
	}
	return true
}

// stopPrep stops the preparation of the candidate; the next fetch starts
// it again.
func (w *patchWatch) stopPrep() {
	w.mu.Lock()
	if w.prepCancel != nil {
		w.prepCancel()
	}
	w.prepKey, w.prepCancel, w.readyKey = "", nil, ""
	w.mu.Unlock()
}

// forget drops what this run did for the candidate: it is no longer one.
func (w *patchWatch) forget() {
	w.stopPrep()
	w.mu.Lock()
	clear(w.sentOnce)
	w.mu.Unlock()
	w.sent, w.soakKey, w.soakStart = "", "", time.Time{}
	for k := range w.rep.last {
		if strings.HasPrefix(k, "deferred ") || k == "waiting" {
			delete(w.rep.last, k)
		}
	}
}

// once reports whether the alert name was not sent yet for candidate key,
// and records it as sent.
func (w *patchWatch) once(key, name string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	k := key + " " + name
	if w.sentOnce[k] {
		return false
	}
	w.sentOnce[k] = true
	return true
}

// gate hands the accepted ledger to the run loop once the patch is ready
// and patchBlocked lets it through; otherwise it says why not.
func (w *patchWatch) gate(ctx context.Context, now time.Time, accepted *upgrades.Ledger, p PatchState) {
	c := w.c
	key := patchKey(p)
	if !p.Ready || w.readyFor() != key || w.sent == key {
		return
	}
	in := w.inputs(ctx, now, p)
	why := patchBlocked(in)
	if why != patchVetoed {
		w.vetoKey = ""
	}
	if why == "" {
		// Read again right before: an approval withdrawn since the
		// preparation stops the patch, which is prepared again.
		if err := c.approved(p.Version, p.Digest); err != nil {
			args := []any{"version", p.Version, "digest", p.Digest, "reason", "not-approved", "err", err}
			if w.once(key, "refused not-approved") {
				c.alert("patch-refused", args...)
			} else {
				c.Log.Warn("auto-patch: the patch is not approved", args...)
			}
			w.unready(p)
			return
		}
		select {
		case w.l.patchApply <- accepted:
			w.sent = key
			c.Log.Info("auto-patch: the gate is open; restarting the node on the patch", "version", p.Version, "from", p.From)
		default:
			// The run loop has not taken the previous one yet.
		}
		return
	}
	args := []any{"version", p.Version, "digest", p.Digest, "reason", why, "apply_after", w.applyAfter(p)}
	c.Log.Info("auto-patch: the patch waits", args...)
	switch why {
	case patchVetoed:
		k := "unreadable"
		if in.veto != nil {
			k = in.veto.Version + " " + in.veto.At.String()
		}
		if w.vetoKey != k {
			w.vetoKey = k
			veto := []any{"version", p.Version, "digest", p.Digest}
			if in.veto != nil {
				veto = append(veto, "veto_version", in.veto.Version, "veto_reason", in.veto.Reason)
			}
			c.alert("patch-vetoed", append(veto, "note", "gnosupervisor patch-veto --data-dir "+c.DataDir+" --cancel lifts it")...)
		}
	case patchWaitSentries:
		if w.rep.due("waiting") {
			var fs []string
			for _, f := range in.followers {
				switch {
				case f.Err != nil:
					fs = append(fs, fmt.Sprintf("%s: %v", f.URL, f.Err))
				default:
					fs = append(fs, fmt.Sprintf("%s: %s in_sync=%t", f.URL, f.Version, f.InSync))
				}
			}
			c.alert("patch-waiting", "version", p.Version, "digest", p.Digest, "followers", strings.Join(fs, "; "), "soak", c.Patch.Soak)
		}
	case patchDelay, patchWindow:
		// Logged only: patch-available said when the patch may go.
	default:
		if w.rep.due("deferred " + why) {
			c.alert("patch-deferred", args...)
		}
	}
}

// inputs gathers the gate's facts now. A fact that cannot be read is given
// as the value that blocks.
func (w *patchWatch) inputs(ctx context.Context, now time.Time, p PatchState) patchInputs {
	c, l := w.c, w.l
	in := patchInputs{now: now, version: p.Version, seenAt: p.SeenAt, delay: c.Patch.Delay, window: c.Patch.Window,
		lastPatch: lastRestart(p), role: c.Role, soak: c.Patch.Soak}
	var err error
	if in.veto, err = ReadPatchVeto(c.DataDir); err != nil {
		c.Log.Error("auto-patch: unreadable patch veto: no patch", "err", err)
	}
	if c.HaltParams == nil {
		in.haltErr = errors.New("the node's RPC does not listen on TCP")
	} else {
		hp, err := c.HaltParams(ctx)
		in.haltHeight, in.haltErr = hp.Height, err
	}
	if _, err := os.Stat(filepath.Join(c.DataDir, HaltMarkerFile)); !errors.Is(err, os.ErrNotExist) {
		in.haltMarker = true // present, or unreadable
	}
	l.mu.Lock()
	st := l.st
	in.pending, in.switching, in.stopped = st.Pending != nil, st.Switching != nil, st.Stopped != nil
	in.restoring = st.Restoring != nil
	in.healExhausted = st.Heal != nil && st.Heal.Exhausted != nil
	for i := len(st.Switches) - 1; i >= 0; i-- {
		if !st.Switches[i].Init {
			in.lastSwitch = st.Switches[i].At
			break
		}
	}
	for _, at := range st.Heal.RestartTimes() {
		if at.After(in.lastHeal) {
			in.lastHeal = at
		}
	}
	l.mu.Unlock()
	if h, err := ReadHold(c.DataDir); h != nil || err != nil {
		in.held = true
	}

	in.stuckAfter = c.Heal.StuckAfter
	if in.stuckAfter <= 0 {
		in.stuckAfter = c.StuckAfter
	}
	if c.Probe == nil {
		in.nodeErr = errNoProbe
	} else {
		s := c.Probe.Sample(ctx)
		in.nodeErr, in.height, in.catchingUp = s.Err, s.Height, s.CatchingUp
		in.behind = w.det.MostAhead(s)
		in.blockAge = now.Sub(s.BlockTime)
	}

	if c.Role == RoleValidator && len(c.Patch.Followers) > 0 {
		for _, u := range c.Patch.Followers {
			in.followers = append(in.followers, readFollower(ctx, w.followerClient, u, c.Plan.ChainID()))
		}
		key := patchKey(p)
		if w.soakKey != key {
			w.soakKey, w.soakStart = key, time.Time{}
		}
		switch {
		case !followersOn(in.followers, p.Version):
			w.soakStart = time.Time{}
		case w.soakStart.IsZero():
			w.soakStart = now
		}
		in.soakStart = w.soakStart
	}
	return in
}
