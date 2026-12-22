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
	// ResolveTag resolves a release's image tag in the registry: the
	// ledger's digest must be the one the tag names.
	ResolveTag func(ctx context.Context, version string) (string, error)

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

	// Under mu, shared with the preparation: the candidate prepared or
	// being prepared, and the one this run prepared successfully.
	mu         sync.Mutex
	prepKey    string
	prepCancel context.CancelFunc
	readyKey   string

	// The watcher's goroutine only.
	sent       string    // the candidate handed to the run loop
	soakKey    string    // the candidate soakStart is for
	soakStart  time.Time // since when every follower runs it, in sync
	vetoKey    string    // the veto patch-vetoed was sent for
	refusedKey string    // the candidate a downgrade or version refusal was sent for
	// lastPatch is when the last patch was applied, once a new candidate
	// replaced its record.
	lastPatch time.Time
}

func newPatchWatch(l *live) *patchWatch {
	c := l.c
	w := &patchWatch{l: l, c: c, now: c.Patch.now, ledgerClient: c.Patch.Client,
		followerClient: &http.Client{Timeout: followerTimeout},
		rep:            &repeater{c: c, every: patchAlertRepeat, last: map[string]time.Time{}},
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
	for {
		wait := retry // the node does not run the last range yet
		if w.tick(ctx) {
			// The jitter only spreads the fetches of many nodes: the
			// clock's nanoseconds vary enough for it.
			wait = interval + time.Duration(time.Now().UnixNano())%(interval/10+1)
		}
		select {
		case <-ctx.Done():
			w.cancelPrep()
			return
		case <-time.After(wait):
		}
	}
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
		if w.rep.due("source-refused " + err.Error()) {
			c.alert("patch-source-refused", "url", c.Patch.URL, "reason", err.Error(),
				"note", "the node keeps running on the ledger it trusts")
		}
		return true
	}
	w.fetched(now, true, "accepted")
	if p := w.track(ctx, now, running, accepted); p != nil {
		w.gate(ctx, now, accepted, *p)
	}
	return true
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
	if cur != nil && !cur.AppliedAt.IsZero() {
		w.lastPatch = cur.AppliedAt
	}
	next := PatchState{Version: leg.Version, Digest: *leg.Entry.Image.Digest, RangeVersion: leg.Range.Version,
		From: running.Version, SeenAt: now.UTC()}
	recorded := false
	if err := w.l.update(func(st *State) bool {
		if st.Patch != nil && st.Patch.Applying {
			return false
		}
		if st.Patch != nil {
			next.Refused, next.Withdrawn = slices.Clone(st.Patch.Refused), st.Patch.Withdrawn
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

func (w *patchWatch) applyAfter(p PatchState) string {
	return p.SeenAt.Add(w.c.Patch.Delay).UTC().Format(time.RFC3339)
}

// drop clears cur, a candidate not applied that the accepted ledger no
// longer offers: withdrawn when its entry is gone, else overtaken (a later
// patch, or a halt). It reports whether the state no longer holds it.
func (w *patchWatch) drop(accepted *upgrades.Ledger, cur PatchState) bool {
	w.cancelPrep()
	dropped := false
	if err := w.l.update(func(st *State) bool {
		p := st.Patch
		if p == nil || patchKey(*p) != patchKey(cur) || p.Applying || !p.AppliedAt.IsZero() {
			return false
		}
		dropped = true
		if len(p.Refused) == 0 && p.Withdrawn == "" {
			st.Patch = nil
		} else {
			st.Patch = &PatchState{Refused: p.Refused, Withdrawn: p.Withdrawn}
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

// cancelPrep stops the preparation of the candidate, and forgets what this
// run did for it.
func (w *patchWatch) cancelPrep() {
	w.mu.Lock()
	if w.prepCancel != nil {
		w.prepCancel()
	}
	w.prepKey, w.prepCancel, w.readyKey = "", nil, ""
	w.mu.Unlock()
	w.sent, w.soakKey, w.soakStart = "", "", time.Time{}
	for k := range w.rep.last {
		if strings.HasPrefix(k, "deferred ") || k == "waiting" {
			delete(w.rep.last, k)
		}
	}
}

// readyFor is the candidate this run prepared, if any.
func (w *patchWatch) readyFor() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.readyKey
}

// prepare resolves, checks and pulls the candidate in the background, once
// per candidate in this run, retrying until it is ready or dropped. A
// candidate an earlier run made ready is checked again, quietly.
func (w *patchWatch) prepare(ctx context.Context, p PatchState, leg Leg) {
	key := patchKey(p)
	w.mu.Lock()
	if w.prepKey == key {
		w.mu.Unlock()
		return
	}
	if w.prepCancel != nil {
		w.prepCancel()
	}
	ctx, cancel := context.WithCancel(ctx)
	w.prepKey, w.prepCancel, w.readyKey = key, cancel, ""
	w.mu.Unlock()
	w.l.prepWG.Go(func() {
		defer cancel()
		alerted := map[string]bool{}
		for attempt := 1; ; attempt++ {
			reason, err := w.prepareOnce(ctx, p, leg)
			if ctx.Err() != nil {
				return
			}
			if err == nil {
				w.ready(p)
				return
			}
			wait := w.c.prepareBackoff(attempt)
			args := []any{"version", p.Version, "digest", p.Digest, "reason", reason, "err", err, "retry_in", wait}
			if !alerted[reason] {
				alerted[reason] = true
				w.c.alert("patch-refused", args...)
			} else {
				w.c.Log.Warn("auto-patch: the patch is not ready; retrying", args...)
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(wait):
			}
		}
	})
}

// prepareOnce runs every check of the candidate, the pull last; on a
// failure it returns the patch-refused reason.
func (w *patchWatch) prepareOnce(ctx context.Context, p PatchState, leg Leg) (string, error) {
	c := w.c
	if c.Patch.ResolveTag == nil {
		return "digest", errors.New("no registry to resolve the release tag with")
	}
	got, err := c.Patch.ResolveTag(ctx, p.Version)
	if err != nil {
		return "digest", fmt.Errorf("resolve the tag of %s: %w", p.Version, err)
	}
	if got != p.Digest {
		return "digest", fmt.Errorf("the tag %s resolves to %s, the ledger records %s", p.Version, got, p.Digest)
	}
	// Before the pull: a patch the operator did not approve is never
	// downloaded.
	if err := c.approved(p.Version, p.Digest); err != nil {
		return "not-approved", err
	}
	if _, err := c.Artifacts.Prepare(ctx, leg); err != nil {
		return "prepare", err
	}
	return "", nil
}

// ready records that p is prepared, if it is still the candidate.
func (w *patchWatch) ready(p PatchState) {
	matched, changed := false, false
	if err := w.l.update(func(st *State) bool {
		cur := st.Patch
		if cur == nil || patchKey(*cur) != patchKey(p) || cur.Applying || !cur.AppliedAt.IsZero() {
			return false
		}
		matched = true
		if cur.Ready {
			return false
		}
		cur.Ready, changed = true, true
		return true
	}); err != nil {
		w.c.Log.Error("auto-patch: could not record the patch as ready", "version", p.Version, "err", err)
		return
	}
	if !matched {
		return
	}
	w.mu.Lock()
	if w.prepKey == patchKey(p) {
		w.readyKey = w.prepKey
	}
	w.mu.Unlock()
	if changed {
		w.c.alert("patch-ready", "version", p.Version, "digest", p.Digest, "apply_after", w.applyAfter(p))
	}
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
			c.alert("patch-refused", "version", p.Version, "digest", p.Digest, "reason", "not-approved", "err", err)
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
			c.alert("patch-vetoed", append(veto, "note", "gnosupervisor patch-veto --cancel lifts it")...)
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
	default:
		if w.rep.due("deferred " + why) {
			c.alert("patch-deferred", args...)
		}
	}
}

// unready clears Ready on p and lets the next fetch prepare it again.
func (w *patchWatch) unready(p PatchState) {
	w.cancelPrep()
	if err := w.l.update(func(st *State) bool {
		if st.Patch == nil || patchKey(*st.Patch) != patchKey(p) || !st.Patch.Ready {
			return false
		}
		st.Patch.Ready = false
		return true
	}); err != nil {
		w.c.Log.Error("auto-patch: could not record the patch as not ready", "version", p.Version, "err", err)
	}
}

// inputs gathers the gate's facts now. A fact that cannot be read is given
// as the value that blocks.
func (w *patchWatch) inputs(ctx context.Context, now time.Time, p PatchState) patchInputs {
	c, l := w.c, w.l
	in := patchInputs{now: now, version: p.Version, seenAt: p.SeenAt, delay: c.Patch.Delay, window: c.Patch.Window,
		lastPatch: w.lastPatch, role: c.Role, soak: c.Patch.Soak}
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
