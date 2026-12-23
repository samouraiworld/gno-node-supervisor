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
	"unicode/utf8"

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
	// patchApplyBound is how long after its restart a patch not confirmed
	// still counts as applying, for the rollback and the validator-down
	// grace: a patch that fails spends --max-restarts within minutes.
	patchApplyBound = time.Hour
)

// patchKey names a candidate: a version at a digest.
func patchKey(p PatchState) string { return p.Version + "@" + p.Digest }

// setRunning records the leg the child runs (Leg{}: none runs).
func (l *live) setRunning(leg Leg) {
	l.mu.Lock()
	l.running = leg
	if leg.Version != "" {
		// A new run: the halt params the last one read say nothing of it.
		l.lastParams = nil
	}
	l.mu.Unlock()
}

// sawParams records the chain's halt params as the running node reported
// them: once it has exited, its RPC is gone with it.
func (l *live) sawParams(p HaltParams) {
	l.mu.Lock()
	l.lastParams = &p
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
	sent       string           // the candidate last handed to the run loop (logged once)
	soakKey    string           // the candidate soakStart is for
	soakStart  time.Time        // since when every follower runs it, in sync
	vetoKey    string           // the veto patch-vetoed was sent for
	refusedKey string           // the candidate a downgrade or version refusal was sent for
	why        string           // the gate's last answer for the candidate (patchBlocked)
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
		w.confirmApplied(ctx)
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
// untilFetch away: at most patchGateEvery while the candidate is being
// prepared, while a prepared one waits for the gate (or for the run loop to
// apply it), and while one being applied waits for its confirmation.
func (w *patchWatch) gateWait(untilFetch time.Duration) time.Duration {
	if untilFetch <= patchGateEvery {
		return untilFetch
	}
	w.mu.Lock()
	preparing, ready := w.prepKey != "" && w.readyKey == "", w.readyKey
	w.mu.Unlock()
	p := w.l.patchView().patch
	switch {
	case preparing,
		p != nil && p.Applying,
		ready != "" && p != nil && patchKey(*p) == ready && p.AppliedAt.IsZero():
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
	// Still the candidate the last accepted ledger offers: a record its
	// drop could not clear may name a patch a halt has overtaken since.
	if leg, ok := w.candidate(running, w.accepted, p); !ok || leg.Version != p.Version ||
		*leg.Entry.Image.Digest != p.Digest || leg.Range.Version != p.RangeVersion {
		return
	}
	defer w.l.reportPatch(w)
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
	defer w.l.reportPatch(w)
	c := w.c
	data, err := fetchLedger(ctx, w.ledgerClient, c.Patch.URL)
	if ctx.Err() != nil {
		return true
	}
	now := w.now()
	if err != nil {
		w.fetched(now, false, "unreachable: "+reportedErr(err))
		return true
	}
	v := w.l.patchView()
	if w.withdrawnAfterApply(now, data, v.patch) {
		return true
	}
	accepted, err := AcceptLedger(c.Plan.Ledger(), data, v.switches)
	if err != nil {
		w.fetched(now, false, "refused: "+reportedErr(err))
		category := refusalCategory(err)
		if w.rep.due("source-refused " + category) {
			c.alert("patch-source-refused", "url", RedactPatchURL(c.Patch.URL), "reason", category, "err", reportedErr(err),
				"note", "the node keeps running on the ledger it trusts")
		}
		return true
	}
	w.fetched(now, true, "accepted")
	w.accepted = accepted
	w.l.mu.Lock()
	w.l.recheckRefused = ""
	w.l.mu.Unlock()
	if p := w.track(ctx, now, running, accepted); p != nil {
		w.gate(ctx, now, accepted, *p)
	}
	return true
}

// maxReportedErr bounds the error text a fetch leaves in the state file,
// the logs, the alerts and status.
const maxReportedErr = 512

// reportedErr is err as a fetch reports it: on one line, at most
// maxReportedErr bytes. A ledger's validation error quotes the remote
// file's fields, each several times, so the 1 MiB body bound does not bound
// it, and the state file is rewritten at every update.
func reportedErr(err error) string {
	msg := strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return ' '
		}
		return r
	}, err.Error())
	if len(msg) <= maxReportedErr {
		return msg
	}
	cut := maxReportedErr
	for cut > 0 && !utf8.RuneStart(msg[cut]) {
		cut--
	}
	return fmt.Sprintf("%s... (%d bytes in all)", msg[:cut], len(msg))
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
	shown := RedactPatchURL(c.Patch.URL)
	var src PatchSource
	if err := w.l.update(func(st *State) bool {
		if st.Source == nil || st.Source.URL != shown {
			st.Source = &PatchSource{URL: shown}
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
	c.Log.Warn("auto-patch: ledger not accepted", "url", shown, "result", result)
	since, lastOK := src.LastOK, src.LastOK.Format(time.RFC3339)
	if since.IsZero() {
		since, lastOK = w.start, "never"
	}
	if now.Sub(since) > patchUnreachableAfter && w.rep.due("unreachable") {
		c.alert("patch-source-unreachable", "url", shown, "last_ok", lastOK, "last_result", result)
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
	what, keeps := "this node runs", "the node keeps it"
	if slices.Contains(p.Refused, p.Version) {
		// Rolled back: the node runs the release before it.
		what, keeps = "this node rolled back", "the node keeps "+p.From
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
				"note", "the ledger no longer has the patch "+what+": "+keeps+"; gnosupervisor resume --patch drops it")
		}
	}
	w.fetched(now, false, "withdrawn: the ledger no longer has "+p.Version+", which "+what)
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
	if onTrial(cur, running.Version, now) {
		// The patch the node runs is on trial: a newer candidate would replace
		// its record, and with it the apply time its rollback depends on. The
		// newer one is announced once the hour is over.
		c.Log.Info("auto-patch: the patch the node runs is on trial: no new candidate before its end",
			"version", cur.Version, "trial_ends", cur.AppliedAt.Add(patchApplyBound).UTC().Format(time.RFC3339))
		return nil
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
		if st.Patch != nil && (st.Patch.Applying || onTrial(st.Patch, running.Version, now)) {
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
	w.sent, w.soakKey, w.soakStart, w.why = "", "", time.Time{}, ""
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
	if !p.Ready || w.readyFor() != key {
		return
	}
	w.l.mu.Lock()
	// The ledger could not be stored (patch-refused said so): not in this
	// run. The run loop refused it once the node stopped: not before the
	// next accepted fetch.
	held := w.l.storeFailed == key || w.l.recheckRefused == key
	w.l.mu.Unlock()
	if held {
		return
	}
	in := w.inputs(ctx, now, p)
	why := patchBlocked(in)
	w.why = why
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
		// Again at every gate tick until the run loop applies it: it drops
		// a ledger that reaches it stale, and one it found may no longer be
		// applied once the node stopped.
		select {
		case w.l.patchApply <- accepted:
			if w.sent != key {
				w.sent = key
				c.Log.Info("auto-patch: the gate is open; restarting the node on the patch", "version", p.Version, "from", p.From)
			}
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
					fs = append(fs, fmt.Sprintf("%s: %s in_sync=%t last_block=%s", f.URL, f.Version, f.InSync, f.BlockTime.UTC().Format(time.RFC3339)))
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
	l.haltInputs(&in)
	l.mu.Lock()
	st := l.st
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
		s := samplePeers(ctx, c.Probe)
		in.nodeErr, in.height, in.catchingUp, in.votingPower = s.Err, s.Height, s.CatchingUp, s.VotingPower
		in.behind, in.witnesses = w.det.MostAhead(s), w.det.Witnesses(s)
		in.blockAge = now.Sub(s.BlockTime)
	}

	if c.Role == RoleValidator && len(c.Patch.Followers) > 0 {
		for _, u := range c.Patch.Followers {
			in.followers = append(in.followers, readFollower(ctx, w.followerClient, u, c.Plan.ChainID(), now, in.stuckAfter))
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

// patchClock is the patch's clock: the watcher's, so that the gate's daily
// limit reads the apply time it wrote.
func (c *Config) patchClock() time.Time {
	if c.Patch.now != nil {
		return c.Patch.now()
	}
	return time.Now()
}

// patchApplying reports whether a patch restart is under way: applied, not
// confirmed yet, less than patchApplyBound ago. An older one is cleared: a
// crash of the patch past it is no patch failure, and an outage no planned
// restart.
func (l *live) patchApplying() bool {
	now := l.c.patchClock()
	fresh := func(p *PatchState) bool { return now.Sub(p.AppliedAt) < patchApplyBound }
	l.mu.Lock()
	p := l.st.Patch
	applying, expired := p != nil && p.Applying && fresh(p), p != nil && p.Applying && !fresh(p)
	l.mu.Unlock()
	if !expired {
		return applying // read only: watchDown asks at every poll
	}
	var stale PatchState
	if err := l.update(func(st *State) bool {
		if p := st.Patch; p != nil && p.Applying && !fresh(p) {
			p.Applying, stale = false, *p
			return true
		}
		return false
	}); err != nil {
		l.c.Log.Error("auto-patch: could not clear an unconfirmed patch restart", "err", err)
		return false
	}
	if stale.Version != "" {
		l.c.Log.Warn("auto-patch: the patch restart was not confirmed in time; it is no longer counted as a patch restart",
			"version", stale.Version, "applied_at", stale.AppliedAt, "bound", patchApplyBound)
	}
	return false
}

// patchFor reports whether the state still has a candidate, prepared and not
// applied, for leg to restart on: a ledger the watcher sent before the
// candidate changed, or before the run loop applied it, is stale.
func (l *live) patchFor(leg Leg) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	p := l.st.Patch
	return p != nil && p.Version != "" && p.Ready && !p.Applying && p.AppliedAt.IsZero() &&
		leg.Last() && p.Version != leg.Version && p.RangeVersion == leg.Range.Version && l.storeFailed != patchKey(*p)
}

// haltInputs fills in what the data directory and the state file say of
// halts, switches, stops and restores: the gate reads them, and the run
// loop again once the node has stopped for the patch.
func (l *live) haltInputs(in *patchInputs) {
	if _, err := os.Stat(filepath.Join(l.c.DataDir, HaltMarkerFile)); !errors.Is(err, os.ErrNotExist) {
		in.haltMarker = true // present, or unreadable
	}
	l.mu.Lock()
	st := l.st
	in.pending, in.switching, in.stopped = st.Pending != nil, st.Switching != nil, st.Stopped != nil
	in.restoring = st.Restoring != nil
	l.mu.Unlock()
}

// haltRecheck is the gate's halt rules, and its stop and restore rules, for
// the node stopped at height: the live watcher may have recorded a halt or a
// switch while the node was stopping. The halt params are the ones last read
// while it ran, or read now; with neither, the patch waits (fail closed).
// It returns the gate's reason, or "".
func (l *live) haltRecheck(height int64) string {
	in := patchInputs{height: height}
	l.haltInputs(&in)
	l.mu.Lock()
	last := l.lastParams
	l.mu.Unlock()
	switch {
	case last != nil:
		in.haltHeight = last.Height
	case l.c.HaltParams == nil:
		in.haltErr = errors.New("the node's RPC does not listen on TCP")
	default:
		hp, err := l.c.HaltParams(l.ctx)
		in.haltHeight, in.haltErr = hp.Height, err
	}
	switch {
	case haltBlocked(in) != "":
		return haltBlocked(in)
	case in.stopped:
		return patchStopped
	case in.restoring:
		return patchRestoring
	}
	return ""
}

// isHaltRecheck reports whether why, from patchRecheck, is a reason of the
// gate's (haltRecheck): the patch is deferred, not refused.
func isHaltRecheck(why string) bool {
	switch why {
	case patchHaltUnreadable, patchHaltScheduled, patchStopped, patchRestoring:
		return true
	}
	return false
}

// patchRecheck checks again, once the node is stopped for the patch, what
// may have changed since the gate let it through: the candidate, the ledger
// running it from block height+1, the veto, the hold, the halt state
// (haltRecheck) and the approvals. It returns the candidate, and why it may
// not be applied ("" when it may).
func (l *live) patchRecheck(ledger *upgrades.Ledger, height int64) (PatchState, string) {
	p := l.patchView().patch
	switch {
	case p == nil || p.Version == "":
		return PatchState{}, "no candidate"
	case !p.Ready:
		return *p, "the patch is not ready"
	case p.Applying || !p.AppliedAt.IsZero():
		return *p, "the patch is applied already"
	}
	tmp := newPlan(ledger)
	tmp.SetRefused(p.Refused)
	leg, err := tmp.Resolve(height + 1)
	if err != nil || leg.Version != p.Version || *leg.Entry.Image.Digest != p.Digest {
		return *p, fmt.Sprintf("the ledger does not run %s@%s from block %d", p.Version, p.Digest, height+1)
	}
	if !leg.Last() {
		// The plan would take in a coordinated upgrade the operator did not
		// pin: the patch is overtaken by its halt.
		return *p, fmt.Sprintf("the ledger ends the range of %s with a halt at %d", p.Version, leg.Range.To)
	}
	if v, err := ReadPatchVeto(l.c.DataDir); err != nil || v.Vetoes(p.Version) {
		return *p, "a patch veto is in place"
	}
	if h, err := ReadHold(l.c.DataDir); h != nil || err != nil {
		return *p, "the operator's hold is in place"
	}
	if why := l.haltRecheck(height); why != "" {
		return *p, why
	}
	// The gate read the approvals before the node was stopped, which may
	// take minutes: as for a live halt, the last read is right before the
	// restart is recorded.
	if err := l.c.approved(p.Version, p.Digest); err != nil {
		return *p, "the patch is not approved: " + err.Error()
	}
	return *p, ""
}

// applyPatch restarts the node on the patch ledger offers, the node stopped
// at height running from. The restart is recorded first, then the ledger
// stored, so that a restarted supervisor runs the patch too, then the plan
// replaced. A crash between the two leaves Applying without the stored
// ledger: the old release runs, and the next start clears the record
// (clearUnstoredPatch).
// A patch that may no longer be applied, or whose ledger cannot be stored,
// is not: the release that ran starts again.
func (l *live) applyPatch(ledger *upgrades.Ledger, height int64, from string) error {
	c := l.c
	p, why := l.patchRecheck(ledger, height)
	if why != "" {
		if p.Version != "" {
			l.mu.Lock()
			l.recheckRefused = patchKey(p)
			l.mu.Unlock()
		}
		c.Log.Warn("auto-patch: the patch may no longer be applied; restarting the same release until the next fetch",
			"version", p.Version, "why", why)
		if isHaltRecheck(why) {
			c.alert("patch-deferred", "version", p.Version, "digest", p.Digest, "reason", why,
				"apply_after", p.SeenAt.Add(c.Patch.Delay).UTC().Format(time.RFC3339))
		}
		return nil
	}
	key := patchKey(p)
	now := c.patchClock().UTC()
	applied := false
	if err := l.update(func(st *State) bool {
		if st.Patch == nil || patchKey(*st.Patch) != key {
			return false
		}
		st.Patch.Applying, st.Patch.ApplyHeight, st.Patch.AppliedAt, st.Patch.LastRestart = true, height, now, now
		// The rollback goes back to from. The release recorded when the
		// patch was announced may have changed since: the operator pinned
		// another in --ledger, or the stored ledger was set aside.
		st.Patch.From = from
		applied = true
		return true
	}); err != nil {
		return err
	}
	p.From = from
	if !applied {
		// Not reachable: only the run loop and the watcher, which leaves
		// a prepared candidate alone, change it.
		c.Log.Warn("auto-patch: the candidate changed as the node stopped; restarting the same release", "version", p.Version)
		return nil
	}
	err := SaveStoredLedger(c.DataDir, ledger)
	if errors.Is(err, errStoredLedgerUnsynced) {
		// The ledger with the patch is the stored one: a new start runs
		// the patch, so it is applied, with its trial. Should a power loss
		// undo the rename, the next start clears the record
		// (clearUnstoredPatch), as after a crash before the store.
		c.Log.Warn("auto-patch: the stored ledger may not survive a power loss; the patch is applied", "version", p.Version, "err", err)
		err = nil
	}
	if err != nil {
		// Not applied after all; the restart stays counted (LastRestart).
		if uerr := l.update(func(st *State) bool {
			if st.Patch == nil || patchKey(*st.Patch) != key {
				return false
			}
			st.Patch.Applying, st.Patch.ApplyHeight, st.Patch.AppliedAt = false, 0, time.Time{}
			return true
		}); uerr != nil {
			return uerr
		}
		l.mu.Lock()
		l.storeFailed = key
		l.mu.Unlock()
		c.alert("patch-refused", "version", p.Version, "digest", p.Digest, "reason", "store", "err", err.Error(),
			"note", "the node keeps "+p.From+"; restart the supervisor to try again")
		return nil
	}
	c.Plan.Replace(ledger)
	// The downtime counts from now: the stop was the patch's.
	l.down.restart()
	l.reportPatch(nil)
	c.alert("patch-applying", "version", p.Version, "digest", p.Digest, "from", p.From, "height", height)
	return nil
}

// clearUnstoredPatch runs at start, the plan loaded. A patch recorded as
// applied that the plan's ledger does not hold is not what the node runs:
// the supervisor was killed between recording the restart and storing the
// ledger, or the stored ledger was deleted (resume --patch) or set aside.
// Left as it is, the record would hold back validator-down for the old
// release, count as the patch on trial, and make the next fetch look like a
// withdrawal of the patch the node runs. The restart itself still counts
// toward the daily limit.
func (l *live) clearUnstoredPatch() error {
	p := l.st.Patch
	if p == nil || p.Version == "" || p.AppliedAt.IsZero() || hasEntry(l.c.Plan.Ledger(), p.Version, p.Digest) {
		return nil
	}
	l.c.Log.Warn("auto-patch: the patch recorded as applied is not in the ledger the node runs (its ledger was not stored, was deleted or was set aside); its apply record is cleared",
		"version", p.Version, "digest", p.Digest, "applied_at", p.AppliedAt)
	return l.update(func(st *State) bool {
		st.Patch.LastRestart = lastRestart(*st.Patch)
		st.Patch.Applying, st.Patch.ApplyHeight, st.Patch.AppliedAt = false, 0, time.Time{}
		return true
	})
}

// onTrial reports whether p, the state's patch record, is a patch to
// version the node was restarted on less than patchApplyBound before now,
// and not refused since. patch-applied does not end the trial: a patch that
// fails after a minute is as likely bad as one that fails at once, and the
// release before it serves the same blocks.
func onTrial(p *PatchState, version string, now time.Time) bool {
	return p != nil && p.Version == version && !p.AppliedAt.IsZero() &&
		now.Sub(p.AppliedAt) < patchApplyBound && !slices.Contains(p.Refused, version)
}

// patchOnTrial reports whether leg is a patch on trial (see onTrial): its
// exits count toward its rollback.
func (l *live) patchOnTrial(leg Leg) bool {
	if !leg.Last() {
		return false
	}
	// Clears a restart left unconfirmed past the bound, and logs it.
	l.patchApplying()
	now := l.c.patchClock()
	l.mu.Lock()
	defer l.mu.Unlock()
	return onTrial(l.st.Patch, leg.Version, now)
}

// patchPanicked reports whether code 2 from leg, after it committed block
// after, is a crash of a patch on trial rather than a halt the ledger
// does not record: the chain's halt params put no halt, nor a pause, at
// after. Code 2 is any Go panic, the likeliest failure of a bad binary, and
// the rollback must reach it. The release before the patch serves the same
// range, so starting it again runs no block the ledger gives another
// release. The params are read now or, the node's RPC gone with it, taken
// from the last read while it ran; with neither, the exit is a halt, as for
// any release.
func (l *live) patchPanicked(ctx context.Context, leg Leg, after int64) bool {
	if !l.patchOnTrial(leg) {
		return false
	}
	l.mu.Lock()
	last := l.lastParams
	l.mu.Unlock()
	var (
		p   HaltParams
		err = errors.New("the node's RPC is not on TCP")
	)
	if l.c.HaltParams != nil {
		p, err = l.c.HaltParams(ctx)
	}
	if err != nil {
		if last == nil {
			return false
		}
		p = *last
	}
	return p.Height != after
}

// rollBackPatch handles leg, a patch on trial, exiting too often or
// failing its preparation (why says how: its last exit code, or the error):
// it is refused for this node, and the plan runs the release before it
// again, the stored ledger unchanged. It reports whether it did.
func (l *live) rollBackPatch(leg Leg, why ...any) (bool, error) {
	if !l.patchOnTrial(leg) {
		return false, nil
	}
	now := l.c.patchClock()
	var p PatchState
	rolled := false
	if err := l.update(func(st *State) bool {
		if !onTrial(st.Patch, leg.Version, now) {
			return false
		}
		for _, v := range rolledBack(leg, st.Patch.From) {
			if !slices.Contains(st.Patch.Refused, v) {
				st.Patch.Refused = append(st.Patch.Refused, v)
			}
		}
		st.Patch.Applying = false
		p, rolled = *st.Patch, true
		p.Refused = slices.Clone(st.Patch.Refused)
		return true
	}); err != nil || !rolled {
		return false, err
	}
	l.c.Plan.SetRefused(p.Refused)
	l.reportPatch(nil)
	args := append([]any{"version", p.Version, "digest", p.Digest}, why...)
	l.c.alert("patch-failed", append(args, "back_to", p.From,
		"note", "refused for this node: gnosupervisor resume --patch lets it run again")...)
	return true, nil
}

// rolledBack lists the rolling patches a rollback of leg refuses: leg's own
// and every one of its range released between from, the release the node ran
// before it, and leg. Refusing only leg would make the plan fall back to the
// patch before it, which was never the candidate: it would start with no
// delay, no veto, no approval and no pre-release check. A from the range does
// not hold refuses all of them, so the range's own release runs. A patch
// released after leg is left alone: it may be the fix, and it goes through
// the gate as a new candidate.
func rolledBack(leg Leg, from string) []string {
	versions := append([]string{leg.Range.Version}, leg.Range.Rolling...)
	end := slices.Index(versions, leg.Version)
	start := slices.Index(versions, from)
	if end < 0 || start >= end {
		return []string{leg.Version}
	}
	return slices.Clone(versions[max(start, 0)+1 : end+1])
}

// confirmApplied sends patch-applied once the node runs the patch being
// applied and has committed 2 blocks past the height it was applied at.
func (w *patchWatch) confirmApplied(ctx context.Context) {
	c := w.c
	if !w.l.patchApplying() {
		return
	}
	p := w.l.patchView().patch
	if p == nil || !p.Applying || w.l.runningLeg().Version != p.Version || c.NodeVersion == nil {
		return
	}
	v, err := c.NodeVersion(ctx)
	if err != nil || versionLabel(v) != p.Version {
		return
	}
	var h int64
	switch {
	case c.Live != nil:
		if h, err = c.Live(ctx); err != nil {
			return
		}
	case c.Probe != nil:
		s := samplePeers(ctx, c.Probe)
		if s.Err != nil {
			return
		}
		h = s.Height
	default:
		return
	}
	if h < p.ApplyHeight+2 {
		return
	}
	confirmed := false
	if err := w.l.update(func(st *State) bool {
		if st.Patch == nil || patchKey(*st.Patch) != patchKey(*p) || !st.Patch.Applying {
			return false
		}
		st.Patch.Applying, confirmed = false, true
		return true
	}); err != nil {
		c.Log.Error("auto-patch: could not record the patch as applied", "version", p.Version, "err", err)
		return
	}
	if confirmed {
		w.l.reportPatch(w)
		c.alert("patch-applied", "version", p.Version, "digest", p.Digest, "from", p.From, "height", h)
	}
}

// Values of gnosupervisor_patch_state.
const (
	patchStateNone     = "none"
	patchStateWaiting  = "waiting"
	patchStateDeferred = "deferred"
	patchStateApplying = "applying"
	patchStateFailed   = "failed"
	patchStateVetoed   = "vetoed"
)

// patchMetricState is the gnosupervisor_patch_state of p, the state's patch
// record: why is the gate's last answer for it, vetoed whether the
// operator's veto covers it. A patch applied and confirmed is none: the
// node runs it. A patch the gate let through waits for the run loop.
func patchMetricState(p *PatchState, why string, vetoed bool) string {
	switch {
	case p == nil || p.Version == "":
		return patchStateNone
	case p.Applying:
		return patchStateApplying
	case !p.AppliedAt.IsZero() && slices.Contains(p.Refused, p.Version):
		return patchStateFailed
	case !p.AppliedAt.IsZero():
		return patchStateNone
	case vetoed, why == patchVetoed:
		return patchStateVetoed
	case why == "", why == patchDelay, why == patchWindow, why == patchWaitSentries:
		// Delay and window are the normal wait, the sentries the planned
		// order: no deferral.
		return patchStateWaiting
	}
	return patchStateDeferred
}

// reportPatch sets the patch gauges from the state file's record. w, the
// watcher, gives the gate's last answer; the run loop passes nil (applying
// and failed do not depend on it).
func (l *live) reportPatch(w *patchWatch) {
	c := l.c
	if c.Metrics == nil {
		return
	}
	v := l.patchView()
	why, vetoed := "", false
	if w != nil {
		why = w.why
	}
	if p := v.patch; p != nil && p.Version != "" && p.AppliedAt.IsZero() {
		veto, err := ReadPatchVeto(c.DataDir)
		vetoed = err != nil || veto.Vetoes(p.Version)
	}
	state := patchMetricState(v.patch, why, vetoed)
	version, applyAfter := "", time.Time{}
	if state != patchStateNone {
		version = v.patch.Version
		if v.patch.AppliedAt.IsZero() {
			applyAfter = v.patch.SeenAt.Add(c.Patch.Delay)
		}
	}
	c.Metrics.PatchState(state)
	c.Metrics.PatchCandidate(version)
	c.Metrics.PatchApplyAfter(applyAfter)
	c.Metrics.PatchSourceOK(v.source.LastOK)
}
