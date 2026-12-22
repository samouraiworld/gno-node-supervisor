package supervisor

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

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
	if ctx.Err() != nil {
		return
	}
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
	w.wg.Go(func() {
		defer cancel()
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
			if w.once(key, "refused "+reason) {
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
	// The tag of the image the entry names, the one that is pulled.
	repo, ok := strings.CutSuffix(leg.Entry.Image.Ref, ":"+p.Version)
	if !ok || repo == "" {
		return "digest", fmt.Errorf("image.ref %q is not tagged %s", leg.Entry.Image.Ref, p.Version)
	}
	got, err := c.Patch.ResolveTag(ctx, repo, p.Version)
	if err != nil {
		return "digest", fmt.Errorf("resolve %s:%s: %w", repo, p.Version, err)
	}
	if got != p.Digest {
		return "digest", fmt.Errorf("the tag %s:%s resolves to %s, the ledger records %s", repo, p.Version, got, p.Digest)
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
// patch-ready is sent once per candidate, however often it is prepared.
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
	if changed && w.once(patchKey(p), "ready") {
		w.c.alert("patch-ready", "version", p.Version, "digest", p.Digest, "apply_after", w.applyAfter(p))
	}
}

// unready clears Ready on p and lets the next fetch prepare it again.
func (w *patchWatch) unready(p PatchState) {
	w.stopPrep()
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
