package supervisor

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/gnolang/gno/gno.land/pkg/upgrades"
)

// PatchWindow is the time of day, in UTC, a patch may restart the node in:
// from Start (included) to End (excluded), past midnight when End is before
// Start. Start == End is the whole day.
type PatchWindow struct{ Start, End time.Duration }

// ParsePatchWindow reads a window written HH:MM-HH:MM (UTC).
func ParsePatchWindow(s string) (PatchWindow, error) {
	from, to, ok := strings.Cut(s, "-")
	if !ok {
		return PatchWindow{}, fmt.Errorf("patch window %q: want HH:MM-HH:MM (UTC)", s)
	}
	start, err := parseClock(from)
	if err != nil {
		return PatchWindow{}, fmt.Errorf("patch window %q: %w", s, err)
	}
	end, err := parseClock(to)
	if err != nil {
		return PatchWindow{}, fmt.Errorf("patch window %q: %w", s, err)
	}
	return PatchWindow{Start: start, End: end}, nil
}

// parseClock reads HH:MM, two digits each.
func parseClock(s string) (time.Duration, error) {
	digit := func(i int) int {
		if i >= len(s) || s[i] < '0' || s[i] > '9' {
			return -1
		}
		return int(s[i] - '0')
	}
	h1, h2, m1, m2 := digit(0), digit(1), digit(3), digit(4)
	if len(s) != 5 || s[2] != ':' || h1 < 0 || h2 < 0 || m1 < 0 || m2 < 0 {
		return 0, fmt.Errorf("%q is not HH:MM", s)
	}
	h, m := h1*10+h2, m1*10+m2
	if h > 23 || m > 59 {
		return 0, fmt.Errorf("%q is not a time of day", s)
	}
	return time.Duration(h)*time.Hour + time.Duration(m)*time.Minute, nil
}

// Contains reports whether t, taken in UTC, falls inside the window.
func (w PatchWindow) Contains(t time.Time) bool {
	t = t.UTC()
	d := time.Duration(t.Hour())*time.Hour + time.Duration(t.Minute())*time.Minute +
		time.Duration(t.Second())*time.Second + time.Duration(t.Nanosecond())
	switch {
	case w.Start == w.End:
		return true
	case w.Start < w.End:
		return d >= w.Start && d < w.End
	default:
		return d >= w.Start || d < w.End
	}
}

// Reasons patchBlocked gives, in the order it checks them.
const (
	patchVetoed         = "vetoed"
	patchDelay          = "delay"
	patchWindow         = "window"
	patchHaltUnreadable = "halt-params-unreadable"
	patchHaltScheduled  = "halt-scheduled"
	patchRecentSwitch   = "recent-switch"
	patchDailyLimit     = "daily-limit"
	patchHeld           = "held"
	patchStopped        = "stopped"
	patchRestoring      = "restoring"
	patchHeal           = "heal"
	patchNotInSync      = "not-in-sync"
	patchRoleMismatch   = "role-mismatch"
	patchWaitSentries   = "waiting-sentries"
)

const (
	// patchSwitchQuiet: no patch restart this soon after a live switch.
	patchSwitchQuiet = 24 * time.Hour
	// patchRestartEvery: at most one patch restart in this time.
	patchRestartEvery = 24 * time.Hour
	// patchHealQuiet: no patch restart this soon after a heal restart.
	patchHealQuiet = time.Hour
)

// patchInputs is every fact the gate decides on, gathered by the watcher
// right before it asks.
type patchInputs struct {
	now     time.Time
	version string // the patch
	// seenAt is when the patch was announced; delay how long the operator
	// has from then to veto it.
	seenAt time.Time
	delay  time.Duration
	window PatchWindow
	veto   *PatchVeto

	// height is the node's committed height; haltHeight and haltErr the
	// chain's halt param as read now (it stays set after its halt).
	height     int64
	haltHeight int64
	haltErr    error
	// haltMarker: the data directory records a halt the ledger does not
	// explain (HaltMarkerFile).
	haltMarker         bool
	pending, switching bool
	// lastSwitch, lastPatch and lastHeal are the last live switch, patch
	// restart and restart counted against heal's budget (zero: none).
	lastSwitch, lastPatch, lastHeal time.Time

	held, stopped, restoring, healExhausted bool

	// The node's sync, from the probe: nodeErr when its RPC failed.
	nodeErr              error
	catchingUp, behind   bool
	blockAge, stuckAfter time.Duration
	// witnesses is how many trusted peers gave a height to compare with
	// (heal's Detector.Witnesses): with none, behind says nothing.
	witnesses int
	// votingPower is the node's own, from the same probe: above 0, the node
	// is in the validator set, whatever its --role says.
	votingPower int64

	// A validator's followers (--patch-after) and since when they all run
	// the patch, in sync (zero: they do not).
	role      string
	followers []followerStatus
	soakStart time.Time
	soak      time.Duration
}

// patchBlocked returns why the patch may not restart the node now, or ""
// when it may. Every check fails closed: a fact it cannot read blocks.
func patchBlocked(in patchInputs) string {
	// within reports whether t is less than d before now; a t after now (the
	// clock went back) is within too.
	within := func(t time.Time, d time.Duration) bool { return !t.IsZero() && in.now.Sub(t) < d }
	switch {
	case in.veto.Vetoes(in.version):
		return patchVetoed
	case in.now.Before(in.seenAt.Add(in.delay)):
		return patchDelay
	case !in.window.Contains(in.now):
		return patchWindow
	case in.nodeErr != nil, in.height <= 0:
		// The halt rules compare the node's height: unknown, it is not in
		// sync, whatever they would make of it.
		return patchNotInSync
	case in.role != RoleValidator && in.votingPower > 0:
		// A validator run with another --role would restart with no wait
		// for its sentries: the patch waits until --role validator.
		return patchRoleMismatch
	case haltBlocked(in) != "":
		return haltBlocked(in)
	case within(in.lastSwitch, patchSwitchQuiet):
		return patchRecentSwitch
	case within(in.lastPatch, patchRestartEvery):
		return patchDailyLimit
	case in.held:
		return patchHeld
	case in.stopped:
		return patchStopped
	case in.restoring:
		return patchRestoring
	case in.healExhausted, within(in.lastHeal, patchHealQuiet):
		return patchHeal
	case in.nodeErr != nil, in.catchingUp, in.behind, in.blockAge >= in.stuckAfter,
		// A last block ahead of the clock, past the skew allowed: the age
		// check proves nothing on a clock that lags the chain.
		in.blockAge <= -followerClockSkew,
		// A validator restarts only once a trusted peer shows it is not
		// behind: its fresh last block alone may be the network's tail.
		in.role == RoleValidator && in.witnesses == 0:
		return patchNotInSync
	case in.role == RoleValidator && len(in.followers) > 0 &&
		(!followersOn(in.followers, in.version) || in.soakStart.IsZero() || in.now.Sub(in.soakStart) < in.soak):
		return patchWaitSentries
	}
	return ""
}

// haltBlocked is the part of patchBlocked about halts: a halt or a switch
// scheduled, under way or not explained. The run loop asks it again once the
// node has stopped for the patch (patchRecheck).
func haltBlocked(in patchInputs) string {
	switch {
	case in.haltErr != nil:
		return patchHaltUnreadable
	case in.pending, in.switching, in.haltMarker,
		// gno leaves halt_height set once its halt is crossed: a halt at or
		// below height-2 is past, the rule of heal.Guard. Any other
		// non-zero halt_height is a halt scheduled, or one not left yet.
		in.haltHeight > 0 && in.height < in.haltHeight+2:
		return patchHaltScheduled
	}
	return ""
}

// followerClockSkew is how far ahead of the validator's clock a
// follower's last block time may be and still count as fresh.
const followerClockSkew = time.Minute

// followerStatus is what a follower's /status says. InSync: not catching
// up, and its last block younger than the validator's --stuck-after.
type followerStatus struct {
	URL, Version string
	InSync       bool
	BlockTime    time.Time
	Err          error
}

// followersOn reports whether every follower, at least one, runs version
// and is in sync.
func followersOn(fs []followerStatus, version string) bool {
	for _, f := range fs {
		if f.Err != nil || !f.InSync || f.Version != version {
			return false
		}
	}
	return len(fs) > 0
}

// readFollower reads the /status of the node at url. A node of another
// chain, or one whose build_version is no release tag, is an error: it
// never counts as running the patch. A node whose last block is maxAge old
// or more at now, or not given, is not in sync: catching_up stays false on
// a node that stalled with the network or lost its peers.
func readFollower(ctx context.Context, client *http.Client, url, chainID string, now time.Time, maxAge time.Duration) followerStatus {
	f := followerStatus{URL: url}
	var st struct {
		Result struct {
			NodeInfo struct {
				Network string `json:"network"`
			} `json:"node_info"`
			BuildVersion string `json:"build_version"`
			SyncInfo     struct {
				CatchingUp bool      `json:"catching_up"`
				BlockTime  time.Time `json:"latest_block_time"`
			} `json:"sync_info"`
		} `json:"result"`
		Error any `json:"error"`
	}
	if err := getJSON(ctx, client, strings.TrimRight(url, "/")+"/status", &st); err != nil {
		f.Err = err
		return f
	}
	r := st.Result
	switch v, ok := upgrades.ParseVersion(r.BuildVersion); {
	case st.Error != nil:
		f.Err = fmt.Errorf("/status failed: %v", st.Error)
	case r.NodeInfo.Network != chainID:
		f.Err = fmt.Errorf("the node is on chain %q, not %q", r.NodeInfo.Network, chainID)
	case !ok:
		f.Err = fmt.Errorf("build_version %q is not a release tag", r.BuildVersion)
	default:
		bt := r.SyncInfo.BlockTime
		age := now.Sub(bt)
		f.Version, f.BlockTime = v, bt
		// A block time ahead of the clock, past the skew allowed, proves
		// no freshness: a wrong clock, or a lie.
		f.InSync = !r.SyncInfo.CatchingUp && !bt.IsZero() && age > -followerClockSkew && age < maxAge
	}
	return f
}

// errNoProbe: without a probe of the node's RPC its sync is unknown.
var errNoProbe = errors.New("no probe of the node's RPC")
