package supervisor

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	neturl "net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gnolang/gno/gno.land/pkg/upgrades"
)

// switchAfterTimeout bounds one /status read of a node a validator waits
// for at a live halt.
const switchAfterTimeout = 10 * time.Second

// switchNode is what a node a validator waits for at a live halt says in
// its /status.
type switchNode struct {
	URL, Version string
	Height       int64
	Err          error
}

// ready reports whether the node runs a release that meets floor and holds
// the halt height. catching_up is not read: a node with no peer stays
// catching up (tm2 blockchain pool: "Need at least 1 peer"), and at a halt
// the only peer of a sentry may be its stopped validator; no block exists
// past the halt height to catch up with.
func (n switchNode) ready(floor string, halt int64) bool {
	return n.Err == nil && meetsFloor(n.Version, floor) && n.Height >= halt
}

func (n switchNode) state(floor string, halt int64) string {
	switch {
	case n.Err != nil:
		return n.Err.Error()
	case !meetsFloor(n.Version, floor):
		return fmt.Sprintf("runs %s, below the floor %s", n.Version, floor)
	case n.Height < halt:
		return fmt.Sprintf("at height %d, below the halt %d", n.Height, halt)
	}
	return "ready"
}

// readSwitchNode reads the /status of the node at url. A node of another
// chain, or one whose build_version is no release tag, is an error.
func readSwitchNode(ctx context.Context, client *http.Client, url, chainID string) switchNode {
	n := switchNode{URL: url}
	var st struct {
		Result struct {
			NodeInfo struct {
				Network string `json:"network"`
			} `json:"node_info"`
			BuildVersion string `json:"build_version"`
			SyncInfo     struct {
				Height string `json:"latest_block_height"`
			} `json:"sync_info"`
		} `json:"result"`
		Error any `json:"error"`
	}
	full := strings.TrimRight(url, "/") + "/status"
	if err := getJSON(ctx, client, full, &st); err != nil {
		// The URL may carry a token in its path: alerts quote the host only.
		// A transport error quotes the URL as the request normalised it.
		var ue *neturl.Error
		if errors.As(err, &ue) {
			ue.URL = rpcHost(url) + "/status"
		}
		n.Err = errors.New(strings.ReplaceAll(err.Error(), full, rpcHost(url)+"/status"))
		return n
	}
	r := st.Result
	h, herr := strconv.ParseInt(r.SyncInfo.Height, 10, 64)
	switch _, ok := upgrades.ParseVersion(versionLabel(r.BuildVersion)); {
	case st.Error != nil:
		n.Err = fmt.Errorf("/status failed: %s", clip(fmt.Sprint(st.Error)))
	case r.NodeInfo.Network != chainID:
		n.Err = fmt.Errorf("the node is on chain %s, not %q", clip(r.NodeInfo.Network), chainID)
	case !ok:
		n.Err = fmt.Errorf("build_version %s is not a release tag", clip(r.BuildVersion))
	case herr != nil:
		n.Err = fmt.Errorf("latest_block_height %s is not a height", clip(r.SyncInfo.Height))
	default:
		n.Version, n.Height = versionLabel(r.BuildVersion), h
	}
	return n
}

// waitSwitchAfter holds a validator at the halt of p until every node of
// --switch-after runs a release that meets the floor and holds the halt
// height, so that the validator does not start the new release before the
// sentries it reaches the network through. After SwitchWait (0: no limit)
// it goes on all the same: the wait guards liveness, not safety. Safety is
// the signer's: tmkms refuses a conflicting signature from its own state;
// with gnokms (remote_signer) it is gnoland's sign state file, which the
// switch keeps. It returns early, with nil, when the halt is dropped or
// changed meanwhile; the caller reads the pending halt again. The operator's
// hold ends ctx (untilHold), and with it a read in progress: it returns
// errHeld then, never the end of the wait.
func (l *live) waitSwitchAfter(ctx context.Context, p Pending) error {
	c := l.c
	if c.Role != RoleValidator || len(c.SwitchAfter) == 0 {
		return nil
	}
	client := c.switchClient
	if client == nil {
		client = &http.Client{
			Timeout: switchAfterTimeout,
			// A redirect is an error: the operator named these nodes.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
	}
	every := c.PollInterval
	if every <= 0 {
		every = 5 * time.Second
	}
	// The wait counts from its first start at this halt, which the state
	// file keeps: a supervisor restarted again and again still switches.
	start := p.WaitSince
	if start.IsZero() {
		start = time.Now().UTC()
		if err := l.update(func(st *State) bool {
			if st.Pending == nil || st.Pending.Height != p.Height || !st.Pending.WaitSince.IsZero() {
				return false
			}
			st.Pending.WaitSince = start
			return true
		}); err != nil {
			return l.unsaved(err)
		}
	}
	var lastAlert, lifted time.Time
	for {
		// A hold lifted since, which this supervisor may not have seen,
		// restarts the wait. Each counts once, from now at the latest: a
		// clock set back does not stretch the wait.
		if at := holdLiftedAt(c.DataDir); !at.Equal(lifted) {
			lifted = at
			if now := time.Now(); at.After(now) {
				at = now
			}
			if at.After(start) {
				start = at
			}
		}
		// The nodes are read at once, each read bounded by what is left of
		// SwitchWait, so that unreachable nodes do not stretch the wait.
		rctx, cancel := ctx, context.CancelFunc(func() {})
		if c.SwitchWait > 0 {
			rctx, cancel = context.WithDeadline(ctx, start.Add(c.SwitchWait))
		}
		nodes := make([]switchNode, len(c.SwitchAfter))
		var wg sync.WaitGroup
		for i, u := range c.SwitchAfter {
			wg.Go(func() { nodes[i] = readSwitchNode(rctx, client, u, c.ChainID) })
		}
		wg.Wait()
		cancel()
		var waiting []string
		for _, n := range nodes {
			if !n.ready(p.Floor, p.Height) {
				waiting = append(waiting, rpcHost(n.URL)+": "+n.state(p.Floor, p.Height))
			}
		}
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		// Read once more: neither ready nodes nor the end of SwitchWait
		// decide a switch under a hold.
		if h, _ := ReadHold(c.DataDir); h != nil {
			return errHeld
		}
		if !holdLiftedAt(c.DataDir).Equal(lifted) {
			continue // held and lifted during the read
		}
		if len(waiting) == 0 {
			if !lastAlert.IsZero() {
				c.Log.Info("the nodes of --switch-after run the new release: switching", "halt_height", p.Height,
					"waited", time.Since(start).Round(time.Second))
			}
			return nil
		}
		if c.SwitchWait > 0 && time.Since(start) >= c.SwitchWait {
			c.alert("switch-sentry-timeout", "halt_height", p.Height, "version", p.Version, "waited", c.SwitchWait,
				"nodes", strings.Join(waiting, "; "), "note", "the switch goes on, after its last checks")
			return nil
		}
		if lastAlert.IsZero() || (c.SwitchWaitAlert > 0 && time.Since(lastAlert) >= c.SwitchWaitAlert) {
			c.alert("switch-waiting-sentries", "halt_height", p.Height, "version", p.Version,
				"nodes", strings.Join(waiting, "; "), "note", "the node stays stopped at the halt until these nodes run the new release")
			lastAlert = time.Now()
		}
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-time.After(every):
		}
		if cur := l.pending(); cur == nil || cur.Height != p.Height || cur.Floor != p.Floor || cur.Version != p.Version {
			return nil
		}
	}
}

// resetSwitchWait forgets, for a hold, when the wait for the nodes of
// --switch-after started: the time on hold does not count in SwitchWait, and
// a full wait starts once the hold is lifted. A failure is logged only: the
// hold must be confirmed whatever the state file is worth, and the wait
// counts from the unhold all the same (UnholdFile).
func (l *live) resetSwitchWait() {
	if err := l.update(func(st *State) bool {
		if st.Pending == nil || st.Pending.WaitSince.IsZero() {
			return false
		}
		st.Pending.WaitSince = time.Time{}
		return true
	}); err != nil {
		l.c.Log.Error("could not reset the wait for the nodes of --switch-after", "err", err)
	}
}

// rpcHost is the scheme and host of an RPC URL, for alerts and logs: a
// hosted RPC may carry a token in its path.
func rpcHost(raw string) string {
	u, err := neturl.Parse(raw)
	if err != nil || u.Host == "" {
		return "<url>"
	}
	return u.Scheme + "://" + u.Host
}

// clip quotes what a node reported, cut to 64 bytes: it goes into alerts.
func clip(v string) string {
	if len(v) > 64 {
		v = v[:64] + "..."
	}
	return fmt.Sprintf("%q", v)
}
