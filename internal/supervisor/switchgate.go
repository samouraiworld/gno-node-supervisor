package supervisor

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"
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
	if err := getJSON(ctx, client, strings.TrimRight(url, "/")+"/status", &st); err != nil {
		n.Err = err
		return n
	}
	r := st.Result
	h, herr := strconv.ParseInt(r.SyncInfo.Height, 10, 64)
	switch _, ok := upgrades.ParseVersion(versionLabel(r.BuildVersion)); {
	case st.Error != nil:
		n.Err = fmt.Errorf("/status failed: %v", st.Error)
	case r.NodeInfo.Network != chainID:
		n.Err = fmt.Errorf("the node is on chain %q, not %q", r.NodeInfo.Network, chainID)
	case !ok:
		n.Err = fmt.Errorf("build_version %q is not a release tag", r.BuildVersion)
	case herr != nil:
		n.Err = fmt.Errorf("latest_block_height %q: %w", r.SyncInfo.Height, herr)
	default:
		n.Version, n.Height = versionLabel(r.BuildVersion), h
	}
	return n
}

// waitSwitchAfter holds a validator at the halt of p until every node of
// --switch-after runs a release that meets the floor and holds the halt
// height, so that the validator does not start the new release before the
// sentries it reaches the network through. After SwitchWait (0: no limit)
// it goes on all the same: the wait guards liveness, not safety (the
// external signer refuses a conflicting signature). It returns early, with
// nil, when the halt is dropped meanwhile; the caller reads the pending
// halt again.
func (l *live) waitSwitchAfter(ctx context.Context, p Pending) error {
	c := l.c
	if c.Role != RoleValidator || len(c.SwitchAfter) == 0 {
		return nil
	}
	client := c.switchClient
	if client == nil {
		client = &http.Client{Timeout: switchAfterTimeout}
	}
	every := c.PollInterval
	if every <= 0 {
		every = 5 * time.Second
	}
	start := time.Now()
	var lastAlert time.Time
	for {
		var waiting []string
		for _, u := range c.SwitchAfter {
			n := readSwitchNode(ctx, client, u, c.ChainID)
			if !n.ready(p.Floor, p.Height) {
				waiting = append(waiting, u+": "+n.state(p.Floor, p.Height))
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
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
				"nodes", strings.Join(waiting, "; "), "note", "switching all the same")
			return nil
		}
		if lastAlert.IsZero() || (c.SwitchWaitAlert > 0 && time.Since(lastAlert) >= c.SwitchWaitAlert) {
			c.alert("switch-waiting-sentries", "halt_height", p.Height, "version", p.Version,
				"nodes", strings.Join(waiting, "; "), "note", "the node stays stopped at the halt until these nodes run the new release")
			lastAlert = time.Now()
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(every):
		}
		if cur := l.pending(); cur == nil || cur.Height != p.Height {
			return nil
		}
	}
}
