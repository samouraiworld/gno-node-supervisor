package supervisor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/samouraiworld/gno-node-supervisor/internal/metrics"
)

// HoldFile, in the data directory, is the operator's hold (gnosupervisor
// hold): while it exists, the supervisor runs no gnoland. It is a file, not
// a record of the state file, so that it can be set beside a running
// supervisor, which stops gnoland at its next poll, and so that it survives
// every restart of the supervisor, of Docker or of the host: a validator
// taken out for a failover stays out until the operator lifts the hold
// (gnosupervisor unhold), however its supervisor is restarted.
const HoldFile = "gnosupervisor.hold"

// Hold is the content of HoldFile.
type Hold struct {
	Reason string    `json:"reason,omitempty"`
	At     time.Time `json:"at"`
}

// WriteHold records h, unless a hold is there already: it then returns the
// hold in place, unchanged.
func WriteHold(dataDir string, h Hold) (*Hold, error) {
	if old, err := ReadHold(dataDir); old != nil {
		return old, err
	}
	b, err := json.Marshal(h)
	if err != nil {
		return nil, err
	}
	f, err := os.CreateTemp(dataDir, "."+HoldFile+"-*")
	if err != nil {
		return nil, err
	}
	tmp := f.Name()
	defer os.Remove(tmp) // a link to it is the hold
	_, err = f.Write(b)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return nil, err
	}
	// A link, not a rename: a hold set meanwhile is not replaced.
	if err := os.Link(tmp, filepath.Join(dataDir, HoldFile)); err != nil {
		if errors.Is(err, os.ErrExist) {
			return ReadHold(dataDir)
		}
		return nil, err
	}
	return nil, syncDir(dataDir)
}

// ReadHold returns the operator's hold, or nil when there is none. A hold
// file that cannot be read or parsed is a hold all the same (fail closed):
// the hold returned is then empty, and the error says what is wrong.
func ReadHold(dataDir string) (*Hold, error) {
	path := filepath.Join(dataDir, HoldFile)
	if _, err := os.Lstat(path); errors.Is(err, os.ErrNotExist) {
		return nil, nil
	} else if err != nil {
		return &Hold{}, err
	}
	b, err := readOperatorFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil // lifted meanwhile
	}
	if err != nil {
		return &Hold{}, err
	}
	var h Hold
	if err := json.Unmarshal(b, &h); err != nil {
		return &Hold{}, fmt.Errorf("%s: %w", path, err)
	}
	return &h, nil
}

// RemoveHold lifts the operator's hold. It reports whether there was one.
func RemoveHold(dataDir string) (bool, error) {
	err := os.Remove(filepath.Join(dataDir, HoldFile))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, syncDir(dataDir)
}

func (c Config) holdPoll() time.Duration {
	if c.PollInterval > 0 {
		return c.PollInterval
	}
	return time.Second
}

// waitHold keeps gnoland stopped while the operator's hold is in place. It
// reports whether there was one; it returns once the hold is lifted, or ctx
// ends.
func (c Config) waitHold(ctx context.Context, l *live) bool {
	h, err := ReadHold(c.DataDir)
	if h == nil {
		return false
	}
	args := []any{"reason", h.Reason, "since", h.At, "note", "gnoland stays stopped until gnosupervisor unhold"}
	if err != nil {
		args = append(args, "err", err)
	}
	c.alert("operator-hold", args...)
	c.Metrics.State(metrics.StateHeld)
	defer c.reportState(l, false)
	t := time.NewTicker(c.holdPoll())
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return true
		case <-t.C:
		}
		if h, _ := ReadHold(c.DataDir); h == nil {
			c.Log.Info("operator hold lifted; starting gnoland again")
			return true
		}
	}
}

// watchHold stops gnoland once the operator sets a hold.
func (c Config) watchHold(ctx context.Context, events chan<- childEvent) {
	t := time.NewTicker(c.holdPoll())
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if h, _ := ReadHold(c.DataDir); h != nil {
			c.Log.Info("operator hold set; stopping gnoland", "reason", h.Reason)
			sendEvent(ctx, events, childEvent{held: true})
			return
		}
	}
}
