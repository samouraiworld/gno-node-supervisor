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

// MaxHoldReason bounds a hold's reason, which alerts carry.
const MaxHoldReason = 200

// Hold is the content of HoldFile.
type Hold struct {
	Reason string    `json:"reason,omitempty"`
	At     time.Time `json:"at"`
}

// WriteHold records h, unless a hold is there already: it then returns the
// hold in place, unchanged.
func WriteHold(dataDir string, h Hold) (*Hold, error) {
	if old, err := ReadHold(dataDir); err != nil {
		return nil, fmt.Errorf("a hold file is there but cannot be read (it holds all the same): %w", err)
	} else if old != nil {
		return old, nil
	}
	if len(h.Reason) > MaxHoldReason {
		return nil, fmt.Errorf("the reason is longer than %d bytes", MaxHoldReason)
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
			old, err := ReadHold(dataDir)
			if err != nil {
				return nil, fmt.Errorf("a hold file is there but cannot be read (it holds all the same): %w", err)
			}
			return old, nil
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

// UnholdFile, in the data directory, is written when the operator lifts a
// hold: its modification time is when. A wait for the nodes of
// --switch-after counts from then at the earliest, so that the time on hold
// does not count, also for a hold no supervisor saw (set and lifted while
// none ran, as one started, or between two polls).
const UnholdFile = "gnosupervisor.unhold"

// LiftHold is RemoveHold for the operator (gnosupervisor unhold): it records
// the time in UnholdFile first. The hold stays if it cannot.
func LiftHold(dataDir string) (bool, error) {
	if h, _ := ReadHold(dataDir); h == nil {
		return false, nil
	}
	if err := writeUnhold(dataDir); err != nil {
		return false, fmt.Errorf("the hold stays: the time it is lifted cannot be recorded: %w", err)
	}
	return RemoveHold(dataDir)
}

func writeUnhold(dataDir string) error {
	f, err := os.CreateTemp(dataDir, "."+UnholdFile+"-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name()) // gone once renamed
	_, err = fmt.Fprintln(f, time.Now().UTC().Format(time.RFC3339))
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if err := os.Rename(f.Name(), filepath.Join(dataDir, UnholdFile)); err != nil {
		return err
	}
	return syncDir(dataDir)
}

// holdLiftedAt is when the operator last lifted a hold, zero if never. It
// reads no content: another user may have run unhold.
func holdLiftedAt(dataDir string) time.Time {
	fi, err := os.Lstat(filepath.Join(dataDir, UnholdFile))
	if err != nil {
		return time.Time{}
	}
	return fi.ModTime()
}

func (c Config) holdPoll() time.Duration {
	if c.PollInterval > 0 {
		return c.PollInterval
	}
	return time.Second
}

// errHeld ends a wait of the run loop with no gnoland running: the
// operator's hold is in place, and waitHold takes over.
var errHeld = errors.New("held by the operator")

// untilHold returns a context that ends with ctx, or, with errHeld as its
// cause, at the first poll that finds the operator's hold. The function
// returned releases it.
func (c Config) untilHold(ctx context.Context) (context.Context, func()) {
	hctx, cancel := context.WithCancelCause(ctx)
	go func() {
		t := time.NewTicker(c.holdPoll())
		defer t.Stop()
		for {
			select {
			case <-hctx.Done():
				return
			case <-t.C:
			}
			if h, _ := ReadHold(c.DataDir); h != nil {
				cancel(errHeld)
				return
			}
		}
	}()
	return hctx, func() { cancel(nil) }
}

// waitHold keeps gnoland stopped while the operator's hold is in place. It
// reports whether there was one; it returns once the hold is lifted, or ctx
// ends. A wait for the sentries the hold interrupted starts over after it.
func (c Config) waitHold(ctx context.Context, l *live) bool {
	h, err := ReadHold(c.DataDir)
	if h == nil {
		return false
	}
	if err := l.restartSwitchWait(); err != nil {
		// The time the hold is lifted counts too (UnholdFile).
		c.Log.Error("could not reset the wait for the nodes of --switch-after", "err", err)
	}
	c.Metrics.State(metrics.StateHeld)
	defer c.reportState(l, false)
	// Raised again every AlertRepeat: validator-down is not, meanwhile.
	rep := newRepeater(&c)
	t := time.NewTicker(c.holdPoll())
	defer t.Stop()
	for {
		args := []any{"reason", truncate(h.Reason, MaxHoldReason), "since", h.At, "note", "gnoland stays stopped until gnosupervisor unhold"}
		if err != nil {
			args = append(args, "err", err)
		}
		rep.alert("operator-hold", args...)
		select {
		case <-ctx.Done():
			return true
		case <-t.C:
		}
		if h, err = ReadHold(c.DataDir); h == nil {
			c.Log.Info("operator hold lifted; starting gnoland again")
			// The downtime counts from now: not the hold's.
			l.down.restart()
			return true
		}
	}
}

// watchHold stops gnoland once the operator sets a hold. It looks at once:
// a hold set just before gnoland started stops it now, not a poll later.
func (c Config) watchHold(ctx context.Context, events chan<- childEvent) {
	t := time.NewTicker(c.holdPoll())
	defer t.Stop()
	for first := true; ; first = false {
		if !first {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
		}
		if h, _ := ReadHold(c.DataDir); h != nil {
			c.Log.Info("operator hold set; stopping gnoland", "reason", h.Reason)
			sendEvent(ctx, events, childEvent{held: true})
			return
		}
	}
}
