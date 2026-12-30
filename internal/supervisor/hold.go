package supervisor

import (
	"context"
	"crypto/rand"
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
	// ID is new each time gnosupervisor hold runs, so that an unhold lifts
	// no hold but the one it found (liftHold). Empty in a file written by
	// v0.4.1 or before, or by hand.
	ID string `json:"id,omitempty"`
}

// WriteHold records h, unless a hold is there already: it then returns the hold in place,
// which it keeps. It writes a new file with a new ID either way: an unhold run before lifts
// only the file it saw (liftHold), so not a hold confirmed since. It waits
// for an unhold or a hold still running (lockHold). If that one does not end,
// the hold is written all the same, with an error.
func WriteHold(dataDir string, h Hold) (*Hold, error) {
	unlock, lockErr := lockHold(dataDir)
	if lockErr == nil {
		defer unlock()
	} else {
		lockErr = fmt.Errorf("an unhold still running may lift the hold: do not rely on it, whatever the supervisor reports, "+
			"until gnosupervisor hold succeeds: %w", lockErr)
	}
	old, err := writeHold(dataDir, h)
	return old, errors.Join(err, lockErr)
}

func writeHold(dataDir string, h Hold) (*Hold, error) {
	old, err := ReadHold(dataDir)
	if err != nil {
		return nil, fmt.Errorf("a hold file is there but cannot be read (it holds all the same): %w", err)
	}
	if old != nil {
		h = *old
	} else if len(h.Reason) > MaxHoldReason {
		return nil, fmt.Errorf("the reason is longer than %d bytes", MaxHoldReason)
	}
	h.ID = rand.Text()
	b, err := json.Marshal(h)
	if err != nil {
		return nil, err
	}
	// A rename, over a hold in place too: there is one all along.
	if err := replaceFile(dataDir, HoldFile, b); err != nil {
		return nil, err
	}
	return old, nil
}

// replaceFile writes name in dataDir as a new file, synced, renamed over the
// old one.
func replaceFile(dataDir, name string, b []byte) error {
	f, err := os.CreateTemp(dataDir, "."+name+"-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name()) // gone once renamed
	_, err = f.Write(b)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if err := os.Rename(f.Name(), filepath.Join(dataDir, name)); err != nil {
		return err
	}
	return syncDir(dataDir)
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
// the time in UnholdFile first. The hold stays if it cannot, while another
// hold or unhold runs, or if gnosupervisor hold was run since this call.
func LiftHold(dataDir string) (bool, error) {
	seen, err := holdFile(dataDir)
	if seen == nil || err != nil {
		return false, err
	}
	return liftHold(dataDir, seen, nil)
}

// liftHold lifts the hold seen, and no other. The lock alone does not do it:
// an unhold that waited for it may get it after a newer hold, and a hold does
// not wait for ever. beforeLast (tests) runs before seen is checked for the
// last time.
func liftHold(dataDir string, seen *heldFile, beforeLast func()) (bool, error) {
	unlock, err := lockHold(dataDir)
	if err != nil {
		return false, fmt.Errorf("the hold stays: %w", err)
	}
	defer unlock()
	check := func() (there bool, err error) {
		cur, err := holdFile(dataDir)
		if err != nil {
			return true, fmt.Errorf("the hold stays: %w", err)
		}
		if cur != nil && !cur.same(seen) {
			return true, errors.New("the hold stays: gnosupervisor hold was run after this unhold")
		}
		return cur != nil, nil
	}
	if there, err := check(); !there || err != nil {
		return false, err
	}
	// Before the last check: it may block.
	if err := replaceFile(dataDir, UnholdFile, []byte(time.Now().UTC().Format(time.RFC3339)+"\n")); err != nil {
		return false, fmt.Errorf("the hold stays: the time it is lifted cannot be recorded: %w", err)
	}
	if beforeLast != nil {
		beforeLast()
	}
	if there, err := check(); !there || err != nil {
		return false, err
	}
	return RemoveHold(dataDir)
}

// heldFile identifies the hold in place: gnosupervisor hold writes a new file
// with a new ID each time. The file system may give the new file the inode of
// the old one, with the same time if its clock is coarse. The ID tells them
// apart, but there may be none, or none this user can read.
type heldFile struct {
	fi os.FileInfo
	id string
}

func (f *heldFile) same(g *heldFile) bool {
	return os.SameFile(f.fi, g.fi) && f.fi.ModTime().Equal(g.fi.ModTime()) && f.id == g.id
}

// holdFile returns what identifies the hold in place, nil if there is none. A
// hold that cannot be read or parsed is one too, with no ID.
func holdFile(dataDir string) (*heldFile, error) {
	fi, err := os.Lstat(filepath.Join(dataDir, HoldFile))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	f := &heldFile{fi: fi}
	if h, err := ReadHold(dataDir); err == nil && h != nil {
		f.id = h.ID
	}
	return f, nil
}

// holdLockWait bounds the wait for another hold or unhold to end.
const holdLockWait = 5 * time.Second

// lockHold makes hold and unhold wait for each other. The supervisor does
// not take it.
func lockHold(dataDir string) (unlock func(), err error) {
	ctx, cancel := context.WithTimeout(context.Background(), holdLockWait)
	defer cancel()
	f, err := lockDir(ctx, dataDir)
	if errors.Is(err, context.DeadlineExceeded) {
		return nil, fmt.Errorf("another gnosupervisor hold or unhold still runs on %s: %w", dataDir, err)
	}
	if err != nil {
		return nil, fmt.Errorf("cannot lock %s: %w", dataDir, err)
	}
	return func() { f.Close() }, nil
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

// unsaved is err, of a save of the state while no gnoland runs, or errHeld if
// the operator's hold is in place: the failure does not keep waitHold from
// confirming it. What could not be saved is not kept in memory (update), so
// it is done again once the hold is lifted; a signer refusal is, and is saved
// as soon as it can be (live.refuse). The file may hold it all the same
// if only the sync of the directory failed: a supervisor restarted then
// follows the file.
func (l *live) unsaved(err error) error {
	if h, _ := ReadHold(l.c.DataDir); h != nil {
		l.c.Log.Error("could not save the state; the operator's hold stands", "err", err)
		return errHeld
	}
	return err
}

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
// ends. A wait for the sentries the hold interrupted starts over after it. A
// signer refusal not saved yet (live.refuse) is saved as soon as it can be.
func (c Config) waitHold(ctx context.Context, l *live) bool {
	h, err := ReadHold(c.DataDir)
	if h == nil {
		return false
	}
	l.resetSwitchWait()
	c.Metrics.State(metrics.StateHeld)
	defer c.reportState(l, false)
	// Raised again every AlertRepeat: validator-down is not, meanwhile.
	rep := newRepeater(&c)
	t := time.NewTicker(c.holdPoll())
	defer t.Stop()
	for {
		note := "gnoland stays stopped until gnosupervisor unhold"
		if l.refusal != nil {
			note = "gnoland stays stopped, after gnosupervisor unhold too: its signer settings were refused (" + l.refusal.Reason + ")"
		}
		args := []any{"reason", truncate(h.Reason, MaxHoldReason), "since", h.At, "note", note}
		if err != nil {
			args = append(args, "err", err)
		}
		rep.alert("operator-hold", args...)
		if l.refusal != nil {
			_ = l.saveRefusal() // logged by refuse; the run loop tries again
		}
		select {
		case <-ctx.Done():
			return true
		case <-t.C:
		}
		if h, err = ReadHold(c.DataDir); h == nil {
			if l.refusal != nil {
				c.Log.Info("operator hold lifted; gnoland stays stopped: its signer settings were refused")
			} else {
				c.Log.Info("operator hold lifted; starting gnoland again")
			}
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
