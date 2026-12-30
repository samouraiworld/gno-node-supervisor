// Package supervisor runs a gnoland node across the coordinated upgrades a
// chain's upgrade ledger (misc/deployments/<chain>/upgrades.json) records:
// it starts the release that runs the node's next block, and when that
// release stops at its range's halt height, it starts the next one on the
// same data directory.
package supervisor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/gnolang/gno/gno.land/pkg/upgrades"

	"github.com/samouraiworld/gno-node-supervisor/internal/metrics"
)

// Heights reads the node's last committed block. It is only called while no
// gnoland process runs on the data directory.
type Heights interface {
	CommittedHeight() (int64, error)
}

// Artifacts prepares the release a leg runs. Prepare may be called from two
// goroutines at once (the current leg and the next one's prefetch).
type Artifacts interface {
	Prepare(ctx context.Context, leg Leg) (Artifact, error)
}

// LiveHeight reads the running node's latest block height, over RPC.
type LiveHeight func(ctx context.Context) (int64, error)

// Config is what Run needs.
type Config struct {
	Plan      *Plan
	Node      Heights
	Artifacts Artifacts

	DataDir   string   // passed to gnoland start --data-dir
	Genesis   string   // passed to gnoland start --genesis
	ExtraArgs []string // appended to gnoland start
	// LockFile is the data directory lock (see Lock). Each child inherits
	// it, so the lock outlives a killed supervisor until its node exits.
	LockFile *os.File

	// StopTimeout is how long a child gets to exit after SIGTERM before
	// it is killed.
	StopTimeout time.Duration
	// MaxRestarts is how many unexpected exits in a row, with no new block
	// committed in between, are retried before Run gives up.
	MaxRestarts int
	// BackoffMin and BackoffMax bound the wait before a retry; it doubles
	// on each consecutive failure.
	BackoffMin, BackoffMax time.Duration

	// Live, when set, lets the supervisor notice a node that reached its
	// range's halt height without exiting: a node that has left block sync
	// for consensus catches the halt panic and stays up. Once Live has
	// reported the range's end for StuckAfter, the child is stopped and the
	// switch goes on as for an exit. Nil disables the check.
	Live LiveHeight
	// HaltParams reads the chain's halt schedule from the running node.
	// On the last range it drives the live switch: a scheduled halt is
	// prepared, and a node idle at it is switched to the release its floor
	// names. When the node stops moving at the chain's halt height and
	// neither the ledger nor a scheduled switch explains it, the supervisor
	// records the stop at once (see HaltMarkerFile). Nil, or a read that
	// fails, means the halt state is unknown: no switch is made.
	HaltParams HaltParamsReader
	// NodeVersion reads the running node's build version, to confirm a
	// switch.
	NodeVersion func(ctx context.Context) (string, error)
	// Releases resolves a halt's version floor to a verified release
	// (source A). Nil disables live switches: the node stays at the halt.
	Releases Releases
	// PrepareOnly prepares the release of a scheduled halt but does not
	// switch to it: at the halt the node is stopped and the operator runs
	// gnosupervisor switch.
	PrepareOnly bool
	// Approvals, when set, lists the releases a live halt may switch to
	// (--approved-releases): a release it does not list is not pulled, its
	// binary never runs, and the node is not switched to it. Nil: every
	// release the policy accepts may run.
	Approvals *Approvals
	// CheckConfig checks the node's config again right before a switch.
	CheckConfig func() error
	// Signer reads the node's signer settings (nil: not read). A validator
	// that switches by itself is refused a new release when they are unsafe
	// (checkSigner), and a stale tmkms socket is removed before each start.
	Signer func() (SignerInfo, error)
	// SwitchAfter are the RPC URLs of the nodes a validator waits for at a
	// live halt (--switch-after): it starts the new release once each runs
	// a release that meets the floor and holds the halt height, or after
	// SwitchWait (0: no limit).
	SwitchAfter []string
	SwitchWait  time.Duration
	// switchClient reads the /status of the SwitchAfter nodes (tests).
	switchClient *http.Client
	// HaltConfirmAfter is how long a node must sit at a scheduled halt
	// height before the halt is confirmed.
	HaltConfirmAfter time.Duration
	// SwitchWaitAlert is how often a switched node that waits for the
	// network to resume is reported.
	SwitchWaitAlert time.Duration

	PollInterval time.Duration
	StuckAfter   time.Duration
	// StallAfter is how long a node may commit no block before the
	// supervisor logs an error (it does not stop it): a live halt, or a
	// node with no peers. 0 disables it.
	StallAfter time.Duration

	// ContinueAfterHalt lets the node go on, on the same release, after a
	// stop at this height that the ledger does not record as a halt (a
	// pause). 0 refuses every such stop.
	ContinueAfterHalt int64

	// Patch applies the rolling patches of the release the node runs, from
	// the chain's ledger (--auto-patch).
	Patch PatchConfig

	// Heal restarts a node at the chain's tip that is stuck (spec 4),
	// through Probe. Nil Probe disables the health watch.
	Heal    HealConfig
	Restore RestoreConfig
	Probe   Probe
	// Alerts receives every alert, beside the log line. Nil: log only.
	Alerts Alerter
	// Metrics, nil when not served.
	Metrics *metrics.Metrics
	// VersionSandboxCheck tests the release check's sandbox
	// (Store.CheckVersionSandbox) at start, before a halt and before a
	// switch; nil tests nothing. VersionSandboxInfo are the arguments of
	// the start's "release check sandbox ready" log line.
	VersionSandboxCheck func(context.Context) (executed bool, err error)
	VersionSandboxInfo  []any
	sandboxState        *sandboxState
	// NodeName, Role and ChainID label the alerts.
	NodeName, Role, ChainID string

	Stdout, Stderr io.Writer
	Log            *slog.Logger
}

// Run supervises the node until ctx is cancelled (it then stops gnoland and
// returns nil) or until it cannot go on safely (it returns why).
//
// Every iteration reads the committed height of the stopped node and asks
// the plan which release runs the next block, so a restarted supervisor
// resumes from the data directory, never from its own memory.
func Run(ctx context.Context, c Config) error {
	// The node runs all the same: preparation refuses every release
	// (halt-not-ready, before the halt) until the sandbox works.
	c.sandboxState = &sandboxState{}
	c.checkVersionSandbox(ctx, sandboxAtStart)
	if ctx.Err() != nil {
		return nil
	}
	st, err := LoadState(c.DataDir)
	if err != nil {
		return err
	}
	if err := st.checkVersions(); err != nil {
		return fmt.Errorf("state file %s: %w", filepath.Join(c.DataDir, StateFile), err)
	}
	// A ledger accepted from the patch source before this restart is
	// honoured even if --auto-patch was removed since: the node keeps the
	// patch it runs. One that conflicts with --ledger stops the supervisor;
	// one that drops the operator's pending last entry is only set aside.
	stored, err := LoadStoredLedger(c.DataDir, c.Plan.Ledger(), st.Switches)
	var aside *StoredLedgerSetAsideError
	switch {
	case errors.As(err, &aside):
		c.alert("patch-source-refused", "reason", "stored", "file", aside.Path, "err", aside.Error(),
			"note", "the node runs on --ledger; update --ledger, or run gnosupervisor resume --data-dir "+c.DataDir+" --patch to delete the stored ledger")
	case err != nil:
		return err
	}
	if stored != nil {
		c.Plan.Replace(stored)
	}
	if st.Patch != nil {
		// A patch that kept failing here runs no more on this node.
		c.Plan.SetRefused(st.Patch.Refused)
	}
	l := &live{c: &c, st: st, down: &downtime{}, patchApply: make(chan *upgrades.Ledger, 1)}
	if err := l.clearUnstoredPatch(); err != nil {
		return err
	}
	if st.Stopped != nil {
		c.alert(st.Stopped.Reason, "height", st.Stopped.Height, "detail", st.Stopped.Detail)
		return l.stoppedError()
	}

	var prefetch sync.WaitGroup
	defer prefetch.Wait()
	defer l.prepWG.Wait()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel() // stops a prefetch or preparation still running when Run returns
	l.ctx = ctx

	if err := l.startHeal(); err != nil {
		return err
	}
	if err := l.resumeRestore(); err != nil {
		return err
	}
	if c.Role == RoleValidator && c.Heal.DowntimeAlertAfter > 0 {
		prefetch.Go(func() { c.watchDown(ctx, l.down, l.patchApplying) })
	}
	if c.Patch.Enabled {
		// Beside the children, not in one: the delay, the soak and the
		// alerts' rates outlive a restart of the node.
		prefetch.Go(func() { l.watchPatch(ctx) })
	}

	failures := 0
	// probed: the unconfirmed halt the release before it was restarted at;
	// panicked: the halt the node exited at with code 2 (any panic) before.
	var probed, panicked int64
	for {
		wasHeld := c.waitHold(ctx, l)
		if l.refusal != nil {
			// Refused before the hold was confirmed: no start after it.
			err := l.saveRefusal()
			if ctx.Err() != nil {
				return nil
			}
			if errors.Is(err, ErrStopped) {
				return err
			}
			if err = l.unsaved(err); !errors.Is(err, errHeld) {
				return err
			}
			continue // held again
		}
		if wasHeld {
			// Lifted: everything is read again from the data directory. A
			// halt the release before it was restarted to test is tested
			// again: that run may have been stopped for the hold.
			if ctx.Err() != nil {
				return nil
			}
			failures, probed = 0, 0
			continue
		}
		if r := l.restoring(); r != nil && (r.Step == RestoreDownload || r.Step == RestoreExtract || r.Step == RestoreCheck) {
			// No watcher runs now: a restore it left before the swap (its
			// child exited meanwhile) is dropped, the node untouched.
			if err := l.endRestore(RestoreFailed, "gnoland stopped before the swap: the node's db is untouched"); err != nil {
				return err
			}
		}
		height, err := c.Node.CommittedHeight()
		if err != nil {
			return err
		}
		if err := c.checkHaltMarker(height); err != nil {
			if !l.switchAt(height) {
				return err
			}
			// gnosupervisor init recorded the release that runs past it.
			if err := os.Remove(filepath.Join(c.DataDir, HaltMarkerFile)); err != nil {
				return err
			}
		}
		if sw := l.switching(); sw != nil && height < sw.Height {
			// Recorded before the old node was stopped, which then had not
			// committed the halt: the old release still runs these blocks.
			c.Log.Warn("a switch was recorded but the node has not committed its halt; dropping it",
				"halt_height", sw.Height, "committed_height", height)
			if err := l.update(func(st *State) bool { st.Switching = nil; return true }); err != nil {
				return err
			}
		}
		leg, err := l.resolveLeg(height)
		if err != nil {
			return err
		}
		if p := l.pending(); p != nil {
			switch {
			case leg.Range.From > p.Height || c.Plan.HaltAt(p.Height):
				// Crossed already, or now recorded by the ledger.
				if err := l.update(func(st *State) bool { st.Pending = nil; return true }); err != nil {
					return err
				}
			case height > p.Height && (p.Confirmed || p.Approved) && !sameRelease(leg, *p):
				return fmt.Errorf("the node committed block %d, past the halt at %d it was stopped at, before this supervisor switched it: "+
					"something ran it outside the supervisor; stopping", height, p.Height)
			case height > p.Height:
				// The node committed blocks past it on the release before it:
				// the chain did not halt there (cancelled or moved while the
				// params could not be read).
				l.dropPending(*p, fmt.Sprintf("the node committed block %d on %s", height, leg.Version))
			case height == p.Height && l.unconfirmed(leg, *p) && probed != p.Height:
				// Stopped at the halt height, but not seen halting there: an
				// exit for another reason, or a supervisor stopped before it
				// confirmed the halt. Start the release before it again:
				// gnoland refuses to start it if the halt holds
				// (checkNodeStartupParams), and goes on if it was cancelled.
				// A skip_upgrade_height set meanwhile would let it go on.
				if c.CheckConfig != nil {
					if err := c.CheckConfig(); err != nil {
						return err
					}
				}
				c.alert("halt-unconfirmed", "halt_height", p.Height, "floor", p.Floor,
					"note", "restarting "+leg.Version+" to find out whether the halt holds")
				probed = p.Height
			case height == p.Height && l.unconfirmed(leg, *p) && panicked == p.Height:
				// It exited with code 2 at the halt, then gnoland refused to
				// start the release before it there: both say the halt holds.
				c.Log.Info("halt confirmed: gnoland panicked after it, then refused the release before it", "halt_height", p.Height)
				if err := l.confirm(*p); err != nil {
					return err
				}
				continue
			case height == p.Height && l.unconfirmed(leg, *p):
				return l.stop(StopHaltUnknown, p.Height, fmt.Sprintf(
					"the node stopped at the halt height, but the halt could not be confirmed and %s did not go on; "+
						"check the chain's halt params (halt_height %d, halt_min_version %s), then run gnosupervisor switch if the halt holds",
					leg.Version, p.Height, p.Floor))
			case height == p.Height:
				// The hold ends any wait at the halt: for the release, its
				// approval or the sentries.
				hctx, stop := c.untilHold(ctx)
				err := l.crossHalt(hctx, leg, height)
				stop()
				switch {
				case err == nil:
					failures = 0
					continue // the switch is recorded: resolve the leg again
				case errors.Is(err, errContinue):
					if err := l.update(func(st *State) bool { st.Pending = nil; return true }); err != nil {
						if err = l.unsaved(err); errors.Is(err, errHeld) {
							continue // the halt is still pending: crossed again
						}
						return err
					}
				case ctx.Err() != nil:
					return nil
				case errors.Is(err, errHeld):
					// Here too, for a hold lifted before waitHold reads it.
					// A failure does not keep waitHold from confirming it.
					l.resetSwitchWait()
					continue
				default:
					return err
				}
			}
		}

		art, err := c.Artifacts.Prepare(ctx, leg)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			// The patch just applied, whose artifact the watcher prepared:
			// the release before it serves the same blocks, while a stop
			// would only resolve the same patch again from the stored ledger.
			if rolled, rerr := l.rollBackPatch(leg, "err", err.Error()); rerr != nil {
				return rerr
			} else if rolled {
				failures = 0
				continue
			}
			return err
		}
		if ctx.Err() != nil {
			return nil
		}
		// Prepare the next release while this one runs, so that the switch
		// at the halt does not wait on the network, and a registry that is
		// down does not delay the node now.
		prefetch.Go(func() {
			c.prefetchNext(ctx, leg)
		})
		if p := l.pending(); p != nil && p.Floor != "" {
			if p.Ready {
				l.recheck(leg.Version, *p)
			} else {
				l.prepare(leg.Version, *p)
			}
		}

		if h, _ := ReadHold(c.DataDir); h != nil {
			continue // set while the release was prepared: waitHold
		}
		if err := l.beforeStart(leg, height); errors.Is(err, errHeld) {
			continue // refused, not saved: waitHold, then the stop
		} else if err != nil {
			return err
		}
		c.Log.Info("starting gnoland", "version", leg.Version, "next_block", height+1,
			"range_from", leg.Range.From, "range_to", leg.Range.To, "digest", art.Digest)
		l.setRunning(leg)
		code, ev, err := c.runChild(ctx, l, leg, art)
		l.setRunning(Leg{})
		// Here, before a restore moves the node's db: the watchers may not
		// have seen its last blocks, or have no RPC to read. An error is
		// left to the read below, or to the next start's.
		if h, herr := c.Node.CommittedHeight(); herr == nil {
			l.ran(leg, h)
		}
		if ctx.Err() != nil {
			c.Log.Info("gnoland stopped", "exit_code", code)
			// A halt can end the child just as the supervisor is told to
			// stop: record it all the same.
			if code == 2 {
				after, err := c.Node.CommittedHeight()
				if err != nil {
					return err
				}
				if c.unknownHalt(leg, height, after) && !l.scheduledAt(leg, after) && !l.patchPanicked(ctx, leg, after) {
					return writeHaltMarker(c.DataDir, after)
				}
			}
			return nil
		}
		if err != nil {
			return fmt.Errorf("start gnoland %s: %w", leg.Version, err)
		}
		if ev.failed != "" {
			return l.stop(StopSwitchFailed, height, ev.failed)
		}
		if ev.restore != nil {
			// The node is stopped, its exit confirmed: the swap, or a refusal
			// that leaves its data as it was. Either way it starts again from
			// the data directory.
			if err := l.swapRestore(ev.restore); err != nil {
				return err
			}
			failures = 0
			continue
		}
		if ev.rollback != "" {
			if err := l.rollbackRestore(ev.rollback); err != nil {
				return err
			}
			failures = 0
			continue
		}
		if ev.patch != nil && code != 2 {
			// Stopped for the patch. Code 2 (a panic, a halt among them) as
			// it was stopped is handled as any exit; the watcher hands the
			// patch over again later.
			after, err := c.Node.CommittedHeight()
			if err != nil {
				return err
			}
			if err := l.applyPatch(ev.patch, after, leg.Version); err != nil {
				return err
			}
			failures = 0
			continue
		}
		held := ev.held
		if !held {
			// Exited by itself as the hold was set, its event not read.
			h, _ := ReadHold(c.DataDir)
			held = h != nil
		}

		after, err := c.Node.CommittedHeight()
		if err != nil {
			return err
		}
		if ev.held && code != 2 {
			// Stopped for the operator's hold. Code 2 (a panic, a halt among
			// them) as it was stopped is handled as any exit, the hold
			// waited for at the next iteration.
			if !leg.Last() && after > leg.Range.To {
				return fmt.Errorf("%s committed block %d, past the end of its range (%d): the ledger and the node disagree; stopping",
					leg.Version, after, leg.Range.To)
			}
			c.Log.Info("gnoland stopped for the operator's hold", "exit_code", code)
			// A halt test it was running is run again: probed is cleared.
			failures, probed = 0, 0
			continue
		}
		if ev.heal != "" && (code != 2 || after <= ev.healHeight) {
			// Stopped by heal, the restart recorded: start again from the
			// data directory, as after any stop. Code 2 with no block since
			// the decision is a panic on the way down, not a halt: the halt
			// guard checked that height.
			c.Log.Info("gnoland stopped by heal; starting it again", "condition", ev.heal, "exit_code", code)
			failures = 0
			continue
		}
		switch {
		case !leg.Last() && after == leg.Range.To:
			// The ledger's halt: the next block belongs to the next release,
			// which the next iteration resolves. A node catching up exits
			// with code 2 here (the halt is an unrecovered panic in the next
			// block's BeginBlock); any other code at exactly this height is
			// worth a warning but leads to the same next step.
			if code == 2 || ev.stuck {
				c.Log.Info("halt height reached; switching release", "version", leg.Version, "halt_height", after)
			} else {
				c.Log.Warn("gnoland exited at the halt height with an unexpected code; switching release",
					"version", leg.Version, "halt_height", after, "exit_code", code)
			}
			// In the background: the next release does not wait for it.
			prefetch.Go(func() { c.checkVersionSandbox(ctx, sandboxAtSwitch) })
			failures = 0
			continue
		case !leg.Last() && after > leg.Range.To:
			// The startup gates of later releases make this unreachable on a
			// healthy ledger; never guess past it.
			return fmt.Errorf("%s committed block %d, past the end of its range (%d): the ledger and the node disagree; stopping",
				leg.Version, after, leg.Range.To)
		}
		if l.scheduledAt(leg, after) {
			// The halt the chain scheduled: the next iteration crosses it once
			// confirmed. A live halt was confirmed by the watcher before it
			// stopped the node. Code 2 is any panic, gnoland's halt among
			// them: the next iteration starts the release before the halt to
			// see gnoland refuse it there. Only gnoland's startup refusal
			// (exit 1) counts: a second code 2, a kill or a timeout is no
			// refusal.
			switch {
			case probed == after && code != 1:
				panicked = 0
			case probed != after && code == 2:
				panicked = after
			}
			c.Log.Info("scheduled halt reached", "version", leg.Version, "halt_height", after, "exit_code", code, "confirmed_live", ev.halted)
			failures = 0
			continue
		}

		if r := l.restoring(); r != nil && r.Step == RestoreConfirm {
			// The restored node failed before it caught up: put the old db
			// back rather than retry the snapshot, whatever the exit code.
			if err := l.rollbackRestore(fmt.Sprintf("gnoland %s exited with code %d at height %d on the snapshot", leg.Version, code, after)); err != nil {
				return err
			}
			failures = 0
			continue
		}
		if code == 2 && c.unknownHalt(leg, height, after) && !l.patchPanicked(ctx, leg, after) {
			// Code 2 is an unrecovered panic, and a governance halt is one: a
			// halt neither the ledger nor the chain's params (as last read)
			// explain. It may be an upgrade whose entry is not in this copy of
			// the ledger, read while the halt state was unknown; restarting
			// this release could then run the next release's blocks. The
			// refusal is written to the data directory, so that a restarted
			// supervisor (by hand, or by systemd) refuses too. A patch on trial
			// (restarted on less than an hour ago) is the exception when the
			// params put no halt there: it crashed, and counts toward its
			// rollback.
			if err := writeHaltMarker(c.DataDir, after); err != nil {
				return err
			}
			return unknownHaltError("gnoland "+leg.Version, after)
		}
		if held {
			// An exit under the hold is no crash: nothing is counted, and
			// the next iteration waits for the hold.
			c.Log.Info("gnoland exited under the operator's hold", "exit_code", code, "committed_height", after)
			failures, probed = 0, 0
			continue
		}
		if after > height && !l.patchOnTrial(leg) {
			// It made progress before failing. Not for a patch on trial: one
			// that commits blocks before each exit would otherwise never be
			// rolled back.
			failures = 0
		}
		failures++
		if failures > c.MaxRestarts {
			// A patch that keeps exiting: the release before it serves the
			// same blocks.
			if rolled, err := l.rollBackPatch(leg, "exit_code", code); err != nil {
				return err
			} else if rolled {
				failures = 0
				continue
			}
			if sw, ok := l.justSwitched(leg, after); ok {
				// No way back across the halt: the old release refuses to
				// start after it (spec 3.5).
				return l.stop(StopSwitchFailed, sw.Height, fmt.Sprintf("%s exited %d times in a row after the switch (last exit code %d)",
					leg.Version, failures, code))
			}
			hint := ""
			if leg.Last() && !leg.Signed && after == height {
				// gnoland refuses to start a release below the chain's floor
				// after a halt (checkNodeStartupParams).
				hint = "; if the node crossed a halt the ledger does not record yet, without this supervisor, record its release with gnosupervisor init"
			}
			msg := fmt.Sprintf("gnoland %s exited %d times in a row at height %d (last exit code %d); giving up%s",
				leg.Version, failures, after, code, hint)
			if c.Heal.Enabled {
				// A stop that survives restarts of the supervisor: systemd
				// or Docker restarting it would reset the count.
				return l.stop(StopCrashLoop, after, msg)
			}
			return errors.New(msg)
		}
		if c.Heal.Enabled && ev.heal == "" {
			// The restart counts against the budget, in the state file
			// (a heal stop recorded its own).
			out, err := l.recordRestart(restartCrash, after)
			if err != nil {
				return err
			}
			if out != restartAllowed {
				if rolled, err := l.rollBackPatch(leg, "exit_code", code); err != nil {
					return err
				} else if rolled {
					failures = 0
					continue
				}
				msg := fmt.Sprintf("gnoland %s exited with code %d at height %d; the budget of %d restarts in %s is spent",
					leg.Version, code, after, c.Heal.MaxRestarts, c.Heal.Window)
				if sw, ok := l.justSwitched(leg, after); ok {
					return l.stop(StopSwitchFailed, sw.Height, msg+" after the switch")
				}
				return l.stop(StopCrashLoop, after, msg)
			}
		}
		wait := c.backoff(failures)
		c.Log.Warn("gnoland exited unexpectedly; restarting the same release",
			"version", leg.Version, "exit_code", code, "committed_height", after, "attempt", failures, "wait", wait)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(wait):
		}
	}
}

// HaltMarkerFile records, in the data directory, a stop at a height the
// ledger does not record as a halt.
const HaltMarkerFile = "gnosupervisor.halt"

func unknownHaltError(who string, h int64) error {
	return fmt.Errorf("%s halted after committing block %d, which the ledger does not record as a halt: "+
		"if an upgrade happened there, update the ledger; if it was a pause, run again with --continue-after-halt %d",
		who, h, h)
}

// checkHaltMarker refuses to go on from a stop the ledger does not explain,
// until the ledger records a halt there or the operator confirms a pause. A
// marker the node has moved past is removed.
func (c Config) checkHaltMarker(height int64) error {
	path := filepath.Join(c.DataDir, HaltMarkerFile)
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	h, err := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
	if err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	switch {
	case height < h:
		// Not there yet (a stop between flush points can leave the state a
		// little behind): keep the record, the replay halts at h again.
		return nil
	case height == h && h != c.ContinueAfterHalt && !c.Plan.HaltAt(h):
		return unknownHaltError("the node", h) // recorded by an earlier run
	}
	// Past it, confirmed as a pause, or now recorded by the ledger.
	return os.Remove(path)
}

// unknownHalt reports whether a stop after committing block after, having
// started at height, is a halt the ledger does not record and the operator
// has not confirmed as a pause.
func (c Config) unknownHalt(leg Leg, height, after int64) bool {
	return after > height && !(!leg.Last() && after == leg.Range.To) && after != c.ContinueAfterHalt
}

// writeHaltMarker records h durably: a new file, synced, renamed over the
// marker, and the directory synced, so a reader or a power cut never sees
// a partial record.
func writeHaltMarker(dataDir string, h int64) error {
	path := filepath.Join(dataDir, HaltMarkerFile)
	if err := writeFileSync(path+".tmp", []byte(strconv.FormatInt(h, 10)+"\n")); err != nil {
		return err
	}
	if err := os.Rename(path+".tmp", path); err != nil {
		return err
	}
	return syncDir(dataDir)
}

// confirmOnStop confirms the pending halt when the supervisor is told to
// stop while the node sits at it, before the watcher's idle check: the node
// reports the halt height, and the params, read now, still schedule it. The
// halt then holds: gnoland set it while executing that block.
func (c Config) confirmOnStop(ctx context.Context, l *live, leg Leg, h int64) {
	pend := l.pending()
	if pend == nil || pend.Floor == "" || pend.Confirmed || h != pend.Height || !leg.Last() || pend.Height < leg.Range.From || c.HaltParams == nil {
		return
	}
	if p, err := c.HaltParams(ctx); err == nil && p.Height == pend.Height && p.Floor == pend.Floor {
		if err := l.confirm(*pend); err != nil {
			c.Log.Error("could not record the confirmed halt", "err", err)
		}
	}
}

// recordIfUnknownHalt writes the halt marker when the running node sits at
// the chain's halt height and neither the ledger nor a scheduled switch
// explains it: a pause (no version floor), or a halt the supervisor did not
// see scheduled. A node at the chain's halt height has committed it and
// will not commit the next block, so there is no need to wait for it to
// look idle.
func (c Config) recordIfUnknownHalt(ctx context.Context, l *live, leg Leg, h int64) {
	if c.HaltParams == nil || h == c.ContinueAfterHalt || c.Plan.HaltAt(h) || h < leg.Range.From {
		// h < leg.Range.From: the leg has not committed a block yet; the
		// halt it starts after is behind it.
		return
	}
	p, err := c.HaltParams(ctx)
	// A halt with a floor is not unknown to a live leg: the watcher
	// schedules it from the same params, even when it first sees it at h.
	if err != nil || p.Height != h || p.Floor != "" && (leg.Last() || l.scheduledAt(leg, h)) {
		return
	}
	if data, err := os.ReadFile(filepath.Join(c.DataDir, HaltMarkerFile)); err == nil && strings.TrimSpace(string(data)) == strconv.FormatInt(h, 10) {
		return // already recorded
	}
	if err := writeHaltMarker(c.DataDir, h); err != nil {
		c.Log.Error("could not record the halt", "err", err)
		return
	}
	if p.Floor == "" {
		c.alert("halt-pause", "version", leg.Version, "halt_height", h,
			"note", "no version floor: run again with --continue-after-halt once the network resumes")
	}
	c.Log.Error("the chain halted at a height the ledger does not record; this release will not be restarted past it",
		"version", leg.Version, "halt_height", h)
}

func (c Config) backoff(failures int) time.Duration {
	d := c.BackoffMin
	for i := 1; i < failures && d < c.BackoffMax; i++ {
		d *= 2
	}
	return min(d, c.BackoffMax)
}

// prefetchNext prepares the release after leg. A failure here is only
// logged: the switch will try again and fail then if it must.
func (c Config) prefetchNext(ctx context.Context, leg Leg) {
	if leg.Last() {
		return
	}
	next, err := c.Plan.Resolve(leg.Range.To + 1)
	if err == nil {
		_, err = c.Artifacts.Prepare(ctx, next)
	}
	if err != nil && ctx.Err() == nil {
		c.Log.Warn("could not prepare the next release ahead of its halt", "after", leg.Version, "err", err)
	}
}

// childEvent is what the watcher saw while the child ran.
type childEvent struct {
	stuck  bool   // idle at its ledger range's halt height; stopped
	halted bool   // confirmed at a scheduled live halt; stopped
	failed string // a switched release that is not what was switched to
	heal   string // stuck: heal recorded a restart (the condition); stopped
	// healHeight is the committed height heal decided the restart at.
	healHeight int64
	// restore: a snapshot is unpacked and checked beside db/; stopped for
	// the swap.
	restore *restorePlan
	// rollback: the restored node did not catch up in time; stopped.
	rollback string
	// held: the operator set a hold (HoldFile); stopped.
	held bool
	// patch: the patch watcher's gate let this accepted ledger's patch
	// restart the node; stopped.
	patch *upgrades.Ledger
}

// runChild runs gnoland start on the data directory until it exits, or
// until ctx is cancelled, which it forwards as SIGTERM. It returns the exit
// code (-1 if a signal ended the process), and why the supervisor stopped
// it, if it did.
func (c Config) runChild(ctx context.Context, l *live, leg Leg, art Artifact) (int, childEvent, error) {
	args := append([]string{
		"start",
		"--data-dir", c.DataDir,
		"--genesis", c.Genesis,
		"--gnoroot-dir", art.GnoRoot,
	}, c.ExtraArgs...)
	var files []*os.File
	if c.LockFile != nil {
		files = []*os.File{c.LockFile}
	}
	cmd, execd, perr := nodeCommand(art.Binary, args, files)
	if perr != nil {
		return -1, childEvent{}, perr
	}
	cmd.Env = append(nodeEnv(os.Environ()), "GNOROOT="+art.GnoRoot)
	cmd.Stdout, cmd.Stderr = c.Stdout, c.Stderr
	cmd.SysProcAttr = childAttrs()

	// Linux sends the parent-death signal when the thread that started the
	// child exits, not the process: keep that thread for the child's life.
	started := make(chan error, 1)
	done := make(chan error, 1)
	go func() {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		if err := cmd.Start(); err != nil {
			_ = execd()
			started <- err
			return
		}
		// Through the relay, gnoland may still fail to execute: the node
		// has not started then.
		if err := execd(); err != nil {
			_ = cmd.Wait()
			started <- err
			return
		}
		started <- nil
		done <- cmd.Wait()
	}()
	if err := <-started; err != nil {
		return -1, childEvent{}, err
	}
	l.down.set(true)
	c.Metrics.ChildUp(true)
	c.Metrics.Version(leg.Version)
	c.reportState(l, true)
	defer func() {
		l.down.set(false)
		c.Metrics.ChildUp(false)
		c.reportState(l, false)
	}()

	// A ledger the watcher sent while no child ran was for the child
	// before: it sends again if the gate still lets the patch through.
	select {
	case <-l.patchApply:
	default:
	}
	events := make(chan childEvent, 1)
	watchCtx, stopWatch := context.WithCancel(ctx)
	var watcher sync.WaitGroup
	watcher.Go(func() {
		c.watchHold(watchCtx, events)
	})
	switch {
	case c.Live == nil:
		// Nothing to watch with; a switch is confirmed by the process
		// running at all.
		if err := l.started(leg); err != nil {
			c.Log.Error("could not record the switch", "err", err)
		}
	case leg.Last():
		watcher.Go(func() {
			c.watchLive(watchCtx, l, leg, events)
		})
		if c.Probe != nil {
			watcher.Go(func() {
				c.watchHeal(watchCtx, l, leg, events)
			})
		}
	default:
		// A switch the ledger now records with the next halt (a supervisor
		// restarted mid-switch with a newer ledger): the ledger names the
		// release, gnoland's gates check it; record the switch.
		if sw := l.switching(); sw != nil && sw.Version == leg.Version {
			if err := l.started(leg); err != nil {
				c.Log.Error("could not record the switch", "err", err)
			}
		}
		watcher.Go(func() {
			c.watchHalt(watchCtx, l, leg, events)
		})
	}

	var (
		err error
		ev  childEvent
	)
wait:
	select {
	case err = <-done:
	case ev = <-events:
		err = c.stop(cmd, done)
	case p := <-l.patchApply:
		if !l.patchFor(leg) {
			c.Log.Info("auto-patch: a stale patch ledger; ignored", "version", leg.Version)
			goto wait
		}
		// A patch is a new release: one its signer settings refuse is
		// not applied, and the running release goes on (it is not
		// stopped for a start that would be refused). In prepare-only
		// mode too: no operator starts a patch.
		if reason, detail, rerr := l.signerRefusal(); rerr != nil || reason != "" {
			if !l.patchSignerWarned {
				l.patchSignerWarned = true
				if rerr != nil {
					detail = rerr.Error()
				}
				c.alert("patch-signer-refused", "version", leg.Version, "refusal", reason, "detail", detail,
					"note", "the patch is not applied; the running release goes on")
			}
			goto wait
		}
		c.Log.Info("auto-patch: stopping gnoland for the patch", "version", leg.Version)
		ev = childEvent{patch: p}
		err = c.stop(cmd, done)
	case <-ctx.Done():
		// Told to stop: if the node sits at a halt nothing explains, record
		// it before stopping the node.
		if c.Live != nil {
			check, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if h, herr := c.Live(check); herr == nil {
				c.recordIfUnknownHalt(check, l, leg, h)
				c.confirmOnStop(check, l, leg, h)
			}
			cancel()
		}
		err = c.stop(cmd, done)
	}
	stopWatch()
	watcher.Wait()
	if ev == (childEvent{}) {
		// The child exited by itself as heal stopped it: the restart is
		// recorded already, so it is heal's, not a crash.
		select {
		case e := <-events:
			// A heal restart, or a restore handed over for the swap (or
			// its rollback): the decision is recorded, the child is gone.
			if e.heal != "" || e.restore != nil || e.rollback != "" {
				ev = e
			}
		default:
		}
	}
	var exitErr *exec.ExitError
	switch {
	case err == nil:
		return 0, ev, nil
	case errors.As(err, &exitErr):
		return exitErr.ExitCode(), ev, nil
	default:
		return -1, ev, err
	}
}

// stop sends SIGTERM to the child's process group, then SIGKILL after
// StopTimeout, and returns Wait's error.
func (c Config) stop(cmd *exec.Cmd, done <-chan error) error {
	_ = signalGroup(cmd.Process, syscall.SIGTERM)
	select {
	case err := <-done:
		return err
	case <-time.After(c.StopTimeout):
		c.Log.Warn("gnoland did not stop in time; killing it", "timeout", c.StopTimeout)
		_ = signalGroup(cmd.Process, syscall.SIGKILL)
		return <-done
	}
}

// watchHalt watches a node replaying a ledger range over RPC.
//
// It reports stuck once the node has reported its range's last block,
// without moving, for StuckAfter. Only the ledger's halt heights are
// watched, so stopping there is what the ledger asks for anyway.
//
// Once the node has not moved for StuckAfter, it reads the chain's halt
// height: if the node sits at a halt the ledger does not record, it records
// the stop in the data directory (HaltMarkerFile), so that no restart runs
// this release past it. After StallAfter without a new block it logs an
// error; only the operator can tell what the halt was.
func (c Config) watchHalt(ctx context.Context, l *live, leg Leg, events chan<- childEvent) {
	lastHeight, lastMove := int64(-1), time.Now()
	warned := false
	t := time.NewTicker(c.PollInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		h, err := c.Live(ctx)
		if err != nil {
			continue
		}
		l.ranOverRPC(ctx, leg, h)
		if h != lastHeight {
			lastHeight, lastMove, warned = h, time.Now(), false
			c.recordIfUnknownHalt(ctx, l, leg, h)
			continue
		}
		idle := time.Since(lastMove)
		if idle < c.StuckAfter {
			continue
		}
		if h >= leg.Range.To {
			c.Log.Info("node is idle at its range's halt height without exiting; stopping it",
				"version", leg.Version, "height", h, "halt_height", leg.Range.To)
			sendEvent(ctx, events, childEvent{stuck: true})
			return
		}
		if c.StallAfter > 0 && !warned && idle >= c.StallAfter {
			c.Log.Error("the node has committed no block for a while; if the chain halted at a height the ledger does not record, update the ledger and restart",
				"version", leg.Version, "height", h, "for", idle.Round(time.Second))
			warned = true
		}
	}
}

// watchLive watches a node on the last range, the one that runs at the
// chain's tip: it follows the chain's halt params, prepares the release a
// scheduled halt names, confirms a halt the node sits at, and confirms a
// switch the supervisor just made.
//
// A live halt is confirmed when the params, read now, still schedule the
// halt the state file records, the node reports that height (or the next
// one: block sync reports H+1), runs a release below the floor, and has not
// moved for HaltConfirmAfter. A params read that fails confirms nothing:
// the node is left at the halt (fail closed).
func (c Config) watchLive(ctx context.Context, l *live, leg Leg, events chan<- childEvent) {
	lastHeight, lastMove := int64(-1), time.Now()
	stallWarned, paramsWarned := false, false
	confirming := l.switching()
	var doneAt int64 // switch-done once the node commits this height
	lastWait := time.Now()
	t := time.NewTicker(c.PollInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		h, err := c.Live(ctx)
		if err != nil {
			continue
		}
		l.ranOverRPC(ctx, leg, h)
		if h != lastHeight {
			lastHeight, lastMove, stallWarned = h, time.Now(), false
			c.recordIfUnknownHalt(ctx, l, leg, h)
		}

		if confirming != nil && confirming.Version == leg.Version {
			if c.NodeVersion != nil {
				v, err := c.NodeVersion(ctx)
				if err != nil {
					continue
				}
				if versionLabel(v) != leg.Version {
					sendEvent(ctx, events, childEvent{failed: fmt.Sprintf("switched to %s but the node reports version %q", leg.Version, v)})
					return
				}
			}
			if err := l.started(leg); err != nil {
				c.Log.Error("could not record the switch", "err", err)
				continue
			}
			doneAt, lastWait = confirming.Height+2, time.Now()
			confirming = nil
		}
		if doneAt > 0 {
			switch {
			case h >= doneAt:
				c.alert("switch-done", "version", leg.Version, "height", h)
				doneAt = 0
			case time.Since(lastWait) >= c.SwitchWaitAlert:
				// The network resumes once 2/3 of the power has switched:
				// that can take hours, and is no reason to act.
				c.alert("switch-waiting", "version", leg.Version, "height", h, "waiting_for", doneAt)
				lastWait = time.Now()
			}
		}

		idle := time.Since(lastMove)
		if c.HaltParams == nil {
			if !paramsWarned {
				c.alert("halt-params-unreadable", "err", "the node's RPC does not listen on TCP")
				paramsWarned = true
			}
		} else if p, err := c.HaltParams(ctx); err != nil {
			if !paramsWarned {
				c.alert("halt-params-unreadable", "err", err, "note", "no halt is prepared or confirmed until they can be read")
				paramsWarned = true
			}
		} else {
			if paramsWarned {
				c.Log.Info("halt params readable again")
				paramsWarned = false
			}
			l.sawParams(p)
			l.observe(leg, h, p)
			if pend := l.pending(); pend != nil && pend.Height == p.Height && pend.Floor == p.Floor &&
				pend.Height >= leg.Range.From && (h == pend.Height || h == pend.Height+1) && idle >= c.HaltConfirmAfter {
				if pend.Floor == "" {
					c.recordIfUnknownHalt(ctx, l, leg, pend.Height)
				} else {
					// Recorded before the node is stopped: a supervisor stopped
					// from here on finds the halt confirmed.
					if err := l.confirm(*pend); err != nil {
						c.Log.Error("could not record the confirmed halt", "err", err)
						continue
					}
					c.Log.Info("node is idle at the scheduled halt; stopping it", "version", leg.Version,
						"height", h, "halt_height", pend.Height, "floor", pend.Floor)
					sendEvent(ctx, events, childEvent{halted: true})
					return
				}
			}
		}

		if c.StallAfter > 0 && !stallWarned && idle >= c.StallAfter && doneAt == 0 {
			c.Log.Error("the node has committed no block for a while", "version", leg.Version, "height", h, "for", idle.Round(time.Second))
			stallWarned = true
		}
	}
}

// supervisorEnvPrefix names the supervisor's own environment variables
// (GNOSUPERVISOR_WEBHOOK_URL, say): none reaches gnoland.
const supervisorEnvPrefix = "GNOSUPERVISOR_"

// nodeEnv is the environment gnoland runs with: the supervisor's, without
// its own variables.
func nodeEnv(env []string) []string {
	out := make([]string, 0, len(env))
	for _, kv := range env {
		if !strings.HasPrefix(kv, supervisorEnvPrefix) {
			out = append(out, kv)
		}
	}
	return out
}
