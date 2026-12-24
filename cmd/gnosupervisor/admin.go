package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"time"

	"github.com/gnolang/gno/tm2/pkg/commands"
	"github.com/samouraiworld/gno-node-supervisor/internal/heal"
	"github.com/samouraiworld/gno-node-supervisor/internal/oci"
	"github.com/samouraiworld/gno-node-supervisor/internal/release"
	"github.com/samouraiworld/gno-node-supervisor/internal/supervisor"
)

// The commands an operator runs on the host. They change the state file
// only while holding the data directory lock, so never beside a running
// supervisor.

type dataDirCfg struct{ dataDir string }

func (c *dataDirCfg) RegisterFlags(fs *flag.FlagSet) {
	fs.StringVar(&c.dataDir, "data-dir", "gnoland-data", "gnoland data directory the supervisor runs")
}

func newStatusCmd(io commands.IO) *commands.Command {
	cfg := &dataDirCfg{}
	return commands.NewCommand(
		commands.Metadata{
			Name:       "status",
			ShortUsage: "status [--data-dir <dir>]",
			ShortHelp:  "print the supervisor's state file, with the heal budget left",
		},
		cfg,
		func(_ context.Context, _ []string) error {
			st, err := supervisor.LoadState(cfg.dataDir)
			if err != nil {
				return err
			}
			out := statusOf(st, time.Now())
			out.Hold, err = supervisor.ReadHold(cfg.dataDir)
			if err != nil {
				out.HoldErr = err.Error()
			}
			out.PlannedRemoval, err = supervisor.ReadPlannedRemoval(cfg.dataDir)
			if err != nil {
				out.PlannedRemovalErr = err.Error()
			}
			out.Patch = patchStatusOf(st, cfg.dataDir)
			b, err := json.MarshalIndent(out, "", "  ")
			if err != nil {
				return err
			}
			io.Println(string(b))
			return nil
		},
	)
}

// status is what gnosupervisor status prints: the state file, and the
// restarts the heal budget still allows, as the last run counted them.
type status struct {
	*supervisor.State
	HealBudgetLeft *int `json:"heal_budget_left,omitempty"`
	// Hold is the operator's hold (gnosupervisor hold), which is not in the
	// state file.
	Hold    *supervisor.Hold `json:"hold,omitempty"`
	HoldErr string           `json:"hold_err,omitempty"`
	// PlannedRemoval is the operator's planned removal from the validator
	// set (gnosupervisor plan-removal), which is not in the state file.
	PlannedRemoval    *supervisor.PlannedRemoval `json:"planned_removal,omitempty"`
	PlannedRemovalErr string                     `json:"planned_removal_err,omitempty"`
	// Patch shadows the state file's own patch record (embedded above):
	// the same facts, with the source and the veto beside them.
	Patch *patchStatus `json:"patch,omitempty"`
}

// patchStatus is the patch object of gnosupervisor status. status has no
// --patch-delay, so it shows when the candidate was seen: the time it may be
// applied is left to the metrics and the alerts.
type patchStatus struct {
	Source          string                 `json:"source,omitempty"`
	LastFetch       time.Time              `json:"last_fetch,omitzero"`
	LastFetchResult string                 `json:"last_fetch_result,omitempty"`
	Candidate       string                 `json:"candidate,omitempty"` // version@digest
	SeenAt          time.Time              `json:"seen_at,omitzero"`
	State           string                 `json:"state"`
	Detail          *supervisor.PatchState `json:"detail,omitempty"`
	Veto            *supervisor.PatchVeto  `json:"veto,omitempty"`
	VetoErr         string                 `json:"veto_err,omitempty"`
}

// patchStatusOf returns nil when the node has no patch to show: an older
// supervisor's state file, or auto-patch never on.
func patchStatusOf(st *supervisor.State, dataDir string) *patchStatus {
	veto, vetoErr := supervisor.ReadPatchVeto(dataDir)
	if st.Patch == nil && st.Source == nil && veto == nil {
		return nil
	}
	ps := &patchStatus{State: "none", Veto: veto}
	if vetoErr != nil {
		ps.VetoErr = vetoErr.Error()
	}
	if s := st.Source; s != nil {
		ps.Source, ps.LastFetch, ps.LastFetchResult = s.URL, s.LastTry, s.LastResult
	}
	if p := st.Patch; p != nil && p.Version != "" {
		ps.Detail = p
		ps.Candidate = p.Version + "@" + p.Digest
		ps.SeenAt = p.SeenAt
		// The states of gnosupervisor_patch_state where status can tell
		// them; applied where the gauge says none: the node runs the patch.
		// Refused holds earlier versions too: it says nothing of a new
		// candidate, which the detail shows beside it.
		switch {
		case p.Applying:
			ps.State = "applying"
		case !p.AppliedAt.IsZero() && slices.Contains(p.Refused, p.Version):
			ps.State = "failed"
		case !p.AppliedAt.IsZero():
			ps.State = "applied"
		case vetoErr != nil, veto.Vetoes(p.Version):
			ps.State = "vetoed"
		case p.Ready:
			ps.State = "ready"
		default:
			ps.State = "waiting"
		}
	}
	return ps
}

func statusOf(st *supervisor.State, now time.Time) status {
	s := status{State: st}
	if h := st.Heal; h != nil && h.MaxRestarts > 0 {
		b := heal.Budget{Max: h.MaxRestarts, Window: time.Duration(h.WindowSeconds) * time.Second}
		left := b.Left(h.RestartTimes(), now)
		s.HealBudgetLeft = &left
	}
	return s
}

// editState runs f on the state file under the data directory lock.
func editState(dataDir string, f func(st *supervisor.State) error) error {
	lock, err := supervisor.Lock(dataDir)
	if err != nil {
		return err
	}
	defer lock.Close()
	st, err := supervisor.LoadState(dataDir)
	if err != nil {
		return err
	}
	if err := f(st); err != nil {
		return err
	}
	return st.Save(dataDir)
}

func newSwitchCmd(io commands.IO) *commands.Command {
	cfg := &dataDirCfg{}
	return commands.NewCommand(
		commands.Metadata{
			Name:       "switch",
			ShortUsage: "switch [--data-dir <dir>]",
			ShortHelp:  "approve the switch a supervisor stopped at (prepare-only, or an unconfirmed halt)",
			LongHelp: `In prepare-only mode the supervisor stops the node at a live halt, with the
release prepared and verified, and exits. It also stops, with the stop
halt-state-unknown, when the node stopped at the halt height but the halt could
not be confirmed. This records the operator's go: the next gnosupervisor run
switches to the release resolved for the halt (still verified first).`,
		},
		cfg,
		func(_ context.Context, _ []string) error {
			return editState(cfg.dataDir, func(st *supervisor.State) error {
				ready := st.Stopped != nil && st.Stopped.Reason == supervisor.StopHaltReadyManual && st.Pending != nil && st.Pending.Ready
				unconfirmed := st.Stopped != nil && st.Stopped.Reason == supervisor.StopHaltUnknown && st.Pending != nil &&
					st.Pending.Floor != "" && st.Stopped.Height == st.Pending.Height
				if !ready && !unconfirmed {
					return errors.New("no switch is waiting for approval (see gnosupervisor status)")
				}
				st.Pending.Approved = true
				st.Stopped = nil
				if ready {
					io.Printf("approved: %s (%s) after the halt at %d; start gnosupervisor run to switch\n",
						st.Pending.Version, st.Pending.Digest, st.Pending.Height)
				} else {
					io.Printf("approved: the halt at %d (version floor %s); start gnosupervisor run to switch\n",
						st.Pending.Height, st.Pending.Floor)
				}
				return nil
			})
		},
	)
}

type resumeCfg struct {
	dataDirCfg
	dropRestore bool
	patch       bool
}

func (c *resumeCfg) RegisterFlags(fs *flag.FlagSet) {
	c.dataDirCfg.RegisterFlags(fs)
	fs.BoolVar(&c.dropRestore, "drop-restore", false, "forget a restore in progress, after repairing the node's db by hand")
	fs.BoolVar(&c.patch, "patch", false, "forget the patches refused or withdrawn, and the stored ledger")
}

func newResumeCmd(io commands.IO) *commands.Command {
	cfg := &resumeCfg{}
	return commands.NewCommand(
		commands.Metadata{
			Name:       "resume",
			ShortUsage: "resume [--data-dir <dir>] [--drop-restore] [--patch]",
			ShortHelp:  "lift a stop the supervisor recorded (a failed switch, a crash loop, heal-exhausted)",
			LongHelp: `Lifts a stop only the operator can lift: a failed switch, a crash loop
(crash-loop), or a heal that spent its restart budget (heal-exhausted). It
also clears the restarts counted against the budget. Stop the supervisor
first: this command takes the data directory lock.

--drop-restore forgets a restore the supervisor could not finish or roll back
(it resumes one at every start). Use it only after putting the node's db/ and
WAL back by hand: the supervisor no longer touches them, nor the db.bak-*
backups.

--patch clears the patches the supervisor refused or saw withdrawn, and
deletes the stored ledger (gnosupervisor.ledger.json), so that the next start
takes the operator's --ledger again. It lifts no stop. It takes the data
directory lock too: stop the supervisor first.`,
		},
		cfg,
		func(_ context.Context, _ []string) error {
			if cfg.patch {
				return resumePatch(cfg, io)
			}
			return editState(cfg.dataDir, func(st *supervisor.State) error {
				exhausted := st.Heal != nil && st.Heal.Exhausted != nil
				switch {
				case cfg.dropRestore && st.Restoring == nil:
					return errors.New("no restore is in progress")
				case st.Stopped == nil && !exhausted && !cfg.dropRestore:
					return errors.New("the supervisor is not stopped and heal is not exhausted")
				case st.Stopped != nil && st.Stopped.Reason == supervisor.StopHaltReadyManual:
					return errors.New("a prepared switch waits for approval: use gnosupervisor switch")
				}
				if cfg.dropRestore {
					r := st.Restoring
					io.Printf("dropped the restore of %s at step %s: check db/ and the WAL yourself; backups %s* stay\n",
						r.Snapshot, r.Step, "db.bak-")
					st.Restoring = nil
				}
				if st.Stopped != nil {
					if st.Stopped.Reason == supervisor.StopSwitchRefusedSigner {
						// The operator confirms the node signs without an
						// external signer on purpose.
						io.Printf("forgot that the node ran with an external signer\n")
						st.ExternalSigner = false
					}
					io.Printf("lifted the stop %q at %d\n", st.Stopped.Reason, st.Stopped.Height)
					st.Stopped = nil
				}
				if exhausted {
					io.Printf("lifted %q at %d\n", st.Heal.Exhausted.Reason, st.Heal.Exhausted.Height)
					st.Heal.Exhausted = nil
				}
				if st.Heal != nil && len(st.Heal.Restarts) > 0 {
					io.Printf("cleared %d restarts from the heal budget\n", len(st.Heal.Restarts))
					st.Heal.Restarts = nil
				}
				if st.Heal != nil && len(st.Heal.Restores) > 0 {
					io.Printf("cleared %d restores from the restore budget\n", len(st.Heal.Restores))
					st.Heal.Restores = nil
				}
				return nil
			})
		},
	)
}

// resumePatch is resume --patch. It touches nothing else: no stop is lifted.
func resumePatch(cfg *resumeCfg, io commands.IO) error {
	if cfg.dropRestore {
		return errors.New("--patch and --drop-restore are separate: run them one at a time")
	}
	return editState(cfg.dataDir, func(st *supervisor.State) error {
		if p := st.Patch; p != nil && (len(p.Refused) > 0 || p.Withdrawn != "") {
			io.Printf("cleared the refused patches (%d) and the withdrawn one (%q)\n", len(p.Refused), p.Withdrawn)
			p.Refused, p.Withdrawn = nil, ""
		}
		err := os.Remove(filepath.Join(cfg.dataDir, supervisor.StoredLedgerFile))
		switch {
		case err == nil:
			io.Printf("deleted the stored ledger %s\n", supervisor.StoredLedgerFile)
		case !errors.Is(err, os.ErrNotExist):
			return err
		}
		return nil
	})
}

type initCfg struct {
	dataDirCfg
	versionCheck              versionCheckCfg
	ledger, genesis, cacheDir string
	platform, registry        string
	policy, version           string
}

func (c *initCfg) RegisterFlags(fs *flag.FlagSet) {
	c.dataDirCfg.RegisterFlags(fs)
	c.versionCheck.RegisterFlags(fs)
	fs.StringVar(&c.ledger, "ledger", "", "path to the chain's upgrades.json (required)")
	fs.StringVar(&c.genesis, "genesis", "genesis.json", "genesis file the ledger records")
	fs.StringVar(&c.cacheDir, "cache-dir", "gnosupervisor-cache", "where release images are extracted")
	fs.StringVar(&c.platform, "platform", runtime.GOOS+"/"+runtime.GOARCH, "image platform to pull, os/arch")
	fs.StringVar(&c.registry, "registry", "", "registry base URL replacing https://<host> (a mirror)")
	fs.StringVar(&c.policy, "release-policy", "", "release policy file (see run)")
	fs.StringVar(&c.version, "version", "", "release the node runs now, as vX.Y.Z@sha256:<digest> (required)")
}

var versionDigestRE = regexp.MustCompile(`^(v[^@]+)@(sha256:[0-9a-f]{64})$`)

func newInitCmd(io commands.IO) *commands.Command {
	cfg := &initCfg{}
	return commands.NewCommand(
		commands.Metadata{
			Name:       "init",
			ShortUsage: "init --ledger <upgrades.json> --version vX.Y.Z@sha256:<digest> [flags]",
			ShortHelp:  "record the release of a node that is past the ledger's last halt",
			LongHelp: `A node that crossed a halt the ledger does not record yet (the ledger is
written after each halt), without this supervisor, runs a release the ledger
cannot name. This records it, once its signature passes the release policy:
from the node's next block on, the supervisor runs it. gnoland's own startup
checks still refuse a release below the chain's version floor.`,
		},
		cfg,
		func(ctx context.Context, _ []string) error {
			return execInit(ctx, cfg, io)
		},
	)
}

func execInit(ctx context.Context, c *initCfg, io commands.IO) error {
	m := versionDigestRE.FindStringSubmatch(c.version)
	if m == nil {
		return fmt.Errorf("--version %q is not vX.Y.Z@sha256:<digest>", c.version)
	}
	version, digest := m[1], m[2]
	if c.ledger == "" {
		return errors.New("--ledger is required")
	}
	if !platformRE.MatchString(c.platform) {
		return fmt.Errorf("--platform %q is not os/arch", c.platform)
	}
	sandbox, err := c.versionCheck.sandbox()
	if err != nil {
		return err
	}
	dataDir, err := filepath.Abs(c.dataDir)
	if err != nil {
		return err
	}
	cacheDir, err := filepath.Abs(c.cacheDir)
	if err != nil {
		return err
	}
	genesis, err := filepath.Abs(c.genesis)
	if err != nil {
		return err
	}
	plan, err := supervisor.LoadPlan(c.ledger, genesis)
	if err != nil {
		return err
	}
	log := slog.New(slog.NewTextHandler(io.Err(), nil)).With("component", "gnosupervisor")
	verifier, err := newVerifier(c.policy, plan.ChainID(), cacheDir, log)
	if err != nil {
		return err
	}
	client := oci.NewClient()
	client.BaseURL = c.registry
	src := &release.Source{Verifier: verifier, Client: client}

	return editState(dataDir, func(st *supervisor.State) error {
		if len(st.Switches) > 0 || st.Pending != nil || st.Switching != nil {
			return errors.New("the state file already records the node's releases (see gnosupervisor status)")
		}
		node, err := supervisor.OpenNode(dataDir)
		if err != nil {
			return err
		}
		if err := node.CheckChain(plan.ChainID()); err != nil {
			return err
		}
		h, err := node.CommittedHeight()
		if err != nil {
			return err
		}
		leg, err := plan.Resolve(h + 1)
		if err != nil {
			return err
		}
		if !leg.Last() || leg.Range.From > h {
			return fmt.Errorf("the ledger covers block %d (%s): nothing to record", h+1, leg.Version)
		}
		// The gates of a release resolved from the chain: a release tag,
		// above the ledger's last release, no pre-release unless the policy
		// accepts one.
		if err := src.CheckFloor(version, leg.Version); err != nil {
			return err
		}
		bundle, err := src.VerifyDigest(ctx, digest, version)
		if err != nil {
			return err
		}
		sw := supervisor.Switch{Height: h, From: leg.Version, Version: version, Image: verifier.Policy.Repository, Digest: digest, At: time.Now().UTC(), Init: true}
		store := &supervisor.Store{Dir: cacheDir, Platform: c.platform, Client: client, Log: log, Verify: verifier.Verify, Sandbox: sandbox}
		l := supervisor.ReleaseLeg(sw)
		l.Bundle = bundle
		if _, err := store.Prepare(ctx, l); err != nil {
			return err
		}
		st.Switches = append(st.Switches, sw)
		io.Printf("recorded: %s (%s) runs from block %d on\n", version, digest, h+1)
		return nil
	})
}

type restoreCfg struct {
	dataDirCfg
	forceStall bool
	wait       time.Duration
	poll       time.Duration
}

func (c *restoreCfg) RegisterFlags(fs *flag.FlagSet) {
	c.dataDirCfg.RegisterFlags(fs)
	fs.BoolVar(&c.forceStall, "force-network-stall", false, "restore even when the trusted peers are at the node's height (a network stall)")
	fs.DurationVar(&c.wait, "wait", 3*time.Hour, "how long to follow the restore before giving up (the restore goes on)")
	fs.DurationVar(&c.poll, "poll", 5*time.Second, "how often the state file is read")
}

func newRestoreCmd(io commands.IO) *commands.Command {
	cfg := &restoreCfg{}
	return commands.NewCommand(
		commands.Metadata{
			Name:       "restore",
			ShortUsage: "restore [--data-dir <dir>] [--force-network-stall]",
			ShortHelp:  "ask the running supervisor to restore the node from a snapshot, and follow it",
			LongHelp: `Asks the supervisor running on the data directory to restore its node from the
latest snapshot of its --snapshot-source. This is how a validator is restored:
heal never restores one by itself, it alerts heal-restore-proposed.

The supervisor runs the same steps and checks as heal's restore: the halt
guard; no restore of a node that commits blocks; a network stall refused unless
--force-network-stall; the snapshot's sha256, free space, height (not above the
trusted peers, not below a crossed halt, not too far below the node) and
continuity with the node's db; then the swap, and the catch-up within
--restore-confirm-after, or a rollback. secrets/ and config/ are never touched;
the old db/ and WAL are kept beside db/. The supervisor must be running.`,
		},
		cfg,
		func(ctx context.Context, _ []string) error { return execRestore(ctx, cfg, io) },
	)
}

func execRestore(ctx context.Context, cfg *restoreCfg, io commands.IO) error {
	dataDir := cfg.dataDir
	switch lock, err := supervisor.Lock(dataDir); {
	case err == nil:
		lock.Close()
		return errors.New("no supervisor runs on " + dataDir + ": start gnosupervisor run first; the restore needs the running node's view of its peers")
	case !errors.Is(err, supervisor.ErrLocked):
		return err
	}
	st, err := supervisor.LoadState(dataDir)
	if err != nil {
		return err
	}
	if r := st.Restoring; r != nil {
		return fmt.Errorf("a restore of %s is in progress (step %s)", r.Snapshot, r.Step)
	}
	if h, _ := supervisor.ReadHold(dataDir); h != nil {
		return errors.New("the operator's hold keeps gnoland stopped: run gnosupervisor unhold first")
	}
	req := supervisor.RestoreRequest{ForceNetworkStall: cfg.forceStall, At: time.Now().UTC()}
	if err := supervisor.WriteRestoreRequest(dataDir, req); err != nil {
		return err
	}
	io.Printf("restore requested; following the state file of %s\n", dataDir)
	// Leaving without a result withdraws the request if it is still waiting.
	withdraw := func() {
		switch gone, err := supervisor.WithdrawRestoreRequest(dataDir, req.At); {
		case err != nil:
			io.ErrPrintfln("could not withdraw the request: %v", err)
		case gone:
			io.ErrPrintln("the supervisor had not taken the request: withdrawn")
		default:
			io.ErrPrintln("the supervisor took the request (or another replaced it): a restore may still run; follow it with gnosupervisor status")
		}
	}
	deadline := time.Now().Add(cfg.wait)
	pickup := time.Now().Add(2 * time.Minute)
	lastStep := ""
	t := time.NewTicker(cfg.poll)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			withdraw()
			return ctx.Err()
		case <-t.C:
		}
		st, err := supervisor.LoadState(dataDir)
		if err != nil {
			withdraw()
			return err
		}
		if r := st.Restoring; r != nil && r.Step != lastStep {
			lastStep = r.Step
			io.Printf("%s  step %s: %s (height %d)\n", time.Now().UTC().Format(time.RFC3339), r.Step, r.Snapshot, r.Height)
		}
		// An automatic restore's result is not the answer to this request.
		if res := st.LastRestore; st.Restoring == nil && res != nil && res.Operator && !res.At.Before(req.At) {
			io.Printf("restore %s: %s\n", res.Result, res.Detail)
			if res.Result != supervisor.RestoreDone {
				return fmt.Errorf("restore %s", res.Result)
			}
			return nil
		}
		if !pickup.IsZero() && time.Now().After(pickup) {
			pickup = time.Time{}
			if _, err := os.Stat(filepath.Join(dataDir, supervisor.RestoreRequestFile)); err == nil {
				io.ErrPrintln("the supervisor has not picked up the request yet: it reads it while it watches the node's health (RPC on TCP)")
			}
		}
		if time.Now().After(deadline) {
			withdraw()
			return fmt.Errorf("the restore did not end within %s; if it started, it goes on: follow it with gnosupervisor status", cfg.wait)
		}
	}
}
