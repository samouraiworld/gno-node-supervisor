package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"path/filepath"
	"regexp"
	"runtime"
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
			out, err := json.MarshalIndent(statusOf(st, time.Now()), "", "  ")
			if err != nil {
				return err
			}
			io.Println(string(out))
			return nil
		},
	)
}

// status is what gnosupervisor status prints: the state file, and the
// restarts the heal budget still allows, as the last run counted them.
type status struct {
	*supervisor.State
	HealBudgetLeft *int `json:"heal_budget_left,omitempty"`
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

func newResumeCmd(io commands.IO) *commands.Command {
	cfg := &dataDirCfg{}
	return commands.NewCommand(
		commands.Metadata{
			Name:       "resume",
			ShortUsage: "resume [--data-dir <dir>]",
			ShortHelp:  "lift a stop the supervisor recorded (a failed switch, a crash loop, heal-exhausted)",
			LongHelp: `Lifts a stop only the operator can lift: a failed switch, a crash loop
(crash-loop), or a heal that spent its restart budget (heal-exhausted). It
also clears the restarts counted against the budget. Stop the supervisor
first: this command takes the data directory lock.`,
		},
		cfg,
		func(_ context.Context, _ []string) error {
			return editState(cfg.dataDir, func(st *supervisor.State) error {
				exhausted := st.Heal != nil && st.Heal.Exhausted != nil
				switch {
				case st.Stopped == nil && !exhausted:
					return errors.New("the supervisor is not stopped and heal is not exhausted")
				case st.Stopped != nil && st.Stopped.Reason == supervisor.StopHaltReadyManual:
					return errors.New("a prepared switch waits for approval: use gnosupervisor switch")
				}
				if st.Stopped != nil {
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
				return nil
			})
		},
	)
}

type initCfg struct {
	dataDirCfg
	ledger, genesis, cacheDir string
	platform, registry        string
	policy, version           string
}

func (c *initCfg) RegisterFlags(fs *flag.FlagSet) {
	c.dataDirCfg.RegisterFlags(fs)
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
		store := &supervisor.Store{Dir: cacheDir, Platform: c.platform, Client: client, Log: log, Verify: verifier.Verify}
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
