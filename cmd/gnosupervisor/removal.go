package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/gnolang/gno/tm2/pkg/commands"
	"github.com/samouraiworld/gno-node-supervisor/internal/supervisor"
)

type planRemovalCfg struct {
	dataDirCfg
	until  string
	reason string
	cancel bool
}

func (c *planRemovalCfg) RegisterFlags(fs *flag.FlagSet) {
	c.dataDirCfg.RegisterFlags(fs)
	fs.StringVar(&c.until, "until", "", "when the grace ends: a duration from now (48h) or an RFC 3339 time, at most 30 days ahead")
	fs.StringVar(&c.reason, "reason", "", "why the key leaves the validator set (re-key, removal), shown by status and the log")
	fs.BoolVar(&c.cancel, "cancel", false, "cancel the planned removal: validator-not-in-set is alerted again")
}

func newPlanRemovalCmd(io commands.IO) *commands.Command {
	cfg := &planRemovalCfg{}
	return commands.NewCommand(
		commands.Metadata{
			Name:       "plan-removal",
			ShortUsage: "plan-removal [--data-dir <dir>] --until <48h|RFC 3339 time> [--reason <text>] | --cancel",
			ShortHelp:  "silence validator-not-in-set until a time, for a planned re-key or removal from the validator set",
			LongHelp: `Records the operator's planned removal of the node's key from the validator
set: the file gnosupervisor.planned-removal in the data directory. Until the
time --until gives, a running supervisor (--role validator) logs a key out of
the set instead of raising validator-not-in-set. Every other alert stays.
When the time comes with the key still out of the set, planned-removal-expired
is raised once, then validator-not-in-set as usual. A key back in the set
before then raises nothing. The metric
gnosupervisor_planned_removal_until_seconds shows the end time.

Run again to extend or shorten the grace (the file is replaced); --cancel
removes it. A file that cannot be read gives no grace and raises
planned-removal-invalid. It takes no lock: it works beside a running
supervisor. Run it as the supervisor's user (docker compose exec does). The
data directory must be one a supervisor ran on (it holds gnosupervisor.lock).`,
		},
		cfg,
		func(_ context.Context, _ []string) error {
			if _, err := os.Lstat(filepath.Join(cfg.dataDir, supervisor.LockFile)); err != nil {
				return fmt.Errorf("%s is not a supervisor's data directory (no %s): %w", cfg.dataDir, supervisor.LockFile, err)
			}
			if cfg.cancel {
				if cfg.until != "" || cfg.reason != "" {
					return errors.New("--cancel takes no --until or --reason: not both")
				}
				removed, err := supervisor.RemovePlannedRemoval(cfg.dataDir)
				if err != nil {
					return err
				}
				if !removed {
					return errors.New("no planned removal is set on " + cfg.dataDir)
				}
				io.Printf("planned removal cancelled on %s: validator-not-in-set is alerted again\n", cfg.dataDir)
				return nil
			}
			now := time.Now().UTC()
			until, err := parseUntil(cfg.until, now)
			if err != nil {
				return err
			}
			if until.Sub(now) > supervisor.MaxPlannedRemoval {
				return fmt.Errorf("--until: a planned removal lasts at most %v", supervisor.MaxPlannedRemoval)
			}
			if err := supervisor.WritePlannedRemoval(cfg.dataDir, supervisor.PlannedRemoval{Reason: cfg.reason, At: now, Until: until}); err != nil {
				return err
			}
			io.Printf("planned removal set on %s until %s: validator-not-in-set is logged, not alerted, until then\n",
				cfg.dataDir, until.Format(time.RFC3339))
			return nil
		},
	)
}

// parseUntil reads --until: a duration from now, or an RFC 3339 time. It
// must lie in the future.
func parseUntil(s string, now time.Time) (time.Time, error) {
	if s == "" {
		return time.Time{}, errors.New("--until is required (or --cancel)")
	}
	until, err := time.Parse(time.RFC3339, s)
	if err != nil {
		d, derr := time.ParseDuration(s)
		if derr != nil {
			return time.Time{}, fmt.Errorf("--until %q: want a duration (48h) or an RFC 3339 time", s)
		}
		until = now.Add(d)
	}
	if !until.After(now) {
		return time.Time{}, errors.New("--until must be in the future")
	}
	return until.UTC(), nil
}
