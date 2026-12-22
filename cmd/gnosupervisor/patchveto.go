package main

import (
	"context"
	"errors"
	"flag"
	"time"

	"github.com/gnolang/gno/tm2/pkg/commands"
	"github.com/samouraiworld/gno-node-supervisor/internal/supervisor"
)

type patchVetoCfg struct {
	dataDirCfg
	version, reason string
	cancel          bool
}

func (c *patchVetoCfg) RegisterFlags(fs *flag.FlagSet) {
	c.dataDirCfg.RegisterFlags(fs)
	fs.StringVar(&c.version, "version", "", "veto only the patch to this release (vX.Y.Z); default: every patch")
	fs.StringVar(&c.reason, "reason", "", "why, shown by status and the alert")
	fs.BoolVar(&c.cancel, "cancel", false, "lift the veto")
}

func newPatchVetoCmd(io commands.IO) *commands.Command {
	cfg := &patchVetoCfg{}
	return commands.NewCommand(
		commands.Metadata{
			Name:       "patch-veto",
			ShortUsage: "patch-veto [--data-dir <dir>] [--version vX.Y.Z] [--reason <text>] | --cancel",
			ShortHelp:  "forbid the supervisor to apply a rolling patch (all, or one release)",
			LongHelp: `Records the operator's veto of rolling patches: the file
gnosupervisor.patch-veto in the data directory. While it is there, a running
supervisor applies no patch (alert patch-vetoed); with --version, only the
patch to that release. The node keeps running as it is.

Run again to replace the veto; --cancel lifts it. It takes no lock: it works
beside a running supervisor. Run it as the supervisor's user (docker compose
exec does). The data directory must be one a supervisor ran on (it holds
gnosupervisor.lock).`,
		},
		cfg,
		func(_ context.Context, _ []string) error {
			if cfg.cancel {
				if cfg.version != "" || cfg.reason != "" {
					return errors.New("--cancel takes no --version or --reason: not both")
				}
				removed, err := supervisor.RemovePatchVeto(cfg.dataDir)
				if err != nil {
					return err
				}
				if !removed {
					return errors.New("no patch veto is set on " + cfg.dataDir)
				}
				io.Printf("patch veto lifted on %s\n", cfg.dataDir)
				return nil
			}
			if err := supervisor.WritePatchVeto(cfg.dataDir, supervisor.PatchVeto{Version: cfg.version, Reason: cfg.reason, At: time.Now().UTC()}); err != nil {
				return err
			}
			if cfg.version != "" {
				io.Printf("patch veto set on %s: no patch to %s\n", cfg.dataDir, cfg.version)
			} else {
				io.Printf("patch veto set on %s: no patch\n", cfg.dataDir)
			}
			return nil
		},
	)
}
