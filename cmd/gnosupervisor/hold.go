package main

import (
	"context"
	"errors"
	"flag"
	"os"
	"time"

	"github.com/gnolang/gno/tm2/pkg/commands"
	"github.com/samouraiworld/gno-node-supervisor/internal/supervisor"
)

type holdCfg struct {
	dataDirCfg
	reason string
}

func (c *holdCfg) RegisterFlags(fs *flag.FlagSet) {
	c.dataDirCfg.RegisterFlags(fs)
	fs.StringVar(&c.reason, "reason", "", "why the node is held (failover, maintenance), shown by status and the alert")
}

func newHoldCmd(io commands.IO) *commands.Command {
	cfg := &holdCfg{}
	return commands.NewCommand(
		commands.Metadata{
			Name:       "hold",
			ShortUsage: "hold [--data-dir <dir>] [--reason <text>]",
			ShortHelp:  "keep gnoland stopped until gnosupervisor unhold, across every restart",
			LongHelp: `Sets the operator's hold: the file gnosupervisor.hold in the data directory.
A running supervisor stops gnoland at its next poll (--poll-interval) and keeps
it stopped; a supervisor that starts, after a restart of Docker or of the host
say, starts no gnoland while the hold is there. The supervisor keeps running
(alert operator-hold, metric gnosupervisor_state{state="held"}).

This is how a validator is taken out for a failover: its signer cannot come
back by itself. Before starting another node with the same key, check that
gnoland stopped (gnosupervisor_node_up 0, or the supervisor's log "gnoland
stopped for the operator's hold"). Lift the hold with gnosupervisor unhold.

The hold does not take the data directory lock: it works beside a running
supervisor. A hold already set is kept, with its reason.`,
		},
		cfg,
		func(_ context.Context, _ []string) error {
			if fi, err := os.Stat(cfg.dataDir); err != nil {
				return err
			} else if !fi.IsDir() {
				return errors.New(cfg.dataDir + " is not a directory")
			}
			old, err := supervisor.WriteHold(cfg.dataDir, supervisor.Hold{Reason: cfg.reason, At: time.Now().UTC()})
			if err != nil && old == nil {
				return err
			}
			if old != nil {
				io.Printf("a hold is set already since %s (reason %q); kept\n", old.At.Format(time.RFC3339), old.Reason)
				return err
			}
			io.Printf("hold set on %s: a running supervisor stops gnoland at its next poll; lift it with gnosupervisor unhold\n", cfg.dataDir)
			return nil
		},
	)
}

func newUnholdCmd(io commands.IO) *commands.Command {
	cfg := &dataDirCfg{}
	return commands.NewCommand(
		commands.Metadata{
			Name:       "unhold",
			ShortUsage: "unhold [--data-dir <dir>]",
			ShortHelp:  "lift the operator's hold: the supervisor starts gnoland again",
			LongHelp: `Removes the operator's hold (gnosupervisor hold). A running supervisor starts
gnoland again at its next poll, from the data directory, with every check of a
start. On a validator, first make sure no other node signs with its key.`,
		},
		cfg,
		func(_ context.Context, _ []string) error {
			removed, err := supervisor.RemoveHold(cfg.dataDir)
			if err != nil {
				return err
			}
			if !removed {
				return errors.New("no hold is set on " + cfg.dataDir)
			}
			io.Printf("hold lifted on %s: a running supervisor starts gnoland at its next poll\n", cfg.dataDir)
			return nil
		},
	)
}
