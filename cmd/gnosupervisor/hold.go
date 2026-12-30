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

This keeps a validator taken out for a failover from being started again by
this supervisor. It fences nothing else: a copy of the data directory, another
host, or a gnoland started outside the supervisor does not read it. Before
starting another node with the same key, check that the supervisor acted on the
hold: gnosupervisor_state{state="held"}, or its log
"alert: operator-hold" after "gnoland stopped for the operator's hold". Not
gnosupervisor_node_up alone: it is 0 for a moment before every start. Lift the
hold with gnosupervisor unhold.

Run it as the supervisor's user (docker compose exec does): a hold another
user wrote still holds, but the supervisor cannot read its reason, and only
that user can run this command on it again: root cannot. The hold guards
against restarts, not against a compromised node, which runs as the same user
and could remove it. It does not take the data directory lock: it works beside
a running supervisor. A hold already set is kept, with its reason.

An unhold lifts only the hold it finds as it starts: let every unhold you ran
return before you run hold, or run hold again once it has. hold and unhold
wait for each other, 5 seconds at most: if hold exits with an error, do not
start another node with the same key, whatever the supervisor reports, until
it succeeds. The data directory must be one a supervisor ran on (it holds
gnosupervisor.lock).`,
		},
		cfg,
		func(_ context.Context, _ []string) error {
			// A wrong directory would hold nothing: only one a supervisor
			// ran on.
			if _, err := os.Lstat(filepath.Join(cfg.dataDir, supervisor.LockFile)); err != nil {
				return fmt.Errorf("%s is not a supervisor's data directory (no %s): %w", cfg.dataDir, supervisor.LockFile, err)
			}
			old, err := supervisor.WriteHold(cfg.dataDir, supervisor.Hold{Reason: cfg.reason, At: time.Now().UTC()})
			if err != nil {
				return err
			}
			if old != nil {
				io.Printf("a hold is set already since %s (reason %q); kept\n", old.At.Format(time.RFC3339), old.Reason)
				return nil
			}
			io.Printf("hold set on %s: a running supervisor stops gnoland at its next poll (wait for gnosupervisor_state{state=\"held\"}), "+
				"and one that starts runs no gnoland; lift it with gnosupervisor unhold\n", cfg.dataDir)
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
start. On a validator, first make sure no other node signs with its key. A
wait for the nodes of --switch-after starts over: the time the hold is lifted
is recorded in gnosupervisor.unhold, in the data directory.`,
		},
		cfg,
		func(_ context.Context, _ []string) error {
			removed, err := supervisor.LiftHold(cfg.dataDir)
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
