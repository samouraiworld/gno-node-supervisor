// Command gnosupervisor runs a gnoland node across the coordinated upgrades
// recorded in a chain's upgrade ledger. See README.md.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/gnolang/gno/tm2/pkg/commands"
	"github.com/samouraiworld/gno-node-supervisor/internal/supervisor"
)

// ExitStopped is the exit code of a stop only the operator lifts (see
// gnosupervisor resume and switch): a service manager should not restart
// on it (systemd: RestartPreventExitStatus=3).
const ExitStopped = 3

func main() {
	// Before anything else: the supervisor runs itself as the sandbox of
	// the release check (see internal/supervisor/sandbox.go).
	supervisor.RunSandboxHelper()
	// gnoland does not inherit the capabilities the sandbox needs.
	if err := supervisor.DropAmbientCapabilities(); err != nil {
		fmt.Fprintf(os.Stderr, "dropping ambient capabilities: %v\n", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	io := commands.NewDefaultIO()
	cmd := commands.NewCommand(
		commands.Metadata{
			ShortUsage: "<subcommand> [flags]",
			LongHelp:   "Runs a gnoland node across the upgrades recorded in a chain's upgrade ledger (upgrades.json).",
		},
		commands.NewEmptyConfig(),
		commands.HelpExec,
	)
	cmd.AddSubCommands(newRunCmd(io), newStatusCmd(io), newSwitchCmd(io), newResumeCmd(io), newInitCmd(io), newRestoreCmd(io))
	err := cmd.ParseAndRun(ctx, os.Args[1:])
	switch {
	case err == nil:
		return
	case errors.Is(err, flag.ErrHelp):
	case errors.Is(err, supervisor.ErrStopped):
		fmt.Fprintf(os.Stderr, "%+v\n", err)
		os.Exit(ExitStopped)
	default:
		fmt.Fprintf(os.Stderr, "%+v\n", err)
	}
	os.Exit(1)
}
