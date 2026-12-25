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
	"sync/atomic"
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

	ctx, sig := notifyContext()

	io := commands.NewDefaultIO()
	cmd := commands.NewCommand(
		commands.Metadata{
			ShortUsage: "<subcommand> [flags]",
			LongHelp:   "Runs a gnoland node across the upgrades recorded in a chain's upgrade ledger (upgrades.json).",
		},
		commands.NewEmptyConfig(),
		commands.HelpExec,
	)
	cmd.AddSubCommands(newRunCmd(io), newStatusCmd(io), newSwitchCmd(io), newResumeCmd(io), newInitCmd(io), newRestoreCmd(io), newHoldCmd(io), newUnholdCmd(io), newPlanRemovalCmd(io), newPatchVetoCmd(io), newTestAlertCmd(io))
	err := cmd.ParseAndRun(ctx, os.Args[1:])
	code := exitCode(err, sig())
	if code != 0 && err != nil && !errors.Is(err, flag.ErrHelp) && code < 128 {
		fmt.Fprintf(os.Stderr, "%+v\n", err)
	}
	os.Exit(code)
}

// exitCode is the exit code of a command that returned err, stopped by sig
// (0 for none).
func exitCode(err error, sig syscall.Signal) int {
	switch {
	case errors.Is(err, supervisor.ErrStopped):
		return ExitStopped
	case sig != 0 && (err == nil || errors.Is(err, context.Canceled)):
		// Stopped by a signal: the node is not done. Docker's on-failure
		// then starts it again after a reboot or a restart of dockerd
		// (exit code 0 would leave it stopped). docker stop still keeps it
		// stopped until then; systemd counts it a success
		// (SuccessExitStatus in deploy/gnosupervisor.service).
		return signalExitCode(sig)
	case err == nil:
		return 0
	}
	return 1
}

// notifyContext returns a context cancelled on SIGINT or SIGTERM, and a
// function that returns the signal received (0 before any).
func notifyContext() (context.Context, func() syscall.Signal) {
	ctx, cancel := context.WithCancel(context.Background())
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, os.Interrupt, syscall.SIGTERM)
	var got atomic.Int32
	go func() {
		s := (<-ch).(syscall.Signal)
		got.Store(int32(s))
		cancel()
		// Later signals stay caught: the stop runs to its end (gnoland
		// gets --stop-timeout).
	}()
	return ctx, func() syscall.Signal { return syscall.Signal(got.Load()) }
}

// signalExitCode is the exit code of a process that stopped on sig, as a
// shell reports one killed by it: 143 for SIGTERM, 130 for SIGINT.
func signalExitCode(sig syscall.Signal) int { return 128 + int(sig) }
