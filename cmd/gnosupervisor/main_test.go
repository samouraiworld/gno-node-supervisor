//go:build unix

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/samouraiworld/gno-node-supervisor/internal/supervisor"
)

func TestExitCode(t *testing.T) {
	t.Parallel()
	stopped := fmt.Errorf("halt: %w", supervisor.ErrStopped)
	for name, tc := range map[string]struct {
		err  error
		sig  syscall.Signal
		want int
	}{
		"done":                     {nil, 0, 0},
		"failed":                   {errors.New("boom"), 0, 1},
		"help":                     {flag.ErrHelp, 0, 1},
		"operator stop":            {stopped, 0, ExitStopped},
		"operator stop, then TERM": {stopped, syscall.SIGTERM, ExitStopped},
		"SIGTERM":                  {nil, syscall.SIGTERM, 143},
		"SIGINT":                   {nil, syscall.SIGINT, 130},
		"SIGTERM, cancelled":       {fmt.Errorf("wait: %w", context.Canceled), syscall.SIGTERM, 143},
		"SIGTERM, then a failure":  {errors.New("boom"), syscall.SIGTERM, 1},
		"cancelled, no signal":     {context.Canceled, 0, 1},
	} {
		assert.Equal(t, tc.want, exitCode(tc.err, tc.sig), name)
	}
}

// SIGTERM cancels the context, and the signal is reported.
func TestNotifyContext(t *testing.T) {
	ctx, sig := notifyContext()
	assert.Equal(t, syscall.Signal(0), sig())
	require.NoError(t, syscall.Kill(syscall.Getpid(), syscall.SIGTERM))
	select {
	case <-ctx.Done():
	case <-time.After(10 * time.Second):
		t.Fatal("SIGTERM did not cancel the context")
	}
	assert.Equal(t, syscall.SIGTERM, sig())
}
