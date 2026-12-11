package main

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gnolang/gno/tm2/pkg/commands"
	"github.com/samouraiworld/gno-node-supervisor/internal/supervisor"
)

func TestSwitchAndResume(t *testing.T) {
	dir := t.TempDir()
	run := func(cmd func(commands.IO) *commands.Command, args ...string) error {
		return cmd(commands.NewTestIO()).ParseAndRun(context.Background(), append([]string{"--data-dir", dir}, args...))
	}
	require.ErrorContains(t, run(newSwitchCmd), "no switch is waiting")
	require.ErrorContains(t, run(newResumeCmd), "not stopped")

	st := &supervisor.State{
		Pending: &supervisor.Pending{Height: 75, Floor: "v1.3.0", Version: "v1.3.0", Digest: "sha256:aa", Ready: true},
		Stopped: &supervisor.Stop{Reason: supervisor.StopHaltReadyManual, Height: 75},
	}
	require.NoError(t, st.Save(dir))
	require.ErrorContains(t, run(newResumeCmd), "use gnosupervisor switch")
	require.NoError(t, run(newSwitchCmd))
	got, err := supervisor.LoadState(dir)
	require.NoError(t, err)
	assert.Nil(t, got.Stopped)
	assert.True(t, got.Pending.Approved)

	// A halt that could not be confirmed: the operator approves it, even
	// before its release is prepared.
	got.Pending = &supervisor.Pending{Height: 75, Floor: "v1.3.0"}
	got.Stopped = &supervisor.Stop{Reason: supervisor.StopHaltUnknown, Height: 75}
	require.NoError(t, got.Save(dir))
	require.NoError(t, run(newSwitchCmd))
	got, err = supervisor.LoadState(dir)
	require.NoError(t, err)
	assert.Nil(t, got.Stopped)
	assert.True(t, got.Pending.Approved)

	got.Stopped = &supervisor.Stop{Reason: supervisor.StopSwitchFailed, Height: 75}
	require.NoError(t, got.Save(dir))
	require.ErrorContains(t, run(newSwitchCmd), "no switch is waiting")
	require.NoError(t, run(newResumeCmd))
	got, err = supervisor.LoadState(dir)
	require.NoError(t, err)
	assert.Nil(t, got.Stopped)
	require.NoError(t, run(newStatusCmd))

	// Not beside a running supervisor.
	lock, err := supervisor.Lock(dir)
	require.NoError(t, err)
	defer lock.Close()
	require.Error(t, run(newResumeCmd))
}

func TestInitFlags(t *testing.T) {
	for args, want := range map[string][]string{
		"is not vX.Y.Z@sha256": {"--version", "v1.9.0"},
		"--ledger is required": {"--version", "v1.9.0@sha256:" + "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"},
	} {
		err := newInitCmd(commands.NewTestIO()).ParseAndRun(context.Background(), want)
		assert.ErrorContains(t, err, args)
	}
}

func TestResumeLiftsHealAndStatusShowsTheBudget(t *testing.T) {
	dir := t.TempDir()
	tio := commands.NewTestIO()
	out := &strings.Builder{}
	tio.SetOut(commands.WriteNopCloser(out))
	run := func(cmd func(commands.IO) *commands.Command) error {
		return cmd(tio).ParseAndRun(context.Background(), []string{"--data-dir", dir})
	}
	now := time.Now().UTC()
	st := &supervisor.State{Heal: &supervisor.HealState{
		MaxRestarts: 3, WindowSeconds: 3600,
		Restarts: []supervisor.Restart{
			{At: now.Add(-2 * time.Hour), Reason: "crash", Height: 80},
			{At: now.Add(-time.Minute), Reason: "behind-stuck", Height: 90},
		},
		Exhausted: &supervisor.Stop{Reason: supervisor.HealExhausted, Height: 90},
	}}
	require.NoError(t, st.Save(dir))

	require.NoError(t, run(newStatusCmd))
	var got map[string]any
	require.NoError(t, json.Unmarshal([]byte(out.String()), &got))
	assert.EqualValues(t, 2, got["heal_budget_left"])
	assert.Contains(t, got, "heal")

	require.NoError(t, run(newResumeCmd))
	after, err := supervisor.LoadState(dir)
	require.NoError(t, err)
	assert.Nil(t, after.Heal.Exhausted)
	assert.Empty(t, after.Heal.Restarts)
	require.ErrorContains(t, run(newResumeCmd), "not stopped")

	// A crash-loop stop is lifted the same way.
	after.Stopped = &supervisor.Stop{Reason: supervisor.StopCrashLoop, Height: 90}
	require.NoError(t, after.Save(dir))
	require.NoError(t, run(newResumeCmd))
	after, err = supervisor.LoadState(dir)
	require.NoError(t, err)
	assert.Nil(t, after.Stopped)
}
