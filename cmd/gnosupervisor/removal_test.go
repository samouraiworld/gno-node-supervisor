package main

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/gnolang/gno/tm2/pkg/commands"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/samouraiworld/gno-node-supervisor/internal/supervisor"
)

func TestPlanRemoval(t *testing.T) {
	dir := t.TempDir()
	run := func(args ...string) error {
		return newPlanRemovalCmd(commands.NewTestIO()).ParseAndRun(context.Background(), append([]string{"--data-dir", dir}, args...))
	}
	require.ErrorContains(t, run("--until", "2h"), "is not a supervisor's data directory")
	lock, err := supervisor.Lock(dir)
	require.NoError(t, err)
	defer lock.Close() // beside a running supervisor

	require.ErrorContains(t, run(), "--until is required")
	require.ErrorContains(t, run("--until", "soon"), "--until")
	require.ErrorContains(t, run("--until", "-1h"), "in the future")
	require.ErrorContains(t, run("--until", time.Now().Add(-time.Hour).Format(time.RFC3339)), "in the future")
	require.ErrorContains(t, run("--until", "800h"), "at most")
	require.ErrorContains(t, run("--cancel"), "no planned removal")

	before := time.Now()
	require.NoError(t, run("--until", "48h", "--reason", "re-key"))
	p, err := supervisor.ReadPlannedRemoval(dir)
	require.NoError(t, err)
	require.NotNil(t, p)
	assert.Equal(t, "re-key", p.Reason)
	assert.WithinDuration(t, before.Add(48*time.Hour), p.Until, time.Minute)

	until := time.Now().Add(72 * time.Hour).UTC().Truncate(time.Second)
	require.NoError(t, run("--until", until.Format(time.RFC3339)))
	p, err = supervisor.ReadPlannedRemoval(dir)
	require.NoError(t, err)
	assert.True(t, p.Until.Equal(until), "replaced: a grace can be extended")

	tio := commands.NewTestIO()
	out := &strings.Builder{}
	tio.SetOut(commands.WriteNopCloser(out))
	require.NoError(t, newStatusCmd(tio).ParseAndRun(context.Background(), []string{"--data-dir", dir}))
	assert.Contains(t, out.String(), `"planned_removal"`)

	require.ErrorContains(t, run("--cancel", "--until", "1h"), "not both")
	require.NoError(t, run("--cancel"))
	p, err = supervisor.ReadPlannedRemoval(dir)
	require.NoError(t, err)
	assert.Nil(t, p)
}
