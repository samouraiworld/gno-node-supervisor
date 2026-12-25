package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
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

// gnosupervisor restore asks a running supervisor: with none running it
// refuses, and it never starts a restore beside one in progress.
func TestRestoreCmd(t *testing.T) {
	dir := t.TempDir()
	run := func(args ...string) error {
		return newRestoreCmd(commands.NewTestIO()).ParseAndRun(context.Background(), append([]string{"--data-dir", dir}, args...))
	}
	require.ErrorContains(t, run(), "no supervisor runs")
	assert.NoFileExists(t, filepath.Join(dir, supervisor.RestoreRequestFile))

	lock, err := supervisor.Lock(dir)
	require.NoError(t, err)
	defer lock.Close()
	st := &supervisor.State{Restoring: &supervisor.Restore{Step: supervisor.RestoreExtract, Snapshot: "s.tar.zst"}}
	require.NoError(t, st.Save(dir))
	require.ErrorContains(t, run(), "in progress")

	// The supervisor answers: the command reports the result.
	st.Restoring = nil
	require.NoError(t, st.Save(dir))
	go func() {
		for range 200 {
			time.Sleep(10 * time.Millisecond)
			if _, err := os.Stat(filepath.Join(dir, supervisor.RestoreRequestFile)); err == nil {
				os.Remove(filepath.Join(dir, supervisor.RestoreRequestFile))
				st.LastRestore = &supervisor.RestoreResult{Result: supervisor.RestoreRefused, Detail: "halt guard", Operator: true, At: time.Now().Add(time.Second)}
				st.Save(dir)
				return
			}
		}
	}()
	require.ErrorContains(t, run("--poll", "10ms"), "restore refused")

	// No answer within --wait: the command withdraws its own request.
	require.NoError(t, (&supervisor.State{}).Save(dir))
	require.ErrorContains(t, run("--poll", "10ms", "--wait", "50ms"), "did not end within")
	assert.NoFileExists(t, filepath.Join(dir, supervisor.RestoreRequestFile))

	// Another request is left alone.
	other := supervisor.RestoreRequest{At: time.Now().Add(-time.Minute)}
	require.NoError(t, supervisor.WriteRestoreRequest(dir, other))
	gone, err := supervisor.WithdrawRestoreRequest(dir, time.Now())
	require.NoError(t, err)
	assert.False(t, gone)
	assert.FileExists(t, filepath.Join(dir, supervisor.RestoreRequestFile))
}

// resume --drop-restore forgets a restore left in progress, and only that.
func TestResumeDropRestore(t *testing.T) {
	dir := t.TempDir()
	run := func(args ...string) error {
		return newResumeCmd(commands.NewTestIO()).ParseAndRun(context.Background(), append([]string{"--data-dir", dir}, args...))
	}
	require.NoError(t, (&supervisor.State{}).Save(dir))
	require.ErrorContains(t, run("--drop-restore"), "no restore is in progress")

	st := &supervisor.State{Restoring: &supervisor.Restore{Step: supervisor.RestoreRollback, Snapshot: "s.tar.zst"}}
	require.NoError(t, st.Save(dir))
	require.ErrorContains(t, run(), "not stopped", "a plain resume leaves the restore")
	require.NoError(t, run("--drop-restore"))
	got, err := supervisor.LoadState(dir)
	require.NoError(t, err)
	assert.Nil(t, got.Restoring)
}

// resume clears the restore budget with the restarts.
func TestResumeClearsRestores(t *testing.T) {
	dir := t.TempDir()
	st := &supervisor.State{Heal: &supervisor.HealState{
		Exhausted: &supervisor.Stop{Reason: supervisor.HealExhausted, Height: 9},
		Restores:  []time.Time{time.Now()},
	}}
	require.NoError(t, st.Save(dir))
	require.NoError(t, newResumeCmd(commands.NewTestIO()).ParseAndRun(context.Background(), []string{"--data-dir", dir}))
	got, err := supervisor.LoadState(dir)
	require.NoError(t, err)
	assert.Nil(t, got.Heal.Exhausted)
	assert.Empty(t, got.Heal.Restores)
}

// hold and unhold work beside a running supervisor (they take no lock);
// status shows the hold.
func TestHoldAndUnhold(t *testing.T) {
	dir := t.TempDir()
	run := func(cmd func(commands.IO) *commands.Command, args ...string) error {
		return cmd(commands.NewTestIO()).ParseAndRun(context.Background(), append([]string{"--data-dir", dir}, args...))
	}
	// Not a directory a supervisor ran on: the hold would hold nothing.
	require.ErrorContains(t, run(newHoldCmd), "is not a supervisor's data directory")
	// One a supervisor ran on, none running now.
	lock, err := supervisor.Lock(dir)
	require.NoError(t, err)
	require.NoError(t, lock.Close())
	require.NoError(t, run(newHoldCmd, "--reason", "maintenance"))
	require.NoError(t, run(newUnholdCmd))
	// Beside a running supervisor.
	lock, err = supervisor.Lock(dir)
	require.NoError(t, err)
	defer lock.Close()

	require.ErrorContains(t, run(newUnholdCmd), "no hold is set")
	require.ErrorContains(t, run(newHoldCmd, "--reason", strings.Repeat("x", supervisor.MaxHoldReason+1)), "longer than")
	require.NoError(t, run(newHoldCmd, "--reason", "failover"))
	h, err := supervisor.ReadHold(dir)
	require.NoError(t, err)
	require.NotNil(t, h)
	assert.Equal(t, "failover", h.Reason)
	require.NoError(t, run(newHoldCmd, "--reason", "other")) // kept
	h, err = supervisor.ReadHold(dir)
	require.NoError(t, err)
	assert.Equal(t, "failover", h.Reason)
	require.ErrorContains(t, run(newRestoreCmd), "unhold first")
	tio := commands.NewTestIO()
	out := &strings.Builder{}
	tio.SetOut(commands.WriteNopCloser(out))
	require.NoError(t, newStatusCmd(tio).ParseAndRun(context.Background(), []string{"--data-dir", dir}))
	assert.Contains(t, out.String(), `"reason": "failover"`)

	require.NoError(t, run(newUnholdCmd))
	h, err = supervisor.ReadHold(dir)
	require.NoError(t, err)
	assert.Nil(t, h)
	require.Error(t, run(newHoldCmd, "--data-dir", filepath.Join(dir, "missing")))

	// A hold file that cannot be read holds, and hold says so.
	require.NoError(t, os.WriteFile(filepath.Join(dir, supervisor.HoldFile), []byte("garbage"), 0o600))
	require.ErrorContains(t, run(newHoldCmd), "cannot be read (it holds all the same)")
}

func TestPatchVetoCmd(t *testing.T) {
	dir := t.TempDir()
	run := func(args ...string) error {
		return newPatchVetoCmd(commands.NewTestIO()).ParseAndRun(context.Background(), append([]string{"--data-dir", dir}, args...))
	}
	require.ErrorContains(t, run(), "is not a supervisor's data directory")
	lock, err := supervisor.Lock(dir)
	require.NoError(t, err)
	defer lock.Close() // beside a running supervisor

	require.ErrorContains(t, run("--cancel"), "no patch veto is set")
	require.ErrorContains(t, run("--version", "1.2.3"), "not a release tag")
	require.ErrorContains(t, run("--cancel", "--version", "v1.2.3"), "--cancel")
	require.NoError(t, run("--version", "v1.2.3-rc.1", "--reason", "bad"))
	v, err := supervisor.ReadPatchVeto(dir)
	require.NoError(t, err)
	require.NotNil(t, v)
	assert.Equal(t, "v1.2.3-rc.1", v.Version)
	// Again: replaced, exit 0.
	require.NoError(t, run("--reason", "all"))
	v, err = supervisor.ReadPatchVeto(dir)
	require.NoError(t, err)
	assert.Empty(t, v.Version)
	assert.Equal(t, "all", v.Reason)

	tio := commands.NewTestIO()
	out := &strings.Builder{}
	tio.SetOut(commands.WriteNopCloser(out))
	require.NoError(t, newStatusCmd(tio).ParseAndRun(context.Background(), []string{"--data-dir", dir}))
	assert.Contains(t, out.String(), `"patch"`)
	assert.Contains(t, out.String(), `"veto"`)

	require.NoError(t, run("--cancel"))
	require.ErrorContains(t, run("--cancel"), "no patch veto is set")
}

func TestResumePatch(t *testing.T) {
	dir := t.TempDir()
	run := func(args ...string) error {
		return newResumeCmd(commands.NewTestIO()).ParseAndRun(context.Background(), append([]string{"--data-dir", dir}, args...))
	}
	ledger := filepath.Join(dir, supervisor.StoredLedgerFile)
	require.NoError(t, os.WriteFile(ledger, []byte("{}"), 0o600))
	st := &supervisor.State{Patch: &supervisor.PatchState{Version: "v1.2.4", Refused: []string{"x"}, Withdrawn: "v1.2.5"}}
	require.NoError(t, st.Save(dir))
	require.NoError(t, run("--patch"))
	got, err := supervisor.LoadState(dir)
	require.NoError(t, err)
	require.NotNil(t, got.Patch)
	assert.Equal(t, "v1.2.4", got.Patch.Version)
	assert.Empty(t, got.Patch.Refused)
	assert.Empty(t, got.Patch.Withdrawn)
	_, err = os.Stat(ledger)
	assert.ErrorIs(t, err, os.ErrNotExist)
	// Nothing left to clear is not an error.
	require.NoError(t, run("--patch"))
}

func TestStatusShowsThePatch(t *testing.T) {
	dir := t.TempDir()
	at := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	st := &supervisor.State{
		Patch:  &supervisor.PatchState{Version: "v1.2.4", Digest: "sha256:aa", SeenAt: at, Ready: true},
		Source: &supervisor.PatchSource{URL: "https://example.org/u.json", LastOK: at, LastTry: at, LastResult: "ok"},
	}
	require.NoError(t, st.Save(dir))
	tio := commands.NewTestIO()
	out := &strings.Builder{}
	tio.SetOut(commands.WriteNopCloser(out))
	require.NoError(t, newStatusCmd(tio).ParseAndRun(context.Background(), []string{"--data-dir", dir}))
	var got map[string]any
	require.NoError(t, json.Unmarshal([]byte(out.String()), &got))
	p, ok := got["patch"].(map[string]any)
	require.True(t, ok, out.String())
	assert.Equal(t, "https://example.org/u.json", p["source"])
	assert.Equal(t, "ok", p["last_fetch_result"])
	assert.Equal(t, "v1.2.4@sha256:aa", p["candidate"])
	assert.Equal(t, "ready", p["state"])
	assert.Contains(t, p, "seen_at")

	// The state follows gnosupervisor_patch_state: a refused earlier patch
	// does not make a new candidate refused, and a patch the node runs is
	// applied, not ready.
	applied := at.Add(time.Hour)
	for _, tc := range []struct {
		name  string
		patch supervisor.PatchState
		veto  bool
		want  string
	}{
		{"waiting", supervisor.PatchState{Version: "v1.2.4"}, false, "waiting"},
		{"new candidate after a refused one", supervisor.PatchState{Version: "v1.2.4", Ready: true, Refused: []string{"v1.2.3"}}, false, "ready"},
		{"vetoed", supervisor.PatchState{Version: "v1.2.4", Ready: true}, true, "vetoed"},
		{"applying", supervisor.PatchState{Version: "v1.2.4", Ready: true, Applying: true, AppliedAt: applied}, false, "applying"},
		{"applied", supervisor.PatchState{Version: "v1.2.4", Ready: true, AppliedAt: applied}, false, "applied"},
		{"applied, withdrawn since", supervisor.PatchState{Version: "v1.2.4", Ready: true, AppliedAt: applied, Withdrawn: "v1.2.4"}, false, "applied"},
		{"rolled back", supervisor.PatchState{Version: "v1.2.4", AppliedAt: applied, Refused: []string{"v1.2.4"}}, false, "failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vdir := t.TempDir()
			p := tc.patch
			if tc.veto {
				require.NoError(t, os.WriteFile(filepath.Join(vdir, supervisor.LockFile), nil, 0o600))
				require.NoError(t, supervisor.WritePatchVeto(vdir, supervisor.PatchVeto{At: at}))
			}
			assert.Equal(t, tc.want, patchStatusOf(&supervisor.State{Patch: &p}, vdir).State)
		})
	}

	// A veto file that cannot be read vetoes every patch, as the gate does.
	vdir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(vdir, supervisor.PatchVetoFile), []byte("not json"), 0o600))
	ready := &supervisor.PatchState{Version: "v1.2.4", Ready: true}
	ps := patchStatusOf(&supervisor.State{Patch: ready}, vdir)
	assert.Equal(t, "vetoed", ps.State)
	assert.NotEmpty(t, ps.VetoErr)

	// A state file of an older supervisor: no patch object.
	require.NoError(t, (&supervisor.State{}).Save(dir))
	out.Reset()
	require.NoError(t, newStatusCmd(tio).ParseAndRun(context.Background(), []string{"--data-dir", dir}))
	assert.NotContains(t, out.String(), `"patch"`)
}

// resume after a switch refused for a lost external signer forgets that the
// node ran with one; after a refused key file it does not.
func TestResumeSwitchRefused(t *testing.T) {
	for _, tc := range []struct {
		reason   string
		external bool
	}{
		{supervisor.StopSwitchRefusedSigner, false},
		{supervisor.StopSwitchRefusedKeyFile, true},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			dir := t.TempDir()
			st := &supervisor.State{ExternalSigner: true, Stopped: &supervisor.Stop{Reason: tc.reason, Height: 75}}
			require.NoError(t, st.Save(dir))
			require.NoError(t, newResumeCmd(commands.NewTestIO()).ParseAndRun(context.Background(), []string{"--data-dir", dir}))
			got, err := supervisor.LoadState(dir)
			require.NoError(t, err)
			assert.Nil(t, got.Stopped)
			assert.Equal(t, tc.external, got.ExternalSigner)
		})
	}
}
