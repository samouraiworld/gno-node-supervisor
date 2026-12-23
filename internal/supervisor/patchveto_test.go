package supervisor

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPatchVetoRoundTrip(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	v, err := ReadPatchVeto(dir)
	require.NoError(t, err)
	assert.Nil(t, v)

	// Not a directory a supervisor ran on: the veto would veto nothing.
	require.ErrorContains(t, WritePatchVeto(dir, PatchVeto{At: time.Now()}), LockFile)

	require.NoError(t, os.WriteFile(filepath.Join(dir, LockFile), nil, 0o600))
	at := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	require.NoError(t, WritePatchVeto(dir, PatchVeto{Version: "v1.2.3", Reason: "bad", At: at}))
	fi, err := os.Stat(filepath.Join(dir, PatchVetoFile))
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), fi.Mode().Perm())
	v, err = ReadPatchVeto(dir)
	require.NoError(t, err)
	assert.Equal(t, PatchVeto{Version: "v1.2.3", Reason: "bad", At: at}, *v)

	// A veto set already is replaced.
	require.NoError(t, WritePatchVeto(dir, PatchVeto{At: at}))
	v, err = ReadPatchVeto(dir)
	require.NoError(t, err)
	assert.Equal(t, PatchVeto{At: at}, *v)

	for _, bad := range []PatchVeto{{Version: "1.2.3"}, {Version: "v1.2"}, {Version: "v1.2.3+x"}, {Reason: string(make([]byte, MaxHoldReason+1))}} {
		assert.Error(t, WritePatchVeto(dir, bad), "%+v", bad)
	}
	require.NoError(t, WritePatchVeto(dir, PatchVeto{Version: "v1.2.3-rc.1", At: at}))

	removed, err := RemovePatchVeto(dir)
	require.NoError(t, err)
	assert.True(t, removed)
	removed, err = RemovePatchVeto(dir)
	require.NoError(t, err)
	assert.False(t, removed)
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	assert.Len(t, entries, 1, "only the lock file is left")

	// A veto that cannot be parsed or trusted vetoes every patch.
	path := filepath.Join(dir, PatchVetoFile)
	require.NoError(t, os.WriteFile(path, []byte("garbage"), 0o600))
	v, err = ReadPatchVeto(dir)
	assert.Error(t, err)
	require.NotNil(t, v)
	assert.Empty(t, v.Version)
	require.NoError(t, os.Remove(path))

	// So does one that parses but names no release: it would veto nothing.
	require.NoError(t, os.WriteFile(path, []byte(`{"version":"not-a-release","at":"2026-12-22T10:00:00Z"}`), 0o600))
	v, err = ReadPatchVeto(dir)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not-a-release")
	require.NotNil(t, v)
	assert.True(t, v.Vetoes("v1.2.1"), "every patch")
	require.NoError(t, os.Remove(path))

	// Refused as a symbolic link.
	target := filepath.Join(dir, "target")
	require.NoError(t, os.WriteFile(target, []byte(`{"at":"2026-12-22T10:00:00Z"}`), 0o600))
	require.NoError(t, os.Symlink(target, path))
	v, err = ReadPatchVeto(dir)
	assert.Error(t, err)
	assert.NotNil(t, v)
}

func TestStatePatchRoundTrip(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	at := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	st := &State{
		Patch: &PatchState{
			Version: "v1.2.4", Digest: "sha256:aa", RangeVersion: "v1.2.0", From: "v1.2.3",
			SeenAt: at, Ready: true, Applying: true, ApplyHeight: 42, AppliedAt: at,
			Refused: []string{"x"}, Withdrawn: "v1.2.5",
		},
		Source: &PatchSource{URL: "https://example.org/u.json", LastOK: at, LastTry: at, LastResult: "ok"},
	}
	require.NoError(t, st.Save(dir))
	got, err := LoadState(dir)
	require.NoError(t, err)
	assert.Equal(t, st.Patch, got.Patch)
	assert.Equal(t, st.Source, got.Source)

	// A state file of an older supervisor has neither.
	require.NoError(t, (&State{}).Save(dir))
	got, err = LoadState(dir)
	require.NoError(t, err)
	assert.Nil(t, got.Patch)
	assert.Nil(t, got.Source)
}

func TestCheckVersionsRefusesBadPatchVersion(t *testing.T) {
	t.Parallel()
	require.NoError(t, (&State{Patch: &PatchState{Version: "v1.2.4"}}).checkVersions())
	require.NoError(t, (&State{Patch: &PatchState{}}).checkVersions(), "no candidate")
	for _, v := range []string{"1.2.4", "v1.2", "latest", "v1.2.4+meta"} {
		err := (&State{Patch: &PatchState{Version: v}}).checkVersions()
		require.Error(t, err, v)
		assert.Contains(t, err.Error(), "patch")
	}
}
