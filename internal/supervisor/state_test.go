package supervisor

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStateFile(t *testing.T) {
	dir := t.TempDir()
	st, err := LoadState(dir)
	require.NoError(t, err, "no file: a fresh state")
	assert.Empty(t, st.Switches)

	st.Switches = []Switch{{Height: 75, Version: "v1.3.0", Digest: "sha256:aa"}, {Height: 90, Version: "v1.4.0", Digest: "sha256:bb"}}
	st.Pending = &Pending{Height: 120, Floor: "v1.5.0"}
	require.NoError(t, st.Save(dir))
	fi, err := os.Stat(filepath.Join(dir, StateFile))
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), fi.Mode().Perm())

	got, err := LoadState(dir)
	require.NoError(t, err)
	assert.Equal(t, st, got)
	for h, want := range map[int64]string{74: "", 75: "v1.3.0", 89: "v1.3.0", 90: "v1.4.0", 200: "v1.4.0"} {
		sw, ok := got.SwitchFor(h)
		assert.Equal(t, want != "", ok, h)
		assert.Equal(t, want, sw.Version, h)
	}

	// Written by someone else, or out of order: refused.
	path := filepath.Join(dir, StateFile)
	require.NoError(t, os.Chmod(path, 0o666))
	_, err = LoadState(dir)
	require.ErrorContains(t, err, "writable by group or others")
	require.NoError(t, os.Chmod(path, 0o600))

	require.NoError(t, os.WriteFile(path, []byte(`{"schema":1,"switches":[{"height":90},{"height":75}]}`), 0o600))
	_, err = LoadState(dir)
	require.ErrorContains(t, err, "height order")

	require.NoError(t, os.WriteFile(path, []byte(`{"schema":2}`), 0o600))
	_, err = LoadState(dir)
	require.ErrorContains(t, err, "schema 2")
}
