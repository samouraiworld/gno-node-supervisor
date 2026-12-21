package supervisor

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// liveDigest is the digest fakeReleases resolves every floor to.
var liveDigest = "sha256:" + strings.Repeat("f", 64)

func writeApprovals(t *testing.T, path string, lines ...string) {
	t.Helper()
	require.NoError(t, os.WriteFile(path+".tmp", []byte(strings.Join(lines, "\n")+"\n"), 0o600))
	require.NoError(t, os.Rename(path+".tmp", path))
}

func TestApprovalsFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "approved")
	other := "sha256:" + strings.Repeat("e", 64)
	writeApprovals(t, path, "# reviewed 2026-12-21", "", "  v1.3.0@"+liveDigest+"  ", "v1.4.0-rc.1@"+other)
	a, err := LoadApprovals(path)
	require.NoError(t, err)

	require.NoError(t, a.Check("v1.3.0", liveDigest))
	require.NoError(t, a.Check("v1.4.0-rc.1", other))

	err = a.Check("v1.3.0", other)
	require.ErrorIs(t, err, ErrNotApproved, "approved at another digest")
	assert.ErrorContains(t, err, "approved at "+liveDigest)
	err = a.Check("v1.3.1", liveDigest)
	require.ErrorIs(t, err, ErrNotApproved, "not listed")
	assert.ErrorContains(t, err, "is not in "+path)

	// Read again at every check: an approval withdrawn is refused at once.
	writeApprovals(t, path, "# nothing approved")
	require.ErrorIs(t, a.Check("v1.3.0", liveDigest), ErrNotApproved)

	for name, line := range map[string]string{
		"no digest":       "v1.3.0",
		"not a tag":       "1.3.0@" + liveDigest,
		"tag not exact":   "v1.3@" + liveDigest,
		"short digest":    "v1.3.0@sha256:abc",
		"other algorithm": "v1.3.0@sha512:" + strings.Repeat("f", 64),
		"upper case":      "v1.3.0@sha256:" + strings.Repeat("F", 64),
	} {
		writeApprovals(t, path, line)
		_, err := LoadApprovals(path)
		require.Error(t, err, name)
		err = a.Check("v1.3.0", liveDigest)
		require.Error(t, err, name)
		assert.NotErrorIs(t, err, ErrNotApproved, "a broken file is an error of its own: %s", name)
	}

	// Writable by others, a symbolic link, missing: refused.
	writeApprovals(t, path, "v1.3.0@"+liveDigest)
	require.NoError(t, os.Chmod(path, 0o620))
	_, err = LoadApprovals(path)
	require.ErrorContains(t, err, "writable by group or others")
	require.NoError(t, os.Chmod(path, 0o600))
	link := filepath.Join(dir, "link")
	require.NoError(t, os.Symlink(path, link))
	_, err = LoadApprovals(link)
	require.Error(t, err, "a symbolic link")
	_, err = LoadApprovals(filepath.Join(dir, "missing"))
	require.ErrorIs(t, err, os.ErrNotExist)
	// A FIFO in its place is refused at once, not waited on.
	fifo := filepath.Join(dir, "fifo")
	require.NoError(t, syscall.Mkfifo(fifo, 0o600))
	_, err = LoadApprovals(fifo)
	require.ErrorContains(t, err, "not a regular file")
}

func (f *fakeArtifacts) preparedVersion(v string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Contains(f.prepared, v)
}

// An approved release switches as without the gate: the supervisor needs
// no operator at the halt.
func TestLiveApprovedReleaseSwitches(t *testing.T) {
	chain := liveChain()
	chain.StayAt = liveHalt
	h, _ := newLiveHarness(t, chain)
	path := filepath.Join(t.TempDir(), "approved")
	writeApprovals(t, path, liveFloor+"@"+liveDigest)
	h.cfg.Approvals = &Approvals{Path: path}
	require.NoError(t, h.run(t, chain.Tip))

	assert.Equal(t, []string{"start v1.0.0 0", "start v1.1.1 30", "start v1.2.0 60", "start v1.3.0 75"}, h.runs(t), h.logs.String())
	st := h.state(t)
	require.Len(t, st.Switches, 1)
	assert.Equal(t, liveFloor, st.Switches[0].Version)
	assert.Equal(t, liveDigest, st.Switches[0].Digest)
	assert.NotContains(t, h.logs.String(), "alert=halt-not-approved")
}

// A release the operator did not approve, or approved at another digest,
// is never prepared (no pull, no run of its binary): halt-not-approved is
// alerted and retried, and the node stays stopped at the halt. Approving
// it in the file is enough: no restart, no other command.
func TestLiveUnapprovedReleaseNeverRuns(t *testing.T) {
	for name, line := range map[string]string{
		"not listed":   "v1.2.9@" + liveDigest,
		"other digest": liveFloor + "@sha256:" + strings.Repeat("e", 64),
	} {
		t.Run(name, func(t *testing.T) {
			chain := liveChain()
			chain.StayAt = liveHalt
			h, rel := newLiveHarness(t, chain)
			path := filepath.Join(t.TempDir(), "approved")
			writeApprovals(t, path, line)
			h.cfg.Approvals = &Approvals{Path: path}
			require.NoError(t, h.runUntil(t, func() bool {
				return strings.Contains(h.logs.String(), "the node stays stopped at the halt") &&
					strings.Contains(h.logs.String(), "alert=halt-not-approved") &&
					strings.Count(h.logs.String(), "release not approved yet; retrying") >= 3
			}))

			logs := h.logs.String()
			assert.Equal(t, 2, strings.Count(logs, "alert=halt-not-approved"), "alerted once, once more at the halt, then logged at each retry")
			if name == "other digest" {
				assert.Contains(t, logs, "is approved at sha256:eee")
			}
			assert.False(t, h.arts.preparedVersion(liveFloor), "the unapproved release was prepared")
			assert.NotContains(t, logs, "alert=halt-ready ")
			assert.NotContains(t, logs, "alert=switching")
			assert.Equal(t, []string{"start v1.0.0 0", "start v1.1.1 30", "start v1.2.0 60"}, h.runs(t))
			assert.Equal(t, int64(liveHalt), readHeight(h.dataDir))
			st := h.state(t)
			assert.Empty(t, st.Switches)
			require.NotNil(t, st.Pending)
			assert.False(t, st.Pending.Ready)
			assert.Positive(t, rel.calls.Load())

			// Approved while the supervisor waits at the halt: it switches.
			seen := strings.Count(logs, "alert=halt-not-approved")
			done := make(chan struct{})
			go func() {
				defer close(done)
				for strings.Count(h.logs.String(), "alert=halt-not-approved") <= seen {
					time.Sleep(5 * time.Millisecond)
				}
				writeApprovals(t, path, line, liveFloor+"@"+liveDigest)
			}()
			require.NoError(t, h.run(t, chain.Tip))
			<-done
			assert.Equal(t, "start v1.3.0 75", h.runs(t)[3])
			require.Len(t, h.state(t).Switches, 1)
		})
	}
}

// An approval withdrawn after the release was prepared stops the switch:
// the release is checked against the file again right before the switch,
// here after prepare-only and gnosupervisor switch.
func TestLiveApprovalWithdrawnBeforeTheSwitch(t *testing.T) {
	chain := liveChain()
	chain.StayAt = liveHalt
	h, _ := newLiveHarness(t, chain)
	path := filepath.Join(t.TempDir(), "approved")
	writeApprovals(t, path, liveFloor+"@"+liveDigest)
	h.cfg.Approvals = &Approvals{Path: path}
	h.cfg.PrepareOnly = true
	require.ErrorIs(t, h.run(t, chain.Tip), ErrStopped)
	st := h.state(t)
	require.NotNil(t, st.Pending)
	require.True(t, st.Pending.Ready)

	// gnosupervisor switch, then the operator withdraws the approval.
	st.Pending.Approved, st.Stopped = true, nil
	require.NoError(t, st.Save(h.dataDir))
	writeApprovals(t, path, "# withdrawn")
	require.NoError(t, h.runUntil(t, func() bool {
		return strings.Contains(h.logs.String(), "alert=halt-not-approved") &&
			strings.Count(h.logs.String(), "release not approved yet; retrying") >= 3
	}))
	assert.NotContains(t, h.logs.String(), "alert=switching")
	assert.Len(t, h.runs(t), 3)
	st = h.state(t)
	assert.Empty(t, st.Switches)
	require.NotNil(t, st.Pending)
	assert.False(t, st.Pending.Ready)
	assert.True(t, st.Pending.Approved, "the operator's go stays")

	// Approved again: the next run switches.
	writeApprovals(t, path, liveFloor+"@"+liveDigest)
	require.NoError(t, h.run(t, chain.Tip))
	assert.Equal(t, "start v1.3.0 75", h.runs(t)[3])
}

// The switch refuses a release recorded for a halt that is not above the
// running one, even when it meets the floor (a state file edited by hand,
// or a floor at the running release with a digest recorded).
func TestCrossHaltRefusesADowngrade(t *testing.T) {
	for version, wantErr := range map[string]string{
		"v1.2.0": "is not above the running release v1.2.0 (no downgrade)",
		"v1.3.0": "",
	} {
		t.Run(version, func(t *testing.T) {
			c := &Config{
				DataDir:   t.TempDir(),
				Artifacts: &fakeArtifacts{dir: t.TempDir()},
				Releases:  &fakeReleases{},
				Log:       slogTo(io.Discard),
			}
			p := &Pending{Height: liveHalt, Floor: "v1.2.0", Version: version, Image: "ghcr.io/gnolang/gno/gnoland",
				Digest: liveDigest, Ready: true, Confirmed: true}
			l := &live{c: c, st: &State{Pending: p}, ctx: context.Background()}
			err := l.crossHalt(context.Background(), Leg{Version: "v1.2.0"}, liveHalt)
			l.prepWG.Wait()
			if wantErr != "" {
				require.ErrorContains(t, err, wantErr)
				assert.Nil(t, l.st.Switching)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, l.st.Switching)
			assert.Equal(t, version, l.st.Switching.Version)
		})
	}
}

// A state file that records a downgrade is refused: the supervisor never
// writes one.
func TestStateFileRefusesADowngrade(t *testing.T) {
	d := "sha256:" + strings.Repeat("a", 64)
	for name, tc := range map[string]struct {
		st      State
		wantErr string
	}{
		"ok": {State{Switches: []Switch{{Height: 75, From: "v1.2.0", Version: "v1.3.0", Digest: d}, {Height: 90, From: "v1.3.0", Version: "v1.4.0", Digest: d}},
			Switching: &Switch{Height: 120, From: "v1.4.0", Version: "v1.5.0", Digest: d}}, ""},
		"switch not above its from": {State{Switches: []Switch{{Height: 75, From: "v1.3.0", Version: "v1.3.0", Digest: d}}}, "v1.3.0 is not above v1.3.0"},
		"switch below the previous": {State{Switches: []Switch{{Height: 75, From: "v1.2.0", Version: "v1.4.0", Digest: d}, {Height: 90, From: "v1.2.0", Version: "v1.3.0", Digest: d}}},
			"v1.3.0 is not above v1.4.0"},
		"switching below its from": {State{Switching: &Switch{Height: 75, From: "v1.3.0", Version: "v1.2.0", Digest: d}}, "switch in progress at 75"},
		"switching below the last": {State{Switches: []Switch{{Height: 75, From: "v1.2.0", Version: "v1.4.0", Digest: d}},
			Switching: &Switch{Height: 90, Version: "v1.3.0", Digest: d}}, "v1.3.0 is not above v1.4.0"},
		"not a release tag": {State{Switches: []Switch{{Height: 75, Version: "latest", Digest: d}}}, `"latest" is not a release tag`},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			require.NoError(t, tc.st.Save(dir))
			st, err := LoadState(dir)
			require.NoError(t, err, "the operator commands still read it")
			err = st.checkVersions()
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.wantErr)
		})
	}

	// Run refuses it before it acts.
	h := newHarness(t, testChain)
	st := State{Switches: []Switch{{Height: 75, From: "v1.3.0", Version: "v1.2.0", Digest: d}}}
	require.NoError(t, st.Save(h.dataDir))
	require.ErrorContains(t, h.run(t, testChain.Tip), "v1.2.0 is not above v1.3.0 (no downgrade)")
	assert.Empty(t, h.arts.prepared)
}

// withdrawAt prepares with the fake and, the first time it prepares
// version with the node at height at or above at, withdraws every approval.
type withdrawAt struct {
	*fakeArtifacts
	version string
	at      int64
	height  func() int64
	path    string
	t       *testing.T
	done    atomic.Bool
}

func (w *withdrawAt) Prepare(ctx context.Context, leg Leg) (Artifact, error) {
	if leg.Version == w.version && w.height() >= w.at && w.done.CompareAndSwap(false, true) {
		writeApprovals(w.t, w.path, "# withdrawn")
	}
	return w.fakeArtifacts.Prepare(ctx, leg)
}

// An approval withdrawn after the last check of the release at the halt,
// while it was prepared again there, still stops the switch: the file is
// read once more right before the switch is recorded.
func TestLiveApprovalWithdrawnDuringThePreparation(t *testing.T) {
	chain := liveChain()
	chain.StayAt = liveHalt
	h, _ := newLiveHarness(t, chain)
	path := filepath.Join(t.TempDir(), "approved")
	writeApprovals(t, path, liveFloor+"@"+liveDigest)
	h.cfg.Approvals = &Approvals{Path: path}
	w := &withdrawAt{fakeArtifacts: h.arts, version: liveFloor, at: liveHalt, height: func() int64 { return readHeight(h.dataDir) }, path: path, t: t}
	h.cfg.Artifacts = w
	require.NoError(t, h.runUntil(t, func() bool {
		return w.done.Load() && strings.Contains(h.logs.String(), "alert=halt-not-approved")
	}))
	assert.NotContains(t, h.logs.String(), "alert=switching")
	assert.Len(t, h.runs(t), 3)
	assert.Empty(t, h.state(t).Switches)

	writeApprovals(t, path, liveFloor+"@"+liveDigest)
	require.NoError(t, h.run(t, chain.Tip))
	assert.Equal(t, "start v1.3.0 75", h.runs(t)[3])
}
