package supervisor

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/samouraiworld/gno-node-supervisor/internal/heal"
	"github.com/samouraiworld/gno-node-supervisor/internal/snapshot"
)

// fakeDB reads the fake node's databases: a db directory holds "height",
// "chain" (default testChainID) and "meta-<h>" ("hash/validators").
type fakeDB string

func (d fakeDB) DBDir() string     { return filepath.Join(string(d), "db") }
func (d fakeDB) WALDir() string    { return filepath.Join(string(d), "wal", "cs.wal") }
func (fakeDB) KeepPaths() []string { return nil }

func (fakeDB) DBHeight(dir string) (int64, string, error) {
	b, err := os.ReadFile(filepath.Join(dir, "height"))
	if err != nil {
		return 0, "", err
	}
	h, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
	chain := testChainID
	if c, err := os.ReadFile(filepath.Join(dir, "chain")); err == nil {
		chain = string(c)
	}
	return h, chain, err
}

func (fakeDB) BlockMeta(dir string, h int64) (BlockMeta, bool, error) {
	b, err := os.ReadFile(filepath.Join(dir, "meta-"+strconv.FormatInt(h, 10)))
	if os.IsNotExist(err) {
		return BlockMeta{}, false, nil
	}
	if err != nil {
		return BlockMeta{}, false, err
	}
	hash, vals, _ := strings.Cut(string(b), "/")
	return BlockMeta{Hash: hash, ValidatorsHash: vals}, true, nil
}

// snapSite publishes, in a directory, one snapshot of a db holding files.
func snapSite(t *testing.T, height int64, files map[string]string, edit func(idx *snapshot.Index, sidecar *string)) string {
	t.Helper()
	var buf bytes.Buffer
	zw, err := zstd.NewWriter(&buf)
	require.NoError(t, err)
	tw := tar.NewWriter(zw)
	require.NoError(t, tw.WriteHeader(&tar.Header{Name: "db/", Typeflag: tar.TypeDir, Mode: 0o755}))
	for name, body := range files {
		require.NoError(t, tw.WriteHeader(&tar.Header{Name: "db/" + name, Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(body))}))
		_, err := tw.Write([]byte(body))
		require.NoError(t, err)
	}
	require.NoError(t, tw.Close())
	require.NoError(t, zw.Close())
	archive := buf.Bytes()

	dir := t.TempDir()
	file := "snapshots/" + testChainID + "_" + strconv.FormatInt(height, 10) + "_20261211T183026Z.tar.zst"
	sum := sha256.Sum256(archive)
	e := snapshot.Entry{File: file, Height: height, Size: int64(len(archive)), SHA256: hex.EncodeToString(sum[:])}
	idx := snapshot.Index{ChainID: testChainID, Snapshots: []snapshot.Entry{e}}
	sidecar := e.SHA256 + "  " + e.Name() + "\n"
	if edit != nil {
		edit(&idx, &sidecar)
	}
	b, err := json.Marshal(idx)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, snapshot.IndexFile), b, 0o600))
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "snapshots"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(dir, file), archive, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, file+".sha256"), []byte(sidecar), 0o600))
	return dir
}

// goodSnapshot is a snapshot at 95 that agrees with the node's block 90.
func goodSnapshot(t *testing.T) string {
	t.Helper()
	return snapSite(t, 95, map[string]string{"height": "95", "snapshot": "", "meta-90": "H90/V1", "meta-95": "H95/V1"}, nil)
}

// secrets lays out the node's secrets and returns a function that checks
// they are untouched.
func secrets(t *testing.T, dataDir string) func() {
	t.Helper()
	files := map[string]string{
		"secrets/priv_validator_key.json":   `{"key":"k"}`,
		"secrets/priv_validator_state.json": `{"height":"90"}`,
		"secrets/node_key.json":             `{"id":"n"}`,
		"config/config.toml":                "moniker = 'x'\n",
	}
	for name, body := range files {
		p := filepath.Join(dataDir, name)
		require.NoError(t, os.MkdirAll(filepath.Dir(p), 0o700))
		require.NoError(t, os.WriteFile(p, []byte(body), 0o600))
	}
	return func() {
		t.Helper()
		for name, body := range files {
			b, err := os.ReadFile(filepath.Join(dataDir, name))
			require.NoError(t, err, name)
			assert.Equal(t, body, string(b), name+" changed")
		}
		entries, err := os.ReadDir(filepath.Join(dataDir, "secrets"))
		require.NoError(t, err)
		assert.Len(t, entries, 3, "secrets/ gained or lost a file")
	}
}

// newRestoreHarness is the heal harness of a sentry idle at 90 with trusted
// peers at the tip, its db holding block 90, restores on.
func newRestoreHarness(t *testing.T, site string) (*harness, *fakeProbe, *fakeAlerts, func()) {
	t.Helper()
	chain := testChain
	// The restored node catches up slowly enough to be seen moving.
	chain.SnapshotTip, chain.SlowFrom, chain.BlockMs = 100, 96, 50
	h, p, al := newHealHarness(t, chain)
	p.peers = tipPeers
	writeHeight(h.dataDir, 90)
	require.NoError(t, os.WriteFile(filepath.Join(h.dataDir, "db", "meta-90"), []byte("H90/V1"), 0o600))
	require.NoError(t, os.MkdirAll(fakeDB(h.dataDir).WALDir(), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(fakeDB(h.dataDir).WALDir(), "wal"), []byte("old wal"), 0o600))
	check := secrets(t, h.dataDir)
	src, err := snapshot.ParseSource(site)
	require.NoError(t, err)
	h.cfg.Restore = RestoreConfig{
		Source:        src,
		DB:            fakeDB(h.dataDir),
		Auto:          true,
		After:         100 * time.Millisecond,
		MaxPerDay:     1,
		ConfirmAfter:  10 * time.Second,
		MaxRegression: 2000,
		BackupsKeep:   1,
		ExpandRatio:   3,
	}
	return h, p, al, check
}

// tipPeers: two trusted peers at the chain's tip (committed 95 while the
// node is stuck at 90, then level with the restored node), one level with it.
func tipPeers(h int64) []heal.Peer {
	w := max(int64(96), h+1)
	return []heal.Peer{{ID: "a", Working: w}, {ID: "b", Working: w}, {ID: "c", Working: h + 1}}
}

func lastRestore(t *testing.T, h *harness) func() bool {
	t.Helper()
	return func() bool {
		st, err := LoadState(h.dataDir)
		return err == nil && st.LastRestore != nil
	}
}

func backups(t *testing.T, h *harness) []string {
	t.Helper()
	b, err := filepath.Glob(filepath.Join(h.dataDir, "db.bak-*"))
	require.NoError(t, err)
	return b
}

// A sentry still behind-stuck after a restart, at the same height, is
// restored: the snapshot replaces db/, the old db and WAL are kept aside,
// the node catches up, and secrets/ is untouched.
func TestRestoreSentry(t *testing.T) {
	h, _, al, untouched := newRestoreHarness(t, goodSnapshot(t))
	require.NoError(t, h.runUntil(t, lastRestore(t, h)))

	st := h.state(t)
	require.NotNil(t, st.LastRestore)
	assert.Equal(t, RestoreDone, st.LastRestore.Result, h.logs.String())
	assert.Nil(t, st.Restoring)
	assert.Equal(t, []string{"start v1.2.0 90", "start v1.2.0 90", "start v1.2.0 95"}, h.runs(t)[:3], "a restart, then the snapshot")
	assert.FileExists(t, filepath.Join(h.dataDir, "db", "snapshot"))
	bak := backups(t, h)
	require.Len(t, bak, 1)
	b, err := os.ReadFile(filepath.Join(bak[0], "height"))
	require.NoError(t, err)
	assert.Equal(t, "90", string(b), "the old db is kept aside")
	walBak, _ := filepath.Glob(fakeDB(h.dataDir).WALDir() + ".bak-*")
	assert.Len(t, walBak, 1, "the WAL is moved aside with db/")
	assert.NoDirExists(t, filepath.Join(h.dataDir, "db.new"))
	assert.NoDirExists(t, filepath.Join(h.dataDir, stagingDir))
	for _, a := range []string{"heal-restart", "heal-restore-started", "heal-restore-verified", "heal-restore-swapped", "heal-restore-done"} {
		assert.NotEmpty(t, al.named(a), a)
	}
	assert.Len(t, st.Heal.Restores, 1, "counted against the budget")
	untouched()
}

// A node restarted behind its peers enters block sync: still stuck there,
// at the same height, with most trusted peers ahead, it is restored too
// (Lours, 2026-12-11).
func TestRestoreAfterRestartIntoBlockSync(t *testing.T) {
	h, p, al, untouched := newRestoreHarness(t, goodSnapshot(t))
	p.catching = func() bool { return h.startsAt(t, "start v1.2.0 90") >= 2 && readHeight(h.dataDir) == 90 }
	require.NoError(t, h.runUntil(t, lastRestore(t, h)))
	st := h.state(t)
	assert.Equal(t, RestoreDone, st.LastRestore.Result, h.logs.String())
	started := al.named("heal-restore-started")
	require.Len(t, started, 1)
	assert.Contains(t, started[0].Detail, "condition=sync-stuck")
	untouched()
}

// A validator is never restored by heal: after the restart, it proposes
// the restore and waits for its operator.
func TestRestoreValidatorOnlyProposes(t *testing.T) {
	h, _, al, untouched := newRestoreHarness(t, goodSnapshot(t))
	h.cfg.Role = RoleValidator
	h.cfg.Restore.Auto = true // even if set: a validator is the operator's
	require.NoError(t, h.runUntil(t, after(h.logged("alert=heal-restore-proposed"), 500*time.Millisecond)))

	st := h.state(t)
	assert.Nil(t, st.Restoring)
	assert.Nil(t, st.LastRestore)
	assert.Empty(t, st.Heal.Restores)
	assert.Empty(t, al.named("heal-restore-started"))
	assert.Equal(t, 2, h.startsAt(t, "start v1.2.0 90"), "one restart, then no more")
	assert.NoFileExists(t, filepath.Join(h.dataDir, "db", "snapshot"))
	assert.Empty(t, backups(t, h))
	p := al.named("heal-restore-proposed")
	require.Len(t, p, 1)
	assert.Contains(t, p[0].Detail, "snapshot_height=95")
	assert.Contains(t, p[0].Detail, "gnosupervisor restore")
	untouched()
}

// The operator's restore runs on a validator, with the same checks.
func TestRestoreOperatorOnValidator(t *testing.T) {
	h, _, al, untouched := newRestoreHarness(t, goodSnapshot(t))
	h.cfg.Role = RoleValidator
	h.cfg.Restore.Auto = false
	require.NoError(t, WriteRestoreRequest(h.dataDir, RestoreRequest{At: time.Now()}))
	require.NoError(t, h.runUntil(t, lastRestore(t, h)))
	st := h.state(t)
	assert.Equal(t, RestoreDone, st.LastRestore.Result, h.logs.String())
	assert.True(t, st.LastRestore.Operator)
	assert.Empty(t, st.Heal.Restores, "an operator's restore is not counted")
	assert.NotEmpty(t, al.named("heal-restore-done"))
	assert.NoFileExists(t, filepath.Join(h.dataDir, RestoreRequestFile), "the request is taken once")
	untouched()
}

func refusedWith(t *testing.T, h *harness, want string) {
	t.Helper()
	st := h.state(t)
	require.NotNil(t, st.LastRestore, h.logs.String())
	assert.Equal(t, RestoreRefused, st.LastRestore.Result)
	assert.Contains(t, st.LastRestore.Detail, want)
	assert.Nil(t, st.Restoring)
	assert.NoFileExists(t, filepath.Join(h.dataDir, "db", "snapshot"), "db/ untouched")
	assert.Equal(t, int64(90), readHeight(h.dataDir))
	assert.Empty(t, backups(t, h))
	assert.NoDirExists(t, filepath.Join(h.dataDir, "db.new"))
	assert.NoDirExists(t, filepath.Join(h.dataDir, stagingDir))
}

func TestRestoreRefusals(t *testing.T) {
	cases := map[string]struct {
		site  func(t *testing.T) string
		setup func(h *harness, p *fakeProbe)
		want  string
	}{
		"bad checksum": {
			site: func(t *testing.T) string {
				t.Helper()
				return snapSite(t, 95, map[string]string{"height": "95"}, func(idx *snapshot.Index, sidecar *string) {
					idx.Snapshots[0].SHA256 = strings.Repeat("0", 64)
					*sidecar = idx.Snapshots[0].SHA256 + "  " + idx.Snapshots[0].Name()
				})
			},
			want: "does not match its sha256",
		},
		"no checksum": {
			site: func(t *testing.T) string {
				t.Helper()
				return snapSite(t, 95, map[string]string{"height": "95"}, func(idx *snapshot.Index, _ *string) { idx.Snapshots[0].SHA256 = "" })
			},
			want: "no sha256",
		},
		"too little space": {
			site:  goodSnapshot,
			setup: func(h *harness, _ *fakeProbe) { h.cfg.Restore.MinFree = 1 << 62 },
			want:  "not enough free space",
		},
		"above the trusted peers": {
			site: func(t *testing.T) string {
				t.Helper()
				return snapSite(t, 500, map[string]string{"height": "500"}, nil)
			},
			want: "above the trusted peers",
		},
		"height differs from the index": {
			site: func(t *testing.T) string { t.Helper(); return snapSite(t, 95, map[string]string{"height": "93"}, nil) },
			want: "holds height 93",
		},
		"another chain": {
			site: func(t *testing.T) string {
				t.Helper()
				return snapSite(t, 95, map[string]string{"height": "95", "chain": "other-1"}, nil)
			},
			want: `for chain "other-1"`,
		},
		"continuity": {
			site: func(t *testing.T) string {
				t.Helper()
				return snapSite(t, 95, map[string]string{"height": "95", "meta-90": "FORK/V9", "meta-95": "H95/V1"}, nil)
			},
			want: "block 90 differs",
		},
		"snapshot without its own block": {
			site: func(t *testing.T) string {
				t.Helper()
				return snapSite(t, 95, map[string]string{"height": "95", "meta-90": "H90/V1"}, nil)
			},
			want: "does not hold block 95",
		},
		"regression": {
			site:  func(t *testing.T) string { t.Helper(); return snapSite(t, 85, map[string]string{"height": "85"}, nil) },
			setup: func(h *harness, _ *fakeProbe) { h.cfg.Restore.MaxRegression = 5 },
			want:  "5 blocks below",
		},
		"below a crossed halt": {
			site: func(t *testing.T) string { t.Helper(); return snapSite(t, 55, map[string]string{"height": "55"}, nil) },
			want: "below the halt at 60",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			h, p, al, untouched := newRestoreHarness(t, tc.site(t))
			if tc.setup != nil {
				tc.setup(h, p)
			}
			require.NoError(t, h.runUntil(t, lastRestore(t, h)))
			refusedWith(t, h, tc.want)
			assert.NotEmpty(t, al.named("heal-restore-refused"))
			untouched()
		})
	}
}

// The operator's request goes through the same guards: refused during a
// halt and, unless forced, during a network stall.
func TestRestoreOperatorRefusals(t *testing.T) {
	t.Run("halt scheduled", func(t *testing.T) {
		h, _, _, untouched := newRestoreHarness(t, goodSnapshot(t))
		h.cfg.Role = RoleValidator
		h.cfg.HaltParams = func(context.Context) (HaltParams, error) { return HaltParams{Height: 92, Floor: "v1.3.0"}, nil }
		h.cfg.HaltConfirmAfter = time.Hour
		require.NoError(t, WriteRestoreRequest(h.dataDir, RestoreRequest{At: time.Now()}))
		require.NoError(t, h.runUntil(t, lastRestore(t, h)))
		refusedWith(t, h, "halt guard")
		untouched()
	})
	t.Run("network stall", func(t *testing.T) {
		h, p, _, untouched := newRestoreHarness(t, goodSnapshot(t))
		h.cfg.Role = RoleValidator
		p.peers = ahead(0)
		require.NoError(t, WriteRestoreRequest(h.dataDir, RestoreRequest{At: time.Now()}))
		require.NoError(t, h.runUntil(t, lastRestore(t, h)))
		refusedWith(t, h, "--force-network-stall")
		untouched()
	})
	t.Run("network stall forced", func(t *testing.T) {
		h, p, _, untouched := newRestoreHarness(t, snapSite(t, 90, map[string]string{"height": "90", "snapshot": "", "meta-90": "H90/V1"}, nil))
		h.cfg.Role = RoleValidator
		p.peers = ahead(0)
		require.NoError(t, WriteRestoreRequest(h.dataDir, RestoreRequest{At: time.Now(), ForceNetworkStall: true}))
		require.NoError(t, h.runUntil(t, func() bool {
			st, err := LoadState(h.dataDir)
			return err == nil && st.Restoring != nil && st.Restoring.Step == RestoreConfirm
		}))
		assert.FileExists(t, filepath.Join(h.dataDir, "db", "snapshot"))
		untouched()
	})
	t.Run("no trusted peer yet: the request waits", func(t *testing.T) {
		h, p, _, untouched := newRestoreHarness(t, goodSnapshot(t))
		h.cfg.Role = RoleValidator
		p.peers = nil
		require.NoError(t, WriteRestoreRequest(h.dataDir, RestoreRequest{At: time.Now()}))
		time.AfterFunc(500*time.Millisecond, func() {
			p.mu.Lock()
			p.peers = tipPeers
			p.mu.Unlock()
		})
		require.NoError(t, h.runUntil(t, lastRestore(t, h)))
		assert.Equal(t, RestoreDone, h.state(t).LastRestore.Result, h.logs.String())
		untouched()
	})
	t.Run("no trusted peer for too long", func(t *testing.T) {
		h, p, _, untouched := newRestoreHarness(t, goodSnapshot(t))
		h.cfg.Role = RoleValidator
		p.peers = nil
		// Past the peer wait, within the request's max age.
		require.NoError(t, WriteRestoreRequest(h.dataDir, RestoreRequest{At: time.Now().Add(-requestPeerWait - time.Minute)}))
		require.NoError(t, h.runUntil(t, lastRestore(t, h)))
		refusedWith(t, h, "no trusted peer reported its height")
		untouched()
	})
	t.Run("healthy node", func(t *testing.T) {
		h, _, _, untouched := newRestoreHarness(t, goodSnapshot(t))
		chain := testChain
		chain.Tip = 100000
		chain.SlowFrom, chain.BlockMs = 1, 2
		data, _ := json.Marshal(chain)
		t.Setenv(fakeChainEnv, string(data))
		time.AfterFunc(300*time.Millisecond, func() { WriteRestoreRequest(h.dataDir, RestoreRequest{At: time.Now()}) })
		require.NoError(t, h.runUntil(t, lastRestore(t, h)))
		st := h.state(t)
		assert.Equal(t, RestoreRefused, st.LastRestore.Result)
		assert.Contains(t, st.LastRestore.Detail, "commits blocks")
		untouched()
	})
}

// The restored node does not catch up in time: the old db and WAL are put
// back, and heal stops.
func TestRestoreRollback(t *testing.T) {
	h, _, al, untouched := newRestoreHarness(t, goodSnapshot(t))
	chain := testChain
	chain.SnapshotTip = 95 // the restored node does not move
	data, _ := json.Marshal(chain)
	t.Setenv(fakeChainEnv, string(data))
	h.cfg.Restore.ConfirmAfter = 300 * time.Millisecond
	require.NoError(t, h.runUntil(t, lastRestore(t, h)))

	st := h.state(t)
	assert.Equal(t, RestoreRolledBack, st.LastRestore.Result, h.logs.String())
	assert.Contains(t, st.LastRestore.Detail, "did not catch up")
	require.NotNil(t, st.Heal.Exhausted, "heal stops after a rollback")
	assert.Equal(t, int64(90), readHeight(h.dataDir), "the old db is back")
	assert.NoFileExists(t, filepath.Join(h.dataDir, "db", "snapshot"))
	b, err := os.ReadFile(filepath.Join(fakeDB(h.dataDir).WALDir(), "wal"))
	require.NoError(t, err)
	assert.Equal(t, "old wal", string(b), "the old WAL is back")
	assert.Empty(t, backups(t, h))
	assert.NotEmpty(t, al.named("heal-restore-rolled-back"))
	untouched()
}

// The restore budget: one automatic restore a day. The next one due stops
// heal (heal-exhausted).
func TestRestoreBudget(t *testing.T) {
	h, _, al, _ := newRestoreHarness(t, goodSnapshot(t))
	require.NoError(t, h.update(t, func(st *State) {
		st.Heal = &HealState{Restores: []time.Time{time.Now().Add(-time.Hour)}}
	}))
	require.NoError(t, h.runUntil(t, h.logged("alert=heal-exhausted")))
	st := h.state(t)
	assert.Nil(t, st.LastRestore)
	require.NotNil(t, st.Heal.Exhausted)
	assert.Contains(t, st.Heal.Exhausted.Detail, "automatic restore was due")
	assert.Empty(t, al.named("heal-restore-started"))
}

// Snapshotters and sentries without --snapshot-restore keep the restart
// ladder: no restore.
func TestRestoreOffKeepsRestarting(t *testing.T) {
	for _, role := range []string{RoleSnapshotter, RoleSentry} {
		t.Run(role, func(t *testing.T) {
			h, _, al, _ := newRestoreHarness(t, goodSnapshot(t))
			h.cfg.Role = role
			h.cfg.Restore.Auto = role != RoleSentry
			require.NoError(t, h.runUntil(t, func() bool { return h.startsAt(t, "start v1.2.0 90") >= 3 }))
			assert.Empty(t, al.named("heal-restore-started"))
			assert.Nil(t, h.state(t).LastRestore)
		})
	}
}

func (h *harness) update(t *testing.T, f func(*State)) error {
	t.Helper()
	st, err := LoadState(h.dataDir)
	if err != nil {
		return err
	}
	f(st)
	return st.Save(h.dataDir)
}

// A supervisor that stopped mid-restore resumes from the state file: before
// the swap the snapshot is dropped and the old db starts; a swap cut short
// is undone; a committed swap goes on to its confirmation.
func TestRestoreResume(t *testing.T) {
	setup := func(t *testing.T, step string, prepare func(h *harness)) (*harness, *fakeProbe) {
		t.Helper()
		h, p, _, untouched := newRestoreHarness(t, goodSnapshot(t))
		t.Cleanup(untouched)
		p.peers = nil // no heal decision: only the resume acts
		require.NoError(t, os.MkdirAll(filepath.Join(h.dataDir, "db.new"), 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(h.dataDir, "db.new", "height"), []byte("95"), 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(h.dataDir, "db.new", "snapshot"), nil, 0o600))
		require.NoError(t, os.MkdirAll(filepath.Join(h.dataDir, stagingDir), 0o700))
		require.NoError(t, h.update(t, func(st *State) {
			st.Restoring = &Restore{Step: step, Snapshot: "s.tar.zst", Height: 95, PrevHeight: 90, Backup: ".bak-x"}
		}))
		if prepare != nil {
			prepare(h)
		}
		return h, p
	}
	started := func(t *testing.T, h *harness, line string) func() bool {
		t.Helper()
		return func() bool { return h.startsAt(t, line) >= 1 }
	}
	for _, step := range []string{RestoreDownload, RestoreExtract, RestoreCheck} {
		t.Run("crash in "+step, func(t *testing.T) {
			h, _ := setup(t, step, nil)
			require.NoError(t, h.runUntil(t, started(t, h, "start v1.2.0 90")))
			st := h.state(t)
			assert.Nil(t, st.Restoring)
			assert.Equal(t, RestoreFailed, st.LastRestore.Result)
			assert.NoDirExists(t, filepath.Join(h.dataDir, "db.new"))
			assert.NoDirExists(t, filepath.Join(h.dataDir, stagingDir))
		})
	}
	t.Run("crash in the swap, before its commit point", func(t *testing.T) {
		h, _ := setup(t, RestoreSwap, func(h *harness) {
			db := fakeDB(h.dataDir)
			require.NoError(t, os.Rename(db.DBDir(), db.DBDir()+".bak-x"))
			require.NoError(t, os.Rename(db.WALDir(), db.WALDir()+".bak-x"))
		})
		require.NoError(t, h.runUntil(t, started(t, h, "start v1.2.0 90")))
		st := h.state(t)
		assert.Nil(t, st.Restoring)
		assert.Equal(t, RestoreFailed, st.LastRestore.Result)
		assert.Equal(t, int64(90), readHeight(h.dataDir))
		assert.FileExists(t, filepath.Join(fakeDB(h.dataDir).WALDir(), "wal"))
		assert.NoDirExists(t, filepath.Join(h.dataDir, "db.new"))
		assert.Empty(t, backups(t, h))
	})
	t.Run("crash after the commit point", func(t *testing.T) {
		h, p := setup(t, RestoreSwap, func(h *harness) {
			db := fakeDB(h.dataDir)
			require.NoError(t, os.Rename(db.DBDir(), db.DBDir()+".bak-x"))
			require.NoError(t, os.Rename(db.WALDir(), db.WALDir()+".bak-x"))
			require.NoError(t, os.Rename(filepath.Join(h.dataDir, "db.new"), db.DBDir()))
		})
		p.peers = tipPeers // the confirmation needs a trusted peer's height
		require.NoError(t, h.runUntil(t, lastRestore(t, h)))
		st := h.state(t)
		assert.Equal(t, RestoreDone, st.LastRestore.Result, h.logs.String())
		assert.Equal(t, 1, h.startsAt(t, "start v1.2.0 95"))
		assert.Len(t, backups(t, h), 1)
	})
	swapped := func(h *harness) {
		db := fakeDB(h.dataDir)
		require.NoError(t, os.Rename(db.DBDir(), db.DBDir()+".bak-x"))
		require.NoError(t, os.Rename(filepath.Join(h.dataDir, "db.new"), db.DBDir()))
	}
	t.Run("confirm resumed past its deadline", func(t *testing.T) {
		// The deadline runs from the swap, not from this start.
		h, _ := setup(t, RestoreConfirm, func(h *harness) {
			swapped(h)
			db := fakeDB(h.dataDir)
			require.NoError(t, os.Rename(db.WALDir(), db.WALDir()+".bak-x"))
			require.NoError(t, h.update(t, func(st *State) {
				st.Restoring.WALMoved, st.Restoring.SwappedAt = true, time.Now().Add(-time.Hour)
			}))
		})
		require.NoError(t, h.runUntil(t, lastRestore(t, h)))
		st := h.state(t)
		assert.Equal(t, RestoreRolledBack, st.LastRestore.Result, h.logs.String())
		assert.Equal(t, int64(90), readHeight(h.dataDir))
		assert.FileExists(t, filepath.Join(fakeDB(h.dataDir).WALDir(), "wal"))
	})
	t.Run("no trusted peer: no confirmation", func(t *testing.T) {
		// catching_up=false alone is no evidence: tm2 leaves block sync
		// when no peer reported its height.
		h, _ := setup(t, RestoreConfirm, func(h *harness) {
			swapped(h)
			h.cfg.Restore.ConfirmAfter = time.Second
			require.NoError(t, h.update(t, func(st *State) { st.Restoring.SwappedAt = time.Now() }))
		})
		require.NoError(t, h.runUntil(t, lastRestore(t, h)))
		assert.Equal(t, RestoreRolledBack, h.state(t).LastRestore.Result, h.logs.String())
		assert.Equal(t, int64(90), readHeight(h.dataDir))
	})
	t.Run("rollback of a node that had no WAL", func(t *testing.T) {
		// The WAL the snapshot's run wrote goes: it belongs to the snapshot.
		h, _ := setup(t, RestoreRollback, func(h *harness) {
			swapped(h)
			wal := fakeDB(h.dataDir).WALDir()
			require.NoError(t, os.WriteFile(filepath.Join(wal, "wal"), []byte("snapshot wal"), 0o600))
		})
		require.NoError(t, h.runUntil(t, lastRestore(t, h)))
		st := h.state(t)
		assert.Equal(t, RestoreRolledBack, st.LastRestore.Result, h.logs.String())
		assert.Equal(t, int64(90), readHeight(h.dataDir))
		assert.NoFileExists(t, filepath.Join(fakeDB(h.dataDir).WALDir(), "wal"))
	})
}

// pruneBackups removes the oldest timestamped backups only: a directory an
// operator named db.bak-something stays.
func TestPruneBackups(t *testing.T) {
	data := t.TempDir()
	for _, d := range []string{"db.bak-20261201T000000Z", "db.bak-20261202T000000Z", "db.bak-manual", "wal"} {
		require.NoError(t, os.MkdirAll(filepath.Join(data, d), 0o700))
	}
	c := &Config{Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Restore: RestoreConfig{DB: fakeDB(data), BackupsKeep: 1}}
	require.NoError(t, c.pruneBackups())
	assert.NoDirExists(t, filepath.Join(data, "db.bak-20261201T000000Z"))
	assert.DirExists(t, filepath.Join(data, "db.bak-20261202T000000Z"))
	assert.DirExists(t, filepath.Join(data, "db.bak-manual"))
}

// A state change that cannot be saved is undone in memory too: the running
// supervisor never acts on a state its next start would not see.
func TestLiveUpdateRevert(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root writes to a read-only directory")
	}
	data := t.TempDir()
	c := &Config{DataDir: data}
	l := &live{c: c, st: &State{}}
	require.NoError(t, os.Chmod(data, 0o500))
	t.Cleanup(func() { os.Chmod(data, 0o700) })
	err := l.update(func(st *State) bool {
		st.Restoring = &Restore{Step: RestoreDownload}
		return true
	})
	require.Error(t, err)
	assert.Nil(t, l.st.Restoring)
}

// The detector's view of the trusted peers' heights.
func TestTrustedMax(t *testing.T) {
	d := heal.NewDetector(heal.Params{MaxPlausibleGap: 100, Trusted: map[string]bool{"a": true, "b": true}})
	s := heal.Sample{Height: 90, Working: 91, Peers: []heal.Peer{{ID: "a", Working: 96}, {ID: "b", Working: 500}, {ID: "evil", Working: 120}}}
	assert.Equal(t, int64(95), d.TrustedMax(s), "committed height: working - 1")
	assert.Equal(t, int64(0), d.TrustedMax(heal.Sample{Height: 90}))
}

// CheckRestorePaths refuses db and WAL directories whose move would take
// something else with them.
func TestCheckRestorePaths(t *testing.T) {
	data := t.TempDir()
	ok := pathsDB{db: filepath.Join(data, "db"), wal: filepath.Join(data, "wal", "cs.wal"),
		keep: []string{filepath.Join(data, "secrets", "node_key.json")}}
	require.NoError(t, os.MkdirAll(filepath.Join(data, "wal"), 0o700))
	require.NoError(t, os.MkdirAll(filepath.Join(data, "secrets"), 0o700))
	// store -> secrets: a path that reads as safe but resolves into secrets/.
	require.NoError(t, os.Symlink(filepath.Join(data, "secrets"), filepath.Join(data, "store")))
	require.NoError(t, CheckRestorePaths(data, ok))
	fresh := ok
	fresh.wal = filepath.Join(data, "wal2", "cs.wal") // no WAL directory yet
	require.NoError(t, CheckRestorePaths(data, fresh), "a fresh node")
	for name, bad := range map[string]pathsDB{
		"db is the data dir":     {db: data, wal: ok.wal},
		"wal is the data dir":    {db: ok.db, wal: data},
		"db holds secrets":       {db: filepath.Dir(data), wal: ok.wal},
		"wal under db":           {db: ok.db, wal: filepath.Join(ok.db, "wal")},
		"relative":               {db: "db", wal: ok.wal},
		"db is the download dir": {db: filepath.Join(data, stagingDir), wal: ok.wal},
		"wal under db.new":       {db: ok.db, wal: filepath.Join(data, "db.new", "wal")},
		"sign state under db":    {db: ok.db, wal: ok.wal, keep: []string{filepath.Join(ok.db, "priv_validator_state.json")}},
		"node key under wal":     {db: ok.db, wal: ok.wal, keep: []string{filepath.Join(ok.wal, "node_key.json")}},
		"symlinked parent":       {db: filepath.Join(data, "store", "db"), wal: ok.wal},
	} {
		assert.Error(t, CheckRestorePaths(data, bad), name)
	}
}

type pathsDB struct {
	db, wal string
	keep    []string
}

func (p pathsDB) DBDir() string                                  { return p.db }
func (p pathsDB) KeepPaths() []string                            { return p.keep }
func (p pathsDB) WALDir() string                                 { return p.wal }
func (pathsDB) DBHeight(string) (int64, string, error)           { return 0, "", nil }
func (pathsDB) BlockMeta(string, int64) (BlockMeta, bool, error) { return BlockMeta{}, false, nil }

// The request file goes to whichever side takes it first: the supervisor
// claiming it, or gnosupervisor restore withdrawing it.
func TestRestoreRequestClaim(t *testing.T) {
	data := t.TempDir()
	c := &Config{DataDir: data}
	at := time.Now().UTC()
	require.NoError(t, WriteRestoreRequest(data, RestoreRequest{At: at}))
	req, err := c.readRestoreRequest()
	require.NoError(t, err)
	require.NotNil(t, req, "reading leaves the request in place")
	got, err := c.claimRestoreRequest(at.Add(time.Second))
	require.NoError(t, err)
	assert.False(t, got, "another request: put back")
	assert.FileExists(t, filepath.Join(data, RestoreRequestFile))
	got, err = c.claimRestoreRequest(at)
	require.NoError(t, err)
	assert.True(t, got)
	gone, err := WithdrawRestoreRequest(data, at)
	require.NoError(t, err)
	assert.False(t, gone, "claimed: not withdrawn")

	require.NoError(t, WriteRestoreRequest(data, RestoreRequest{At: at}))
	gone, err = WithdrawRestoreRequest(data, at)
	require.NoError(t, err)
	assert.True(t, gone)
	got, err = c.claimRestoreRequest(at)
	require.NoError(t, err)
	assert.False(t, got, "withdrawn: not claimed")
}
