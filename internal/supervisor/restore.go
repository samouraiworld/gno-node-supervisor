package supervisor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/samouraiworld/gno-node-supervisor/internal/heal"
	"github.com/samouraiworld/gno-node-supervisor/internal/snapshot"
)

// Snapshots is where a restore takes its snapshot from (snapshot.Source).
type Snapshots interface {
	Latest(ctx context.Context, chainID string) (snapshot.Entry, error)
	Fetch(ctx context.Context, e snapshot.Entry, dir string) (string, error)
	String() string
}

// NodeDB is the node's data a restore reads offline and replaces (Node).
type NodeDB interface {
	DBDir() string
	WALDir() string
	// KeepPaths are the node's files a restore must never move.
	KeepPaths() []string
	DBHeight(dir string) (int64, string, error)
	BlockMeta(dir string, h int64) (BlockMeta, bool, error)
}

// RestoreConfig is the snapshot restore's part of Config (spec 4.3 step 2,
// 4.4, 4.5). With a nil Source or DB no restore is made, by heal or by the
// operator.
type RestoreConfig struct {
	Source Snapshots
	DB     NodeDB
	// Auto lets heal restore a sentry that is still behind-stuck After a
	// restart at the same height (snapshot.restore; off by default on every
	// role). A validator is never restored automatically: heal proposes it
	// (heal-restore-proposed) and the operator runs gnosupervisor restore.
	Auto  bool
	After time.Duration
	// MaxPerDay bounds the automatic restores in any 24 hours.
	MaxPerDay int
	// ConfirmAfter is how long the restored node has to catch up.
	ConfirmAfter time.Duration
	// MinFree is kept free on the volumes of the data directory and db/.
	MinFree uint64
	// MaxRegression: a snapshot this many blocks below the node's committed
	// height, or more, is refused.
	MaxRegression int64
	// BackupsKeep is how many moved-aside db/ (and WAL) directories are kept
	// once a restore is confirmed.
	BackupsKeep int
	// ExpandRatio estimates the unpacked size of a snapshot from its
	// archive's size, which is all a source announces.
	ExpandRatio float64
}

func (r RestoreConfig) enabled() bool { return r.Source != nil && r.DB != nil }

// restoreWindow is the window of MaxPerDay.
const restoreWindow = 24 * time.Hour

// RestoreRequestFile, in the data directory, is gnosupervisor restore's
// request to the running supervisor.
const RestoreRequestFile = "gnosupervisor.restore"

// RestoreRequest is the content of RestoreRequestFile.
type RestoreRequest struct {
	// ForceNetworkStall restores even when the trusted peers are at the
	// node's height (Lours, 2026-11-30: --force-network-stall).
	ForceNetworkStall bool      `json:"force_network_stall,omitempty"`
	At                time.Time `json:"at"`
}

// stagingDir, in the data directory, receives the downloaded snapshot.
const stagingDir = "gnosupervisor-snapshot"

// Results of a restore, in State.LastRestore and the metrics.
const (
	RestoreDone       = "done"
	RestoreRefused    = "refused"
	RestoreFailed     = "failed"
	RestoreRolledBack = "rolled-back"
)

// RestoreResult is how the last restore ended.
type RestoreResult struct {
	Result   string    `json:"result"`
	Snapshot string    `json:"snapshot,omitempty"`
	Height   int64     `json:"height,omitempty"`
	Operator bool      `json:"operator,omitempty"`
	Detail   string    `json:"detail"`
	At       time.Time `json:"at"`
}

func (c *Config) newDBDir() string   { return c.Restore.DB.DBDir() + ".new" }
func (c *Config) stagingDir() string { return filepath.Join(c.DataDir, stagingDir) }

// CheckRestorePaths refuses a node whose restore could move or remove
// something else than its db and WAL: every path a restore renames or
// removes (db/, the WAL directory, <db>.new, their backups, the download
// directory) must stay clear of the data directory itself, secrets/,
// config/, the node's key and signer files wherever its config puts them,
// and the supervisor's own files, and of each other. Paths are compared
// with their symlinks resolved, and the directories that hold db/ and the
// WAL must be private, as the data directory is.
func CheckRestorePaths(dataDir string, db NodeDB) error {
	data, err := resolve(dataDir)
	if err != nil {
		return err
	}
	keep := []string{data, filepath.Join(data, "secrets"), filepath.Join(data, "config"),
		filepath.Join(data, StateFile), filepath.Join(data, LockFile), filepath.Join(data, RestoreRequestFile),
		filepath.Join(data, HaltMarkerFile), filepath.Join(data, HoldFile)}
	for _, k := range db.KeepPaths() {
		r, err := resolve(k)
		if err != nil {
			return err
		}
		keep = append(keep, r)
	}
	moved := map[string]string{}
	for name, p := range map[string]string{"db": db.DBDir(), "WAL": db.WALDir()} {
		if !filepath.IsAbs(p) {
			return fmt.Errorf("restore: the %s directory %s is not absolute", name, p)
		}
		r, err := resolve(p)
		if err != nil {
			return err
		}
		if r == "/" || filepath.Dir(r) == r {
			return fmt.Errorf("restore: the %s directory %s cannot be moved", name, p)
		}
		// A fresh node has no WAL directory yet (gnoland makes it): the
		// nearest existing ancestor is the one checked.
		parent := filepath.Dir(r)
		for !exists(parent) && filepath.Dir(parent) != parent {
			parent = filepath.Dir(parent)
		}
		if err := checkPrivateDir(parent); err != nil {
			return fmt.Errorf("restore: the directory holding %s: %w", p, err)
		}
		moved[name] = r
		moved[name+" backup"] = r + ".bak-"
	}
	moved["unpacked snapshot"] = moved["db"] + ".new"
	moved["download"] = filepath.Join(data, stagingDir)
	// Nothing is moved inside secrets/ or config/ either, even a directory
	// a symlink placed there.
	trees := []string{filepath.Join(data, "secrets"), filepath.Join(data, "config")}
	for name, m := range moved {
		for _, t := range trees {
			if within(m, t) {
				return fmt.Errorf("restore: the %s (%s) is inside %s", name, m, t)
			}
		}
		for _, k := range keep {
			if k == m || within(k, m) || strings.HasPrefix(k, m) && strings.HasSuffix(name, "backup") {
				return fmt.Errorf("restore: moving or removing the %s (%s) would touch %s", name, m, k)
			}
		}
		for other, o := range moved {
			if other != name && (o == m || within(o, m)) {
				return fmt.Errorf("restore: the %s (%s) and the %s (%s) overlap", name, m, other, o)
			}
		}
	}
	return nil
}

// resolve returns p with the symlinks of its existing part resolved: a path
// that does not exist yet is resolved through its parents.
func resolve(p string) (string, error) {
	abs, err := filepath.Abs(p)
	if err != nil {
		return "", err
	}
	var rest []string
	for cur := abs; ; cur = filepath.Dir(cur) {
		r, err := filepath.EvalSymlinks(cur)
		if err == nil {
			for i := len(rest) - 1; i >= 0; i-- {
				r = filepath.Join(r, rest[i])
			}
			return r, nil
		}
		if !errors.Is(err, os.ErrNotExist) || filepath.Dir(cur) == cur {
			return "", err
		}
		rest = append(rest, filepath.Base(cur))
	}
}

// within reports whether p is strictly under dir.
func within(p, dir string) bool {
	rel, err := filepath.Rel(dir, p)
	return err == nil && rel != "." && !strings.HasPrefix(rel, "..")
}

func (l *live) restoring() *Restore {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.st.Restoring == nil {
		return nil
	}
	r := *l.st.Restoring
	return &r
}

func (l *live) restoreTimes() []time.Time {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.st.Heal == nil {
		return nil
	}
	return slices.Clone(l.st.Heal.Restores)
}

func (c *Config) restoreBudget() heal.Budget {
	return heal.Budget{Max: c.Restore.MaxPerDay, Window: restoreWindow}
}

// restartAt is the last heal restart made for cond at the committed height
// h: the node has committed nothing since.
func (l *live) restartAt(cond string, h int64) (time.Time, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.st.Heal == nil {
		return time.Time{}, false
	}
	for i := len(l.st.Heal.Restarts) - 1; i >= 0; i-- {
		r := l.st.Heal.Restarts[i]
		if r.Reason == cond && r.Height == h {
			return r.At, true
		}
	}
	return time.Time{}, false
}

var errRestoreBudget = errors.New("the restore budget is spent")

// beginRestore records the restore in the state file before anything is
// fetched; an automatic one is counted against the budget, under the same
// lock. It refuses while a halt is pending, a switch is in progress or a
// restore runs already.
func (l *live) beginRestore(r Restore) error {
	c := l.c
	now := time.Now().UTC()
	b := c.restoreBudget()
	var refused error
	left := 0
	err := l.update(func(st *State) bool {
		switch {
		case st.Restoring != nil:
			refused = errors.New("a restore is in progress already")
			return false
		case st.Pending != nil || st.Switching != nil:
			refused = errors.New("a halt is pending or a switch is in progress")
			return false
		}
		if !r.Operator {
			if st.Heal == nil {
				st.Heal = &HealState{}
			}
			kept := b.InWindow(st.Heal.Restores, now)
			if len(kept) >= b.Max {
				refused = errRestoreBudget
				return false
			}
			st.Heal.Restores = append(kept, now)
			left = b.Max - len(st.Heal.Restores)
		}
		r.StartedAt = now
		st.Restoring = &r
		return true
	})
	switch {
	case err != nil:
		return err
	case refused != nil:
		if errors.Is(refused, errRestoreBudget) {
			c.Metrics.RestoreBudgetLeft(0)
		}
		return refused
	}
	if !r.Operator {
		c.Metrics.RestoreBudgetLeft(left)
	}
	c.Metrics.RestoreStep(r.Step)
	return nil
}

// restoreStep moves the restore in progress to step.
func (l *live) restoreStep(step string, edit func(*Restore)) error {
	err := l.update(func(st *State) bool {
		if st.Restoring == nil {
			return false
		}
		st.Restoring.Step = step
		if edit != nil {
			edit(st.Restoring)
		}
		return true
	})
	if err == nil {
		l.c.Metrics.RestoreStep(step)
	}
	return err
}

// endRestore ends the restore in progress: it removes what the restore
// left beside the node's data (the unpacked snapshot and the download;
// never db/, the WAL or their backups), records the result and alerts.
func (l *live) endRestore(result, detail string) error {
	c := l.c
	r := l.restoring()
	res := RestoreResult{Result: result, Detail: detail, At: time.Now().UTC()}
	if r != nil {
		res.Snapshot, res.Height, res.Operator = r.Snapshot, r.Height, r.Operator
	}
	// In step swap, <db>.new goes only once the end is saved: a recorded
	// swap without its <db>.new reads as committed. Elsewhere the leftovers
	// go first, freeing their space even if the save fails.
	inSwap := r != nil && r.Step == RestoreSwap
	keepNew := r != nil && r.Step == RestoreConfirm
	errs := []error{os.RemoveAll(c.stagingDir())}
	if !inSwap && !keepNew {
		errs = append(errs, os.RemoveAll(c.newDBDir()))
	}
	saveErr := l.update(func(st *State) bool {
		st.Restoring = nil
		st.LastRestore = &res
		l.confirming = confirmation{}
		return true
	})
	errs = append(errs, saveErr)
	if inSwap && saveErr == nil {
		errs = append(errs, os.RemoveAll(c.newDBDir()))
	}
	c.Metrics.RestoreStep("")
	c.Metrics.RestoreEnded(result)
	args := []any{"snapshot", res.Snapshot, "snapshot_height", res.Height, "operator", res.Operator, "detail", detail}
	switch result {
	case RestoreDone:
		c.alert("heal-restore-done", args...)
	case RestoreRefused:
		c.alert("heal-restore-refused", args...)
	case RestoreRolledBack:
		c.alert("heal-restore-rolled-back", args...)
	default:
		c.alert("heal-restore-failed", args...)
	}
	return errors.Join(errs...)
}

// refuseRestore records a restore refused before it started.
func (l *live) refuseRestore(operator bool, detail string) {
	res := RestoreResult{Result: RestoreRefused, Operator: operator, Detail: detail, At: time.Now().UTC()}
	if err := l.update(func(st *State) bool { st.LastRestore = &res; return true }); err != nil {
		l.c.Log.Error("could not record the refused restore", "err", err)
	}
	l.c.Metrics.RestoreEnded(RestoreRefused)
	l.c.alert("heal-restore-refused", "operator", operator, "detail", detail)
}

// restorePlan is a snapshot unpacked and checked beside db/, ready to be
// swapped in once the node is stopped.
type restorePlan struct {
	entry  snapshot.Entry
	height int64 // read offline from the unpacked snapshot
}

// precheckRestore runs the checks that need no download, before the
// restore is begun (and counted against the budget). It returns the
// unpacked size estimate.
func (c Config) precheckRestore(e snapshot.Entry, peersMax int64) (int64, error) {
	rc := c.Restore
	db := rc.DB
	if e.Height > peersMax {
		return 0, refusal("the snapshot's height %d is above the trusted peers' committed height %d", e.Height, peersMax)
	}
	// Free space (Lours, 2026-12-11): the archive, plus the larger of the
	// current db and ExpandRatio times the archive, plus MinFree.
	cur, err := snapshot.DirSize(db.DBDir())
	if err != nil {
		return 0, err
	}
	unpacked := max(cur, int64(float64(e.Size)*rc.ExpandRatio))
	parent := filepath.Dir(db.DBDir())
	same, err := snapshot.SameVolume(c.DataDir, parent)
	if err != nil {
		return 0, err
	}
	checks := map[string]uint64{c.DataDir: uint64(e.Size) + rc.MinFree, parent: uint64(unpacked) + rc.MinFree}
	if same {
		checks = map[string]uint64{c.DataDir: snapshot.Need(e.Size, cur, rc.ExpandRatio, rc.MinFree)}
	}
	for dir, need := range checks {
		free, err := snapshot.FreeBytes(dir)
		if err != nil {
			return 0, err
		}
		if free < need {
			return 0, refusal("%w on the volume of %s: %d bytes free, %d needed (snapshot %d bytes, unpacked estimate %d, %d kept free)",
				snapshot.ErrNoSpace, dir, free, need, e.Size, unpacked, rc.MinFree)
		}
	}
	return unpacked, nil
}

// prepareRestore runs the restore's steps that leave the node untouched
// while it runs: fetch and verify the snapshot, unpack it beside db/, read
// its height offline and check it. The restore must have been begun, after
// precheckRestore.
func (c Config) prepareRestore(ctx context.Context, l *live, e snapshot.Entry, peersMax, unpacked int64) (*restorePlan, error) {
	rc := c.Restore
	db := rc.DB
	parent := filepath.Dir(db.DBDir())
	if err := os.RemoveAll(c.stagingDir()); err != nil {
		return nil, err
	}
	if err := os.RemoveAll(c.newDBDir()); err != nil {
		return nil, err
	}
	if err := os.Mkdir(c.stagingDir(), 0o700); err != nil {
		return nil, err
	}
	c.Log.Info("restore: downloading the snapshot", "snapshot", e.Name(), "height", e.Height, "bytes", e.Size, "source", rc.Source.String())
	archive, err := rc.Source.Fetch(ctx, e, c.stagingDir())
	if err != nil {
		if errors.Is(err, snapshot.ErrChecksum) {
			return nil, refusal("%v", err)
		}
		return nil, err
	}
	c.alert("heal-restore-verified", "snapshot", e.Name(), "snapshot_height", e.Height, "sha256", e.SHA256)

	if err := l.restoreStep(RestoreExtract, nil); err != nil {
		return nil, err
	}
	err = snapshot.Extract(ctx, archive, c.newDBDir(), snapshot.Limits{
		MaxBytes: 2 * max(unpacked, 1<<30),
		Free:     func() (uint64, error) { return snapshot.FreeBytes(parent) },
		MinFree:  rc.MinFree,
	})
	if err != nil {
		return nil, refusal("unpack %s: %v", e.Name(), err)
	}
	if err := os.RemoveAll(c.stagingDir()); err != nil {
		return nil, err
	}

	if err := l.restoreStep(RestoreCheck, nil); err != nil {
		return nil, err
	}
	s, chain, err := db.DBHeight(c.newDBDir())
	switch {
	case err != nil:
		return nil, refusal("read the snapshot's height: %v", err)
	case chain != c.ChainID:
		return nil, refusal("the snapshot's state is for chain %q, the node is on %q", chain, c.ChainID)
	case s != e.Height:
		return nil, refusal("the snapshot holds height %d, the source announced %d", s, e.Height)
	case s > peersMax:
		return nil, refusal("the snapshot's height %d is above the trusted peers' committed height %d", s, peersMax)
	}
	// The release for the snapshot's height, and its startup gates: refused
	// now, the node still untouched, rather than after the swap (review
	// finding 8).
	leg, err := l.resolveLeg(s)
	if err != nil {
		return nil, refusal("no release for the snapshot's height %d: %v", s, err)
	}
	if _, err := c.Artifacts.Prepare(ctx, leg); err != nil {
		return nil, fmt.Errorf("prepare %s for the snapshot's height %d: %w", leg.Version, s, err)
	}
	return &restorePlan{entry: e, height: s}, nil
}

// refusedError marks a restore refused by a check: the node is untouched.
type refusedError struct{ msg string }

func (e refusedError) Error() string { return e.msg }

func refusal(format string, args ...any) error {
	return refusedError{msg: fmt.Errorf(format, args...).Error()}
}

func isRefusal(err error) bool {
	var r refusedError
	return errors.As(err, &r)
}

// lastHaltAt is the last halt at or below h: the ledger's, or a live switch
// the state file records.
func (l *live) lastHaltAt(h int64) int64 {
	var top int64
	if leg, err := l.c.Plan.Resolve(h + 1); err == nil && leg.Range.From > 1 {
		top = leg.Range.From - 1
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, sw := range l.st.Switches {
		if !sw.Init && sw.Height <= h {
			top = max(top, sw.Height)
		}
	}
	return top
}

// swapRestore runs the restore's steps that need the node stopped (spec
// 4.3 step 2.4-2.6): the checks against the old db, then the swap. A
// refusal ends the restore with the node's data untouched; an error leaves
// the state file in step swap, which the next start finishes or undoes.
func (l *live) swapRestore(p *restorePlan) error {
	c := l.c
	db := c.Restore.DB
	r := l.restoring()
	if r == nil {
		return errors.New("restore: no restore in progress")
	}
	prev, _, err := db.DBHeight(db.DBDir())
	if err != nil {
		// The db may be the reason for the restore: fall back on the height
		// its RPC reported, and the continuity check cannot be made.
		c.Log.Warn("restore: the node's db cannot be read; using the height its RPC reported", "err", err, "height", r.PrevHeight)
		prev = r.PrevHeight
	}
	if why := l.swapRefusal(p, prev, err == nil); why != "" {
		return l.endRestore(RestoreRefused, why)
	}
	suffix := ".bak-" + time.Now().UTC().Format(backupTime)
	walMoved := exists(db.WALDir())
	if err := l.restoreStep(RestoreSwap, func(r *Restore) { r.Backup, r.WALMoved = suffix, walMoved }); err != nil {
		return err
	}
	if err := c.swap(suffix); err != nil {
		if uerr := l.resumeSwap(); uerr != nil {
			return errors.Join(err, uerr)
		}
		if r := l.restoring(); r == nil || r.Step != RestoreConfirm {
			// Undone: the node starts again on its own db.
			c.Log.Error("restore: the swap failed and was undone", "err", err)
			return nil
		}
		// Failed after its commit point (syncing the last rename): the
		// node starts on the snapshot like any committed swap.
		c.Log.Error("restore: the swap's last sync failed after its commit point", "err", err)
		c.alert("heal-restore-swapped", "snapshot", p.entry.Name(), "snapshot_height", p.height, "prev_height", prev,
			"backup", db.DBDir()+suffix, "note", "the node starts on the snapshot; waiting for it to catch up")
		return nil
	}
	if err := l.restoreStep(RestoreConfirm, func(r *Restore) { r.SwappedAt = time.Now().UTC() }); err != nil {
		return err
	}
	c.alert("heal-restore-swapped", "snapshot", p.entry.Name(), "snapshot_height", p.height, "prev_height", prev,
		"backup", db.DBDir()+suffix, "note", "the node starts on the snapshot; waiting for it to catch up")
	return nil
}

// swapRefusal runs the checks made once the node is stopped, and returns
// why the restore is refused ("" when it may go on).
func (l *live) swapRefusal(p *restorePlan, prev int64, dbReadable bool) string {
	c := l.c
	db := c.Restore.DB
	s := p.height
	l.mu.Lock()
	pending := l.st.Pending != nil || l.st.Switching != nil
	l.mu.Unlock()
	if pending {
		return "a halt was recorded meanwhile"
	}
	if h := l.lastHaltAt(prev); s < h {
		return fmt.Sprintf("the snapshot's height %d is below the halt at %d the node had crossed", s, h)
	}
	if prev-s >= c.Restore.MaxRegression {
		return fmt.Sprintf("the snapshot's height %d is %d blocks below the node's %d (max %d)", s, prev-s, prev, c.Restore.MaxRegression)
	}
	// The snapshot must hold its own last block, and the block the
	// continuity check compares: one that omits them is refused.
	h := min(prev, s)
	for _, at := range []int64{s, h} {
		if _, ok, err := db.BlockMeta(c.newDBDir(), at); err != nil || !ok {
			return fmt.Sprintf("the snapshot's block store does not hold block %d (err: %v)", at, err)
		}
	}
	if !dbReadable {
		c.Log.Warn("restore: the node's db cannot be read; continuity not checked", "height", h)
		return ""
	}
	// Continuity (review finding 4): a block both hold must be the same
	// block, with the same validator set.
	old, okOld, err := db.BlockMeta(db.DBDir(), h)
	if err != nil || !okOld {
		c.Log.Warn("restore: the node's block store does not hold the block; continuity not checked", "err", err, "height", h)
		return ""
	}
	snap, _, err := db.BlockMeta(c.newDBDir(), h)
	if err != nil {
		return fmt.Sprintf("the snapshot's block store cannot be read at %d: %v", h, err)
	}
	if old != snap {
		return fmt.Sprintf("block %d differs between the node (hash %s, validators %s) and the snapshot (hash %s, validators %s)",
			h, old.Hash, old.ValidatorsHash, snap.Hash, snap.ValidatorsHash)
	}
	c.Log.Info("restore: continuity checked", "height", h, "hash", old.Hash)
	return ""
}

// swap moves db/ and the WAL aside, then the unpacked snapshot to db/. The
// last rename is the commit point (review finding 7).
func (c *Config) swap(suffix string) error {
	db := c.Restore.DB
	// Each rename is synced before the next, so that after a power loss
	// the directories hold a prefix of the sequence, which resumeSwap reads.
	for _, mv := range [][2]string{{db.DBDir(), db.DBDir() + suffix}, {db.WALDir(), db.WALDir() + suffix}, {c.newDBDir(), db.DBDir()}} {
		if err := os.Rename(mv[0], mv[1]); err != nil {
			if mv[0] != c.newDBDir() && errors.Is(err, os.ErrNotExist) {
				continue
			}
			return err
		}
		if err := syncParents(mv[0], mv[1]); err != nil {
			return err
		}
	}
	return nil
}

func syncParents(paths ...string) error {
	var errs []error
	for _, p := range paths {
		errs = append(errs, syncDir(filepath.Dir(p)))
	}
	return errors.Join(errs...)
}

func exists(p string) bool {
	_, err := os.Lstat(p)
	return err == nil
}

// resumeSwap finishes or undoes a swap that was cut short: before the
// commit point it puts db/ and the WAL back and ends the restore; after it,
// the restore goes on to its confirmation.
func (l *live) resumeSwap() error {
	c := l.c
	db := c.Restore.DB
	r := l.restoring()
	if r == nil || r.Step != RestoreSwap {
		return nil
	}
	if !exists(c.newDBDir()) {
		if !exists(db.DBDir()) {
			return fmt.Errorf("restore: neither %s nor %s exists; restore the node's db by hand", db.DBDir(), c.newDBDir())
		}
		return l.restoreStep(RestoreConfirm, func(r *Restore) { r.SwappedAt = time.Now().UTC() })
	}
	if r.Backup != "" {
		for _, d := range []string{db.DBDir(), db.WALDir()} {
			if !exists(d) && exists(d+r.Backup) {
				if err := os.Rename(d+r.Backup, d); err != nil {
					return err
				}
			}
		}
		if err := syncParents(db.DBDir(), db.WALDir()); err != nil {
			return err
		}
	}
	return l.endRestore(RestoreFailed, "the swap was interrupted before its commit point: the node's db is back in place")
}

// rollbackRestore puts back the db and WAL a confirmed-too-late restore
// moved aside (the restored ones are removed), then stops healing:
// heal-exhausted until gnosupervisor resume (spec 4.3 step 3).
func (l *live) rollbackRestore(why string) error {
	c := l.c
	db := c.Restore.DB
	r := l.restoring()
	if r == nil {
		return nil
	}
	if r.Step != RestoreRollback {
		// The first time: the backup of db/ must be there. On a resume it
		// may have been put back already.
		if r.Backup == "" || !exists(db.DBDir()+r.Backup) {
			return fmt.Errorf("restore: the backup of %s is gone; restore the node's db by hand, then gnosupervisor resume --drop-restore", db.DBDir())
		}
		if err := l.restoreStep(RestoreRollback, nil); err != nil {
			return err
		}
	}
	// The restored directories are the snapshot's db and the WAL the node
	// wrote on it: nothing else is removed.
	if bak := db.DBDir() + r.Backup; exists(bak) {
		if err := os.RemoveAll(db.DBDir()); err != nil {
			return err
		}
		if err := os.Rename(bak, db.DBDir()); err != nil {
			return err
		}
	}
	if bak := db.WALDir() + r.Backup; r.WALMoved && exists(bak) {
		if err := os.RemoveAll(db.WALDir()); err != nil {
			return err
		}
		if err := os.Rename(bak, db.WALDir()); err != nil {
			return err
		}
	} else if !r.WALMoved {
		// The node had no WAL before the swap: the one it wrote on the
		// snapshot goes.
		if err := os.RemoveAll(db.WALDir()); err != nil {
			return err
		}
	}
	if err := syncParents(db.DBDir(), db.WALDir()); err != nil {
		return err
	}
	now := time.Now().UTC()
	if err := l.update(func(st *State) bool {
		if st.Heal == nil {
			st.Heal = &HealState{}
		}
		if st.Heal.Exhausted == nil {
			st.Heal.Exhausted = &Stop{Reason: HealExhausted, Height: r.PrevHeight, At: now,
				Detail: "the restore of " + r.Snapshot + " was rolled back (" + why + "); heal stops until gnosupervisor resume"}
		}
		return true
	}); err != nil {
		return err
	}
	return l.endRestore(RestoreRolledBack, why)
}

// confirmRestore ends a restore whose node caught up, then removes the
// backups beyond BackupsKeep: only once the end is saved, so a crash in
// between never leaves a restore in confirm without its backup.
func (l *live) confirmRestore(height int64) error {
	c := l.c
	r := l.restoring()
	if r == nil {
		return nil
	}
	if err := l.endRestore(RestoreDone, fmt.Sprintf("the node caught up and committed block %d", height)); err != nil {
		return err
	}
	if err := c.pruneBackups(); err != nil {
		c.Log.Warn("restore: could not remove old backups", "err", err)
	}
	return nil
}

// pruneBackups keeps the BackupsKeep newest backups of db/ and of the WAL.
// Only the supervisor's own backups count: <dir>.bak-<UTC time>, exactly.
func (c *Config) pruneBackups() error {
	var errs []error
	for _, d := range []string{c.Restore.DB.DBDir(), c.Restore.DB.WALDir()} {
		entries, err := os.ReadDir(filepath.Dir(d))
		if err != nil {
			errs = append(errs, err)
			continue
		}
		prefix := filepath.Base(d) + ".bak-"
		var baks []string
		for _, e := range entries {
			ts, ok := strings.CutPrefix(e.Name(), prefix)
			if !ok || !e.IsDir() {
				continue
			}
			if _, err := time.Parse(backupTime, ts); err != nil {
				continue
			}
			baks = append(baks, filepath.Join(filepath.Dir(d), e.Name()))
		}
		slices.Sort(baks) // the suffix is a UTC time: names sort by age
		for len(baks) > c.Restore.BackupsKeep {
			c.Log.Info("restore: removing an old backup", "dir", baks[0])
			errs = append(errs, os.RemoveAll(baks[0]))
			baks = baks[1:]
		}
	}
	return errors.Join(errs...)
}

// backupTime is the time in a backup's suffix.
const backupTime = "20060102T150405Z"

// resumeRestore deals with a restore a previous run left (spec 4.3: before
// the commit point the snapshot is dropped and the old db starts; after it
// the restore goes on).
func (l *live) resumeRestore() error {
	r := l.restoring()
	c := l.c
	if r == nil {
		if c.Restore.DB != nil {
			// What a restore ended just before a crash could not remove.
			if err := errors.Join(os.RemoveAll(c.newDBDir()), os.RemoveAll(c.stagingDir())); err != nil {
				c.Log.Warn("restore: could not remove a past restore's leftovers", "err", err)
			}
		}
		return nil
	}
	preSwap := r.Step == RestoreDownload || r.Step == RestoreExtract || r.Step == RestoreCheck
	if !c.Restore.enabled() && preSwap && c.Restore.DB != nil {
		return l.endRestore(RestoreFailed, "the supervisor stopped in step "+r.Step+", before the swap: the node's db is untouched")
	}
	if !c.Restore.enabled() {
		return fmt.Errorf("the state file records a restore in step %s, but restores are not configured", r.Step)
	}
	c.Metrics.RestoreStep(r.Step)
	switch r.Step {
	case RestoreSwap:
		return l.resumeSwap()
	case RestoreConfirm:
		c.Log.Info("restore: resuming the confirmation", "snapshot", r.Snapshot, "height", r.Height)
		return nil
	case RestoreRollback:
		return l.rollbackRestore("resumed after a stop of the supervisor")
	}
	return l.endRestore(RestoreFailed, "the supervisor stopped in step "+r.Step+", before the swap: the node's db is untouched")
}

// readRestoreRequest reads the operator's request, if there is one, and
// leaves it in place: the supervisor claims it (claimRestoreRequest) before
// acting on it, and a request that waits stays withdrawable.
func (c *Config) readRestoreRequest() (*RestoreRequest, error) {
	p := filepath.Join(c.DataDir, RestoreRequestFile)
	b, err := os.ReadFile(p)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var req RestoreRequest
	if err := json.Unmarshal(b, &req); err != nil {
		_ = os.Remove(p) // unreadable: not read again every poll
		return nil, fmt.Errorf("%s: %w", RestoreRequestFile, err)
	}
	return &req, nil
}

// claimRestoreRequest takes the request made at at away from the CLI:
// either the supervisor claims it or gnosupervisor restore withdraws it,
// never both. It reports whether the supervisor got it.
func (c *Config) claimRestoreRequest(at time.Time) (bool, error) {
	return takeRestoreRequest(c.DataDir, "."+RestoreRequestFile+".claimed", at)
}

// takeRestoreRequest moves the request file aside with one rename, so only
// one taker gets it, and keeps it only if it is the request made at at:
// another request is put back unless a newer one replaced it meanwhile.
func takeRestoreRequest(dataDir, aside string, at time.Time) (bool, error) {
	p := filepath.Join(dataDir, RestoreRequestFile)
	aside = filepath.Join(dataDir, aside)
	if err := os.Rename(p, aside); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	defer os.Remove(aside)
	b, err := os.ReadFile(aside)
	if err != nil {
		return false, err
	}
	var req RestoreRequest
	if json.Unmarshal(b, &req) == nil && req.At.Equal(at) {
		return true, nil
	}
	if err := os.Link(aside, p); err != nil && !errors.Is(err, os.ErrExist) {
		return false, err
	}
	return false, nil
}

// WriteRestoreRequest is gnosupervisor restore's side: the request, written
// atomically, for the running supervisor to pick up.
func WriteRestoreRequest(dataDir string, req RestoreRequest) error {
	b, err := json.Marshal(req)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(dataDir, "."+RestoreRequestFile+"-*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer os.Remove(tmp) // gone once renamed
	_, err = f.Write(b)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(dataDir, RestoreRequestFile)); err != nil {
		return err
	}
	return syncDir(dataDir)
}

// WithdrawRestoreRequest removes the request made at at, if the supervisor
// has not claimed it: gnosupervisor restore leaving without a result does
// not leave its request behind. It reports whether it removed it; false
// when the supervisor claimed it first (it may run) or another request
// replaced it. A request waiting for a trusted peer is not claimed yet.
func WithdrawRestoreRequest(dataDir string, at time.Time) (bool, error) {
	return takeRestoreRequest(dataDir, "."+RestoreRequestFile+".withdrawn", at)
}
