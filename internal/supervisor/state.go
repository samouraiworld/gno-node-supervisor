package supervisor

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/gnolang/gno/gno.land/pkg/upgrades"
)

// StateFile is the supervisor's record of what it decided, in the data
// directory: the live switches it made (the ledger records a halt only after
// it), the halt it prepares for, a switch in progress, and a stop only the
// operator can lift. It is written atomically before every action, so a
// restarted supervisor resumes from it and never from its own memory.
const StateFile = "gnosupervisor.state"

const stateSchema = 1

// State is the content of StateFile.
type State struct {
	Schema int `json:"schema"`
	// Switches are the live halts this supervisor crossed, in height order:
	// from block Height+1 on, Version runs, pulled from Image at Digest.
	Switches []Switch `json:"switches,omitempty"`
	// Pending is the next halt the chain scheduled, as last read from its
	// params, and the release prepared for it.
	Pending *Pending `json:"pending,omitempty"`
	// Switching is set from the moment the old node is stopped until the new
	// one runs: a supervisor that finds it resumes the switch.
	Switching *Switch `json:"switching,omitempty"`
	// Stopped is a stop only the operator lifts (gnosupervisor resume, or
	// gnosupervisor switch in prepare-only mode). It survives restarts.
	Stopped *Stop `json:"stopped,omitempty"`
	// Heal is the restart budget and a heal stop. It is kept here so that
	// a supervisor that crash-loops does not reset it (spec 4.5).
	Heal *HealState `json:"heal,omitempty"`
	// Restoring is a snapshot restore in progress (spec 4.3 step 2): a
	// restarted supervisor finishes it or undoes it from here.
	Restoring *Restore `json:"restoring,omitempty"`
	// LastRestore is how the last restore ended, for gnosupervisor restore
	// and status.
	LastRestore *RestoreResult `json:"last_restore,omitempty"`
	// Patch is the rolling patch the supervisor tracks (see PatchState).
	Patch *PatchState `json:"patch,omitempty"`
	// Source is the remote ledger last fetched, for status and the alerts.
	Source *PatchSource `json:"patch_source,omitempty"`
	// ExternalSigner is set once the node started with an external signer
	// in its config (tmkms_listener or remote_signer). A validator that
	// switches automatically refuses to start a new release once its config
	// no longer names one. gnosupervisor resume, after that refusal, clears
	// it.
	ExternalSigner bool `json:"external_signer,omitempty"`
	// LastStarted is the release the supervisor last started gnoland on
	// and that ran: it committed two blocks (live.ran). A start that failed
	// before leaves it as it was. A start of another release is a new
	// release, whose signer settings are checked. Empty, in a state file
	// written before it: the first start is not checked, and names it.
	LastStarted string `json:"last_started,omitempty"`
}

// PatchState is the rolling patch the supervisor tracks: the candidate
// release it found in the remote ledger, and how far it got. It is kept
// here so that the delay and the daily limit survive a restart of the
// supervisor. The soak is not: a restarted validator waits for its sentries
// for the whole --patch-soak again, the safe side.
type PatchState struct {
	// Version and Digest name the candidate; RangeVersion is the release
	// of the ledger range it patches, From the one the node runs.
	Version      string `json:"version,omitempty"`
	Digest       string `json:"digest,omitempty"`
	RangeVersion string `json:"range_version,omitempty"`
	From         string `json:"from,omitempty"`
	// SeenAt is when the candidate was first seen: the delay counts from it.
	SeenAt time.Time `json:"seen_at,omitzero"`
	// Ready is set once the artifact is in the cache, verified.
	Ready bool `json:"ready,omitempty"`
	// Applying is set from the moment the node is stopped for the patch
	// until it runs the new release; ApplyHeight is the height it stopped at.
	Applying    bool      `json:"applying,omitempty"`
	ApplyHeight int64     `json:"apply_height,omitempty"`
	AppliedAt   time.Time `json:"applied_at,omitzero"`
	// Refused lists the versions of the rolling patches refused on this
	// node (Plan.SetRefused passes over them); Withdrawn is the version the
	// remote ledger no longer offers. Both stay until gnosupervisor resume
	// --patch.
	Refused   []string `json:"refused,omitempty"`
	Withdrawn string   `json:"withdrawn,omitempty"`
	// LastRestart is when the node was last restarted for a patch. It is
	// kept when a new candidate replaces the record: at most one patch
	// restart in 24 h, across restarts of the supervisor.
	LastRestart time.Time `json:"last_restart,omitzero"`
}

// PatchSource is the remote ledger and the outcome of the last fetches.
type PatchSource struct {
	URL        string    `json:"url"`
	LastOK     time.Time `json:"last_ok,omitzero"`
	LastTry    time.Time `json:"last_try,omitzero"`
	LastResult string    `json:"last_result,omitempty"`
}

// Restore steps, in order. Before RestoreSwap the node's data is untouched;
// the rename of the unpacked snapshot over db/ is the commit point, after
// which a restore is confirmed or rolled back, never dropped.
const (
	RestoreDownload = "download" // fetching and verifying the snapshot
	RestoreExtract  = "extract"  // unpacking it beside db/
	RestoreCheck    = "check"    // offline checks, the node still runs
	RestoreSwap     = "swap"     // the node stopped: db/ and the WAL moved aside, the snapshot moved in
	RestoreConfirm  = "confirm"  // the node runs on the snapshot: waiting for it to catch up
	RestoreRollback = "rollback" // the snapshot did not catch up: putting the old db back
)

// Restore is a snapshot restore in progress.
type Restore struct {
	Step string `json:"step"`
	// Snapshot is the file restored, Height the height the source announced
	// for it, SHA256 its checksum.
	Snapshot string `json:"snapshot"`
	Height   int64  `json:"height"`
	SHA256   string `json:"sha256"`
	// Operator: asked for by gnosupervisor restore, not by heal.
	Operator bool `json:"operator,omitempty"`
	// Condition is the heal condition the restore was started for.
	Condition string `json:"condition,omitempty"`
	// PrevHeight is the node's committed height when the restore started.
	PrevHeight int64 `json:"prev_height"`
	// Backup is the suffix of the directories db/ and the WAL were moved
	// to (".bak-<time>"), set before they are moved.
	Backup string `json:"backup,omitempty"`
	// WALMoved: the node had a WAL directory, moved aside with db/.
	WALMoved  bool      `json:"wal_moved,omitempty"`
	StartedAt time.Time `json:"started_at"`
	SwappedAt time.Time `json:"swapped_at,omitzero"`
}

// HealState is what heal keeps across restarts of the supervisor.
type HealState struct {
	// MaxRestarts and Window are the budget the last run was given, so
	// that gnosupervisor status can tell what is left.
	MaxRestarts   int   `json:"max_restarts,omitempty"`
	WindowSeconds int64 `json:"window_seconds,omitempty"`
	// Restarts are the restarts made, by heal or after a crash, inside the
	// budget's window.
	Restarts []Restart `json:"restarts,omitempty"`
	// Exhausted is set when heal wanted a restart the budget did not
	// allow: heal stops acting (the node is left running, live halts are
	// still followed) until gnosupervisor resume.
	Exhausted *Stop `json:"exhausted,omitempty"`
	// Restores are the automatic snapshot restores started inside the
	// restore budget's window (max_restores_per_day).
	Restores []time.Time `json:"restores,omitempty"`
}

// Restart is one restart counted against the budget.
type Restart struct {
	At     time.Time `json:"at"`
	Reason string    `json:"reason"`
	Height int64     `json:"height"`
}

// RestartTimes returns the times of the restarts recorded.
func (h *HealState) RestartTimes() []time.Time {
	if h == nil {
		return nil
	}
	at := make([]time.Time, len(h.Restarts))
	for i, r := range h.Restarts {
		at[i] = r.At
	}
	return at
}

// Switch is a live halt crossed, or being crossed.
type Switch struct {
	Height  int64     `json:"height"`
	From    string    `json:"from,omitempty"`
	Version string    `json:"version"`
	Image   string    `json:"image"`
	Digest  string    `json:"digest"`
	At      time.Time `json:"at"`
	// Init marks a record of gnosupervisor init: the release the node ran
	// at Height, which need not be a halt.
	Init bool `json:"init,omitempty"`
}

// Pending is a halt the chain's params schedule.
type Pending struct {
	Height int64  `json:"height"`
	Floor  string `json:"floor"`
	// The release source A resolved for Floor, once resolved and verified.
	Version string `json:"version,omitempty"`
	Image   string `json:"image,omitempty"`
	Digest  string `json:"digest,omitempty"`
	// Ready is set once the artifact is in the cache, verified.
	Ready bool `json:"ready,omitempty"`
	// Confirmed is set once the node is known to have halted at Height:
	// it exited with code 2 there, or it sat idle there while the params,
	// read again, still scheduled the halt. Only a confirmed (or approved)
	// halt is crossed.
	Confirmed bool `json:"confirmed,omitempty"`
	// Approved is set by gnosupervisor switch: in prepare-only mode, or
	// after a halt-state-unknown stop.
	Approved bool      `json:"approved,omitempty"`
	SeenAt   time.Time `json:"seen_at"`
	// WaitSince is when a validator started to wait at this halt for the
	// nodes of --switch-after: --switch-wait counts from it, across
	// restarts of the supervisor.
	WaitSince time.Time `json:"wait_since,omitzero"`
}

// Stop reasons.
const (
	StopHaltReadyManual = "halt-ready-manual"  // prepare-only: the operator switches
	StopHaltNotReady    = "halt-not-ready"     // at the halt without a verified release
	StopHaltUnknown     = "halt-state-unknown" // stopped at the halt, which could not be confirmed
	StopSwitchFailed    = "switch-failed"
	// StopSwitchRefusedKeyFile: a validator that switches automatically has
	// an external signer and a local key file; a release that ignored the
	// external signer setting would sign with that file.
	StopSwitchRefusedKeyFile = "switch-refused-key-file"
	// StopSwitchRefusedSigner: a validator that switches automatically ran
	// with an external signer and its config no longer names one.
	StopSwitchRefusedSigner = "switch-refused-signer"
	// StopCrashLoop: with heal on, gnoland kept exiting beyond the restart
	// budget.
	StopCrashLoop = "crash-loop"
	// HealExhausted is the reason of HealState.Exhausted.
	HealExhausted = "heal-exhausted"
)

// Stop is a sticky stop.
type Stop struct {
	Reason string    `json:"reason"`
	Height int64     `json:"height"`
	Detail string    `json:"detail"`
	At     time.Time `json:"at"`
}

// ErrStopped is returned when the state file holds a stop only the operator
// can lift. The command exits with a distinct code for it.
var ErrStopped = errors.New("stopped until the operator acts")

// LoadState reads the state file of dataDir, or a fresh State if there is
// none. A state file that is not the supervisor's own (another owner, or
// writable by others) is refused: it decides which binary runs.
func LoadState(dataDir string) (*State, error) {
	path := filepath.Join(dataDir, StateFile)
	// Checked before it is read; the data directory itself is private
	// (Lock), so no one else can swap the file in between.
	if err := checkPrivateFile(path); errors.Is(err, os.ErrNotExist) {
		return &State{Schema: stateSchema}, nil
	} else if err != nil {
		return nil, fmt.Errorf("state file: %w", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var st State
	if err := json.Unmarshal(data, &st); err != nil {
		return nil, fmt.Errorf("decode %s: %w", path, err)
	}
	if st.Schema != stateSchema {
		return nil, fmt.Errorf("%s has schema %d; this supervisor reads %d", path, st.Schema, stateSchema)
	}
	for i := 1; i < len(st.Switches); i++ {
		if st.Switches[i].Height <= st.Switches[i-1].Height {
			return nil, fmt.Errorf("%s: switches are not in height order", path)
		}
	}
	return &st, nil
}

// checkVersions refuses a state file that records a downgrade: every
// switch, the one in progress included, runs a release tag above the one it
// switched from and above the switch before it. The supervisor never writes
// such a record; a file edited by hand or restored from elsewhere could.
// Run checks it before it acts on the file; the operator commands do not,
// so that gnosupervisor status still shows such a file.
func (st *State) checkVersions() error {
	check := func(what string, sw Switch, prev string) error {
		if v, ok := upgrades.ParseVersion(sw.Version); !ok || v != sw.Version {
			return fmt.Errorf("%s at %d: %q is not a release tag", what, sw.Height, sw.Version)
		}
		for _, below := range []string{sw.From, prev} {
			if below != "" && !versionAbove(sw.Version, below) {
				return fmt.Errorf("%s at %d: %s is not above %s (no downgrade)", what, sw.Height, sw.Version, below)
			}
		}
		return nil
	}
	prev := ""
	for _, sw := range st.Switches {
		if err := check("switch", sw, prev); err != nil {
			return err
		}
		prev = sw.Version
	}
	if st.Switching != nil {
		if err := check("switch in progress", *st.Switching, prev); err != nil {
			return err
		}
	}
	if p := st.Patch; p != nil && p.Version != "" {
		if v, ok := upgrades.ParseVersion(p.Version); !ok || v != p.Version {
			return fmt.Errorf("patch: %q is not a release tag", p.Version)
		}
	}
	return nil
}

// Save writes the state durably: a new file, synced, renamed over the old
// one, and the directory synced.
func (st *State) Save(dataDir string) error {
	st.Schema = stateSchema
	data, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return err
	}
	path := filepath.Join(dataDir, StateFile)
	if err := writeFileSyncMode(path+".tmp", append(data, '\n'), 0o600); err != nil {
		return err
	}
	if err := os.Rename(path+".tmp", path); err != nil {
		return err
	}
	return syncDir(dataDir)
}

// SwitchFor returns the last live switch at or below height: the release
// that runs block height+1 and above, until the next switch.
func (st *State) SwitchFor(height int64) (Switch, bool) {
	for i := len(st.Switches) - 1; i >= 0; i-- {
		if st.Switches[i].Height <= height {
			return st.Switches[i], true
		}
	}
	return Switch{}, false
}

// LastSwitch is the highest live switch recorded, if any.
func (st *State) LastSwitch() (Switch, bool) {
	if len(st.Switches) == 0 {
		return Switch{}, false
	}
	return st.Switches[len(st.Switches)-1], true
}
