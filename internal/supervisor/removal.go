package supervisor

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// PlannedRemovalFile, in the data directory, is the operator's planned
// removal of the node's key from the validator set (gnosupervisor
// plan-removal): a re-key, or a validator taken out of the set on
// purpose. Until it expires, a key out of the set is logged, not alerted
// (validator-not-in-set). Like the hold, it is a file beside the state
// file, so that it can be set beside a running supervisor.
const PlannedRemovalFile = "gnosupervisor.planned-removal"

// MaxPlannedRemoval bounds a planned removal: a grace with no end would
// hide a key that left the set by mistake for good.
const MaxPlannedRemoval = 30 * 24 * time.Hour

// maxPlannedRemovalFile bounds PlannedRemovalFile, read at every poll.
const maxPlannedRemovalFile = 4 << 10

// plannedRemovalSkew is the clock difference allowed between the host
// that wrote a planned removal and the supervisor.
const plannedRemovalSkew = 5 * time.Minute

// PlannedRemoval is the content of PlannedRemovalFile.
type PlannedRemoval struct {
	Reason string    `json:"reason,omitempty"`
	At     time.Time `json:"at"`
	Until  time.Time `json:"until"`
}

func (p PlannedRemoval) check() error {
	switch {
	case len(p.Reason) > MaxHoldReason:
		return fmt.Errorf("the reason is longer than %d bytes", MaxHoldReason)
	case p.Until.IsZero():
		return errors.New("no until time")
	case !p.Until.After(p.At):
		return errors.New("the until time must come after the time it was set")
	case p.Until.Sub(p.At) > MaxPlannedRemoval:
		return fmt.Errorf("a planned removal lasts at most %v", MaxPlannedRemoval)
	}
	return nil
}

// checkNow checks p against the clock: set in the past, ending at most
// MaxPlannedRemoval from now. A time the file gives is no bound: a file
// set in 2099 would give a grace until then.
func (p PlannedRemoval) checkNow(now time.Time) error {
	switch {
	case p.At.After(now.Add(plannedRemovalSkew)):
		return errors.New("it was set in the future: check the clocks")
	case p.Until.Sub(now) > MaxPlannedRemoval+plannedRemovalSkew:
		return fmt.Errorf("a planned removal ends at most %v from now", MaxPlannedRemoval)
	}
	return nil
}

// WritePlannedRemoval records p, replacing a planned removal already
// there: a grace can be extended or shortened.
func WritePlannedRemoval(dataDir string, p PlannedRemoval) error {
	if err := p.check(); err != nil {
		return err
	}
	b, err := json.Marshal(p)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(dataDir, "."+PlannedRemovalFile+"-*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer os.Remove(tmp) // gone once renamed
	// Readable by all: it holds no secret, and a supervisor that is not
	// root reads a file root wrote (sudo gnosupervisor plan-removal).
	err = f.Chmod(0o644)
	if err == nil {
		_, err = f.Write(b)
	}
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(dataDir, PlannedRemovalFile)); err != nil {
		return err
	}
	return syncDir(dataDir)
}

// ReadPlannedRemoval returns the operator's planned removal, expired or
// not, or nil when there is none. A file that cannot be read, parsed or
// trusted (see readOperatorFile), set in the future or ending more than
// MaxPlannedRemoval from now is an error: it gives no grace.
func ReadPlannedRemoval(dataDir string) (*PlannedRemoval, error) {
	path := filepath.Join(dataDir, PlannedRemovalFile)
	b, err := readOperatorFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if len(b) > maxPlannedRemovalFile {
		return nil, fmt.Errorf("%s is larger than %d bytes", path, maxPlannedRemovalFile)
	}
	var p PlannedRemoval
	if err := json.Unmarshal(b, &p); err != nil {
		return nil, fmt.Errorf("%s is invalid: %w", path, err)
	}
	if err := p.check(); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if err := p.checkNow(time.Now()); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return &p, nil
}

// RemovePlannedRemoval cancels the planned removal. It reports whether
// there was one.
func RemovePlannedRemoval(dataDir string) (bool, error) {
	err := os.Remove(filepath.Join(dataDir, PlannedRemovalFile))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, syncDir(dataDir)
}
