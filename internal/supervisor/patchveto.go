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

// PatchVetoFile, in the data directory, is the operator's veto of rolling
// patches (gnosupervisor patch-veto). Like the hold it is a file, not a
// record of the state file, so that it can be set beside a running
// supervisor, which reads it before every patch restart.
const PatchVetoFile = "gnosupervisor.patch-veto"

// PatchVeto is the content of PatchVetoFile. An empty Version vetoes every
// patch; otherwise only the patch to that release.
type PatchVeto struct {
	Version string    `json:"version,omitempty"`
	Reason  string    `json:"reason,omitempty"`
	At      time.Time `json:"at"`
}

// Vetoes reports whether v forbids a patch to version.
func (v *PatchVeto) Vetoes(version string) bool {
	return v != nil && (v.Version == "" || v.Version == version)
}

func (v PatchVeto) check() error {
	if v.Version != "" {
		if c, ok := upgrades.ParseVersion(v.Version); !ok || c != v.Version {
			return fmt.Errorf("version %q is not a release tag (vX.Y.Z)", v.Version)
		}
	}
	if len(v.Reason) > MaxHoldReason {
		return fmt.Errorf("the reason is longer than %d bytes", MaxHoldReason)
	}
	return nil
}

// WritePatchVeto records v, replacing a veto already there. It takes no
// lock. A directory no supervisor ran on (no LockFile) is refused: a veto
// there would veto nothing.
func WritePatchVeto(dataDir string, v PatchVeto) error {
	if _, err := os.Lstat(filepath.Join(dataDir, LockFile)); err != nil {
		return fmt.Errorf("%s is not a supervisor's data directory (no %s): %w", dataDir, LockFile, err)
	}
	if err := v.check(); err != nil {
		return err
	}
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(dataDir, "."+PatchVetoFile+"-*") // mode 0600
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
	if err := os.Rename(tmp, filepath.Join(dataDir, PatchVetoFile)); err != nil {
		return err
	}
	return syncDir(dataDir)
}

// ReadPatchVeto returns the operator's veto, or nil when there is none. A
// veto file that cannot be read or parsed vetoes every patch (fail closed):
// the veto returned is then empty, and the error says what is wrong.
func ReadPatchVeto(dataDir string) (*PatchVeto, error) {
	path := filepath.Join(dataDir, PatchVetoFile)
	if _, err := os.Lstat(path); errors.Is(err, os.ErrNotExist) {
		return nil, nil
	} else if err != nil {
		return &PatchVeto{}, err
	}
	b, err := readOperatorFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil // lifted meanwhile
	}
	if err != nil {
		return &PatchVeto{}, err
	}
	var v PatchVeto
	if err := json.Unmarshal(b, &v); err != nil {
		return &PatchVeto{}, fmt.Errorf("%s: %w", path, err)
	}
	// A veto written by hand for a version that is not a release tag
	// would match no patch: the operator meant to stop one.
	if err := v.check(); err != nil {
		return &PatchVeto{}, fmt.Errorf("%s: %w", path, err)
	}
	return &v, nil
}

// RemovePatchVeto lifts the operator's veto. It reports whether there was
// one.
func RemovePatchVeto(dataDir string) (bool, error) {
	err := os.Remove(filepath.Join(dataDir, PatchVetoFile))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, syncDir(dataDir)
}
