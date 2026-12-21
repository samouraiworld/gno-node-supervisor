package supervisor

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/gnolang/gno/gno.land/pkg/upgrades"
)

// ErrNotApproved marks a release a live halt resolved that the operator's
// approved releases do not list: it is not pulled, its binary never runs,
// and the node is not switched to it.
var ErrNotApproved = errors.New("release not approved by the operator")

// maxOperatorFile bounds the approved releases file.
const maxOperatorFile = 1 << 20

var approvalDigest = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

// Approvals is the operator's list of the releases a live halt may switch
// to (--approved-releases): one vX.Y.Z@sha256:<digest> per line, blank lines
// and lines starting with # ignored. The file is read again at every check,
// so an operator approves a release without restarting the supervisor.
// Releases the ledger pins, switches the state file records and releases
// recorded by gnosupervisor init are not checked: the ledger is the
// operator's already, and the other two have been crossed.
type Approvals struct {
	Path string
}

// LoadApprovals checks that path is an approved releases file the
// supervisor accepts, so that a broken one stops it at start rather than at
// a halt.
func LoadApprovals(path string) (*Approvals, error) {
	a := &Approvals{Path: path}
	if _, err := a.read(); err != nil {
		return nil, err
	}
	return a, nil
}

// Check reports whether the release version at digest is approved. A
// release that is not listed, or listed at another digest, is refused with
// ErrNotApproved; a file that cannot be read or parsed refuses every
// release with another error.
func (a *Approvals) Check(version, digest string) error {
	list, err := a.read()
	if err != nil {
		return err
	}
	var others []string
	for _, e := range list {
		if e.version != version {
			continue
		}
		if e.digest == digest {
			return nil
		}
		others = append(others, e.digest)
	}
	if len(others) > 0 {
		return fmt.Errorf("%w: %s is approved at %s, not at %s (%s)", ErrNotApproved, version,
			strings.Join(others, ", "), digest, a.Path)
	}
	return fmt.Errorf("%w: %s@%s is not in %s", ErrNotApproved, version, digest, a.Path)
}

type approval struct{ version, digest string }

func (a *Approvals) read() ([]approval, error) {
	data, err := readOperatorFile(a.Path)
	if err != nil {
		return nil, fmt.Errorf("approved releases: %w", err)
	}
	if len(data) > maxOperatorFile {
		return nil, fmt.Errorf("approved releases: %s is larger than %d bytes", a.Path, maxOperatorFile)
	}
	return parseApprovals(a.Path, data)
}

func parseApprovals(path string, data []byte) ([]approval, error) {
	var list []approval
	sc := bufio.NewScanner(bytes.NewReader(data))
	for n := 1; sc.Scan(); n++ {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		version, digest, ok := strings.Cut(line, "@")
		if !ok {
			return nil, fmt.Errorf("approved releases %s:%d: %q is not vX.Y.Z@sha256:<digest>", path, n, line)
		}
		if v, ok := upgrades.ParseVersion(version); !ok || v != version {
			return nil, fmt.Errorf("approved releases %s:%d: %q is not a release tag vMAJOR.MINOR.PATCH[-PRE]", path, n, version)
		}
		if !approvalDigest.MatchString(digest) {
			return nil, fmt.Errorf("approved releases %s:%d: %q is not sha256:<64 lower-case hex digits>", path, n, digest)
		}
		list = append(list, approval{version: version, digest: digest})
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("approved releases %s: %w", path, err)
	}
	return list, nil
}
