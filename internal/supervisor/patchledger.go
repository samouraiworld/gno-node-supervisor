package supervisor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	neturl "net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/gnolang/gno/gno.land/pkg/upgrades"
)

// StoredLedgerFile, in the data directory, is the last fetched ledger the
// supervisor accepted. It is used at start in place of --ledger when it
// extends it, so a restart keeps the patch the node runs.
const StoredLedgerFile = "gnosupervisor.ledger.json"

const (
	// maxLedgerBytes bounds a fetched ledger: a real one is a few KiB, so a
	// larger body is refused rather than read into memory.
	maxLedgerBytes        = 1 << 20
	patchFetchTimeout     = 30 * time.Second
	defaultPatchURLPrefix = "https://raw.githubusercontent.com/gnolang/gno/chain/mainnet/misc/deployments/"
)

// patchFolders maps the chains with a published ledger to their folder on
// the chain/mainnet branch.
var patchFolders = map[string]string{
	"gnoland-1": "mainnet.gno.land",
	"onyx-1":    "onyx.gno.land",
}

// AcceptLedger parses a fetched ledger and returns it only if it extends
// base, the ledger the supervisor already trusts, and agrees with the live
// switches this node crossed. A refusal is an error to report: the node
// keeps running on base, so a remote file can never stop or downgrade it.
func AcceptLedger(base *upgrades.Ledger, data []byte, switches []Switch) (*upgrades.Ledger, error) {
	l, err := upgrades.Parse(data)
	if err != nil {
		return nil, err
	}
	if err := l.Validate(); err != nil {
		return nil, fmt.Errorf("ledger is invalid: %w", err)
	}
	if err := extends(base, l, switches); err != nil {
		return nil, err
	}
	return l, nil
}

// extends checks that l keeps every entry of base in the same place, with
// every fact base records unchanged, and that its coordinated upgrades agree
// with switches. Only the last entry of base, while it is still pending its
// build (no digest), may differ or be gone: what it will be is not decided.
func extends(base, l *upgrades.Ledger, switches []Switch) error {
	if l.ChainID != base.ChainID {
		return fmt.Errorf("chain id %q, want %q", l.ChainID, base.ChainID)
	}
	if l.GenesisSHA256 != base.GenesisSHA256 {
		return fmt.Errorf("genesis sha256 %s, want %s", l.GenesisSHA256, base.GenesisSHA256)
	}
	for i, want := range base.Upgrades {
		if i == len(base.Upgrades)-1 && want.Image.Digest == nil {
			continue
		}
		if i >= len(l.Upgrades) {
			return fmt.Errorf("entry %d (%s) of the trusted ledger is missing", i, want.Version)
		}
		if field := changedField(want, l.Upgrades[i]); field != "" {
			return fmt.Errorf("entry %d (%s) differs from the trusted ledger: %s", i, want.Version, field)
		}
	}
	for _, sw := range switches {
		// An init record names what ran at its height, which need not be
		// a halt.
		if sw.Init {
			continue
		}
		// sw.Digest is the digest the release's tag resolved to when this
		// supervisor switched, which is what image.digest records. ran_as,
		// an image the network ran the version as in the past, is not
		// compared: no switch of this supervisor pulls it.
		for _, e := range l.Upgrades {
			if e.Kind != upgrades.KindUpgrade || e.HaltHeight == nil {
				continue
			}
			switch {
			case *e.HaltHeight == sw.Height && e.Version != sw.Version:
				return fmt.Errorf("the upgrade at height %d is %s, but this node switched to %s there", sw.Height, e.Version, sw.Version)
			case *e.HaltHeight == sw.Height && e.Image.Digest != nil && *e.Image.Digest != sw.Digest:
				return fmt.Errorf("the upgrade %s at height %d has digest %s, but this node switched to %s", e.Version, sw.Height, *e.Image.Digest, sw.Digest)
			case *e.HaltHeight != sw.Height && e.Version == sw.Version:
				return fmt.Errorf("%s halts at height %d, but this node switched to it at %d", e.Version, *e.HaltHeight, sw.Height)
			}
		}
	}
	return nil
}

// changedField names the first field of want that got does not keep, or is
// empty. A field set in want must be equal in got; a fact still null in want
// (it had not happened when want was written) may be set in got.
func changedField(want, got upgrades.Entry) string {
	switch {
	case want.Kind != got.Kind:
		return "kind"
	case want.Version != got.Version:
		return "version"
	case want.Commit != got.Commit:
		return "commit"
	case want.Image.Ref != got.Image.Ref:
		return "image.ref"
	case want.Release != got.Release:
		return "release"
	case (want.HaltMinVersion == nil) != (got.HaltMinVersion == nil) || !keeps(want.HaltMinVersion, got.HaltMinVersion):
		// Null means "the proposal set no floor", a fact of its own.
		return "halt_min_version"
	case !keeps(want.HaltHeight, got.HaltHeight):
		return "halt_height"
	case want.HaltTime != nil && (got.HaltTime == nil || !want.HaltTime.Equal(*got.HaltTime)):
		return "halt_time"
	case !keeps(want.Proposal, got.Proposal):
		return "proposal"
	case !keeps(want.RanAs, got.RanAs):
		return "ran_as"
	case want.Binaries != nil && !maps.Equal(want.Binaries, got.Binaries):
		return "binaries"
	case !keeps(want.Image.Digest, got.Image.Digest):
		return "image.digest"
	}
	return ""
}

// keeps reports whether got keeps the value of want: anything when want is
// still null, the same value otherwise.
func keeps[T comparable](want, got *T) bool {
	return want == nil || (got != nil && *want == *got)
}

// fetchLedger reads the ledger at url. The caller's client sets the
// timeout and the redirect rule (NewPatchClient).
func fetchLedger(ctx context.Context, client *http.Client, url string) ([]byte, error) {
	shown := RedactPatchURL(url)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, fmt.Errorf("fetch %s: the URL does not parse", shown)
	}
	resp, err := client.Do(req)
	if err != nil {
		// The error quotes the URL, query included: it is reported.
		var ue *neturl.Error
		if errors.As(err, &ue) {
			ue.URL = shown
		}
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("fetch %s: status %s", shown, resp.Status)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxLedgerBytes+1))
	if err != nil {
		return nil, fmt.Errorf("fetch %s: %w", shown, err)
	}
	// A truncated ledger could still parse as an older one: refuse it whole.
	if len(data) > maxLedgerBytes {
		return nil, fmt.Errorf("fetch %s: the body is larger than 1 MiB", shown)
	}
	return data, nil
}

// RedactPatchURL is the ledger URL as alerts, logs, the state file and
// status show it: without credentials, query or fragment. A private mirror
// may take a token in the query, and those outputs leave the node.
func RedactPatchURL(raw string) string {
	u, err := neturl.Parse(raw)
	if err != nil {
		return "(unparseable URL)"
	}
	return redactURL(u)
}

func redactURL(u *neturl.URL) string {
	r := *u
	r.User, r.Fragment, r.RawFragment = nil, "", ""
	if r.RawQuery != "" || r.ForceQuery {
		r.RawQuery, r.ForceQuery = "xxxxx", false
	}
	return r.String()
}

// NewPatchClient is the client the ledger is fetched with. A redirect is
// followed only on the scheme, host and port the fetch started from: a
// ledger host, or a redirect on a mirror, could otherwise make the
// supervisor send requests to any service it reaches, the node's own
// included. Plain http is followed only on a loopback host, for a devnet.
func NewPatchClient() *http.Client {
	return &http.Client{
		Timeout: patchFetchTimeout,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 10 {
				return errors.New("stopped after 10 redirects")
			}
			first, to := via[0].URL, req.URL
			if to.Scheme == first.Scheme && strings.EqualFold(to.Hostname(), first.Hostname()) &&
				urlPort(to) == urlPort(first) && (to.Scheme == "https" || (to.Scheme == "http" && isLoopback(to.Hostname()))) {
				return nil
			}
			return fmt.Errorf("refused redirect from %s to %s: it must stay on the scheme and host of %s",
				redactURL(via[len(via)-1].URL), redactURL(to), redactURL(first))
		},
	}
}

// urlPort is the port u is fetched on, the scheme's default when it has
// none.
func urlPort(u *neturl.URL) string {
	if p := u.Port(); p != "" {
		return p
	}
	if u.Scheme == "https" {
		return "443"
	}
	return "80"
}

func isLoopback(host string) bool { return host == "127.0.0.1" || host == "::1" }

// ValidPatchURL refuses a ledger URL that is not https, except plain http to
// the loopback address of a devnet, and one with credentials: the URL is
// shown in alerts and logs. A token in the query is accepted; it is
// redacted wherever the URL is shown (RedactPatchURL).
func ValidPatchURL(raw string) error {
	u, err := neturl.Parse(raw)
	if err != nil {
		return fmt.Errorf("patch ledger URL %s: does not parse", RedactPatchURL(raw))
	}
	shown := redactURL(u)
	switch {
	case u.User != nil:
		return fmt.Errorf("patch ledger URL %s: must not carry credentials, which alerts and logs would show", shown)
	case u.Scheme == "https" && u.Host != "":
		return nil
	case u.Scheme == "http" && isLoopback(u.Hostname()):
		return nil
	}
	return fmt.Errorf("patch ledger URL %s: must be https (plain http only to 127.0.0.1 or [::1])", shown)
}

// DefaultPatchURL is where the ledger of chainID is published, for the
// chains gno publishes one for.
func DefaultPatchURL(chainID string) (string, error) {
	folder, ok := patchFolders[chainID]
	if !ok {
		return "", fmt.Errorf("chain %q has no default patch ledger URL; set --patch-ledger-url", chainID)
	}
	return defaultPatchURLPrefix + folder + "/upgrades.json", nil
}

// StoredLedgerSetAsideError is what LoadStoredLedger returns for a stored
// ledger that does not keep the last entry of the operator's --ledger,
// still pending its build. That entry is the operator's latest word, often
// the next coordinated halt, so their ledger is used. The file is left as it
// is and the supervisor starts: this is reported, not a stop.
type StoredLedgerSetAsideError struct {
	// Path is the stored ledger; Version the pending entry it drops.
	Path, Version string
}

func (e *StoredLedgerSetAsideError) Error() string {
	return "stored ledger " + e.Path + " does not keep " + e.Version + ", the last entry of --ledger, still pending its build: --ledger is used"
}

// LoadStoredLedger returns the stored ledger when it extends pinned, the
// operator's --ledger; nil when there is none, or when pinned extends it
// (the operator moved ahead: their ledger wins). A stored ledger that drops
// the pending last entry of pinned is set aside: nil and a
// *StoredLedgerSetAsideError. Any other stored ledger conflicts with the
// operator's and is an error: it is state this node made, so the operator
// must decide.
func LoadStoredLedger(dataDir string, pinned *upgrades.Ledger, switches []Switch) (*upgrades.Ledger, error) {
	path := filepath.Join(dataDir, StoredLedgerFile)
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("%w; it is state this node made: make it readable, or delete it with gnosupervisor resume --data-dir %s --patch",
			err, dataDir)
	}
	stored, err := AcceptLedger(pinned, data, switches)
	if err == nil {
		// A fetched ledger may drop the pending last entry of the ledger the
		// node runs on (upstream drops a row it will not build), but at
		// start that ledger is the operator's: a pending entry there was put
		// by the operator, and the stored ledger must not erase it. It is
		// looked up by version: a patch released before it moves it one
		// place further on.
		last := pinned.Upgrades[len(pinned.Upgrades)-1]
		if last.Image.Digest == nil && !keepsEntry(stored, last) {
			if extends(stored, pinned, switches) == nil {
				return nil, nil // the operator moved ahead
			}
			return nil, &StoredLedgerSetAsideError{Path: path, Version: last.Version}
		}
		return stored, nil
	}
	// Parsed again only to compare with: a stored ledger that does not
	// parse or validate conflicts all the same.
	if prev, perr := upgrades.Parse(data); perr == nil && prev.Validate() == nil {
		if extends(prev, pinned, switches) == nil {
			return nil, nil
		}
	}
	return nil, fmt.Errorf("stored ledger %s conflicts with --ledger or the state file: %w; "+
		"update --ledger past it, or run gnosupervisor resume --data-dir %s --patch to delete it", path, err, dataDir)
}

// keepsEntry reports whether l has an entry for want's version that keeps
// every fact want records.
func keepsEntry(l *upgrades.Ledger, want upgrades.Entry) bool {
	for _, e := range l.Upgrades {
		if e.Version == want.Version {
			return changedField(want, e) == ""
		}
	}
	return false
}

// errStoredLedgerUnsynced: the stored ledger was renamed into place, so
// a new start reads it, but its directory could not be synced: a power
// loss may still undo the rename.
var errStoredLedgerUnsynced = errors.New("the stored ledger is in place, but its directory could not be synced")

// storedLedgerSyncDir syncs the data directory after the rename; tests
// replace it.
var storedLedgerSyncDir = syncDir

// SaveStoredLedger writes l durably: a new file, synced, renamed over the
// old one, and the directory synced. A failure of that last sync is
// errStoredLedgerUnsynced: the new ledger is the stored one all the same.
func SaveStoredLedger(dataDir string, l *upgrades.Ledger) error {
	data, err := json.MarshalIndent(l, "", "  ")
	if err != nil {
		return err
	}
	path := filepath.Join(dataDir, StoredLedgerFile)
	tmp := path + ".tmp"
	// A leftover temporary file would keep its own mode: start afresh so
	// the ledger is never readable by others.
	if err := os.Remove(tmp); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := writeFileSyncMode(tmp, append(data, '\n'), 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	if err := storedLedgerSyncDir(dataDir); err != nil {
		return fmt.Errorf("%w: %w", errStoredLedgerUnsynced, err)
	}
	return nil
}
