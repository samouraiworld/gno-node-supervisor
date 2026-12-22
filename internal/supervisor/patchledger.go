package supervisor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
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

// extends checks that l keeps every complete entry of base, unchanged and in
// the same place, and that its coordinated upgrades agree with switches.
// Only an entry still pending its build (no digest; only the last can be)
// may differ or be gone: its facts have not happened yet.
func extends(base, l *upgrades.Ledger, switches []Switch) error {
	if l.ChainID != base.ChainID {
		return fmt.Errorf("chain id %q, want %q", l.ChainID, base.ChainID)
	}
	if l.GenesisSHA256 != base.GenesisSHA256 {
		return fmt.Errorf("genesis sha256 %s, want %s", l.GenesisSHA256, base.GenesisSHA256)
	}
	for i, want := range base.Upgrades {
		if want.Image.Digest == nil {
			continue
		}
		if i >= len(l.Upgrades) {
			return fmt.Errorf("entry %d (%s) of the trusted ledger is missing", i, want.Version)
		}
		a, err := json.Marshal(want)
		if err != nil {
			return err
		}
		b, err := json.Marshal(l.Upgrades[i])
		if err != nil {
			return err
		}
		if !bytes.Equal(a, b) {
			return fmt.Errorf("entry %d (%s) differs from the trusted ledger", i, want.Version)
		}
	}
	for _, sw := range switches {
		// An init record names what ran at its height, which need not be
		// a halt.
		if sw.Init {
			continue
		}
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

// fetchLedger reads the ledger at url. The caller's client sets the
// timeout and the redirect rule (NewPatchClient).
func fetchLedger(ctx context.Context, client *http.Client, url string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("fetch %s: status %s", url, resp.Status)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxLedgerBytes+1))
	if err != nil {
		return nil, fmt.Errorf("fetch %s: %w", url, err)
	}
	// A truncated ledger could still parse as an older one: refuse it whole.
	if len(data) > maxLedgerBytes {
		return nil, fmt.Errorf("fetch %s: the body is larger than 1 MiB", url)
	}
	return data, nil
}

// NewPatchClient is the client the ledger is fetched with. A redirect may
// not leave https; plain http is followed only on the loopback host the
// request already used, for a devnet.
func NewPatchClient() *http.Client {
	return &http.Client{
		Timeout: patchFetchTimeout,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 10 {
				return errors.New("stopped after 10 redirects")
			}
			if req.URL.Scheme == "https" {
				return nil
			}
			prev := via[len(via)-1].URL
			if req.URL.Scheme == "http" && prev.Scheme == "http" &&
				isLoopback(req.URL.Hostname()) && req.URL.Hostname() == prev.Hostname() {
				return nil
			}
			return fmt.Errorf("refused redirect from %s to %s: it must stay on https", prev.Redacted(), req.URL.Redacted())
		},
	}
}

func isLoopback(host string) bool { return host == "127.0.0.1" || host == "::1" }

// ValidPatchURL refuses a ledger URL that is not https, except plain http to
// the loopback address of a devnet.
func ValidPatchURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("patch ledger URL %q: %w", raw, err)
	}
	switch {
	case u.Scheme == "https" && u.Host != "":
		return nil
	case u.Scheme == "http" && isLoopback(u.Hostname()):
		return nil
	}
	return fmt.Errorf("patch ledger URL %q: must be https (plain http only to 127.0.0.1 or [::1])", raw)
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

// LoadStoredLedger returns the stored ledger when it extends pinned, the
// operator's --ledger; nil when there is none, or when pinned extends it
// (the operator moved ahead: their ledger wins). Any other stored ledger
// conflicts with the operator's and is an error: it is state this node
// made, so the operator must decide.
func LoadStoredLedger(dataDir string, pinned *upgrades.Ledger, switches []Switch) (*upgrades.Ledger, error) {
	path := filepath.Join(dataDir, StoredLedgerFile)
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	stored, err := AcceptLedger(pinned, data, switches)
	if err == nil {
		return stored, nil
	}
	// Parsed again only to compare with: a stored ledger that does not
	// parse or validate conflicts all the same.
	if prev, perr := upgrades.Parse(data); perr == nil && prev.Validate() == nil {
		if extends(prev, pinned, switches) == nil {
			return nil, nil
		}
	}
	return nil, fmt.Errorf("stored ledger %s conflicts with the ledger given with --ledger: %w", path, err)
}

// SaveStoredLedger writes l durably: a new file, synced, renamed over the
// old one, and the directory synced.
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
	return syncDir(dataDir)
}
