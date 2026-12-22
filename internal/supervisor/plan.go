package supervisor

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sync/atomic"

	"github.com/gnolang/gno/gno.land/pkg/upgrades"
)

// Leg is one stretch of the replay: the release that runs the blocks From..To
// (To is 0 for the last range, which has no end yet).
type Leg struct {
	// Range is the ledger range, as upgrades.BlockRanges returns it.
	Range upgrades.Range
	// Version is the release that runs the range: the range's own version,
	// or the last rolling patch released into it.
	Version string
	// Entry is the ledger entry for Version; its image digest names the
	// artifact.
	Entry upgrades.Entry
	// Signed is set for a release the operator's ledger does not pin: one
	// resolved from a halt's version floor (source A), or a rolling patch
	// from a newer ledger. Its signature bundle is kept next to the
	// artifact and verified again before each start.
	Signed bool
	// Bundle, when set, is the signature bundle just fetched for Signed:
	// the store keeps it.
	Bundle []byte
}

// Last reports whether the leg is the open-ended last range.
func (l Leg) Last() bool { return l.Range.To == 0 }

// Plan is a validated ledger, checked against the node's genesis. A newer
// ledger can replace it while watchers resolve legs from it: every method
// reads one snapshot of it.
type Plan struct {
	data atomic.Pointer[planData]
}

// planData is one snapshot of a Plan; it is never changed once stored.
type planData struct {
	ledger *upgrades.Ledger
	ranges []upgrades.Range
	// pinned maps each version the operator's ledger gives an image digest
	// to that digest: a leg runs as the operator pinned it only when both
	// match; any other is checked against the release policy's signature.
	pinned map[string]string
	// refused holds the rolling patches that must not run.
	refused map[string]bool
}

// LoadPlan reads and validates the ledger at ledgerPath and checks that
// genesisPath is the genesis it records: same chain id, same sha256.
func LoadPlan(ledgerPath, genesisPath string) (*Plan, error) {
	data, err := os.ReadFile(ledgerPath)
	if err != nil {
		return nil, fmt.Errorf("read ledger: %w", err)
	}
	l, err := upgrades.Parse(data)
	if err != nil {
		return nil, err
	}
	if err := l.Validate(); err != nil {
		return nil, fmt.Errorf("ledger %s is invalid:\n%w", ledgerPath, err)
	}
	if err := checkGenesis(l, genesisPath); err != nil {
		return nil, err
	}
	return newPlan(l), nil
}

// newPlan wraps a ledger that has passed Validate: the operator's ledger.
func newPlan(l *upgrades.Ledger) *Plan {
	pinned := map[string]string{}
	for _, e := range l.Upgrades {
		if e.Image.Digest != nil {
			pinned[e.Version] = *e.Image.Digest
		}
	}
	p := &Plan{}
	p.data.Store(&planData{ledger: l, ranges: l.BlockRanges(), pinned: pinned, refused: map[string]bool{}})
	return p
}

// update stores the snapshot f derives from the current one; a concurrent
// update makes it derive again from the one that won.
func (p *Plan) update(f func(d planData) planData) {
	for {
		old := p.data.Load()
		next := f(*old)
		if p.data.CompareAndSwap(old, &next) {
			return
		}
	}
}

// Replace makes l, which has passed Validate, the ledger the plan resolves
// from. The versions the operator's ledger pinned and the refused patches
// are kept.
func (p *Plan) Replace(l *upgrades.Ledger) {
	ranges := l.BlockRanges()
	p.update(func(d planData) planData {
		d.ledger, d.ranges = l, ranges
		return d
	})
}

// SetRefused sets the rolling patches Resolve passes over, replacing the
// previous set. A range's own release is never passed over.
func (p *Plan) SetRefused(versions []string) {
	refused := make(map[string]bool, len(versions))
	for _, v := range versions {
		refused[v] = true
	}
	p.update(func(d planData) planData {
		d.refused = refused
		return d
	})
}

// Ledger is the ledger the plan resolves from now. It is shared: read only.
func (p *Plan) Ledger() *upgrades.Ledger { return p.data.Load().ledger }

// Pinned reports whether the operator's ledger gives version an image
// digest.
func (p *Plan) Pinned(version string) bool {
	_, ok := p.data.Load().pinned[version]
	return ok
}

// ChainID is the chain the ledger describes.
func (p *Plan) ChainID() string { return p.data.Load().ledger.ChainID }

// Resolve returns the leg that must execute block height. The range rule is
// upgrades.BlockRanges; this only picks the range that holds height.
func (p *Plan) Resolve(height int64) (Leg, error) {
	if height < 1 {
		return Leg{}, fmt.Errorf("block height %d: the first block is 1", height)
	}
	d := p.data.Load()
	for _, r := range d.ranges {
		if height < r.From || (r.To != 0 && height > r.To) {
			continue
		}
		// A rolling patch changes no consensus code and fixes something in the
		// release it patches, so the last one that is built serves the range:
		// a patch still pending its build (no image digest yet) or refused is
		// passed over for the one before it.
		candidates := append([]string{r.Version}, r.Rolling...)
		for i := len(candidates) - 1; i >= 0; i-- {
			version := candidates[i]
			if i > 0 && d.refused[version] {
				continue
			}
			e, ok := d.ledger.Entry(version)
			if !ok || e.Version != version {
				return Leg{}, fmt.Errorf("ledger has no entry for %s", version)
			}
			if e.Image.Digest != nil {
				return Leg{Range: r, Version: version, Entry: e, Signed: d.pinned[version] != *e.Image.Digest}, nil
			}
		}
		return Leg{}, fmt.Errorf("%s runs block %d, but its ledger entry has no image digest yet (pending its build)", r.Version, height)
	}
	// BlockRanges starts at 1 and its last range is open, so this means the
	// ledger changed shape under us.
	return Leg{}, fmt.Errorf("no ledger range holds block %d", height)
}

// HaltAt reports whether the ledger records a coordinated halt at height h,
// the end of a range.
func (p *Plan) HaltAt(h int64) bool {
	leg, err := p.Resolve(h)
	return err == nil && !leg.Last() && leg.Range.To == h
}

// checkGenesis refuses a genesis file that is not the one the ledger was
// written for: replaying another chain's history with this ledger's binaries
// would fail at best and fork at worst.
func checkGenesis(l *upgrades.Ledger, genesisPath string) error {
	f, err := os.Open(genesisPath)
	if err != nil {
		return fmt.Errorf("open genesis: %w", err)
	}
	defer f.Close()

	h := sha256.New()
	var doc struct {
		ChainID string `json:"chain_id"`
	}
	if err := json.NewDecoder(io.TeeReader(f, h)).Decode(&doc); err != nil {
		return fmt.Errorf("decode genesis %s: %w", genesisPath, err)
	}
	// The decoder may stop before EOF; hash the rest so the sum covers the file.
	if _, err := io.Copy(h, f); err != nil {
		return fmt.Errorf("read genesis %s: %w", genesisPath, err)
	}
	if doc.ChainID != l.ChainID {
		return fmt.Errorf("genesis %s is for chain %q, the ledger is for %q", genesisPath, doc.ChainID, l.ChainID)
	}
	if sum := hex.EncodeToString(h.Sum(nil)); sum != l.GenesisSHA256 {
		return errors.New("genesis " + genesisPath + " has sha256 " + sum + ", the ledger records " + l.GenesisSHA256)
	}
	return nil
}
