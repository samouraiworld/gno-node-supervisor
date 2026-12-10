// Package release resolves the version floor a GovDAO halt names to an exact
// release image (source A of the design): the image tag is resolved to a
// digest, and the digest is accepted only with a Sigstore signature made by
// the gnolang release workflow for that very tag.
package release

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
)

// MainnetChainID is the chain whose policy cannot be relaxed.
const MainnetChainID = "gnoland-1"

// Policy is what a release must satisfy to be run after a live halt.
type Policy struct {
	// ChainID binds the policy to one chain: a policy file for another
	// chain is refused.
	ChainID string `json:"chain_id"`
	// Repository is the image repository the floor's tag is looked up in.
	Repository string `json:"repository"`
	// Identity is the signing certificate's subject (SAN); "{version}" is
	// replaced by the release tag.
	Identity string `json:"identity"`
	// Issuer is the OIDC issuer of the signing certificate.
	Issuer string `json:"issuer"`
	// SourceRepository is the repository the certificate's build ran from;
	// its ref must be refs/tags/<version>.
	SourceRepository string `json:"source_repository"`
	// AllowPrerelease accepts an -rc floor. Never on mainnet.
	AllowPrerelease bool `json:"allow_prerelease,omitempty"`
	// TrustedRoot is a Sigstore trusted_root.json file. Empty: the
	// public-good Sigstore instance, through its TUF repository.
	TrustedRoot string `json:"trusted_root,omitempty"`
	// TransparencyLog and CertificateTimestamps are how many transparency
	// log entries and signed certificate timestamps a signature needs.
	// Both default to 1; 0 is accepted only for a test identity (a custom
	// trusted root, on a chain that is not mainnet), whose certificate is
	// then checked against the current time.
	TransparencyLog       *int `json:"transparency_log,omitempty"`
	CertificateTimestamps *int `json:"certificate_timestamps,omitempty"`
}

// DefaultPolicy is the gnolang release policy: images that
// .github/workflows/release-docker.yml signed for their own tag.
func DefaultPolicy(chainID string) Policy {
	return Policy{
		ChainID:          chainID,
		Repository:       "ghcr.io/gnolang/gno/gnoland",
		Identity:         "https://github.com/gnolang/gno/.github/workflows/release-docker.yml@refs/tags/{version}",
		Issuer:           "https://token.actions.githubusercontent.com",
		SourceRepository: "https://github.com/gnolang/gno",
		AllowPrerelease:  chainID != MainnetChainID,
	}
}

// LoadPolicy reads a policy file for chainID. Fields it leaves out keep
// their DefaultPolicy value.
func LoadPolicy(path, chainID string) (Policy, error) {
	if err := checkNotWritableByOthers(path); err != nil {
		return Policy{}, fmt.Errorf("release policy: %w", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return Policy{}, err
	}
	p := DefaultPolicy(chainID)
	p.ChainID = ""
	dec := json.NewDecoder(strings.NewReader(string(data)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&p); err != nil {
		return Policy{}, fmt.Errorf("release policy %s: %w", path, err)
	}
	if p.ChainID != chainID {
		return Policy{}, fmt.Errorf("release policy %s is for chain %q, the node runs %q", path, p.ChainID, chainID)
	}
	if err := p.Validate(); err != nil {
		return Policy{}, fmt.Errorf("release policy %s: %w", path, err)
	}
	return p, nil
}

// Validate refuses a policy that would accept unsigned or unlogged
// releases where that is not allowed.
func (p Policy) Validate() error {
	switch {
	case p.ChainID == "":
		return errors.New("no chain_id")
	case p.Repository == "" || p.Identity == "" || p.Issuer == "" || p.SourceRepository == "":
		return errors.New("repository, identity, issuer and source_repository are required")
	case !strings.Contains(p.Identity, "{version}"):
		return errors.New("identity must contain {version}: a signature binds one release tag")
	case p.tlog() < 0 || p.scts() < 0:
		return errors.New("thresholds cannot be negative")
	}
	relaxed := p.tlog() == 0 || p.scts() == 0
	if p.ChainID == MainnetChainID {
		if relaxed {
			return errors.New("mainnet signatures need a transparency log entry and a certificate timestamp")
		}
		if p.AllowPrerelease {
			return errors.New("mainnet does not accept pre-releases without operator approval")
		}
	}
	if relaxed && p.TrustedRoot == "" {
		return errors.New("lower thresholds apply to a test identity only: set trusted_root")
	}
	return nil
}

func (p Policy) tlog() int { return intOr(p.TransparencyLog, 1) }
func (p Policy) scts() int { return intOr(p.CertificateTimestamps, 1) }

func intOr(v *int, d int) int {
	if v == nil {
		return d
	}
	return *v
}

// IdentityFor is the certificate subject a release of version must have.
func (p Policy) IdentityFor(version string) string {
	return strings.ReplaceAll(p.Identity, "{version}", version)
}

// checkNotWritableByOthers refuses a policy or trusted root file group
// members or other users could change: it decides which releases run.
func checkNotWritableByOthers(path string) error {
	fi, err := os.Stat(path)
	if err != nil {
		return err
	}
	if fi.Mode().Perm()&0o022 != 0 {
		return fmt.Errorf("%s is writable by group or others (%v)", path, fi.Mode().Perm())
	}
	return nil
}
