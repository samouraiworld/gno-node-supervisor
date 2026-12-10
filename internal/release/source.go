package release

import (
	"context"
	"errors"
	"fmt"

	"github.com/gnolang/gno/gno.land/pkg/upgrades"
	"golang.org/x/mod/semver"

	"github.com/samouraiworld/gno-node-supervisor/internal/oci"
	"github.com/samouraiworld/gno-node-supervisor/internal/supervisor"
)

// Source resolves a halt's version floor to a release (source A): the
// floor's tag in the policy's repository, resolved to a digest, with a
// signature the policy accepts.
type Source struct {
	Verifier *Verifier
	Client   *oci.Client
}

var _ supervisor.Releases = (*Source)(nil)

// ErrRefused marks a release the policy refuses whatever the registry
// says: a malformed floor, a downgrade, a pre-release where none is
// allowed.
var ErrRefused = errors.New("release refused")

// CheckFloor applies the gates that do not need the registry: the floor is
// a release tag, above the running version, and not a pre-release unless
// the policy allows it.
func (s *Source) CheckFloor(floor, running string) error {
	f, ok := upgrades.ParseVersion(floor)
	if !ok || f != floor {
		return fmt.Errorf("%w: floor %q is not a release tag vMAJOR.MINOR.PATCH[-PRE]", ErrRefused, floor)
	}
	r, ok := upgrades.ParseVersion(running)
	if !ok {
		return fmt.Errorf("%w: the running version %q is not a release tag; cannot tell a downgrade", ErrRefused, running)
	}
	if semver.Compare(f, r) <= 0 {
		return fmt.Errorf("%w: floor %s is not above the running version %s (no downgrade)", ErrRefused, floor, running)
	}
	if semver.Prerelease(f) != "" && !s.Verifier.Policy.AllowPrerelease {
		return fmt.Errorf("%w: floor %s is a pre-release, which chain %s does not accept without operator approval",
			ErrRefused, floor, s.Verifier.Policy.ChainID)
	}
	return nil
}

// Resolve implements supervisor.Releases.
func (s *Source) Resolve(ctx context.Context, floor, running string) (supervisor.Release, error) {
	if err := s.CheckFloor(floor, running); err != nil {
		return supervisor.Release{}, err
	}
	p := s.Verifier.Policy
	ref, err := oci.ParseRef(p.Repository)
	if err != nil {
		return supervisor.Release{}, err
	}
	digest, err := s.Client.ResolveTag(ctx, ref, floor)
	if err != nil {
		return supervisor.Release{}, fmt.Errorf("resolve %s:%s: %w", p.Repository, floor, err)
	}
	b, err := s.signature(ctx, ref, digest, floor)
	if err != nil {
		return supervisor.Release{}, err
	}
	return supervisor.Release{Version: floor, Image: p.Repository, Digest: digest, Bundle: b}, nil
}

// VerifyDigest fetches the signatures of an image the operator names and
// returns the one the policy accepts for version.
func (s *Source) VerifyDigest(ctx context.Context, digest, version string) ([]byte, error) {
	ref, err := oci.ParseRef(s.Verifier.Policy.Repository)
	if err != nil {
		return nil, err
	}
	return s.signature(ctx, ref, digest, version)
}

func (s *Source) signature(ctx context.Context, ref oci.Ref, digest, version string) ([]byte, error) {
	bundles, err := s.Client.SignatureBundles(ctx, ref, digest)
	if err != nil {
		return nil, err
	}
	if len(bundles) == 0 {
		return nil, fmt.Errorf("%s@%s has no signature", s.Verifier.Policy.Repository, digest)
	}
	var errs []error
	for _, b := range bundles {
		err := s.Verifier.Verify(b, digest, version)
		if err == nil {
			return b, nil
		}
		errs = append(errs, err)
	}
	return nil, fmt.Errorf("no signature of %s@%s is valid for %s: %w", s.Verifier.Policy.Repository, digest, version, errors.Join(errs...))
}
