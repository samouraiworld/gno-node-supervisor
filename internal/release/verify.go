package release

import (
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/sigstore/sigstore-go/pkg/bundle"
	"github.com/sigstore/sigstore-go/pkg/fulcio/certificate"
	"github.com/sigstore/sigstore-go/pkg/root"
	"github.com/sigstore/sigstore-go/pkg/tuf"
	"github.com/sigstore/sigstore-go/pkg/verify"
)

// Verifier checks Sigstore bundles against a policy.
type Verifier struct {
	Policy Policy
	// TUFCache is where the public-good trusted root is cached, so that a
	// signature can be verified again without the network.
	TUFCache string

	mu       sync.Mutex
	trusted  root.TrustedMaterial
	loadedAt time.Time
}

// trustedRootTTL is how long the public-good root fetched through TUF is
// used before it is fetched again, so that a key Sigstore revokes stops
// being trusted by a supervisor that runs for months.
const trustedRootTTL = 24 * time.Hour

// trustedMaterial loads the trusted root: the policy's file once, or the
// public-good root through TUF, again after trustedRootTTL, falling back to
// the TUF cache when the network is down. A refresh that fails keeps the
// root already loaded.
func (v *Verifier) trustedMaterial() (root.TrustedMaterial, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.trusted != nil && (v.Policy.TrustedRoot != "" || time.Since(v.loadedAt) < trustedRootTTL) {
		return v.trusted, nil
	}
	if v.Policy.TrustedRoot != "" {
		if err := checkNotWritableByOthers(v.Policy.TrustedRoot); err != nil {
			return nil, fmt.Errorf("trusted root: %w", err)
		}
		tr, err := root.NewTrustedRootFromPath(v.Policy.TrustedRoot)
		if err != nil {
			return nil, fmt.Errorf("trusted root %s: %w", v.Policy.TrustedRoot, err)
		}
		v.trusted = tr
		return tr, nil
	}
	if v.TUFCache == "" {
		return nil, errors.New("no TUF cache directory for the Sigstore trusted root")
	}
	opts := tuf.DefaultOptions().WithCachePath(v.TUFCache)
	tr, err := root.FetchTrustedRootWithOptions(opts)
	if err != nil {
		cached, cerr := root.FetchTrustedRootWithOptions(tuf.DefaultOptions().WithCachePath(v.TUFCache).WithForceCache())
		if cerr != nil {
			if v.trusted != nil {
				// Keep it; try again in an hour, not at every verification.
				v.loadedAt = time.Now().Add(time.Hour - trustedRootTTL)
				return v.trusted, nil
			}
			return nil, fmt.Errorf("sigstore trusted root: %w (cache: %w)", err, cerr)
		}
		tr = cached
	}
	v.trusted, v.loadedAt = tr, time.Now()
	return tr, nil
}

// Verify checks that bundle is a valid signature of the image digest by
// the policy's identity for version: the certificate subject, issuer,
// source repository and ref (refs/tags/<version>) must all match.
func (v *Verifier) Verify(bundleJSON []byte, digest, version string) error {
	hexDigest, ok := strings.CutPrefix(digest, "sha256:")
	if !ok {
		return fmt.Errorf("digest %q is not sha256", digest)
	}
	d, err := hex.DecodeString(hexDigest)
	if err != nil || len(d) != 32 {
		return fmt.Errorf("digest %q is not sha256:<64 hex>", digest)
	}
	var b bundle.Bundle
	if err := b.UnmarshalJSON(bundleJSON); err != nil {
		return fmt.Errorf("bundle: %w", err)
	}
	tm, err := v.trustedMaterial()
	if err != nil {
		return err
	}
	p := v.Policy
	var opts []verify.VerifierOption
	if n := p.tlog(); n > 0 {
		opts = append(opts, verify.WithTransparencyLog(n), verify.WithObserverTimestamps(1))
	} else {
		opts = append(opts, verify.WithCurrentTime())
	}
	if n := p.scts(); n > 0 {
		opts = append(opts, verify.WithSignedCertificateTimestamps(n))
	}
	verifier, err := verify.NewVerifier(tm, opts...)
	if err != nil {
		return err
	}
	san, err := verify.NewSANMatcher(p.IdentityFor(version), "")
	if err != nil {
		return err
	}
	issuer, err := verify.NewIssuerMatcher(p.Issuer, "")
	if err != nil {
		return err
	}
	id, err := verify.NewCertificateIdentity(san, issuer, certificate.Extensions{
		SourceRepositoryURI: p.SourceRepository,
		SourceRepositoryRef: "refs/tags/" + version,
	})
	if err != nil {
		return err
	}
	_, err = verifier.Verify(&b, verify.NewPolicy(verify.WithArtifactDigest("sha256", d), verify.WithCertificateIdentity(id)))
	return err
}
