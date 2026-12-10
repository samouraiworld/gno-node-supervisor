package release_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/samouraiworld/gno-node-supervisor/internal/oci"
	"github.com/samouraiworld/gno-node-supervisor/internal/oci/ocitest"
	"github.com/samouraiworld/gno-node-supervisor/internal/release"
	"github.com/samouraiworld/gno-node-supervisor/internal/release/releasetest"
)

// The bundle cosign attached to ghcr.io/gnolang/gno/gnoland:v1.8.0 (its
// index), verified offline against a snapshot of the public-good Sigstore
// trusted root: the default policy accepts the real release, and only for
// its own digest and tag.
func TestDefaultPolicyAcceptsTheRealRelease(t *testing.T) {
	const digest = "sha256:770f5b8012b32aa8f34afadc814c1132ba9734cc0f44062c81e1c701c5460337"
	b, err := os.ReadFile("testdata/gnoland-v1.8.0.bundle.json")
	require.NoError(t, err)
	p := release.DefaultPolicy(release.MainnetChainID)
	p.TrustedRoot = "testdata/sigstore-trusted-root.json"
	require.NoError(t, p.Validate())
	v := &release.Verifier{Policy: p}

	require.NoError(t, v.Verify(b, digest, "v1.8.0"))
	assert.Error(t, v.Verify(b, digest, "v1.8.1"), "another tag")
	assert.Error(t, v.Verify(b, "sha256:f7cc58ed70735eebeacafa75af62553238e52a4b792229f93807ee6f29e65ada", "v1.8.0"), "another digest")

	other := p
	other.SourceRepository = "https://github.com/someone/gno"
	assert.Error(t, (&release.Verifier{Policy: other}).Verify(b, digest, "v1.8.0"), "another source repository")
}

type testChain struct {
	signer *releasetest.Signer
	policy release.Policy
	id     releasetest.Identity
	reg    *ocitest.Registry
	src    *release.Source
}

func newTestChain(t *testing.T, chainID string) *testChain {
	t.Helper()
	s, err := releasetest.NewSigner()
	require.NoError(t, err)
	trJSON, err := s.TrustedRootJSON()
	require.NoError(t, err)
	trPath := filepath.Join(t.TempDir(), "trusted_root.json")
	require.NoError(t, os.WriteFile(trPath, trJSON, 0o600))

	zero := 0
	reg := ocitest.New(t)
	p := release.DefaultPolicy(chainID)
	p.Repository = "ghcr.io/gnolang/gno/gnoland"
	p.TrustedRoot = trPath
	p.TransparencyLog, p.CertificateTimestamps = &zero, &zero
	require.NoError(t, p.Validate())

	client := oci.NewClient()
	client.BaseURL = reg.URL
	client.Attempts = 1
	return &testChain{
		signer: s,
		policy: p,
		id: releasetest.Identity{
			Subject:          p.Identity,
			Issuer:           p.Issuer,
			SourceRepository: p.SourceRepository,
		},
		reg: reg,
		src: &release.Source{Verifier: &release.Verifier{Policy: p}, Client: client},
	}
}

// push stores an image tagged version and returns its digest.
func (c *testChain) push(t *testing.T, version string) string {
	t.Helper()
	d := c.reg.PushImage(t, []string{"linux/amd64"}, ocitest.Layer(t, ocitest.File{Name: "usr/bin/gnoland", Body: version}))
	c.reg.Tag(version, d)
	return d
}

func (c *testChain) sign(t *testing.T, id releasetest.Identity, digest, version string) {
	t.Helper()
	b, err := c.signer.Sign(id, digest, version)
	require.NoError(t, err)
	c.reg.AttachBundle(t, digest, b)
}

func TestResolve(t *testing.T) {
	ctx := context.Background()
	c := newTestChain(t, "dev")
	d := c.push(t, "v9.1.0")
	c.sign(t, c.id, d, "v9.1.0")

	rel, err := c.src.Resolve(ctx, "v9.1.0", "v9.0.0")
	require.NoError(t, err)
	assert.Equal(t, "v9.1.0", rel.Version)
	assert.Equal(t, d, rel.Digest)
	assert.Equal(t, "ghcr.io/gnolang/gno/gnoland", rel.Image)
	require.NoError(t, c.src.Verifier.Verify(rel.Bundle, d, "v9.1.0"), "the bundle kept verifies offline")
}

// A tag moved to an image the release workflow did not sign, a signature
// from another identity, or one made for another tag, is refused.
func TestResolveRefusesBadSignatures(t *testing.T) {
	ctx := context.Background()
	for name, setup := range map[string]func(t *testing.T, c *testChain) string{
		"unsigned": func(t *testing.T, c *testChain) string {
			t.Helper()
			return c.push(t, "v9.1.0")
		},
		"another workflow": func(t *testing.T, c *testChain) string {
			t.Helper()
			d := c.push(t, "v9.1.0")
			id := c.id
			id.Subject = "https://github.com/gnolang/gno/.github/workflows/other.yml@refs/tags/{version}"
			c.sign(t, id, d, "v9.1.0")
			return d
		},
		"another repository": func(t *testing.T, c *testChain) string {
			t.Helper()
			d := c.push(t, "v9.1.0")
			id := c.id
			id.SourceRepository = "https://github.com/someone/gno"
			c.sign(t, id, d, "v9.1.0")
			return d
		},
		"a branch ref": func(t *testing.T, c *testChain) string {
			t.Helper()
			d := c.push(t, "v9.1.0")
			id := c.id
			id.SourceRef = "refs/heads/master"
			c.sign(t, id, d, "v9.1.0")
			return d
		},
		"another tag": func(t *testing.T, c *testChain) string {
			t.Helper()
			d := c.push(t, "v9.1.0")
			c.sign(t, c.id, d, "v9.0.9")
			return d
		},
		"another authority": func(t *testing.T, c *testChain) string {
			t.Helper()
			d := c.push(t, "v9.1.0")
			other, err := releasetest.NewSigner()
			require.NoError(t, err)
			b, err := other.Sign(c.id, d, "v9.1.0")
			require.NoError(t, err)
			c.reg.AttachBundle(t, d, b)
			return d
		},
	} {
		t.Run(name, func(t *testing.T) {
			c := newTestChain(t, "dev")
			setup(t, c)
			_, err := c.src.Resolve(ctx, "v9.1.0", "v9.0.0")
			require.Error(t, err)
		})
	}
}

// One valid signature among invalid ones is enough (cosign retries add
// signatures).
func TestResolveAcceptsAnyValidSignature(t *testing.T) {
	c := newTestChain(t, "dev")
	d := c.push(t, "v9.1.0")
	c.sign(t, c.id, d, "v9.0.9")
	c.sign(t, c.id, d, "v9.1.0")
	_, err := c.src.Resolve(context.Background(), "v9.1.0", "v9.0.0")
	require.NoError(t, err)
}

func TestCheckFloor(t *testing.T) {
	mainnet := &release.Source{Verifier: &release.Verifier{Policy: release.DefaultPolicy(release.MainnetChainID)}}
	testnet := &release.Source{Verifier: &release.Verifier{Policy: release.DefaultPolicy("test11")}}
	for _, tc := range []struct {
		src            *release.Source
		floor, running string
		ok             bool
	}{
		{mainnet, "v1.9.0", "v1.8.1", true},
		{mainnet, "v1.8.1", "v1.8.1", false},      // not above
		{mainnet, "v1.8.0", "v1.8.1", false},      // downgrade
		{mainnet, "v1.9.0-rc.1", "v1.8.1", false}, // rc on mainnet
		{testnet, "v1.9.0-rc.1", "v1.8.1", true},
		{mainnet, "1.9.0", "v1.8.1", false},    // not a tag
		{mainnet, "v1.9", "v1.8.1", false},     // not canonical
		{mainnet, "v1.9.0+x", "v1.8.1", false}, // build metadata
		{mainnet, "v1.9.0", "develop", false},  // running version unknown
	} {
		err := tc.src.CheckFloor(tc.floor, tc.running)
		if tc.ok {
			assert.NoError(t, err, "%s over %s", tc.floor, tc.running)
		} else {
			assert.True(t, errors.Is(err, release.ErrRefused), "%s over %s: %v", tc.floor, tc.running, err)
		}
	}
}

func TestPolicy(t *testing.T) {
	zero := 0
	dir := t.TempDir()
	write := func(body string) string {
		p := filepath.Join(dir, "policy.json")
		require.NoError(t, os.WriteFile(p, []byte(body), 0o600))
		return p
	}

	_, err := release.LoadPolicy(write(`{"chain_id":"dev","trusted_root":"x.json","transparency_log":0,"certificate_timestamps":0}`), "dev")
	require.NoError(t, err, "a test identity on a devnet")

	_, err = release.LoadPolicy(write(`{"chain_id":"dev","trusted_root":"x.json","transparency_log":0}`), "gnoland-1")
	require.ErrorContains(t, err, `is for chain "dev"`, "bound to its chain")

	_, err = release.LoadPolicy(write(`{"chain_id":"gnoland-1","trusted_root":"x.json","transparency_log":0}`), "gnoland-1")
	require.ErrorContains(t, err, "mainnet signatures need")

	_, err = release.LoadPolicy(write(`{"chain_id":"gnoland-1","allow_prerelease":true}`), "gnoland-1")
	require.ErrorContains(t, err, "pre-releases")

	_, err = release.LoadPolicy(write(`{"chain_id":"dev","transparency_log":0}`), "dev")
	require.ErrorContains(t, err, "set trusted_root", "no relaxed thresholds against the public-good root")

	_, err = release.LoadPolicy(write(`{"chain_id":"dev","identity":"https://example/x"}`), "dev")
	require.ErrorContains(t, err, "{version}")

	_, err = release.LoadPolicy(write(`{"chain_id":"dev","skip_signature":true}`), "dev")
	require.ErrorContains(t, err, "unknown field")

	shared := write(`{"chain_id":"dev"}`)
	require.NoError(t, os.Chmod(shared, 0o664))
	_, err = release.LoadPolicy(shared, "dev")
	require.ErrorContains(t, err, "writable by group or others", "it decides which releases run")

	p := release.DefaultPolicy(release.MainnetChainID)
	require.NoError(t, p.Validate())
	p.TransparencyLog = &zero
	require.Error(t, p.Validate())
}
