// Command testsign is a devnet tool, not shipped: it plays gnolang's release
// pipeline against a local registry with a throwaway certificate authority
// (internal/release/releasetest), so that gnosupervisor can switch a devnet
// node at a live halt. scripts/devnet-live.sh drives it.
//
//	testsign ca     --dir D [--chain-id dev]
//	    create a CA in D (ca.pem, ca.key), and D/trusted_root.json and
//	    D/policy.json, a release policy for the chain that trusts only it
//	testsign sign   --dir D --registry http://127.0.0.1:PORT --repo gnolang/gno/gnoland --tag vX.Y.Z
//	                [--identity-subject URI] [--replace]
//	    sign the image the tag names, the way cosign v3 attaches a bundle on
//	    a registry without the referrers API (referrers tag sha256-<hex>)
//	testsign ledger --out upgrades.json --genesis genesis.json --chain-id dev
//	                --version vX.Y.Z --image-digest sha256:... [--binary path]
//	                [--rolling vX.Y.Z@sha256:...]...
//	    write a ledger that passes Ledger.Validate: the genesis entry, then
//	    one kind: rolling entry per --rolling, in the order given
//	testsign dbheight --data-dir D
//	    print the committed height of the stopped node on D, read offline
//	    the way gnosupervisor reads it (a snapshot's index announces it)
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/gnolang/gno/gno.land/pkg/upgrades"

	"github.com/samouraiworld/gno-node-supervisor/internal/release"
	"github.com/samouraiworld/gno-node-supervisor/internal/release/releasetest"
	"github.com/samouraiworld/gno-node-supervisor/internal/supervisor"
)

const (
	mtOCIIndex    = "application/vnd.oci.image.index.v1+json"
	mtOCIManifest = "application/vnd.oci.image.manifest.v1+json"
	mtDockerList  = "application/vnd.docker.distribution.manifest.list.v2+json"
	mtDockerV2    = "application/vnd.docker.distribution.manifest.v2+json"
	mtOCIEmpty    = "application/vnd.oci.empty.v1+json"
	mtBundle      = "application/vnd.dev.sigstore.bundle.v0.3+json"

	// The commit go.mod pins; the ledger entry records it.
	defaultCommit = "2162ee2161eb7cb11cf1f5b006cc438bbb458dac"
)

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	var err error
	switch os.Args[1] {
	case "ca":
		err = cmdCA(os.Args[2:])
	case "sign":
		err = cmdSign(os.Args[2:])
	case "ledger":
		err = cmdLedger(os.Args[2:])
	case "dbheight":
		err = cmdDBHeight(os.Args[2:])
	default:
		usage()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "testsign:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: testsign ca|sign|ledger|dbheight [flags] (see the package comment)")
	os.Exit(2)
}

// ---------------------------------------------------------------- ca

func cmdCA(args []string) error {
	fs := flag.NewFlagSet("ca", flag.ExitOnError)
	dir := fs.String("dir", "", "directory for the CA, trusted root and policy (required)")
	chainID := fs.String("chain-id", "dev", "chain the release policy is for")
	_ = fs.Parse(args)
	if *dir == "" {
		return errors.New("--dir is required")
	}
	abs, err := filepath.Abs(*dir)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(abs, 0o700); err != nil {
		return err
	}
	s, err := releasetest.NewSigner()
	if err != nil {
		return err
	}
	if err := s.SaveCA(abs); err != nil {
		return err
	}
	tr, err := s.TrustedRootJSON()
	if err != nil {
		return err
	}
	trPath := filepath.Join(abs, "trusted_root.json")
	if err := os.WriteFile(trPath, tr, 0o644); err != nil {
		return err
	}
	// Identity, issuer and source repository keep gnolang's defaults: the
	// signer signs as gnolang's release workflow.
	policy, err := json.MarshalIndent(map[string]any{
		"chain_id":               *chainID,
		"trusted_root":           trPath,
		"transparency_log":       0,
		"certificate_timestamps": 0,
	}, "", "  ")
	if err != nil {
		return err
	}
	pPath := filepath.Join(abs, "policy.json")
	if err := os.WriteFile(pPath, append(policy, '\n'), 0o644); err != nil {
		return err
	}
	if _, err := release.LoadPolicy(pPath, *chainID); err != nil {
		return err
	}
	fmt.Println(pPath)
	return nil
}

// ---------------------------------------------------------------- sign

func cmdSign(args []string) error {
	def := release.DefaultPolicy("dev")
	fs := flag.NewFlagSet("sign", flag.ExitOnError)
	dir := fs.String("dir", "", "directory of the CA (testsign ca) (required)")
	registry := fs.String("registry", "", "registry base URL, e.g. http://127.0.0.1:5047 (required)")
	repo := fs.String("repo", "gnolang/gno/gnoland", "repository in the registry")
	tag := fs.String("tag", "", "image tag to sign (required)")
	version := fs.String("version", "", "release version the signature is for (default: the tag)")
	subject := fs.String("identity-subject", def.Identity, "certificate subject; {version} is replaced (another value makes a signature the default policy refuses)")
	replace := fs.Bool("replace", false, "drop the image's earlier signatures from the referrers tag instead of adding to them")
	_ = fs.Parse(args)
	if *dir == "" || *registry == "" || *tag == "" {
		return errors.New("--dir, --registry and --tag are required")
	}
	if *version == "" {
		*version = *tag
	}
	s, err := releasetest.LoadSigner(*dir)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	r := &registryClient{base: strings.TrimRight(*registry, "/"), repo: *repo}

	body, mt, err := r.getManifest(ctx, *tag)
	if err != nil {
		return fmt.Errorf("resolve %s: %w", *tag, err)
	}
	digest := digestOf(body)

	bundle, err := s.Sign(releasetest.Identity{
		Subject:          *subject,
		Issuer:           def.Issuer,
		SourceRepository: def.SourceRepository,
	}, digest, *version)
	if err != nil {
		return err
	}

	// Check the signature against the policy testsign ca wrote, and say
	// whether the supervisor will accept it (a wrong identity is a test).
	verdict := "no policy.json in --dir"
	if p, err := release.LoadPolicy(filepath.Join(*dir, "policy.json"), readChainID(*dir)); err == nil {
		v := &release.Verifier{Policy: p}
		if err := v.Verify(bundle, digest, *version); err != nil {
			verdict = "REFUSED by the policy: " + err.Error()
		} else {
			verdict = "accepted by the policy"
		}
	}

	empty := []byte("{}")
	if err := r.pushBlob(ctx, empty); err != nil {
		return err
	}
	if err := r.pushBlob(ctx, bundle); err != nil {
		return err
	}
	sig, err := json.Marshal(map[string]any{
		"schemaVersion": 2,
		"mediaType":     mtOCIManifest,
		"artifactType":  mtBundle,
		"config":        map[string]any{"mediaType": mtOCIEmpty, "digest": digestOf(empty), "size": len(empty)},
		"layers":        []map[string]any{{"mediaType": mtBundle, "digest": digestOf(bundle), "size": len(bundle)}},
		"subject":       map[string]any{"mediaType": mt, "digest": digest, "size": len(body)},
	})
	if err != nil {
		return err
	}
	sigDigest := digestOf(sig)
	if err := r.putManifest(ctx, sigDigest, mtOCIManifest, sig); err != nil {
		return err
	}

	// The referrers tag: an index of every signature of the image.
	refTag := strings.Replace(digest, ":", "-", 1)
	var index struct {
		SchemaVersion int              `json:"schemaVersion"`
		MediaType     string           `json:"mediaType"`
		Manifests     []map[string]any `json:"manifests"`
	}
	old, _, err := r.getManifest(ctx, refTag)
	switch {
	case errors.Is(err, errNotFound), *replace:
	case err != nil:
		return err
	default:
		if err := json.Unmarshal(old, &index); err != nil {
			return fmt.Errorf("referrers index %s: %w", refTag, err)
		}
	}
	index.SchemaVersion, index.MediaType = 2, mtOCIIndex
	index.Manifests = append(index.Manifests, map[string]any{
		"mediaType": mtOCIManifest, "artifactType": mtBundle, "digest": sigDigest, "size": len(sig),
	})
	ib, err := json.Marshal(index)
	if err != nil {
		return err
	}
	if err := r.putManifest(ctx, refTag, mtOCIIndex, ib); err != nil {
		return err
	}
	fmt.Printf("signed %s/%s:%s digest=%s as %s (signature %s, %d in %s); %s\n",
		r.base, r.repo, *tag, digest, strings.ReplaceAll(*subject, "{version}", *version),
		sigDigest, len(index.Manifests), refTag, verdict)
	return nil
}

func readChainID(dir string) string {
	data, err := os.ReadFile(filepath.Join(dir, "policy.json"))
	if err != nil {
		return ""
	}
	var p struct {
		ChainID string `json:"chain_id"`
	}
	_ = json.Unmarshal(data, &p)
	return p.ChainID
}

var errNotFound = errors.New("not found")

type registryClient struct {
	base, repo string
}

func (r *registryClient) url(path string) string { return r.base + "/v2/" + r.repo + path }

func (r *registryClient) do(ctx context.Context, method, u, contentType string, body []byte, accept ...string) (*http.Response, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, u, bytes.NewReader(body))
	if err != nil {
		return nil, nil, err
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	for _, a := range accept {
		req.Header.Add("Accept", a)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	return resp, b, err
}

// getManifest returns the manifest reference names and its media type.
func (r *registryClient) getManifest(ctx context.Context, ref string) ([]byte, string, error) {
	resp, body, err := r.do(ctx, http.MethodGet, r.url("/manifests/"+ref), "", nil,
		mtOCIIndex, mtOCIManifest, mtDockerList, mtDockerV2)
	if err != nil {
		return nil, "", err
	}
	switch {
	case resp.StatusCode == http.StatusNotFound:
		return nil, "", errNotFound
	case resp.StatusCode != http.StatusOK:
		return nil, "", fmt.Errorf("GET manifest %s: %s: %s", ref, resp.Status, body)
	}
	mt := resp.Header.Get("Content-Type")
	if d := resp.Header.Get("Docker-Content-Digest"); d != "" && d != digestOf(body) && !strings.HasPrefix(ref, "sha256-") {
		return nil, "", fmt.Errorf("manifest %s: body digest %s, registry says %s", ref, digestOf(body), d)
	}
	return body, mt, nil
}

func (r *registryClient) pushBlob(ctx context.Context, blob []byte) error {
	d := digestOf(blob)
	if resp, _, err := r.do(ctx, http.MethodHead, r.url("/blobs/"+d), "", nil); err == nil && resp.StatusCode == http.StatusOK {
		return nil
	}
	resp, body, err := r.do(ctx, http.MethodPost, r.url("/blobs/uploads/"), "", nil)
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusAccepted {
		return fmt.Errorf("start upload: %s: %s", resp.Status, body)
	}
	loc, err := url.Parse(resp.Header.Get("Location"))
	if err != nil {
		return err
	}
	if !loc.IsAbs() {
		base, _ := url.Parse(r.base)
		loc = base.ResolveReference(loc)
	}
	q := loc.Query()
	q.Set("digest", d)
	loc.RawQuery = q.Encode()
	resp, body, err = r.do(ctx, http.MethodPut, loc.String(), "application/octet-stream", blob)
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusCreated {
		return fmt.Errorf("upload %s: %s: %s", d, resp.Status, body)
	}
	return nil
}

func (r *registryClient) putManifest(ctx context.Context, ref, mt string, m []byte) error {
	resp, body, err := r.do(ctx, http.MethodPut, r.url("/manifests/"+ref), mt, m)
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusCreated {
		return fmt.Errorf("PUT manifest %s: %s: %s", ref, resp.Status, body)
	}
	return nil
}

func digestOf(b []byte) string {
	s := sha256.Sum256(b)
	return "sha256:" + hex.EncodeToString(s[:])
}

// ---------------------------------------------------------------- ledger

// rollingRE is a --rolling value; Ledger.Validate checks the version.
var rollingRE = regexp.MustCompile(`^v[^@]+@sha256:[0-9a-f]{64}$`)

func cmdLedger(args []string) error {
	fs := flag.NewFlagSet("ledger", flag.ExitOnError)
	out := fs.String("out", "upgrades.json", "ledger file to write")
	genesis := fs.String("genesis", "", "the chain's genesis.json (required)")
	chainID := fs.String("chain-id", "dev", "chain id (must match the genesis)")
	version := fs.String("version", "", "the genesis release, e.g. v9.0.0 (required)")
	digest := fs.String("image-digest", "", "digest of the genesis release image, sha256:<hex> (required)")
	imageRepo := fs.String("image-repo", "ghcr.io/gnolang/gno/gnoland", "image repository of the release")
	commit := fs.String("commit", defaultCommit, "gno commit of the release (40 hex)")
	binary := fs.String("binary", "", "gnoland binary, for the binaries checksum (optional)")
	var rollings []string
	fs.Func("rolling", "a rolling release after the genesis, vX.Y.Z@sha256:<hex> (repeatable)", func(v string) error {
		if !rollingRE.MatchString(v) {
			return fmt.Errorf("%q is not vX.Y.Z@sha256:<64 hex>", v)
		}
		rollings = append(rollings, v)
		return nil
	})
	_ = fs.Parse(args)
	if *genesis == "" || *version == "" || *digest == "" {
		return errors.New("--genesis, --version and --image-digest are required")
	}
	g, err := os.ReadFile(*genesis)
	if err != nil {
		return err
	}
	var gdoc struct {
		ChainID     string    `json:"chain_id"`
		GenesisTime time.Time `json:"genesis_time"`
	}
	if err := json.Unmarshal(g, &gdoc); err != nil {
		return fmt.Errorf("genesis: %w", err)
	}
	if gdoc.ChainID != *chainID {
		return fmt.Errorf("genesis chain_id is %q, not %q", gdoc.ChainID, *chainID)
	}
	gsum := sha256.Sum256(g)
	binSum := strings.Repeat("0", 64)
	if *binary != "" {
		b, err := os.ReadFile(*binary)
		if err != nil {
			return err
		}
		s := sha256.Sum256(b)
		binSum = hex.EncodeToString(s[:])
	}
	entry := func(kind upgrades.Kind, version, digest, binSum string) upgrades.Entry {
		return upgrades.Entry{
			Kind:    kind,
			Version: version,
			Commit:  *commit,
			Image:   upgrades.Image{Ref: *imageRepo + ":" + version, Digest: &digest},
			Binaries: map[string]string{
				"linux/amd64": "https://github.com/gnolang/gno/releases/download/" + version +
					"/gnoland_linux_amd64?checksum=sha256:" + binSum,
			},
			Release: "https://github.com/gnolang/gno/releases/tag/" + version,
		}
	}
	l := &upgrades.Ledger{
		SchemaVersion: upgrades.SchemaVersion,
		ChainID:       *chainID,
		GenesisSHA256: hex.EncodeToString(gsum[:]),
		GenesisTime:   gdoc.GenesisTime.UTC(),
		Upgrades:      []upgrades.Entry{entry(upgrades.KindGenesis, *version, *digest, binSum)},
	}
	// The supervisor runs a rolling release from its image only: the
	// binaries checksum is a placeholder that keeps the entry built.
	for _, r := range rollings {
		v, d, _ := strings.Cut(r, "@")
		l.Upgrades = append(l.Upgrades, entry(upgrades.KindRolling, v, d, strings.Repeat("0", 64)))
	}
	if err := l.Validate(); err != nil {
		return fmt.Errorf("ledger does not validate: %w", err)
	}
	data, err := json.MarshalIndent(l, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(*out, append(data, '\n'), 0o644); err != nil {
		return err
	}
	fmt.Println(*out)
	return nil
}

func cmdDBHeight(args []string) error {
	fs := flag.NewFlagSet("dbheight", flag.ExitOnError)
	dataDir := fs.String("data-dir", "", "the node's data directory (its node must be stopped)")
	_ = fs.Parse(args)
	n, err := supervisor.OpenNode(*dataDir)
	if err != nil {
		return err
	}
	h, _, err := n.DBHeight(n.DBDir())
	if err != nil {
		return err
	}
	fmt.Println(h)
	return nil
}
