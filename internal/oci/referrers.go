package oci

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
)

// MediaTypeSigstoreBundle is the media type of a Sigstore bundle (v0.3),
// which cosign v3 attaches to an image as an OCI referrer.
const MediaTypeSigstoreBundle = "application/vnd.dev.sigstore.bundle.v0.3+json"

const (
	maxBundleSize = 1 << 20
	// maxReferrers bounds how many referrers of one image are read: a
	// release has one signature per signing attempt.
	maxReferrers = 32
)

var tagRE = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9._-]{0,127}$`)

// ResolveTag returns the digest of the manifest a tag names now. The tag is
// mutable: the caller pins the digest and verifies it on its own terms.
func (c *Client) ResolveTag(ctx context.Context, r Ref, tag string) (string, error) {
	if !tagRE.MatchString(tag) {
		return "", fmt.Errorf("tag %q is not a valid tag", tag)
	}
	digest, _, mt, err := c.fetchManifestRef(ctx, r, tag)
	if err != nil {
		return "", err
	}
	switch mt {
	case MediaTypeOCIIndex, MediaTypeDockerList, MediaTypeOCIManifest, MediaTypeDockerV2:
		return digest, nil
	}
	return "", fmt.Errorf("tag %s names a %s, not an image", tag, mt)
}

// SignatureBundles returns the Sigstore bundles attached to the image at
// digest, read from the OCI referrers API, or, for a registry without it
// (ghcr.io), from the referrers tag sha256-<hex>. Only manifests whose
// subject is digest and whose one layer is a bundle are read; the caller
// verifies the bundles. No bundle is not an error: the result is empty.
func (c *Client) SignatureBundles(ctx context.Context, r Ref, digest string) ([][]byte, error) {
	if !digestRE.MatchString(digest) {
		return nil, fmt.Errorf("digest %q is not sha256:<64 hex>", digest)
	}
	var index *manifest
	err := c.retry(ctx, func(ctx context.Context) error {
		resp, err := c.get(ctx, r, "/referrers/"+digest, MediaTypeOCIIndex)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(io.LimitReader(resp.Body, maxManifestSize+1))
		if err != nil {
			return retryable(err)
		}
		if len(body) > maxManifestSize {
			return fmt.Errorf("referrers of %s: larger than %d bytes", digest, maxManifestSize)
		}
		index = &manifest{}
		return decodeJSON(body, index)
	})
	if errors.Is(err, ErrNotFound) {
		_, index, _, err = c.fetchManifestRef(ctx, r, strings.Replace(digest, ":", "-", 1))
		if errors.Is(err, ErrNotFound) {
			return nil, nil
		}
	}
	if err != nil {
		return nil, fmt.Errorf("referrers of %s: %w", digest, err)
	}

	var bundles [][]byte
	for i, d := range index.Manifests {
		if i == maxReferrers {
			break
		}
		if d.ArtifactType != "" && d.ArtifactType != MediaTypeSigstoreBundle && d.ArtifactType != mediaTypeOCIEmpty {
			continue
		}
		if !digestRE.MatchString(d.Digest) || d.Size > maxManifestSize {
			continue
		}
		m, mt, err := c.fetchManifest(ctx, r, d.Digest)
		if err != nil {
			return nil, err
		}
		if mt != MediaTypeOCIManifest || m.Subject == nil || m.Subject.Digest != digest || len(m.Layers) != 1 {
			continue
		}
		l := m.Layers[0]
		if l.MediaType != MediaTypeSigstoreBundle || (m.ArtifactType != "" && m.ArtifactType != MediaTypeSigstoreBundle) {
			continue
		}
		if l.Size <= 0 || l.Size > maxBundleSize || !digestRE.MatchString(l.Digest) {
			continue
		}
		b, err := c.fetchSmallBlob(ctx, r, l)
		if err != nil {
			return nil, err
		}
		bundles = append(bundles, b)
	}
	return bundles, nil
}

const mediaTypeOCIEmpty = "application/vnd.oci.empty.v1+json"

// fetchSmallBlob reads a small blob into memory, checking its size and
// digest.
func (c *Client) fetchSmallBlob(ctx context.Context, r Ref, d Descriptor) ([]byte, error) {
	var body []byte
	err := c.retry(ctx, func(ctx context.Context) error {
		resp, err := c.get(ctx, r, "/blobs/"+d.Digest, "")
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		body, err = io.ReadAll(io.LimitReader(resp.Body, d.Size+1))
		if err != nil {
			return retryable(err)
		}
		if int64(len(body)) != d.Size {
			return retryable(fmt.Errorf("blob %s: got %d bytes, want %d", d.Digest, len(body), d.Size))
		}
		if got := sha256Digest(body); got != d.Digest {
			return retryable(fmt.Errorf("blob %s: body has digest %s", d.Digest, got))
		}
		return nil
	})
	return body, err
}

func decodeJSON(b []byte, v any) error { return json.Unmarshal(b, v) }
