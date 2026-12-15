package supervisor

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	"github.com/gnolang/gno/gno.land/pkg/upgrades"
	"golang.org/x/mod/semver"

	"github.com/samouraiworld/gno-node-supervisor/internal/oci"
)

// The static binary and GNOROOT from the image. GNOROOT holds examples,
// genesis inputs and, for releases before v1.9.0, the standard libraries.
const (
	imageBinary  = "usr/bin/gnoland"
	imageGnoRoot = "gnoroot"
	manifestFile = "artifact.json"
)

// keepFromImage selects the binary, the gnoroot tree, and the directories
// above them (so that a later layer's whiteout of one of those directories
// is honoured).
func keepFromImage(name string) bool {
	switch name {
	case imageBinary, "usr/", "usr/bin/":
		return true
	}
	return strings.HasPrefix(name, imageGnoRoot+"/")
}

// Artifact is a prepared release: a gnoland binary and its GNOROOT.
type Artifact struct {
	Version string
	Digest  string
	Binary  string
	GnoRoot string
}

// artifactRecord is written next to an extracted image. Tree is a hash of
// every extracted file, so an artifact damaged on disk is pulled again
// instead of run.
type artifactRecord struct {
	Version  string `json:"version"`
	Image    string `json:"image"`
	Digest   string `json:"digest"`
	Platform string `json:"platform"`
	Tree     string `json:"tree"`
}

// Store prepares artifacts into a cache directory.
type Store struct {
	Dir      string
	Platform string // os/arch
	Client   *oci.Client
	Log      *slog.Logger
	// Verify checks a signature bundle against an image digest and the
	// version it must be the release of. Signed legs (source A) need it:
	// their bundle is kept next to the artifact and verified again before
	// every start, so a digest written into the state file by someone else
	// cannot run.
	Verify func(bundle []byte, digest, version string) error
	// FetchBundle fetches a signature bundle for digest again, when the
	// cache lost the one kept for a signed leg (a recreated cache volume).
	// It returns only a bundle the policy accepts for version.
	FetchBundle func(ctx context.Context, digest, version string) ([]byte, error)
}

const bundleSuffix = ".bundle.json"

// Prepare returns the artifact for leg, pulling it if the cache does not
// hold a verified copy. A pull is extracted into a temporary directory and
// renamed into place only once complete, so an interrupted pull leaves
// nothing a later run could mistake for an artifact. Each artifact has its
// own lock file, so supervisors (or a prefetch) sharing the cache never pull
// or remove the same artifact at once.
func (s *Store) Prepare(ctx context.Context, leg Leg) (Artifact, error) {
	digest := *leg.Entry.Image.Digest
	osName, arch, _ := strings.Cut(s.Platform, "/")
	final := filepath.Join(s.Dir, strings.TrimPrefix(digest, "sha256:")+"-"+osName+"-"+arch)

	if err := os.MkdirAll(s.Dir, 0o700); err != nil {
		return Artifact{}, err
	}
	if err := checkPrivateDir(s.Dir); err != nil {
		return Artifact{}, fmt.Errorf("cache directory: %w", err)
	}
	lock, err := lockPath(ctx, final+".lock")
	if err != nil {
		return Artifact{}, err
	}
	defer lock.Close()

	if leg.Signed {
		if err := s.checkSignature(ctx, final+bundleSuffix, leg); err != nil {
			return Artifact{}, fmt.Errorf("%s (%s): %w", leg.Version, digest, err)
		}
	}

	art := Artifact{
		Version: leg.Version,
		Digest:  digest,
		Binary:  filepath.Join(final, "rootfs", filepath.FromSlash(imageBinary)),
		GnoRoot: filepath.Join(final, "rootfs", imageGnoRoot),
	}

	switch err := verifyArtifact(final, leg, s.Platform); {
	case err == nil:
		// Different release tags can share a digest and its cached tree.
		if err := checkGnoRoot(art.GnoRoot, leg.Version); err != nil {
			return Artifact{}, err
		}
		return art, nil
	case errors.Is(err, fs.ErrNotExist):
	default:
		s.Log.Warn("cached artifact failed verification; pulling it again", "version", leg.Version, "dir", final, "err", err)
		if err := os.RemoveAll(final); err != nil {
			return Artifact{}, err
		}
	}

	tmp, err := os.MkdirTemp(s.Dir, ".pull-")
	if err != nil {
		return Artifact{}, err
	}
	defer os.RemoveAll(tmp) // a no-op once renamed

	s.Log.Info("pulling release image", "version", leg.Version, "image", leg.Entry.Image.Ref, "digest", digest, "platform", s.Platform)
	if err := s.pull(ctx, leg, filepath.Join(tmp, "rootfs")); err != nil {
		return Artifact{}, fmt.Errorf("pull %s (%s): %w", leg.Version, digest, err)
	}
	tree, err := treeHash(filepath.Join(tmp, "rootfs"))
	if err != nil {
		return Artifact{}, err
	}
	rec, err := json.MarshalIndent(artifactRecord{
		Version:  leg.Version,
		Image:    leg.Entry.Image.Ref,
		Digest:   digest,
		Platform: s.Platform,
		Tree:     tree,
	}, "", "  ")
	if err != nil {
		return Artifact{}, err
	}
	if err := writeFileSync(filepath.Join(tmp, manifestFile), rec); err != nil {
		return Artifact{}, err
	}
	if err := os.Rename(tmp, final); err != nil {
		return Artifact{}, err
	}
	if err := syncDir(s.Dir); err != nil {
		return Artifact{}, err
	}
	s.Log.Info("release image ready", "version", leg.Version, "dir", final)
	return art, nil
}

// checkSignature verifies the signature bundle of a signed leg: the one
// the leg carries (just fetched), which is then kept at path, or the one
// kept at path from an earlier preparation, or fetched again if the cache
// lost it.
func (s *Store) checkSignature(ctx context.Context, path string, leg Leg) error {
	if s.Verify == nil {
		return errors.New("no signature verifier configured for a release resolved from the chain")
	}
	digest := *leg.Entry.Image.Digest
	if leg.Bundle == nil && s.FetchBundle != nil {
		if _, err := os.Lstat(path); errors.Is(err, os.ErrNotExist) {
			s.Log.Warn("the cache holds no signature for this release; fetching it again", "version", leg.Version, "digest", digest)
			b, err := s.FetchBundle(ctx, digest, leg.Version)
			if err != nil {
				return fmt.Errorf("signature bundle: %w", err)
			}
			leg.Bundle = b
		}
	}
	if leg.Bundle != nil {
		if err := s.Verify(leg.Bundle, digest, leg.Version); err != nil {
			return fmt.Errorf("signature: %w", err)
		}
		if err := writeFileSyncMode(path+".tmp", leg.Bundle, 0o600); err != nil {
			return err
		}
		if err := os.Rename(path+".tmp", path); err != nil {
			return err
		}
		return syncDir(s.Dir)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("signature bundle: %w", err)
	}
	if err := s.Verify(b, digest, leg.Version); err != nil {
		return fmt.Errorf("signature: %w", err)
	}
	return nil
}

func (s *Store) pull(ctx context.Context, leg Leg, rootfs string) error {
	ref, err := oci.ParseRef(leg.Entry.Image.Ref)
	if err != nil {
		return err
	}
	layers, err := s.Client.ResolveManifest(ctx, ref, *leg.Entry.Image.Digest, s.Platform)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(rootfs, 0o755); err != nil {
		return err
	}
	blobDir := filepath.Dir(rootfs)
	for _, l := range layers {
		blob, err := s.Client.FetchBlob(ctx, ref, l, blobDir)
		if err != nil {
			return err
		}
		err = oci.ApplyLayer(rootfs, blob, l.MediaType, keepFromImage)
		os.Remove(blob)
		if err != nil {
			return fmt.Errorf("layer %s: %w", l.Digest, err)
		}
	}

	bin := filepath.Join(rootfs, filepath.FromSlash(imageBinary))
	if fi, err := os.Lstat(bin); err != nil || !fi.Mode().IsRegular() {
		return fmt.Errorf("image has no regular file /%s", imageBinary)
	}
	if err := os.Chmod(bin, 0o755); err != nil {
		return err
	}
	return checkGnoRoot(filepath.Join(rootfs, imageGnoRoot), leg.Version)
}

func checkGnoRoot(root, version string) error {
	fi, err := os.Lstat(filepath.Join(root, "gnovm", "stdlibs"))
	if err == nil && fi.IsDir() {
		return nil
	}
	// -0 is the earliest semver prerelease, so this includes v1.9.0-rc.2.
	v, ok := upgrades.ParseVersion(version)
	if errors.Is(err, fs.ErrNotExist) && ok && semver.Compare(v, "v1.9.0-0") >= 0 {
		// The child still receives GNOROOT for examples and genesis inputs.
		if fi, err := os.Lstat(root); err != nil || !fi.IsDir() {
			return fmt.Errorf("image has no /%s directory", imageGnoRoot)
		}
		return nil
	}
	return fmt.Errorf("image has no /%s/gnovm/stdlibs directory", imageGnoRoot)
}

// verifyArtifact checks a cached artifact against its record and the leg.
// It returns an fs.ErrNotExist error when there is nothing cached.
func verifyArtifact(dir string, leg Leg, platform string) error {
	data, err := os.ReadFile(filepath.Join(dir, manifestFile))
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			if _, statErr := os.Stat(dir); statErr == nil {
				return errors.New("artifact record is missing")
			}
		}
		return err
	}
	var rec artifactRecord
	if err := json.Unmarshal(data, &rec); err != nil {
		return fmt.Errorf("artifact record: %w", err)
	}
	if rec.Digest != *leg.Entry.Image.Digest || rec.Platform != platform {
		return fmt.Errorf("artifact record is for %s on %s", rec.Digest, rec.Platform)
	}
	tree, err := treeHash(filepath.Join(dir, "rootfs"))
	if err != nil {
		return err
	}
	if tree != rec.Tree {
		return fmt.Errorf("extracted files hash to %s, the record says %s", tree, rec.Tree)
	}
	return nil
}

// treeHash hashes every path, type, permission, symlink target and file
// content under root, in lexical order.
func treeHash(root string) (string, error) {
	h := sha256.New()
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, p)
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		fmt.Fprintf(h, "%s\x00%s\x00", filepath.ToSlash(rel), info.Mode().String())
		switch {
		case info.Mode()&fs.ModeSymlink != 0:
			target, err := os.Readlink(p)
			if err != nil {
				return err
			}
			fmt.Fprintf(h, "%s\x00", target)
		case info.Mode().IsRegular():
			f, err := os.Open(p)
			if err != nil {
				return err
			}
			fh := sha256.New()
			_, err = io.Copy(fh, f)
			f.Close()
			if err != nil {
				return err
			}
			fmt.Fprintf(h, "%x\x00", fh.Sum(nil))
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	return "sha256:" + hex.EncodeToString(h.Sum(nil)), nil
}

func writeFileSync(path string, data []byte) error {
	return writeFileSyncMode(path, data, 0o644)
}

func writeFileSyncMode(path string, data []byte, mode os.FileMode) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, mode)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// CheckPrivateDir refuses a directory someone else owns or could write in:
// the cache holds what the supervisor runs, and the trusted root it
// verifies signatures with.
func CheckPrivateDir(dir string) error { return checkPrivateDir(dir) }
