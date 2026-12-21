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
	"sync"
	"sync/atomic"
	"time"

	"github.com/samouraiworld/gno-node-supervisor/internal/oci"
)

// The static binary and GNOROOT from the image. GNOROOT holds examples,
// genesis inputs and, for releases before v1.9.0, the standard libraries.
// The supervisor does not check what GNOROOT holds: the layout changes
// between releases. It runs the binary instead (see binaryVersion).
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
// instead of run. BinaryVersion is what the binary printed when it was run
// at preparation (gnoland version): the tree hash proves the binary has not
// changed since, so a cached artifact is not run again to check it.
type artifactRecord struct {
	Version       string `json:"version"`
	Image         string `json:"image"`
	Digest        string `json:"digest"`
	Platform      string `json:"platform"`
	Tree          string `json:"tree"`
	BinaryVersion string `json:"binary_version,omitempty"`
	// Sandboxed: the version check ran in the version sandbox. Earlier
	// supervisors ran the binary as root, which could have rewritten the
	// tree and this record alike: such an artifact is pulled again.
	Sandboxed bool `json:"sandboxed,omitempty"`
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
	// VersionTimeout bounds the run of gnoland version on a pulled image.
	// Zero means defaultVersionTimeout.
	VersionTimeout time.Duration
	// Sandbox says how gnoland version runs. The zero value refuses every
	// run: the binary never runs as root.
	Sandbox VersionSandbox

	// stuckRun: a run of gnoland version could not be stopped. Every later
	// run is refused until the supervisor restarts.
	stuckRun atomic.Bool
	// localRun lets one run of this supervisor wait for the version lock
	// at a time (see versionLock); made once.
	localRun     chan struct{}
	localRunOnce sync.Once
	// lockWait, when set (tests), replaces sharedLockWait's bound.
	lockWait time.Duration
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
	s.pruneVersionDirs()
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

	rec, err := verifyArtifact(final, leg, s.Platform)
	if err == nil && !rec.Sandboxed {
		err = errors.New("cached before the sandboxed release check")
	}
	replace := false
	switch {
	case err == nil:
		// Different release tags can share a digest and its cached tree;
		// the binary reports one version, so only that tag passes.
		if err := checkBinaryVersion(rec.BinaryVersion, leg.Version); err != nil {
			return Artifact{}, fmt.Errorf("%s (%s): %w", leg.Version, digest, err)
		}
		return art, nil
	case errors.Is(err, fs.ErrNotExist):
	default:
		// Replaced once the new pull is complete: a failed pull leaves it,
		// refused all the same, for the next attempt.
		s.Log.Warn("cached artifact failed verification; pulling it again", "version", leg.Version, "dir", final, "err", err)
		replace = true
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
	// A binary that does not run, or prints no version, is not cached: the
	// cause may be passing (a timeout on a loaded host), and a later
	// attempt pulls it again.
	reported, err := s.checkedVersion(ctx, filepath.Join(tmp, "rootfs"), tree)
	if err != nil {
		return Artifact{}, fmt.Errorf("%s (%s): %w", leg.Version, digest, err)
	}
	rec = artifactRecord{
		Version:       leg.Version,
		Image:         leg.Entry.Image.Ref,
		Digest:        digest,
		Platform:      s.Platform,
		Tree:          tree,
		BinaryVersion: reported,
		Sandboxed:     true,
	}
	if err := writeRecord(tmp, rec); err != nil {
		return Artifact{}, err
	}
	if replace {
		if err := os.RemoveAll(final); err != nil {
			return Artifact{}, err
		}
	}
	if err := os.Rename(tmp, final); err != nil {
		return Artifact{}, err
	}
	if err := syncDir(s.Dir); err != nil {
		return Artifact{}, err
	}
	// The image is what its digest says, whatever version it reports: it
	// stays cached, so a retry does not pull it again, and is refused on
	// every use.
	if err := checkBinaryVersion(reported, leg.Version); err != nil {
		return Artifact{}, fmt.Errorf("%s (%s): %w", leg.Version, digest, err)
	}
	s.Log.Info("release image ready", "version", leg.Version, "dir", final)
	return art, nil
}

// checkedVersion runs the binary of the release tree at rootfs (see
// binaryVersion), then hashes the tree again: a run that changed what it is
// checked against is refused. The sandbox gives the binary no write access
// to the tree; the hash proves it.
func (s *Store) checkedVersion(ctx context.Context, rootfs, tree string) (string, error) {
	reported, err := s.binaryVersion(ctx, filepath.Join(rootfs, filepath.FromSlash(imageBinary)))
	if err != nil {
		return "", err
	}
	after, err := treeHash(rootfs)
	if err != nil {
		return "", fmt.Errorf("hashing the release after gnoland version: %w", err)
	}
	if after != tree {
		return "", fmt.Errorf("the release's files changed while gnoland version ran (%s, was %s)", after, tree)
	}
	return reported, nil
}

// versionDirPrefix names the working directories earlier supervisors
// created in the cache for each run of gnoland version. The sandbox needs
// none (the binary runs in /); a run interrupted by a crash or a kill left
// its directory behind.
const versionDirPrefix = ".version-"

// pruneVersionDirs removes those directories: entries of the cache
// directory itself whose name starts with versionDirPrefix, nothing else.
// RemoveAll removes a symbolic link, not what it points to.
func (s *Store) pruneVersionDirs() {
	entries, err := os.ReadDir(s.Dir)
	if err != nil {
		s.Log.Warn("cannot list the cache to prune it", "dir", s.Dir, "err", err)
		return
	}
	for _, e := range entries {
		if !strings.HasPrefix(e.Name(), versionDirPrefix) {
			continue
		}
		p := filepath.Join(s.Dir, e.Name())
		if err := os.RemoveAll(p); err != nil {
			s.Log.Warn("cannot remove a leftover gnoland version directory", "path", p, "err", err)
			continue
		}
		s.Log.Info("removed a leftover gnoland version directory", "path", p)
	}
}

// writeRecord writes rec into dir atomically.
func writeRecord(dir string, rec artifactRecord) error {
	data, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return err
	}
	path := filepath.Join(dir, manifestFile)
	if err := writeFileSync(path+".tmp", data); err != nil {
		return err
	}
	if err := os.Rename(path+".tmp", path); err != nil {
		return err
	}
	return syncDir(dir)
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
	return os.Chmod(bin, 0o755)
}

// verifyArtifact checks a cached artifact against its record and the leg,
// and returns the record. It returns an fs.ErrNotExist error when there is
// nothing cached.
func verifyArtifact(dir string, leg Leg, platform string) (artifactRecord, error) {
	var rec artifactRecord
	data, err := os.ReadFile(filepath.Join(dir, manifestFile))
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			if _, statErr := os.Stat(dir); statErr == nil {
				return rec, errors.New("artifact record is missing")
			}
		}
		return rec, err
	}
	if err := json.Unmarshal(data, &rec); err != nil {
		return rec, fmt.Errorf("artifact record: %w", err)
	}
	if rec.Digest != *leg.Entry.Image.Digest || rec.Platform != platform {
		return rec, fmt.Errorf("artifact record is for %s on %s", rec.Digest, rec.Platform)
	}
	tree, err := treeHash(filepath.Join(dir, "rootfs"))
	if err != nil {
		return rec, err
	}
	if tree != rec.Tree {
		return rec, fmt.Errorf("extracted files hash to %s, the record says %s", tree, rec.Tree)
	}
	return rec, nil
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
