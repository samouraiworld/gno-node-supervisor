package supervisor

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gnolang/gno/gno.land/pkg/upgrades"
	"github.com/samouraiworld/gno-node-supervisor/internal/oci"
	"github.com/samouraiworld/gno-node-supervisor/internal/oci/ocitest"
)

var discard = slog.New(slog.NewTextHandler(io.Discard, nil))

// imageLeg pushes a gnoland-shaped image and returns a leg pinned to it.
func imageLeg(t *testing.T, reg *ocitest.Registry, version string, files ...ocitest.File) Leg {
	t.Helper()
	if files == nil {
		files = []ocitest.File{
			gnolandScript(`echo "gnoland version: ` + version + `"`),
			{Name: "gnoroot/gnovm/stdlibs/std/std.gno", Body: "package std"},
			{Name: "etc/os-release", Body: "alpine"},
		}
	}
	digest := reg.PushImage(t, []string{"linux/amd64"}, ocitest.Layer(t, files...))
	return Leg{
		Range:   upgrades.Range{Version: version, From: 1},
		Version: version,
		Entry:   upgrades.Entry{Version: version, Image: upgrades.Image{Ref: "ghcr.io/gnolang/gno/gnoland:" + version, Digest: &digest}},
	}
}

func newStore(t *testing.T, reg *ocitest.Registry) *Store {
	t.Helper()
	c := oci.NewClient()
	c.BaseURL = reg.URL
	c.Backoff = time.Millisecond
	return &Store{Dir: t.TempDir(), Platform: "linux/amd64", Client: c, Log: discard, Sandbox: testSandbox()}
}

// testSandbox runs gnoland version as the test's own user (tests cannot
// change user), without Landlock (the fake binaries are shell scripts),
// and without a process limit (RLIMIT_NPROC counts every process of the
// user). The seccomp filter and the other limits apply.
func testSandbox() VersionSandbox {
	return VersionSandbox{
		UID: uint32(os.Getuid()), GID: uint32(os.Getgid()),
		WithoutLandlock: true, MaxProcs: ^uint64(0), allowSameUser: true,
	}
}

func TestPrepareCachesAndVerifies(t *testing.T) {
	t.Parallel()
	reg := ocitest.New(t)
	leg := imageLeg(t, reg, "v1.8.1")
	s := newStore(t, reg)
	ctx := context.Background()

	art, err := s.Prepare(ctx, leg)
	require.NoError(t, err)
	b, err := os.ReadFile(art.Binary)
	require.NoError(t, err)
	assert.Contains(t, string(b), leg.Version)
	fi, err := os.Stat(art.Binary)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o755), fi.Mode().Perm())
	assert.DirExists(t, filepath.Join(art.GnoRoot, "gnovm", "stdlibs"))
	assert.NoFileExists(t, filepath.Join(filepath.Dir(art.GnoRoot), "etc", "os-release"))

	// A verified cache is used as is.
	served := reg.Total.Load()
	again, err := s.Prepare(ctx, leg)
	require.NoError(t, err)
	assert.Equal(t, art, again)
	assert.Equal(t, served, reg.Total.Load(), "no request for a cached artifact")

	// A damaged cache is pulled again, never run.
	require.NoError(t, os.WriteFile(art.Binary, []byte("tampered"), 0o755))
	again, err = s.Prepare(ctx, leg)
	require.NoError(t, err)
	b, err = os.ReadFile(again.Binary)
	require.NoError(t, err)
	assert.Contains(t, string(b), leg.Version)
	assert.Greater(t, reg.Total.Load(), served)
}

func TestPrepareLeavesNothingOnFailure(t *testing.T) {
	t.Parallel()
	reg := ocitest.New(t)
	leg := imageLeg(t, reg, "v1.0.0")
	reg.Tamper = func(p string, _ int, b []byte) []byte {
		if strings.Contains(p, "/blobs/") {
			return b[:len(b)/2] // the download never completes
		}
		return b
	}
	s := newStore(t, reg)
	_, err := s.Prepare(context.Background(), leg)
	require.Error(t, err)
	entries, err := os.ReadDir(s.Dir)
	require.NoError(t, err)
	for _, e := range entries {
		assert.True(t, strings.HasSuffix(e.Name(), ".lock"),
			"an interrupted pull leaves no artifact and no temporary directory, found %s", e.Name())
	}
}

func TestPrepareRefusesASharedCacheDir(t *testing.T) {
	t.Parallel()
	reg := ocitest.New(t)
	leg := imageLeg(t, reg, "v1.0.0")
	s := newStore(t, reg)
	require.NoError(t, os.Chmod(s.Dir, 0o777))
	_, err := s.Prepare(context.Background(), leg)
	assert.ErrorContains(t, err, "writable by group or others")
	assert.Zero(t, reg.Total.Load(), "nothing pulled")
}

// Two supervisors sharing a cache pull an artifact once and both use it.
func TestPrepareConcurrently(t *testing.T) {
	t.Parallel()
	reg := ocitest.New(t)
	leg := imageLeg(t, reg, "v1.0.0")
	s := newStore(t, reg)
	other := newStore(t, reg)
	other.Dir = s.Dir
	errs := make(chan error, 2)
	for _, st := range []*Store{s, other} {
		go func() {
			_, err := st.Prepare(context.Background(), leg)
			errs <- err
		}()
	}
	require.NoError(t, <-errs)
	require.NoError(t, <-errs)
	served := reg.Total.Load()
	_, err := s.Prepare(context.Background(), leg)
	require.NoError(t, err)
	assert.Equal(t, served, reg.Total.Load())
}

// gnolandScript is a fake gnoland that prints body for gnoland version.
func gnolandScript(body string) ocitest.File {
	return ocitest.File{Name: "usr/bin/gnoland", Body: "#!/bin/sh\n" + body + "\n", Mode: 0o755}
}

// The prepared binary is run (gnoland version), and the release is refused
// unless it reports the version the leg is for. The image's layout is not
// checked: GNOROOT may hold the stdlibs (before v1.9.0) or not.
func TestPrepareChecksBinaryVersion(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		version string // the leg's
		script  string // what gnoland version runs; "" for no binary
		noRoot  bool   // no gnoroot in the image
		want    string // error substring; "" for success
		cached  bool   // a refused image stays in the cache
		short   bool   // a 300ms timeout instead of the default
		raw     string // the binary's bytes, instead of a script
	}{
		"match v1.8.1, stdlibs in gnoroot":   {version: "v1.8.1", script: `echo "gnoland version: v1.8.1"`},
		"match v1.9.0, embedded stdlibs":     {version: "v1.9.0", script: `echo "gnoland version: v1.9.0"`, noRoot: true},
		"prerelease":                         {version: "v1.9.0-rc.2", script: `echo "gnoland version: v1.9.0-rc.2"`},
		"build metadata ignored":             {version: "v1.9.0", script: `echo "gnoland version: v1.9.0+linux.amd64"`},
		"mismatch":                           {version: "v1.9.0", script: `echo "gnoland version: v1.8.1"`, want: `reports version "v1.8.1", the release is v1.9.0`, cached: true},
		"prerelease of the release":          {version: "v1.9.0", script: `echo "gnoland version: v1.9.0-rc.2"`, want: `reports version "v1.9.0-rc.2"`, cached: true},
		"release of the prerelease":          {version: "v1.9.0-rc.2", script: `echo "gnoland version: v1.9.0"`, want: `reports version "v1.9.0"`, cached: true},
		"version not set at build":           {version: "v1.9.0", script: `echo "gnoland version: develop"`, want: `reports version "develop"`, cached: true},
		"unparsable output":                  {version: "v1.9.0", script: `echo "v1.9.0"`, want: `not "gnoland version: <version>"`},
		"two words":                          {version: "v1.9.0", script: `echo "gnoland version: v1.9.0 v1.8.1"`, want: `not "gnoland version: <version>"`},
		"two lines":                          {version: "v1.9.0", script: `printf 'gnoland version: v1.9.0\ngnoland version: v1.8.1\n'`, want: `not "gnoland version: <version>"`},
		"no output":                          {version: "v1.9.0", script: `true`, want: `not "gnoland version: <version>"`},
		"non-zero exit":                      {version: "v1.9.0", script: `echo "gnoland version: v1.9.0"; echo boom >&2; exit 3`, want: `exit status 3 (stderr: "boom\n")`},
		"unknown subcommand":                 {version: "v1.9.0", script: `echo "flag provided but not defined" >&2; exit 1`, want: "exit status 1"},
		"timeout":                            {version: "v1.9.0", script: `sleep 30; echo "gnoland version: v1.9.0"`, want: "did not finish within 300ms", short: true},
		"timeout with a child holding pipes": {version: "v1.9.0", script: `sleep 30 & sleep 30`, want: "did not finish within 300ms", short: true},
		// The group is killed once the leader exits: the pipes close.
		"exit with a child holding pipes":    {version: "v1.9.0", script: `sleep 30 & echo "gnoland version: v1.9.0"`},
		"output too large":                   {version: "v1.9.0", script: `echo "gnoland version: v1.9.0"; head -c 10000 /dev/zero`, want: "printed more than 4096 bytes"},
		"endless output, stopped at the cap": {version: "v1.9.0", script: `yes`, want: "printed more than 4096 bytes"},
		"stderr quoted, bounded":             {version: "v1.9.0", script: `yes x | head -c 1000 >&2; exit 1`, want: `(stderr: "x\nx\n`},
		"build metadata not semver":          {version: "v1.9.0", script: `echo "gnoland version: v1.9.0+not!semver"`, want: `reports version "v1.9.0+not!semver"`, cached: true},
		"missing binary":                     {version: "v1.9.0", want: "no regular file /usr/bin/gnoland"},
		"not an executable format":           {version: "v1.9.0", raw: "\x7fELF but not really", want: "exec format error"},
		"empty environment, runs in /":       {version: "v1.9.0", script: `[ -z "$HOME$GNOROOT$USER" ] && [ "$(pwd)" = / ] && echo "gnoland version: v1.9.0"`},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			reg := ocitest.New(t)
			files := []ocitest.File{{Name: "etc/os-release", Body: "alpine"}}
			switch {
			case tc.script != "":
				files = append(files, gnolandScript(tc.script))
			case tc.raw != "":
				files = append(files, ocitest.File{Name: "usr/bin/gnoland", Body: tc.raw, Mode: 0o755})
			}
			if !tc.noRoot {
				files = append(files, ocitest.File{Name: "gnoroot/gnovm/stdlibs/std/std.gno", Body: "package std"})
			}
			leg := imageLeg(t, reg, tc.version, files...)
			s := newStore(t, reg)
			if tc.short {
				s.VersionTimeout = 300 * time.Millisecond
			}
			ctx := context.Background()
			start := time.Now()
			art, err := s.Prepare(ctx, leg)
			assert.Less(t, time.Since(start), 10*time.Second, "the run is bounded, not by the 30s timeout")
			if tc.want == "" {
				require.NoError(t, err)
				assert.FileExists(t, art.Binary)
				return
			}
			require.ErrorContains(t, err, tc.want)
			require.ErrorContains(t, err, tc.version+" (sha256:", "the error names the release")
			assert.Less(t, len(err.Error()), 800, "the error quotes a bounded part of the output")

			entries, err := os.ReadDir(s.Dir)
			require.NoError(t, err)
			var names []string
			for _, e := range entries {
				if !strings.HasSuffix(e.Name(), ".lock") {
					names = append(names, e.Name())
				}
			}
			if !tc.cached {
				assert.Empty(t, names, "nothing cached, no temporary directory left")
				return
			}
			assert.Len(t, names, 1, "the image stays cached")
			served := reg.Total.Load()
			_, err = s.Prepare(ctx, leg)
			require.ErrorContains(t, err, tc.want, "and is refused on every use")
			assert.Equal(t, served, reg.Total.Load(), "without a pull")
		})
	}
}

// A cancelled caller gets its own error, not a timeout, and nothing cached.
func TestPrepareCancelledDuringVersion(t *testing.T) {
	t.Parallel()
	reg := ocitest.New(t)
	started := filepath.Join(t.TempDir(), "started")
	leg := imageLeg(t, reg, "v1.9.0", gnolandScript(`touch `+started+`; sleep 30`))
	s := newStore(t, reg)
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		for {
			if _, err := os.Stat(started); err == nil {
				cancel()
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()
	_, err := s.Prepare(ctx, leg)
	require.ErrorIs(t, err, context.Canceled)
	assert.NotContains(t, err.Error(), "did not finish")
	entries, err := os.ReadDir(s.Dir)
	require.NoError(t, err)
	for _, e := range entries {
		assert.True(t, strings.HasSuffix(e.Name(), ".lock"), "nothing left: %s", e.Name())
	}
}

// A caller cancelled before the binary starts gets its own error, and the
// supervisor does not crash on a process that never started.
func TestPrepareCancelledBeforeVersion(t *testing.T) {
	t.Parallel()
	reg := ocitest.New(t)
	leg := imageLeg(t, reg, "v1.9.0")
	s := newStore(t, reg)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := s.binaryVersion(ctx, filepath.Join(t.TempDir(), "missing"))
	require.ErrorContains(t, err, "no regular file")
	art, err := s.Prepare(context.Background(), leg)
	require.NoError(t, err)
	_, err = s.binaryVersion(ctx, art.Binary)
	require.ErrorIs(t, err, context.Canceled)
}

// A cached artifact is not run again: its record holds what the binary
// printed, and its tree hash proves the binary did not change. A cache
// written before the check existed is run once, then recorded.
func TestPrepareChecksTheCacheWithoutRunningIt(t *testing.T) {
	t.Parallel()
	reg := ocitest.New(t)
	// One directory per run: the sandbox lets the binary write no byte
	// into a file (RLIMIT_FSIZE 0).
	runs := t.TempDir()
	run := `mktemp -d -p ` + runs + ` >/dev/null; `
	leg := imageLeg(t, reg, "v1.9.0", gnolandScript(run+`echo "gnoland version: v1.9.0"`))
	s := newStore(t, reg)
	ctx := context.Background()
	countRuns := func() int {
		entries, err := os.ReadDir(runs)
		require.NoError(t, err)
		return len(entries)
	}

	art, err := s.Prepare(ctx, leg)
	require.NoError(t, err)
	assert.Equal(t, 1, countRuns())
	_, err = s.Prepare(ctx, leg)
	require.NoError(t, err)
	assert.Equal(t, 1, countRuns(), "a cache hit does not run the binary")

	// A tag that points at the same digest for another release is refused.
	other := imageLeg(t, reg, "v1.8.1", gnolandScript(run+`echo "gnoland version: v1.9.0"`))
	require.Equal(t, *leg.Entry.Image.Digest, *other.Entry.Image.Digest)
	_, err = s.Prepare(ctx, other)
	require.ErrorContains(t, err, `reports version "v1.9.0", the release is v1.8.1`)
	assert.Equal(t, 1, countRuns())

	// A record written before the sandboxed check (no version, or a version
	// from a run as root, which could have rewritten the tree and the
	// record): the artifact is pulled again and checked in the sandbox,
	// once.
	record := filepath.Join(filepath.Dir(filepath.Dir(filepath.Dir(filepath.Dir(art.Binary)))), manifestFile)
	readRecord := func() artifactRecord {
		var rec artifactRecord
		b, err := os.ReadFile(record)
		require.NoError(t, err)
		require.NoError(t, json.Unmarshal(b, &rec))
		return rec
	}
	rec := readRecord()
	assert.Equal(t, "v1.9.0", rec.BinaryVersion)
	assert.True(t, rec.Sandboxed)
	n := countRuns()
	for _, old := range []artifactRecord{
		{Version: rec.Version, Image: rec.Image, Digest: rec.Digest, Platform: rec.Platform, Tree: rec.Tree},
		{Version: rec.Version, Image: rec.Image, Digest: rec.Digest, Platform: rec.Platform, Tree: rec.Tree, BinaryVersion: "v1.9.0"},
	} {
		b, err := json.Marshal(old)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(record, b, 0o644))
		served := reg.Total.Load()
		_, err = s.Prepare(ctx, leg)
		require.NoError(t, err)
		n++
		assert.Equal(t, n, countRuns(), "the binary ran again")
		assert.Greater(t, reg.Total.Load(), served, "pulled again")
		assert.True(t, readRecord().Sandboxed)
		_, err = s.Prepare(ctx, leg)
		require.NoError(t, err)
		assert.Equal(t, n, countRuns(), "once")
	}
}

// A signed leg (source A) runs only with a signature bundle the verifier
// accepts: the one fetched with it, kept next to the artifact and verified
// again before every start, so a digest written into the state file by
// someone else cannot run.
func TestPrepareSignedLeg(t *testing.T) {
	t.Parallel()
	reg := ocitest.New(t)
	leg := imageLeg(t, reg, "v1.3.0")
	leg.Signed = true
	s := newStore(t, reg)
	ctx := context.Background()
	good := []byte(`{"good":true}`)
	s.Verify = func(b []byte, digest, version string) error {
		if string(b) != string(good) || digest != *leg.Entry.Image.Digest || version != "v1.3.0" {
			return errors.New("bad signature")
		}
		return nil
	}

	_, err := s.Prepare(ctx, leg)
	require.ErrorContains(t, err, "signature bundle", "no bundle fetched nor kept")

	bad := leg
	bad.Bundle = []byte(`{"good":false}`)
	_, err = s.Prepare(ctx, bad)
	require.ErrorContains(t, err, "bad signature")

	fetched := leg
	fetched.Bundle = good
	_, err = s.Prepare(ctx, fetched)
	require.NoError(t, err)
	_, err = s.Prepare(ctx, leg)
	require.NoError(t, err, "the kept bundle verifies again")

	// The kept bundle replaced by another: refused before the start.
	matches, err := filepath.Glob(filepath.Join(s.Dir, "*"+bundleSuffix))
	require.NoError(t, err)
	require.Len(t, matches, 1)
	require.NoError(t, os.WriteFile(matches[0], []byte(`{"good":false}`), 0o600))
	_, err = s.Prepare(ctx, leg)
	require.ErrorContains(t, err, "bad signature")

	// The kept bundle lost (a recreated cache): fetched again, and verified.
	require.NoError(t, os.Remove(matches[0]))
	var fetches int
	s.FetchBundle = func(_ context.Context, digest, version string) ([]byte, error) {
		fetches++
		return good, nil
	}
	_, err = s.Prepare(ctx, leg)
	require.NoError(t, err)
	assert.Equal(t, 1, fetches)
	_, err = s.Prepare(ctx, leg)
	require.NoError(t, err)
	assert.Equal(t, 1, fetches, "kept again")
	require.NoError(t, os.Remove(matches[0]))
	s.FetchBundle = func(context.Context, string, string) ([]byte, error) { return []byte(`{"good":false}`), nil }
	_, err = s.Prepare(ctx, leg)
	require.ErrorContains(t, err, "bad signature", "a fetched bundle is verified like any other")

	s.Verify = nil
	_, err = s.Prepare(ctx, fetched)
	require.ErrorContains(t, err, "no signature verifier")
}

// A run that changes the release tree it is checked against is refused,
// and nothing is cached. (Without Landlock, as the test's own user, the
// fake can add and remove files in the tree; the sandbox's user and
// Landlock prevent it in production, the hash proves it.)
func TestPrepareRefusesATreeChangedByTheRun(t *testing.T) {
	t.Parallel()
	reg := ocitest.New(t)
	for name, change := range map[string]string{
		"file added":      `touch "$d/added"`,
		"file removed":    `rm "$d/gnovm/stdlibs/std/std.gno"`,
		"directory added": `mkdir "$d/gnovm/added"`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newStore(t, reg)
			script := `for d in ` + s.Dir + `/.pull-*/rootfs/gnoroot; do ` + change + `; done; echo "gnoland version: v1.9.0"`
			leg := imageLeg(t, reg, "v1.9.0", gnolandScript(script),
				ocitest.File{Name: "gnoroot/gnovm/stdlibs/std/std.gno", Body: "package std"})
			_, err := s.Prepare(context.Background(), leg)
			require.ErrorContains(t, err, "the release's files changed while gnoland version ran")
			require.ErrorContains(t, err, "v1.9.0 (sha256:")
			entries, err := os.ReadDir(s.Dir)
			require.NoError(t, err)
			for _, e := range entries {
				assert.True(t, strings.HasSuffix(e.Name(), ".lock"), "nothing cached: %s", e.Name())
			}
		})
	}
}

// Prepare removes the working directories earlier supervisors left in the
// cache (.version-*), and nothing else: not other entries, not what a
// .version-* symbolic link points to.
func TestPrepareRemovesLeftoverVersionDirs(t *testing.T) {
	t.Parallel()
	reg := ocitest.New(t)
	s := newStore(t, reg)
	outside := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(outside, "keep"), []byte("x"), 0o600))
	mk := func(name string) string {
		p := filepath.Join(s.Dir, name)
		require.NoError(t, os.MkdirAll(p, 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(p, "f"), []byte("x"), 0o600))
		return p
	}
	require.NoError(t, os.MkdirAll(s.Dir, 0o700))
	leftovers := []string{mk(".version-123"), mk(".version-abc"), filepath.Join(s.Dir, ".version-file"), filepath.Join(s.Dir, ".version-link")}
	require.NoError(t, os.WriteFile(leftovers[2], nil, 0o600))
	require.NoError(t, os.Symlink(outside, leftovers[3]))
	kept := []string{mk(".pull-1"), mk("version-1"), mk("x.version-1"), filepath.Join(outside, "keep")}

	_, err := s.Prepare(context.Background(), imageLeg(t, reg, "v1.9.0"))
	require.NoError(t, err)
	for _, p := range leftovers {
		_, err := os.Lstat(p)
		assert.ErrorIs(t, err, os.ErrNotExist, p)
	}
	for _, p := range kept {
		_, err := os.Lstat(p)
		assert.NoError(t, err, p)
	}
}

// A cached artifact pulled again (here: one cached before the sandboxed
// check) is replaced only once the new pull is complete: a failed pull
// leaves it in place, refused all the same, and a later attempt succeeds.
func TestPrepareReplacesOnlyAfterACompletePull(t *testing.T) {
	t.Parallel()
	reg := ocitest.New(t)
	var broken atomic.Bool
	reg.Tamper = func(path string, _ int, body []byte) []byte {
		if broken.Load() && strings.Contains(path, "/blobs/") {
			return append([]byte("x"), body...)
		}
		return body
	}
	leg := imageLeg(t, reg, "v1.9.0")
	s := newStore(t, reg)
	ctx := context.Background()
	art, err := s.Prepare(ctx, leg)
	require.NoError(t, err)
	dir := filepath.Dir(filepath.Dir(filepath.Dir(filepath.Dir(art.Binary))))
	record := filepath.Join(dir, manifestFile)
	b, err := os.ReadFile(record)
	require.NoError(t, err)
	var rec artifactRecord
	require.NoError(t, json.Unmarshal(b, &rec))
	rec.Sandboxed = false
	b, err = json.Marshal(rec)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(record, b, 0o644))

	broken.Store(true)
	_, err = s.Prepare(ctx, leg)
	require.Error(t, err)
	assert.FileExists(t, art.Binary, "the cached tree stays until a pull completes")
	assert.FileExists(t, record)

	broken.Store(false)
	_, err = s.Prepare(ctx, leg)
	require.NoError(t, err)
	b, err = os.ReadFile(record)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(b, &rec))
	assert.True(t, rec.Sandboxed)
}
