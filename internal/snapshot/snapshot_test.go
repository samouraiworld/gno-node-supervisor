package snapshot

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/klauspost/compress/zstd"
)

type tarEntry struct {
	name string
	typ  byte
	body string
	link string
}

func makeArchive(t *testing.T, entries []tarEntry) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw, err := zstd.NewWriter(&buf)
	if err != nil {
		t.Fatal(err)
	}
	tw := tar.NewWriter(zw)
	for _, e := range entries {
		hdr := &tar.Header{Name: e.name, Typeflag: e.typ, Mode: 0o644, Linkname: e.link}
		if e.typ == tar.TypeReg {
			hdr.Size = int64(len(e.body))
		}
		if e.typ == tar.TypeDir {
			hdr.Mode = 0o755
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatal(err)
		}
		if e.typ == tar.TypeReg {
			if _, err := tw.Write([]byte(e.body)); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

var goodEntries = []tarEntry{
	{name: "db/", typ: tar.TypeDir},
	{name: "db/state.db/", typ: tar.TypeDir},
	{name: "db/state.db/000001.sst", typ: tar.TypeReg, body: "state"},
	{name: "db/blockstore.db/", typ: tar.TypeDir},
	{name: "db/blockstore.db/MANIFEST", typ: tar.TypeReg, body: "manifest"},
}

const testFile = "snapshots/test-chain_120_20261211T183026Z.tar.zst"

// site lays out a source directory: index.json, the archive and its
// .sha256. It returns the directory and the entry.
func site(t *testing.T, archive []byte, mutate func(*Index, *string)) (string, Entry) {
	t.Helper()
	dir := t.TempDir()
	sum := sha256.Sum256(archive)
	e := Entry{File: testFile, Height: 120, Size: int64(len(archive)), SHA256: hex.EncodeToString(sum[:])}
	idx := Index{ChainID: "test-chain", Snapshots: []Entry{
		{File: "snapshots/test-chain_100_20261211T180000Z.tar.zst", Height: 100, Size: 1, SHA256: strings.Repeat("a", 64)},
		e,
	}}
	sidecar := e.SHA256 + "  " + e.Name() + "\n"
	if mutate != nil {
		mutate(&idx, &sidecar)
	}
	b, _ := json.Marshal(idx)
	must(t, os.WriteFile(filepath.Join(dir, IndexFile), b, 0o600))
	must(t, os.MkdirAll(filepath.Join(dir, "snapshots"), 0o700))
	must(t, os.WriteFile(filepath.Join(dir, testFile), archive, 0o600))
	if sidecar != "" {
		must(t, os.WriteFile(filepath.Join(dir, testFile+".sha256"), []byte(sidecar), 0o600))
	}
	return dir, e
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestParseSource(t *testing.T) {
	for _, ok := range []string{DefaultSource, "https://example.org/snaps/", "http://127.0.0.1:8080", "/srv/snapshots"} {
		if _, err := ParseSource(ok); err != nil {
			t.Errorf("%s: %v", ok, err)
		}
	}
	for _, bad := range []string{"http://example.org", "ftp://x", "relative/dir", "https://u:p@example.org", "https://example.org/?a=b", ""} {
		if _, err := ParseSource(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestLatestAndFetch(t *testing.T) {
	archive := makeArchive(t, goodEntries)
	dir, want := site(t, archive, nil)
	src, err := ParseSource(dir)
	must(t, err)
	e, err := src.Latest(context.Background(), "test-chain")
	must(t, err)
	if e != want {
		t.Fatalf("latest = %+v, want %+v", e, want)
	}
	if _, err := src.Latest(context.Background(), "other-chain"); err == nil {
		t.Fatal("index of another chain accepted")
	}
	stage := t.TempDir()
	p, err := src.Fetch(context.Background(), e, stage)
	must(t, err)
	if b, _ := os.ReadFile(p); !bytes.Equal(b, archive) {
		t.Fatal("fetched archive differs")
	}
}

func TestFetchOverHTTP(t *testing.T) {
	archive := makeArchive(t, goodEntries)
	dir, _ := site(t, archive, nil)
	srv := httptest.NewServer(http.FileServer(http.Dir(dir)))
	defer srv.Close()
	src, err := ParseSource(srv.URL)
	must(t, err)
	e, err := src.Latest(context.Background(), "test-chain")
	must(t, err)
	if _, err := src.Fetch(context.Background(), e, t.TempDir()); err != nil {
		t.Fatal(err)
	}
}

func TestFetchRefusals(t *testing.T) {
	archive := makeArchive(t, goodEntries)
	cases := map[string]struct {
		mutate func(*Index, *string)
		want   string
	}{
		"no sidecar":         {func(_ *Index, s *string) { *s = "" }, "no checksum, no restore"},
		"sidecar disagrees":  {func(_ *Index, s *string) { *s = strings.Repeat("b", 64) + "  " + filepath.Base(testFile) }, "disagree"},
		"sidecar other name": {func(i *Index, s *string) { *s = i.Snapshots[1].SHA256 + "  other.tar.zst" }, "format"},
		"bad checksum": {func(i *Index, s *string) {
			i.Snapshots[1].SHA256 = strings.Repeat("c", 64)
			*s = i.Snapshots[1].SHA256 + "  " + filepath.Base(testFile)
		}, "does not match"},
		"wrong size": {func(i *Index, _ *string) { i.Snapshots[1].Size++ }, "announces"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			dir, _ := site(t, archive, tc.mutate)
			src, _ := ParseSource(dir)
			e, err := src.Latest(context.Background(), "test-chain")
			must(t, err)
			stage := t.TempDir()
			_, err = src.Fetch(context.Background(), e, stage)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
			if left, _ := os.ReadDir(stage); len(left) != 0 {
				t.Fatalf("staging dir keeps %d files after a refusal", len(left))
			}
		})
	}
	t.Run("no sha256 in index", func(t *testing.T) {
		dir, _ := site(t, archive, func(i *Index, _ *string) {
			for k := range i.Snapshots {
				i.Snapshots[k].SHA256 = ""
			}
		})
		src, _ := ParseSource(dir)
		if _, err := src.Latest(context.Background(), "test-chain"); err == nil || !strings.Contains(err.Error(), "no sha256") {
			t.Fatalf("err = %v", err)
		}
	})
}

func TestExtract(t *testing.T) {
	archive := makeArchive(t, goodEntries)
	p := filepath.Join(t.TempDir(), "a.tar.zst")
	must(t, os.WriteFile(p, archive, 0o600))
	dest := filepath.Join(t.TempDir(), "db.new")
	must(t, Extract(context.Background(), p, dest, Limits{MaxBytes: 1 << 20}))
	b, err := os.ReadFile(filepath.Join(dest, "state.db", "000001.sst"))
	must(t, err)
	if string(b) != "state" {
		t.Fatalf("content %q", b)
	}
	if err := Extract(context.Background(), p, dest, Limits{MaxBytes: 1 << 20}); err == nil {
		t.Fatal("extracted over an existing directory")
	}
}

func TestExtractRefusals(t *testing.T) {
	cases := map[string]struct {
		entries []tarEntry
		lim     Limits
		want    string
	}{
		"escape":           {[]tarEntry{{name: "db/../secrets/x", typ: tar.TypeReg, body: "x"}}, Limits{MaxBytes: 100}, "refused path"},
		"outside db":       {[]tarEntry{{name: "secrets/priv_validator_key.json", typ: tar.TypeReg, body: "x"}}, Limits{MaxBytes: 100}, "outside db/"},
		"absolute":         {[]tarEntry{{name: "/etc/passwd", typ: tar.TypeReg, body: "x"}}, Limits{MaxBytes: 100}, "refused path"},
		"symlink":          {[]tarEntry{{name: "db/", typ: tar.TypeDir}, {name: "db/l", typ: tar.TypeSymlink, link: "/etc"}}, Limits{MaxBytes: 100}, "refused"},
		"hardlink":         {[]tarEntry{{name: "db/", typ: tar.TypeDir}, {name: "db/l", typ: tar.TypeLink, link: "db/x"}}, Limits{MaxBytes: 100}, "refused"},
		"bomb":             {goodEntries, Limits{MaxBytes: 6}, "more than"},
		"no space":         {goodEntries, Limits{MaxBytes: 100, Free: func() (uint64, error) { return 10, nil }, MinFree: 8}, "not enough free space"},
		"db is a file":     {[]tarEntry{{name: "db", typ: tar.TypeReg, body: "x"}}, Limits{MaxBytes: 100}, "not a directory"},
		"too many entries": {goodEntries, Limits{MaxBytes: 100, MaxEntries: 3}, "more than 3 entries"},
		"empty dirs eat space": {[]tarEntry{{name: "db/", typ: tar.TypeDir}, {name: "db/a/", typ: tar.TypeDir}},
			Limits{MaxBytes: 100, Free: func() (uint64, error) { return 5000, nil }, MinFree: 2000}, "not enough free space"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "a.tar.zst")
			must(t, os.WriteFile(p, makeArchive(t, tc.entries), 0o600))
			err := Extract(context.Background(), p, filepath.Join(t.TempDir(), "db.new"), tc.lim)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
			if name == "no space" && !errors.Is(err, ErrNoSpace) {
				t.Fatal("not ErrNoSpace")
			}
		})
	}
}

func TestNeed(t *testing.T) {
	if got := Need(100, 50, 3, 10); got != 100+300+10 {
		t.Fatalf("need = %d", got)
	}
	if got := Need(100, 1000, 3, 10); got != 100+1000+10 {
		t.Fatalf("need = %d", got)
	}
}

func TestExtractCancelled(t *testing.T) {
	p := filepath.Join(t.TempDir(), "a.tar.zst")
	must(t, os.WriteFile(p, makeArchive(t, goodEntries), 0o600))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := Extract(ctx, p, filepath.Join(t.TempDir(), "db.new"), Limits{MaxBytes: 1 << 20}); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
}

// A redirect to plain HTTP is refused: the checksum would come from there.
func TestRedirectToHTTPRefused(t *testing.T) {
	plain := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("{}")) }))
	defer plain.Close()
	tls := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://example.invalid/index.json", http.StatusFound)
	}))
	defer tls.Close()
	src, err := ParseSource(tls.URL)
	must(t, err)
	tr := tls.Client().Transport
	src.Client.Transport = tr
	if _, err := src.Latest(context.Background(), "test-chain"); err == nil || !strings.Contains(err.Error(), "https only") {
		t.Fatalf("err = %v", err)
	}
}
