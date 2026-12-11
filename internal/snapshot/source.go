// Package snapshot finds, downloads, verifies and unpacks node snapshots
// (spec 4.3 step 2, 4.4).
//
// A source publishes index.json, as snapshots.gno.land does:
//
//	{"chain_id": "...", "snapshots": [{"file": "snapshots/<chain>_<height>_<time>.tar.zst",
//	  "height": N, "time": "...", "size": BYTES, "sha256": "<hex>"}]}
//
// and beside each file its checksum, <file>.sha256, in sha256sum's format.
// A snapshot is a tar of the node's db/ directory, compressed with zstd. A
// sha256 is mandatory: no checksum, no restore. It proves integrity only, not
// origin: the checksum comes from the same server.
package snapshot

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

// DefaultSource is the core team's snapshot site.
const DefaultSource = "https://snapshots.gno.land"

// IndexFile is the source's list of snapshots.
const IndexFile = "index.json"

// maxIndexSize bounds index.json and a .sha256 file.
const maxIndexSize = 4 << 20

var (
	// fileRE is the publisher's name for a snapshot: the chain, the height,
	// the time, a letter or a digit first.
	fileRE = regexp.MustCompile(`^snapshots/[A-Za-z0-9][A-Za-z0-9._-]*_[0-9]+_[0-9]{8}T[0-9]{6}Z\.tar\.zst$`)
	hexRE  = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

// Entry is one snapshot a source lists.
type Entry struct {
	File   string    `json:"file"`
	Height int64     `json:"height"`
	Time   time.Time `json:"time"`
	Size   int64     `json:"size"`
	SHA256 string    `json:"sha256"`
}

// Name is the file name of the snapshot, without its directory.
func (e Entry) Name() string { return path.Base(e.File) }

func (e Entry) check() error {
	switch {
	case !fileRE.MatchString(e.File):
		return fmt.Errorf("snapshot file %q is not named as a snapshot", e.File)
	case e.Height < 1:
		return fmt.Errorf("snapshot %s: height %d", e.File, e.Height)
	case e.Size < 1:
		return fmt.Errorf("snapshot %s: size %d", e.File, e.Size)
	case !hexRE.MatchString(e.SHA256):
		return fmt.Errorf("snapshot %s has no sha256: no checksum, no restore", e.File)
	}
	return nil
}

// Index is the content of index.json.
type Index struct {
	ChainID   string  `json:"chain_id"`
	Snapshots []Entry `json:"snapshots"`
}

// Source is where snapshots come from: an HTTPS URL, or a local directory
// with the same layout.
type Source struct {
	// Location is the base URL (https://, or http:// only to a loopback
	// address, for tests) or an absolute directory.
	Location string
	Client   *http.Client
	// StallTimeout ends a download that receives nothing for this long
	// (default 2 minutes).
	StallTimeout time.Duration
}

// smallTimeout bounds the fetch of index.json and of a .sha256 file.
const smallTimeout = 30 * time.Second

// ParseSource checks a --snapshot-source value.
func ParseSource(loc string) (*Source, error) {
	if filepath.IsAbs(loc) {
		return &Source{Location: filepath.Clean(loc)}, nil
	}
	u, err := url.Parse(loc)
	if err != nil {
		return nil, fmt.Errorf("snapshot source %q: %w", loc, err)
	}
	switch {
	case u.Scheme == "https" && u.Host != "":
	case u.Scheme == "http" && isLoopback(u.Hostname()):
		// A local test server only: plain HTTP elsewhere is refused.
	default:
		return nil, fmt.Errorf("snapshot source %q: want an https:// URL or an absolute directory", loc)
	}
	if u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, fmt.Errorf("snapshot source %q: no credentials, query or fragment", loc)
	}
	u.Path = strings.TrimSuffix(u.Path, "/")
	return &Source{Location: u.String(), Client: newClient(u.Scheme == "http")}, nil
}

// newClient follows a redirect only to https (or, for a loopback test
// source, to a loopback address): a redirect to plain HTTP would let anyone
// on the path serve a matching index, checksum and snapshot.
func newClient(loopbackHTTP bool) *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			Proxy:                 http.ProxyFromEnvironment,
			ResponseHeaderTimeout: time.Minute,
			TLSHandshakeTimeout:   30 * time.Second,
		},
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 5 {
				return errors.New("too many redirects")
			}
			switch {
			case req.URL.Scheme == "https":
			case loopbackHTTP && req.URL.Scheme == "http" && isLoopback(req.URL.Hostname()):
			default:
				return fmt.Errorf("redirect to %s://%s refused: https only", req.URL.Scheme, req.URL.Host)
			}
			return nil
		},
	}
}

func isLoopback(host string) bool {
	return host == "localhost" || host == "127.0.0.1" || host == "::1"
}

func (s *Source) local() bool { return filepath.IsAbs(s.Location) }

func (s *Source) client() *http.Client {
	if s.Client != nil {
		return s.Client
	}
	return newClient(false)
}

func (s *Source) stallTimeout() time.Duration {
	if s.StallTimeout > 0 {
		return s.StallTimeout
	}
	return 2 * time.Minute
}

// String is the source as given.
func (s *Source) String() string { return s.Location }

// open returns the content of name, relative to the source, and its length
// (-1 if unknown).
func (s *Source) open(ctx context.Context, name string) (io.ReadCloser, int64, error) {
	if s.local() {
		f, err := os.Open(filepath.Join(s.Location, filepath.FromSlash(name)))
		if err != nil {
			return nil, 0, err
		}
		fi, err := f.Stat()
		if err != nil || !fi.Mode().IsRegular() {
			f.Close()
			return nil, 0, fmt.Errorf("%s is not a regular file", name)
		}
		return f, fi.Size(), nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.Location+"/"+name, nil)
	if err != nil {
		return nil, 0, err
	}
	resp, err := s.client().Do(req)
	if err != nil {
		return nil, 0, err
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, 0, fmt.Errorf("GET %s: %s", name, resp.Status)
	}
	return resp.Body, resp.ContentLength, nil
}

func (s *Source) readSmall(ctx context.Context, name string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, smallTimeout)
	defer cancel()
	rc, _, err := s.open(ctx, name)
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	b, err := io.ReadAll(io.LimitReader(rc, maxIndexSize+1))
	if err != nil {
		return nil, err
	}
	if len(b) > maxIndexSize {
		return nil, fmt.Errorf("%s is larger than %d bytes", name, maxIndexSize)
	}
	return b, nil
}

// Latest returns the highest snapshot the source lists for chainID.
func (s *Source) Latest(ctx context.Context, chainID string) (Entry, error) {
	b, err := s.readSmall(ctx, IndexFile)
	if err != nil {
		return Entry{}, fmt.Errorf("snapshot index: %w", err)
	}
	var idx Index
	if err := json.Unmarshal(b, &idx); err != nil {
		return Entry{}, fmt.Errorf("snapshot index: %w", err)
	}
	if idx.ChainID != chainID {
		return Entry{}, fmt.Errorf("snapshot index is for chain %q, the node is on %q", idx.ChainID, chainID)
	}
	var best Entry
	var errs []error
	for _, e := range idx.Snapshots {
		if err := e.check(); err != nil {
			errs = append(errs, err)
			continue
		}
		if e.Height > best.Height {
			best = e
		}
	}
	if best.Height == 0 {
		return Entry{}, fmt.Errorf("snapshot index lists no usable snapshot: %w", errors.Join(errs...))
	}
	return best, nil
}

// Checksum reads the snapshot's .sha256 file, which must name the snapshot
// and agree with the index: both must be there.
func (s *Source) Checksum(ctx context.Context, e Entry) (string, error) {
	b, err := s.readSmall(ctx, e.File+".sha256")
	if err != nil {
		return "", fmt.Errorf("checksum of %s: %w (no checksum, no restore)", e.Name(), err)
	}
	fields := strings.Fields(string(b))
	if len(fields) != 2 || !hexRE.MatchString(fields[0]) || strings.TrimPrefix(fields[1], "*") != e.Name() {
		return "", fmt.Errorf("checksum of %s: not in sha256sum's format", e.Name())
	}
	if fields[0] != e.SHA256 {
		return "", fmt.Errorf("checksum of %s: the .sha256 file (%s) and the index (%s) disagree", e.Name(), fields[0], e.SHA256)
	}
	return fields[0], nil
}

// ErrChecksum is returned when a downloaded snapshot is not the one announced.
var ErrChecksum = errors.New("snapshot does not match its sha256")

// Fetch downloads the snapshot into dir and verifies its size and sha256.
// It returns the path of the verified file. A file that does not match is
// removed.
func (s *Source) Fetch(ctx context.Context, e Entry, dir string) (string, error) {
	want, err := s.Checksum(ctx, e)
	if err != nil {
		return "", err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	rc, n, err := s.open(ctx, e.File)
	if err != nil {
		return "", fmt.Errorf("download %s: %w", e.Name(), err)
	}
	defer rc.Close()
	if n >= 0 && n != e.Size {
		return "", fmt.Errorf("download %s: the server sends %d bytes, the index announces %d", e.Name(), n, e.Size)
	}
	final := filepath.Join(dir, e.Name())
	part := final + ".part"
	f, err := os.OpenFile(part, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return "", err
	}
	ok := false
	defer func() {
		if !ok {
			f.Close()
			os.Remove(part)
		}
	}()
	h := sha256.New()
	r := &stallReader{r: io.LimitReader(rc, e.Size+1), timeout: s.stallTimeout(), cancel: cancel}
	defer r.stop()
	got, err := io.Copy(io.MultiWriter(f, h), r)
	if err != nil {
		if r.stalled.Load() {
			err = fmt.Errorf("nothing received for %s", s.stallTimeout())
		}
		return "", fmt.Errorf("download %s: %w", e.Name(), err)
	}
	if got != e.Size {
		return "", fmt.Errorf("download %s: got %d bytes, the index announces %d", e.Name(), got, e.Size)
	}
	if sum := hex.EncodeToString(h.Sum(nil)); sum != want {
		return "", fmt.Errorf("%w: %s has sha256 %s, announced %s", ErrChecksum, e.Name(), sum, want)
	}
	if err := f.Sync(); err != nil {
		return "", err
	}
	if err := f.Close(); err != nil {
		return "", err
	}
	if err := os.Rename(part, final); err != nil {
		return "", err
	}
	ok = true
	return final, syncDir(dir)
}
