package supervisor

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gnolang/gno/gno.land/pkg/upgrades"
)

// fixtureDigest is the image digest fixtureLedger gives entry i.
func fixtureDigest(i int) string {
	return "sha256:" + strings.Repeat(string("0123456789abcdef"[(i+1)%16]), 64)
}

func marshalLedger(t *testing.T, l *upgrades.Ledger) []byte {
	t.Helper()
	data, err := json.Marshal(l)
	require.NoError(t, err)
	return data
}

func TestAcceptLedgerAppendsRolling(t *testing.T) {
	base := fixtureLedger(t, testSHA, testEntries...)
	fetched := fixtureLedger(t, testSHA, append(testEntries, fixtureEntry{version: "v1.2.1", halt: rolling})...)
	switches := []Switch{
		{Height: 30, Version: "v1.1.0", Digest: fixtureDigest(1)},
		{Height: 60, Version: "v1.2.0", Digest: fixtureDigest(3)},
		// An init record is not a halt: it names whatever ran at its height.
		{Height: 45, Version: "v1.1.1", Digest: fixtureDigest(2), Init: true},
	}
	got, err := AcceptLedger(base, marshalLedger(t, fetched), switches)
	require.NoError(t, err)
	assert.Equal(t, fetched, got)
}

func TestAcceptLedgerDropsPendingLast(t *testing.T) {
	base := fixtureLedger(t, testSHA, append(testEntries, fixtureEntry{version: "v1.2.1", halt: rolling, pending: true})...)
	fetched := fixtureLedger(t, testSHA, testEntries...)
	got, err := AcceptLedger(base, marshalLedger(t, fetched), nil)
	require.NoError(t, err)
	assert.Equal(t, fetched, got)
}

// gno dropped the pending row of v1.6.0, a coordinated upgrade, from its
// ledger: a fetched ledger may drop the pending last entry of the ledger the
// node runs on, a halt included.
func TestAcceptLedgerDropsPendingHalt(t *testing.T) {
	base := fixtureLedger(t, testSHA, append(testEntries, fixtureEntry{version: "v1.3.0", halt: 90, pending: true})...)
	fetched := fixtureLedger(t, testSHA, append(testEntries, fixtureEntry{version: "v1.2.1", halt: rolling})...)
	got, err := AcceptLedger(base, marshalLedger(t, fetched), nil)
	require.NoError(t, err)
	assert.Equal(t, fetched, got)
}

func TestAcceptLedgerChangesPendingLast(t *testing.T) {
	base := fixtureLedger(t, testSHA, append(testEntries, fixtureEntry{version: "v1.2.1", halt: rolling, pending: true})...)
	fetched := fixtureLedger(t, testSHA, append(testEntries, fixtureEntry{version: "v1.2.2", halt: rolling})...)
	got, err := AcceptLedger(base, marshalLedger(t, fetched), nil)
	require.NoError(t, err)
	assert.Equal(t, fetched, got)
}

// Upstream fills a fact in once it happens, on entries already built: the
// halt time after the halt, the image the network ran a version as.
func TestAcceptLedgerFillsFacts(t *testing.T) {
	base := fixtureLedger(t, testSHA, testEntries...)
	base.Upgrades[1].HaltTime = nil
	fetched := fixtureLedger(t, testSHA, testEntries...)
	ranAs := "sha256:" + strings.Repeat("e", 64)
	fetched.Upgrades[1].RanAs = &ranAs
	got, err := AcceptLedger(base, marshalLedger(t, fetched), nil)
	require.NoError(t, err)
	assert.Equal(t, fetched, got)
}

func TestAcceptLedgerPendingAtSwitch(t *testing.T) {
	base := fixtureLedger(t, testSHA, testEntries[:3]...)
	fetched := fixtureLedger(t, testSHA, append(testEntries[:3:3], fixtureEntry{version: "v1.2.0", halt: 60, pending: true})...)
	switches := []Switch{{Height: 60, Version: "v1.2.0", Digest: fixtureDigest(3)}}
	got, err := AcceptLedger(base, marshalLedger(t, fetched), switches)
	require.NoError(t, err)
	assert.Equal(t, fetched, got)
}

func TestAcceptLedgerRefuses(t *testing.T) {
	// The base stops before v1.2.0, so the switch rules see the halt at 60
	// as an addition of the fetched ledger.
	base := fixtureLedger(t, testSHA, testEntries[:3]...)
	full := func() *upgrades.Ledger { return fixtureLedger(t, testSHA, testEntries...) }
	other := "sha256:" + strings.Repeat("f", 64)

	cases := map[string]struct {
		base     *upgrades.Ledger // the default one when nil
		data     func() []byte
		switches []Switch
		want     string
	}{
		"malformed JSON": {data: func() []byte { return []byte(`{"chain_id":`) }, want: "parse"},
		"invalid": {data: func() []byte {
			l := full()
			l.Upgrades[2].Commit = "not-a-commit"
			return marshalLedger(t, l)
		}, want: "invalid"},
		"other chain id": {data: func() []byte {
			l := full()
			l.ChainID = "other-1"
			return marshalLedger(t, l)
		}, want: "chain id"},
		"other genesis": {data: func() []byte {
			return marshalLedger(t, fixtureLedger(t, strings.Repeat("1", 64), testEntries...))
		}, want: "genesis sha256"},
		"complete entry changed": {data: func() []byte {
			l := full()
			l.Upgrades[1].Image.Digest = &other
			return marshalLedger(t, l)
		}, want: "differs"},
		"a set halt time changed": {data: func() []byte {
			l := full()
			later := l.Upgrades[1].HaltTime.Add(time.Minute)
			l.Upgrades[1].HaltTime = &later
			return marshalLedger(t, l)
		}, want: "halt_time"},
		"a set fact nulled": {
			base: func() *upgrades.Ledger {
				l := full()
				l.Upgrades[1].RanAs = &other
				return l
			}(),
			data: func() []byte { return marshalLedger(t, full()) },
			want: "ran_as",
		},
		// Only the last entry may be pending: one without a digest before it
		// is compared all the same.
		"a digest-less middle entry rewritten": {
			base: func() *upgrades.Ledger {
				l := full()
				l.Upgrades[1].Image.Digest = nil
				return l
			}(),
			data: func() []byte {
				l := full()
				l.Upgrades[1].Commit = strings.Repeat("9", 40)
				return marshalLedger(t, l)
			},
			want: "commit",
		},
		"complete entry removed": {data: func() []byte {
			return marshalLedger(t, fixtureLedger(t, testSHA, testEntries[:2]...))
		}, want: "missing"},
		"another version at a switch": {
			data:     func() []byte { return marshalLedger(t, full()) },
			switches: []Switch{{Height: 60, Version: "v1.3.0", Digest: fixtureDigest(3)}},
			want:     "switched to v1.3.0",
		},
		"another digest at a switch": {
			data:     func() []byte { return marshalLedger(t, full()) },
			switches: []Switch{{Height: 60, Version: "v1.2.0", Digest: other}},
			want:     "digest",
		},
		"the switch's version at another height": {
			data:     func() []byte { return marshalLedger(t, full()) },
			switches: []Switch{{Height: 50, Version: "v1.2.0", Digest: fixtureDigest(3)}},
			want:     "halts at height 60",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			b := base
			if tc.base != nil {
				b = tc.base
			}
			got, err := AcceptLedger(b, tc.data(), tc.switches)
			require.Error(t, err)
			assert.Nil(t, got)
			assert.Contains(t, err.Error(), tc.want)
		})
	}
}

func TestFetchLedgerLimits(t *testing.T) {
	good := []byte(`{"chain_id":"test-chain-1"}`)
	mux := http.NewServeMux()
	mux.HandleFunc("/missing", func(w http.ResponseWriter, _ *http.Request) { http.NotFound(w, nil) })
	mux.HandleFunc("/big", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(make([]byte, maxLedgerBytes+1))
	})
	mux.HandleFunc("/limit", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(make([]byte, maxLedgerBytes))
	})
	mux.HandleFunc("/good", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(good) })
	srv := httptest.NewServer(mux)
	defer srv.Close()
	ctx := context.Background()

	_, err := fetchLedger(ctx, srv.Client(), srv.URL+"/missing")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "404")

	_, err = fetchLedger(ctx, srv.Client(), srv.URL+"/big")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "1 MiB")

	data, err := fetchLedger(ctx, srv.Client(), srv.URL+"/limit")
	require.NoError(t, err)
	assert.Len(t, data, maxLedgerBytes)

	data, err = fetchLedger(ctx, srv.Client(), srv.URL+"/good")
	require.NoError(t, err)
	assert.Equal(t, good, data)
}

func TestValidPatchURL(t *testing.T) {
	for _, ok := range []string{"https://x", "http://127.0.0.1:8080/u.json", "http://[::1]:8080/u.json"} {
		assert.NoError(t, ValidPatchURL(ok), ok)
	}
	for _, bad := range []string{"http://example.com", "file:///x", "http://localhost/u.json", "https://", "ftp://x", "::"} {
		assert.Error(t, ValidPatchURL(bad), bad)
	}
	assert.NoError(t, ValidPatchURL("https://x/u.json?token=s3cret"), "a query is kept, and redacted when shown")
	// Credentials would be quoted in alerts and logs: refused, and not
	// quoted in the error either.
	for _, bad := range []string{"https://me:s3cret@x/u.json", "https://s3cret@x/u.json", "http://me:s3cret@127.0.0.1/u.json"} {
		err := ValidPatchURL(bad)
		require.Error(t, err, bad)
		assert.NotContains(t, err.Error(), "s3cret")
	}
	assert.NotContains(t, ValidPatchURL("http://example.com/u.json?token=s3cret").Error(), "s3cret")
}

func TestRedactPatchURL(t *testing.T) {
	for raw, want := range map[string]string{
		"https://x/u.json":                    "https://x/u.json",
		"https://x/u.json?token=s3cret#frag":  "https://x/u.json?xxxxx",
		"https://me:s3cret@x:8443/u.json?a=b": "https://x:8443/u.json?xxxxx",
		"http://127.0.0.1:8080/u.json":        "http://127.0.0.1:8080/u.json",
		"::not a url?token=s3cret":            "(unparseable URL)",
	} {
		assert.Equal(t, want, RedactPatchURL(raw), raw)
	}
}

func TestDefaultPatchURL(t *testing.T) {
	const prefix = "https://raw.githubusercontent.com/gnolang/gno/chain/mainnet/misc/deployments/"
	u, err := DefaultPatchURL("gnoland-1")
	require.NoError(t, err)
	assert.Equal(t, prefix+"mainnet.gno.land/upgrades.json", u)
	u, err = DefaultPatchURL("onyx-1")
	require.NoError(t, err)
	assert.Equal(t, prefix+"onyx.gno.land/upgrades.json", u)
	_, err = DefaultPatchURL("test11")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "--patch-ledger-url")
}

func TestNewPatchClient(t *testing.T) {
	okHandler := func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) }
	redirect := func(to *string) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, *to, http.StatusFound) }
	}
	var tlsTarget, plainTarget, localhostTarget string
	remoteTarget := "http://example.com/u.json"

	var tlsSameHost, tlsOtherPort, tlsOtherHost string
	tlsMux := http.NewServeMux()
	tlsMux.HandleFunc("/ok", okHandler)
	tlsMux.HandleFunc("/to-http", redirect(&plainTarget))
	tlsMux.HandleFunc("/same-host", redirect(&tlsSameHost))
	tlsMux.HandleFunc("/to-other-port", redirect(&tlsOtherPort))
	tlsMux.HandleFunc("/to-other-host", redirect(&tlsOtherHost))
	tlsSrv := httptest.NewTLSServer(tlsMux)
	defer tlsSrv.Close()
	tlsSrv2 := httptest.NewTLSServer(http.HandlerFunc(okHandler))
	defer tlsSrv2.Close()
	tlsSameHost = tlsSrv.URL + "/ok"
	tlsOtherPort = tlsSrv2.URL + "/ok"
	tlsOtherHost = strings.Replace(tlsSrv.URL, "127.0.0.1", "localhost", 1) + "/ok"

	mux := http.NewServeMux()
	mux.HandleFunc("/ok", okHandler)
	mux.HandleFunc("/same-host", redirect(&plainTarget))
	mux.HandleFunc("/to-https", redirect(&tlsTarget))
	mux.HandleFunc("/to-localhost", redirect(&localhostTarget))
	mux.HandleFunc("/to-remote", redirect(&remoteTarget))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	tlsTarget = tlsSrv.URL + "/ok"
	plainTarget = srv.URL + "/ok"
	localhostTarget = strings.Replace(srv.URL, "127.0.0.1", "localhost", 1) + "/ok"

	client := NewPatchClient()
	assert.Equal(t, 30*time.Second, client.Timeout)
	// Trust the test server's certificate; the redirect rule is the client's own.
	client.Transport = tlsSrv.Client().Transport

	get := func(url string) error {
		resp, err := client.Get(url)
		if err == nil {
			resp.Body.Close()
		}
		return err
	}
	assert.NoError(t, get(srv.URL+"/same-host"), "http on the same loopback host")
	// A redirect stays on the scheme and the host it starts from: another
	// service, even on the same machine, is not the ledger's source.
	err := get(srv.URL + "/to-https")
	require.Error(t, err, "http to https on another port")
	assert.Contains(t, err.Error(), "redirect")
	assert.NoError(t, get(tlsSrv.URL+"/same-host"), "https on the same host")
	err = get(tlsSrv.URL + "/to-other-port")
	require.Error(t, err, "https to another port")
	assert.Contains(t, err.Error(), "redirect")
	err = get(tlsSrv.URL + "/to-other-host")
	require.Error(t, err, "https to another host")
	assert.Contains(t, err.Error(), "redirect")
	err = get(tlsSrv.URL + "/to-http")
	require.Error(t, err, "https to http")
	assert.Contains(t, err.Error(), "redirect")
	err = get(srv.URL + "/to-localhost")
	require.Error(t, err, "http to another host")
	assert.Contains(t, err.Error(), "redirect")
	err = get(srv.URL + "/to-remote")
	require.Error(t, err, "http to a host off the loopback")
	assert.Contains(t, err.Error(), "redirect")
}

func TestStoredLedger(t *testing.T) {
	pinned := fixtureLedger(t, testSHA, testEntries...)
	switches := []Switch{{Height: 30, Version: "v1.1.0", Digest: fixtureDigest(1)}}

	t.Run("none", func(t *testing.T) {
		got, err := LoadStoredLedger(t.TempDir(), pinned, switches)
		require.NoError(t, err)
		assert.Nil(t, got)
	})

	t.Run("save then load", func(t *testing.T) {
		dir := t.TempDir()
		stored := fixtureLedger(t, testSHA, append(testEntries, fixtureEntry{version: "v1.2.1", halt: rolling})...)
		require.NoError(t, SaveStoredLedger(dir, stored))
		fi, err := os.Stat(filepath.Join(dir, StoredLedgerFile))
		require.NoError(t, err)
		assert.Equal(t, os.FileMode(0o600), fi.Mode().Perm())
		_, err = os.Stat(filepath.Join(dir, StoredLedgerFile+".tmp"))
		assert.True(t, os.IsNotExist(err), "no temporary file left")

		got, err := LoadStoredLedger(dir, pinned, switches)
		require.NoError(t, err)
		assert.Equal(t, stored, got)
	})

	t.Run("conflicts with pinned", func(t *testing.T) {
		dir := t.TempDir()
		stored := fixtureLedger(t, testSHA, testEntries...)
		other := "sha256:" + strings.Repeat("f", 64)
		stored.Upgrades[2].Image.Digest = &other
		require.NoError(t, SaveStoredLedger(dir, stored))

		got, err := LoadStoredLedger(dir, pinned, switches)
		require.Error(t, err)
		assert.Nil(t, got)
		assert.Contains(t, err.Error(), filepath.Join(dir, StoredLedgerFile))
		assert.Contains(t, err.Error(), "--ledger")
		assert.Contains(t, err.Error(), "update --ledger past it, or run gnosupervisor resume --data-dir "+dir+" --patch")
	})

	t.Run("unreadable", func(t *testing.T) {
		dir := t.TempDir()
		require.NoError(t, os.Mkdir(filepath.Join(dir, StoredLedgerFile), 0o700))

		got, err := LoadStoredLedger(dir, pinned, switches)
		require.Error(t, err)
		assert.Nil(t, got)
		assert.Contains(t, err.Error(), filepath.Join(dir, StoredLedgerFile))
		assert.Contains(t, err.Error(), "gnosupervisor resume --data-dir "+dir+" --patch")
	})

	t.Run("stored fills a fact", func(t *testing.T) {
		dir := t.TempDir()
		stored := fixtureLedger(t, testSHA, testEntries...)
		ranAs := "sha256:" + strings.Repeat("e", 64)
		stored.Upgrades[1].RanAs = &ranAs
		require.NoError(t, SaveStoredLedger(dir, stored))

		got, err := LoadStoredLedger(dir, pinned, switches)
		require.NoError(t, err)
		assert.Equal(t, stored, got)
	})

	t.Run("pinned fills a fact", func(t *testing.T) {
		dir := t.TempDir()
		require.NoError(t, SaveStoredLedger(dir, fixtureLedger(t, testSHA, testEntries...)))
		ahead := fixtureLedger(t, testSHA, testEntries...)
		ranAs := "sha256:" + strings.Repeat("e", 64)
		ahead.Upgrades[1].RanAs = &ranAs

		got, err := LoadStoredLedger(dir, ahead, switches)
		require.NoError(t, err)
		assert.Nil(t, got, "the operator moved ahead: the pinned ledger wins")
	})

	// The operator adds the next coordinated upgrade, its build pending,
	// after the patch the node runs: the halt it pins is kept.
	t.Run("pinned adds a pending halt after the stored patch", func(t *testing.T) {
		dir := t.TempDir()
		require.NoError(t, SaveStoredLedger(dir, fixtureLedger(t, testSHA,
			append(testEntries, fixtureEntry{version: "v1.2.1", halt: rolling})...)))
		ahead := fixtureLedger(t, testSHA, append(testEntries,
			fixtureEntry{version: "v1.2.1", halt: rolling}, fixtureEntry{version: "v1.3.0", halt: 90, pending: true})...)

		got, err := LoadStoredLedger(dir, ahead, switches)
		require.NoError(t, err)
		assert.Nil(t, got, "the operator moved ahead: the pinned ledger wins")
	})

	// The operator pins a coordinated upgrade still pending its build, and
	// the stored ledger, from before, has a patch in its place: the halt
	// wins, and the supervisor starts.
	t.Run("stored drops a pending operator halt", func(t *testing.T) {
		dir := t.TempDir()
		require.NoError(t, SaveStoredLedger(dir, fixtureLedger(t, testSHA,
			append(testEntries, fixtureEntry{version: "v1.2.1", halt: rolling})...)))
		halt := fixtureLedger(t, testSHA, append(testEntries, fixtureEntry{version: "v1.3.0", halt: 90, pending: true})...)

		got, err := LoadStoredLedger(dir, halt, switches)
		assert.Nil(t, got)
		var aside *StoredLedgerSetAsideError
		require.ErrorAs(t, err, &aside)
		assert.Equal(t, filepath.Join(dir, StoredLedgerFile), aside.Path)
		assert.Contains(t, err.Error(), "v1.3.0")
	})

	// The operator pins the next coordinated upgrade before its build, and
	// a patch comes out in between: the stored ledger has the patch before
	// the pending entry, which it keeps, one place further on.
	t.Run("stored patch before the operator's pending halt", func(t *testing.T) {
		dir := t.TempDir()
		halt := fixtureLedger(t, testSHA, append(testEntries, fixtureEntry{version: "v1.3.0", halt: 90, pending: true})...)
		stored := patchBeforePendingHalt(t, halt)
		require.NoError(t, SaveStoredLedger(dir, stored))

		got, err := LoadStoredLedger(dir, halt, switches)
		require.NoError(t, err)
		assert.Equal(t, stored, got, "the stored ledger keeps the pending halt: it is used")

		// The pending entry changed in the stored ledger: set aside.
		other := patchBeforePendingHalt(t, halt)
		h := int64(95)
		other.Upgrades[len(other.Upgrades)-1].HaltHeight = &h
		require.NoError(t, other.Validate())
		require.NoError(t, SaveStoredLedger(dir, other))
		_, err = LoadStoredLedger(dir, halt, switches)
		var aside *StoredLedgerSetAsideError
		require.ErrorAs(t, err, &aside)
	})

	t.Run("pinned ahead of stored", func(t *testing.T) {
		dir := t.TempDir()
		require.NoError(t, SaveStoredLedger(dir, fixtureLedger(t, testSHA, testEntries[:3]...)))

		got, err := LoadStoredLedger(dir, pinned, switches)
		require.NoError(t, err)
		assert.Nil(t, got, "the operator moved ahead: the pinned ledger wins")
	})
}

func TestRunUsesStoredLedger(t *testing.T) {
	chain := testChain
	chain.Ranges = []fakeRange{{1, 30, []string{"v1.0.0"}}, {31, 60, []string{"v1.1.0", "v1.1.1"}}, {61, 0, []string{"v1.2.0", "v1.2.1"}}}
	h := newHarness(t, chain)
	stored := fixtureLedger(t, testSHA, append(testEntries, fixtureEntry{version: "v1.2.1", halt: rolling})...)
	require.NoError(t, SaveStoredLedger(h.dataDir, stored))
	require.NoError(t, h.run(t, testChain.Tip))
	assert.Equal(t, stored, h.cfg.Plan.Ledger())
	assert.Equal(t, []string{"start v1.0.0 0", "start v1.1.1 30", "start v1.2.1 60"}, h.runs(t),
		"the stored ledger's patch serves the last range; logs:\n%s", h.logs.String())
}

// A stored ledger that drops the coordinated upgrade the operator pinned,
// still pending its build, is set aside with an alert: the node runs the
// operator's ledger, halt included, and the supervisor does not stop.
func TestRunSetsAsideAStoredLedgerThatDropsAPendingHalt(t *testing.T) {
	chain := testChain
	chain.Ranges = []fakeRange{{1, 30, []string{"v1.0.0"}}, {31, 60, []string{"v1.1.0", "v1.1.1"}}, {61, 0, []string{"v1.2.0", "v1.2.1"}}}
	h := newHarness(t, chain)
	al := &fakeAlerts{}
	h.cfg.Alerts, h.cfg.NodeName, h.cfg.ChainID = al, "node-1", testChainID
	operator := fixtureLedger(t, testSHA, append(testEntries, fixtureEntry{version: "v1.3.0", halt: 90, pending: true})...)
	h.cfg.Plan = newPlan(operator)
	require.NoError(t, SaveStoredLedger(h.dataDir, fixtureLedger(t, testSHA,
		append(testEntries, fixtureEntry{version: "v1.2.1", halt: rolling})...)))
	require.NoError(t, h.run(t, 85))
	assert.Equal(t, operator, h.cfg.Plan.Ledger())
	assert.Equal(t, []string{"start v1.0.0 0", "start v1.1.1 30", "start v1.2.0 60"}, h.runs(t),
		"the operator's ledger serves the last range; logs:\n%s", h.logs.String())
	refused := al.named("patch-source-refused")
	require.Len(t, refused, 1)
	assert.Contains(t, refused[0].Detail, "reason=stored")
	assert.FileExists(t, filepath.Join(h.dataDir, StoredLedgerFile), "set aside, not deleted")
}

// A supervisor killed after it recorded the patch restart and before it
// stored the ledger: the patch never ran, and its record says so at the next
// start. The restart still counts toward the daily limit.
func TestRunClearsAPatchRestartWithoutItsLedger(t *testing.T) {
	h := newHarness(t, testChain)
	at := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
	st := &State{Patch: &PatchState{Version: "v1.2.1", Digest: patchDigest, RangeVersion: "v1.2.0", From: "v1.2.0",
		SeenAt: at.Add(-time.Hour), Ready: true, Applying: true, ApplyHeight: 85, AppliedAt: at, LastRestart: at}}
	require.NoError(t, st.Save(h.dataDir))
	require.NoError(t, h.run(t, testChain.Tip))
	p := h.state(t).Patch
	require.NotNil(t, p)
	assert.False(t, p.Applying)
	assert.Zero(t, p.ApplyHeight)
	assert.True(t, p.AppliedAt.IsZero(), "not applied")
	assert.Equal(t, at, p.LastRestart)
	assert.Equal(t, "v1.2.1", p.Version, "still the candidate")
	assert.Contains(t, h.logs.String(), "its ledger was not stored")
}

// patchBeforePendingHalt is halt, whose last entry is pending, with the
// rolling patch v1.2.1 inserted before that entry, as upstream publishes a
// patch that comes out before the next upgrade is built.
func patchBeforePendingHalt(t *testing.T, halt *upgrades.Ledger) *upgrades.Ledger {
	t.Helper()
	l := fixtureLedger(t, testSHA, append(testEntries, fixtureEntry{version: "v1.2.1", halt: rolling},
		fixtureEntry{version: "v1.3.0", halt: 90, pending: true})...)
	l.Upgrades[len(l.Upgrades)-1] = halt.Upgrades[len(halt.Upgrades)-1]
	require.NoError(t, l.Validate())
	return l
}

// The node runs a patch that came out while the operator's --ledger pinned
// the next upgrade ahead of its build: a restart keeps the patch.
func TestRunKeepsAStoredPatchBeforeAPendingHalt(t *testing.T) {
	chain := testChain
	chain.Ranges = []fakeRange{{1, 30, []string{"v1.0.0"}}, {31, 60, []string{"v1.1.0", "v1.1.1"}}, {61, 0, []string{"v1.2.0", "v1.2.1"}}}
	h := newHarness(t, chain)
	al := &fakeAlerts{}
	h.cfg.Alerts, h.cfg.NodeName, h.cfg.ChainID = al, "node-1", testChainID
	operator := fixtureLedger(t, testSHA, append(testEntries, fixtureEntry{version: "v1.3.0", halt: 90, pending: true})...)
	h.cfg.Plan = newPlan(operator)
	stored := patchBeforePendingHalt(t, operator)
	require.NoError(t, SaveStoredLedger(h.dataDir, stored))
	require.NoError(t, h.run(t, 85))
	assert.Equal(t, stored, h.cfg.Plan.Ledger())
	assert.Equal(t, []string{"start v1.0.0 0", "start v1.1.1 30", "start v1.2.1 60"}, h.runs(t),
		"the stored ledger's patch serves the range; logs:\n%s", h.logs.String())
	assert.Empty(t, al.named("patch-source-refused"))
}

func TestRunStopsOnConflictingStoredLedger(t *testing.T) {
	h := newHarness(t, testChain)
	stored := fixtureLedger(t, testSHA, testEntries...)
	other := "sha256:" + strings.Repeat("f", 64)
	stored.Upgrades[1].Image.Digest = &other
	require.NoError(t, SaveStoredLedger(h.dataDir, stored))
	err := h.run(t, testChain.Tip)
	require.Error(t, err)
	assert.Contains(t, err.Error(), StoredLedgerFile)
	_, statErr := os.Stat(filepath.Join(h.dataDir, "runs.log"))
	assert.True(t, os.IsNotExist(statErr), "no node started")
}

// The operator's ledger lags upstream by a fact filled in since: the stored
// one extends it, and the node starts.
func TestRunStoredLedgerFillsAFact(t *testing.T) {
	h := newHarness(t, testChain)
	stored := fixtureLedger(t, testSHA, testEntries...)
	ranAs := "sha256:" + strings.Repeat("e", 64)
	stored.Upgrades[1].RanAs = &ranAs
	require.NoError(t, SaveStoredLedger(h.dataDir, stored))
	require.NoError(t, h.run(t, testChain.Tip))
	assert.Equal(t, stored, h.cfg.Plan.Ledger())
}

func TestRunStopsOnUnparseableStoredLedger(t *testing.T) {
	h := newHarness(t, testChain)
	require.NoError(t, os.WriteFile(filepath.Join(h.dataDir, StoredLedgerFile), []byte("{"), 0o600))
	err := h.run(t, testChain.Tip)
	require.Error(t, err)
	assert.Contains(t, err.Error(), StoredLedgerFile)
	_, statErr := os.Stat(filepath.Join(h.dataDir, "runs.log"))
	assert.True(t, os.IsNotExist(statErr), "no node started")
}
