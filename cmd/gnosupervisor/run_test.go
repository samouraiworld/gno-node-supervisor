package main

import (
	"context"
	"flag"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gnolang/gno/tm2/pkg/commands"
)

func TestRunFlags(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		args []string
		want string
	}{
		"no ledger":            {[]string{}, "--ledger is required"},
		"owned data-dir":       {[]string{"--ledger", "x", "--", "--data-dir", "/tmp/x"}, "--data-dir is set by the supervisor"},
		"owned genesis, =":     {[]string{"--ledger", "x", "--", "-genesis=g.json"}, "--genesis is set by the supervisor"},
		"owned gnoroot-dir":    {[]string{"--ledger", "x", "--", "--log-level", "info", "--gnoroot-dir", "/g"}, "--gnoroot-dir is set by the supervisor"},
		"unknown log format":   {[]string{"--ledger", "x", "--log-format", "xml"}, `--log-format "xml"`},
		"platform with a path": {[]string{"--ledger", "x", "--platform", "linux/../../x"}, "is not os/arch"},
		"ledger that is gone":  {[]string{"--ledger", "/nonexistent/upgrades.json", "--data-dir", t.TempDir()}, "read ledger"},
		"auto restore, validator": {[]string{"--ledger", "x", "--heal", "--role", "validator", "--snapshot-restore"},
			"a validator is never restored automatically"},
		"auto restore, snapshotter": {[]string{"--ledger", "x", "--heal", "--role", "snapshotter", "--snapshot-restore"}, "a snapshotter makes snapshots"},
		"auto restore, no heal":     {[]string{"--ledger", "x", "--role", "sentry", "--snapshot-restore"}, "--snapshot-restore needs --heal"},
		"auto restore, no source": {[]string{"--ledger", "x", "--heal", "--role", "sentry", "--snapshot-restore", "--snapshot-source", ""},
			"needs --snapshot-source"},
		"no restore a day":  {[]string{"--ledger", "x", "--max-restores-per-day", "0"}, "--max-restores-per-day"},
		"bad free space":    {[]string{"--ledger", "x", "--min-free-after-restore", "10GB"}, "want a number of bytes"},
		"expand ratio":      {[]string{"--ledger", "x", "--snapshot-expand-ratio", "0.5"}, "--snapshot-expand-ratio"},
		"backups negative":  {[]string{"--ledger", "x", "--backups-keep", "-1"}, "--backups-keep"},
		"plain http source": {[]string{"--ledger", "/nonexistent/upgrades.json", "--snapshot-source", "http://example.org"}, "read ledger"},
		"webhook url file gone": {[]string{"--ledger", "/nonexistent/upgrades.json", "--webhook-url-file", "/nonexistent/webhook-url"},
			"--webhook-url-file"},
		"auto-patch, no role": {[]string{"--ledger", "x", "--auto-patch"}, "--auto-patch needs --role"},
		"patch after, sentry": {[]string{"--ledger", "x", "--auto-patch", "--role", "sentry", "--patch-after", "http://10.0.0.2:26657"},
			"--patch-after: only a validator"},
		"patch after, no role": {[]string{"--ledger", "x", "--patch-after", "http://10.0.0.2:26657"}, "--patch-after: only a validator"},
		"patch after, not a URL": {[]string{"--ledger", "x", "--auto-patch", "--role", "validator", "--patch-after", "http://10.0.0.2:26657,sentry-2"},
			`--patch-after "sentry-2"`},
		"patch after, empty item": {[]string{"--ledger", "x", "--auto-patch", "--role", "validator", "--patch-after", "http://10.0.0.2:26657,"},
			`--patch-after ""`},
		"patch ledger, plain http": {[]string{"--ledger", "x", "--patch-ledger-url", "http://example.org/upgrades.json"}, "--patch-ledger-url"},
		"patch ledger, localhost":  {[]string{"--ledger", "x", "--patch-ledger-url", "http://localhost:8080/upgrades.json"}, "must be https"},
		"patch ledger, no host":    {[]string{"--ledger", "x", "--patch-ledger-url", "https:///upgrades.json"}, "must be https"},
		"patch ledger, loopback": {[]string{"--ledger", "/nonexistent/upgrades.json", "--patch-ledger-url", "http://127.0.0.1:8080/upgrades.json"},
			"read ledger"},
		"patch ledger, loopback v6": {[]string{"--ledger", "/nonexistent/upgrades.json", "--patch-ledger-url", "http://[::1]:8080/upgrades.json"},
			"read ledger"},
		"patch window":           {[]string{"--ledger", "x", "--patch-window", "7-11"}, "--patch-window"},
		"patch window, 24:00":    {[]string{"--ledger", "x", "--patch-window", "07:00-24:00"}, "--patch-window"},
		"patch interval":         {[]string{"--ledger", "x", "--patch-check-interval", "59s"}, "--patch-check-interval must be at least 1m"},
		"patch delay negative":   {[]string{"--ledger", "x", "--patch-delay", "-1s"}, "--patch-delay must be 0 or more"},
		"patch soak negative":    {[]string{"--ledger", "x", "--patch-soak", "-1s"}, "--patch-soak must be 0 or more"},
		"patch flags, defaults":  {[]string{"--ledger", "/nonexistent/upgrades.json", "--auto-patch", "--role", "sentry"}, "read ledger"},
		"patch after, validator": {[]string{"--ledger", "/nonexistent/upgrades.json", "--auto-patch", "--role", "validator", "--patch-after", "http://10.0.0.2:26657, https://sentry-2.example.org"}, "read ledger"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			io := commands.NewTestIO()
			err := newRunCmd(io).ParseAndRun(context.Background(), tc.args)
			assert.ErrorContains(t, err, tc.want)
		})
	}
}

func TestByteSize(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]uint64{"10GiB": 10 << 30, "512MiB": 512 << 20, "7": 7, "3KiB": 3 << 10, "1TiB": 1 << 40, "5B": 5} {
		var b byteSize
		if assert.NoError(t, b.Set(in), in) {
			assert.Equal(t, want, uint64(b), in)
		}
	}
	for _, in := range []string{"", "GiB", "-1GiB", "1.5GiB", "20000000TiB"} {
		var b byteSize
		assert.Error(t, b.Set(in), in)
	}
}

func TestPatchLedgerURL(t *testing.T) {
	t.Parallel()
	got, err := patchLedgerURL("", "gnoland-1")
	require.NoError(t, err)
	assert.Equal(t, "https://raw.githubusercontent.com/gnolang/gno/chain/mainnet/misc/deployments/mainnet.gno.land/upgrades.json", got)
	got, err = patchLedgerURL("", "onyx-1")
	require.NoError(t, err)
	assert.Equal(t, "https://raw.githubusercontent.com/gnolang/gno/chain/mainnet/misc/deployments/onyx.gno.land/upgrades.json", got)
	_, err = patchLedgerURL("", "test11")
	assert.ErrorContains(t, err, "set --patch-ledger-url")
	got, err = patchLedgerURL("https://ledger.example.org/upgrades.json", "test11")
	require.NoError(t, err)
	assert.Equal(t, "https://ledger.example.org/upgrades.json", got)
}

func TestPatchFollowers(t *testing.T) {
	t.Parallel()
	got, err := patchFollowers(" http://10.0.0.2:26657 ,https://sentry-2.example.org/")
	require.NoError(t, err)
	assert.Equal(t, []string{"http://10.0.0.2:26657", "https://sentry-2.example.org/"}, got)
	got, err = patchFollowers("")
	require.NoError(t, err)
	assert.Empty(t, got)
	for _, bad := range []string{"ftp://x", "10.0.0.2:26657", "http://", ",", "http://u:p@x"} {
		_, err := patchFollowers(bad)
		assert.Error(t, err, bad)
	}
}

// Patch flags given without --auto-patch do nothing: they are named in a
// warning at start.
func TestIgnoredPatchFlags(t *testing.T) {
	t.Parallel()
	parse := func(args ...string) *runCfg {
		c := &runCfg{}
		fs := flag.NewFlagSet("run", flag.ContinueOnError)
		c.RegisterFlags(fs)
		require.NoError(t, fs.Parse(args))
		return c
	}
	assert.Empty(t, parse().ignoredPatchFlags())
	assert.Empty(t, parse("--auto-patch", "--patch-after", "http://10.0.0.2:26657").ignoredPatchFlags())
	assert.Equal(t, []string{"--patch-ledger-url", "--patch-check-interval", "--patch-window", "--patch-delay", "--patch-after", "--patch-soak"},
		parse("--patch-ledger-url", "https://x.example.org/u.json", "--patch-check-interval", "2h", "--patch-window", "08:00-09:00",
			"--patch-delay", "1h", "--patch-after", "http://10.0.0.2:26657", "--patch-soak", "1h").ignoredPatchFlags())
}

func TestNoTrustedPeersErr(t *testing.T) {
	assert.NoError(t, noTrustedPeersErr("sentry", true, true))
	assert.NoError(t, noTrustedPeersErr("validator", false, false))
	assert.ErrorContains(t, noTrustedPeersErr("validator", true, false), "--heal on a validator needs trusted peers")
	assert.ErrorContains(t, noTrustedPeersErr("validator", false, true), "--auto-patch on a validator needs trusted peers")
}

func TestSwitchFlags(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		args []string
		want string
	}{
		"switch after, sentry":   {[]string{"--ledger", "x", "--role", "sentry", "--switch-after", "http://10.0.0.2:26657"}, "--switch-after: only a validator"},
		"switch after, no role":  {[]string{"--ledger", "x", "--switch-after", "http://10.0.0.2:26657"}, "--switch-after: only a validator"},
		"switch after, not URL":  {[]string{"--ledger", "x", "--role", "validator", "--switch-after", "http://10.0.0.2:26657,sentry-2"}, `--switch-after "sentry-2"`},
		"switch after, creds":    {[]string{"--ledger", "x", "--role", "validator", "--switch-after", "http://u:p@10.0.0.2:26657"}, "with no credentials"},
		"switch after, query":    {[]string{"--ledger", "x", "--role", "validator", "--switch-after", "https://rpc.example.org/?token=x"}, "no credentials, query or fragment"},
		"switch after, too many": {[]string{"--ledger", "x", "--role", "validator", "--switch-after", manyURLs(17)}, "at most 16"},
		"switch after, twice":    {[]string{"--ledger", "/nonexistent/upgrades.json", "--role", "validator", "--switch-after", manyURLs(16) + ",http://10.0.1.1:26657"}, "read ledger"},
		"switch wait negative":   {[]string{"--ledger", "x", "--switch-wait", "-1s"}, "--switch-wait must be 0 or more"},
		"switch after, no patch": {[]string{"--ledger", "/nonexistent/upgrades.json", "--role", "validator", "--switch-after", "http://10.0.0.2:26657, https://sentry-2.example.org", "--switch-wait", "0"}, "read ledger"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			err := newRunCmd(commands.NewTestIO()).ParseAndRun(context.Background(), tc.args)
			assert.ErrorContains(t, err, tc.want)
		})
	}
}

// manyURLs is n distinct RPC URLs, comma-separated.
func manyURLs(n int) string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("http://10.0.1.%d:26657", i+1)
	}
	return strings.Join(out, ",")
}
