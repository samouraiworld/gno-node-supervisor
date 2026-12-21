package main

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"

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
