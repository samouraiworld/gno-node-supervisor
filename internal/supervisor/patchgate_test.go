package supervisor

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParsePatchWindow(t *testing.T) {
	at := func(hh, mm int) time.Time { return time.Date(2026, 12, 22, hh, mm, 0, 0, time.UTC) }
	for _, tc := range []struct {
		in              string
		inside, outside []time.Time
	}{
		{"07:00-11:00", []time.Time{at(7, 0), at(9, 30), at(10, 59)}, []time.Time{at(6, 59), at(11, 0), at(23, 0)}},
		{"22:00-02:00", []time.Time{at(22, 0), at(23, 59), at(0, 0), at(1, 59)}, []time.Time{at(2, 0), at(12, 0), at(21, 59)}},
		{"00:00-00:00", []time.Time{at(0, 0), at(12, 0), at(23, 59)}, nil},
		{"09:15-09:15", []time.Time{at(0, 0), at(9, 15), at(23, 59)}, nil},
	} {
		w, err := ParsePatchWindow(tc.in)
		require.NoError(t, err, tc.in)
		for _, x := range tc.inside {
			assert.True(t, w.Contains(x), "%s contains %s", tc.in, x.Format("15:04"))
		}
		for _, x := range tc.outside {
			assert.False(t, w.Contains(x), "%s does not contain %s", tc.in, x.Format("15:04"))
		}
	}
	// UTC whatever the time's zone: 08:00 in UTC+2 is 06:00 UTC.
	w, err := ParsePatchWindow("07:00-11:00")
	require.NoError(t, err)
	assert.False(t, w.Contains(time.Date(2026, 12, 22, 8, 0, 0, 0, time.FixedZone("UTC+2", 2*3600))))

	for _, bad := range []string{"", "07:00", "7:00-11:00", "07:00-11:0", "24:00-01:00", "07:60-08:00", "07:00-11:00-12:00",
		"07:00 - 11:00", "aa:bb-cc:dd", "-07:00-11:00", "07.00-11.00"} {
		_, err := ParsePatchWindow(bad)
		assert.Error(t, err, "%q", bad)
	}
}

// greenInputs is a patch every check lets through: a validator whose two
// sentries have run the patch, in sync, for longer than the soak.
func greenInputs() patchInputs {
	now := time.Date(2026, 12, 22, 8, 0, 0, 0, time.UTC)
	return patchInputs{
		now:        now,
		version:    "v1.2.1",
		seenAt:     now.Add(-25 * time.Hour),
		delay:      24 * time.Hour,
		window:     PatchWindow{Start: 7 * time.Hour, End: 11 * time.Hour},
		height:     1000,
		haltHeight: 60, // the last halt: the params keep it
		lastSwitch: now.Add(-48 * time.Hour),
		lastPatch:  now.Add(-48 * time.Hour),
		lastHeal:   now.Add(-2 * time.Hour),
		blockAge:   2 * time.Second,
		stuckAfter: 2 * time.Minute,
		witnesses:  2,
		role:       RoleValidator,
		followers: []followerStatus{
			{URL: "http://sentry-1:26657", Version: "v1.2.1", InSync: true},
			{URL: "http://sentry-2:26657", Version: "v1.2.1", InSync: true},
		},
		soakStart: now.Add(-3 * time.Hour),
		soak:      2 * time.Hour,
	}
}

func TestPatchBlocked(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(in *patchInputs)
		want string
	}{
		{"all green", func(*patchInputs) {}, ""},
		{"vetoed, every patch", func(in *patchInputs) { in.veto = &PatchVeto{} }, "vetoed"},
		{"vetoed, this patch", func(in *patchInputs) { in.veto = &PatchVeto{Version: "v1.2.1"} }, "vetoed"},
		{"veto of another patch", func(in *patchInputs) { in.veto = &PatchVeto{Version: "v1.2.2"} }, ""},
		{"delay", func(in *patchInputs) { in.seenAt = in.now.Add(-23 * time.Hour) }, "delay"},
		{"window", func(in *patchInputs) { in.now = in.now.Add(-2 * time.Hour); in.seenAt = in.now.Add(-25 * time.Hour) }, "window"},
		{"halt params unreadable", func(in *patchInputs) { in.haltErr = errors.New("abci_query failed") }, "halt-params-unreadable"},
		// Review Focus 4: inside the window, the chain schedules a halt.
		{"halt scheduled on chain", func(in *patchInputs) { in.haltHeight = 5000 }, "halt-scheduled"},
		{"halt just passed", func(in *patchInputs) { in.haltHeight = 999 }, "halt-scheduled"},
		{"halt pending", func(in *patchInputs) { in.pending = true }, "halt-scheduled"},
		{"switch in progress", func(in *patchInputs) { in.switching = true }, "halt-scheduled"},
		{"halt marker", func(in *patchInputs) { in.haltMarker = true }, "halt-scheduled"},
		{"recent switch", func(in *patchInputs) { in.lastSwitch = in.now.Add(-23 * time.Hour) }, "recent-switch"},
		{"daily limit", func(in *patchInputs) { in.lastPatch = in.now.Add(-23 * time.Hour) }, "daily-limit"},
		{"held", func(in *patchInputs) { in.held = true }, "held"},
		{"stopped", func(in *patchInputs) { in.stopped = true }, "stopped"},
		{"restoring", func(in *patchInputs) { in.restoring = true }, "restoring"},
		{"heal exhausted", func(in *patchInputs) { in.healExhausted = true }, "heal"},
		{"heal restart in the last hour", func(in *patchInputs) { in.lastHeal = in.now.Add(-59 * time.Minute) }, "heal"},
		{"rpc down", func(in *patchInputs) { in.nodeErr = errors.New("connection refused") }, "not-in-sync"},
		{"catching up", func(in *patchInputs) { in.catchingUp = true }, "not-in-sync"},
		{"behind the trusted peers", func(in *patchInputs) { in.behind = true }, "not-in-sync"},
		{"last block too old", func(in *patchInputs) { in.blockAge = 2 * time.Minute }, "not-in-sync"},
		{"last block ahead of the clock", func(in *patchInputs) { in.blockAge = -2 * time.Minute }, "not-in-sync"},
		{"last block a little ahead of the clock", func(in *patchInputs) { in.blockAge = -30 * time.Second }, ""},
		{"validator, no trusted peer gives a height", func(in *patchInputs) { in.witnesses = 0 }, "not-in-sync"},
		{"sentry, no trusted peer gives a height", func(in *patchInputs) {
			in.role, in.followers, in.soakStart, in.witnesses = RoleSentry, nil, time.Time{}, 0
		}, ""},
		{"a sentry on the old release", func(in *patchInputs) { in.followers[1].Version = "v1.2.0" }, "waiting-sentries"},
		{"a sentry catching up", func(in *patchInputs) { in.followers[0].InSync = false }, "waiting-sentries"},
		{"a sentry unreadable", func(in *patchInputs) { in.followers[0].Err = errors.New("timeout") }, "waiting-sentries"},
		{"soak not over", func(in *patchInputs) { in.soakStart = in.now.Add(-time.Hour) }, "waiting-sentries"},
		{"soak not started", func(in *patchInputs) { in.soakStart = time.Time{} }, "waiting-sentries"},
		{"sentry: no followers", func(in *patchInputs) { in.role, in.followers, in.soakStart = RoleSentry, nil, time.Time{} }, ""},
		// A node in the validator set run with another role waits: it would
		// restart with no wait for its sentries.
		{"sentry with voting power", func(in *patchInputs) {
			in.role, in.followers, in.soakStart, in.votingPower = RoleSentry, nil, time.Time{}, 10
		}, "role-mismatch"},
		{"snapshotter with voting power", func(in *patchInputs) {
			in.role, in.followers, in.soakStart, in.votingPower = RoleSnapshotter, nil, time.Time{}, 1
		}, "role-mismatch"},
		{"validator with voting power", func(in *patchInputs) { in.votingPower = 10 }, ""},
		{"role mismatch before the halt rules", func(in *patchInputs) {
			in.role, in.followers, in.votingPower, in.haltErr = RoleSentry, nil, 1, errors.New("x")
		}, "role-mismatch"},
		{"validator without followers", func(in *patchInputs) { in.followers, in.soakStart = nil, time.Time{} }, ""},
		{"no switch, no patch, no heal restart yet", func(in *patchInputs) {
			in.lastSwitch, in.lastPatch, in.lastHeal = time.Time{}, time.Time{}, time.Time{}
		}, ""},
		{"clock gone back before the last patch", func(in *patchInputs) { in.lastPatch = in.now.Add(time.Hour) }, "daily-limit"},
		// The order: the first reason that holds is named.
		{"veto before everything", func(in *patchInputs) { in.veto, in.held, in.haltErr = &PatchVeto{}, true, errors.New("x") }, "vetoed"},
		{"window before the halt state", func(in *patchInputs) {
			in.now = in.now.Add(4 * time.Hour)
			in.haltErr = errors.New("x")
		}, "window"},
		{"unreadable before scheduled", func(in *patchInputs) { in.haltErr, in.pending = errors.New("x"), true }, "halt-params-unreadable"},
		{"held before not in sync", func(in *patchInputs) { in.held, in.catchingUp = true, true }, "held"},
		// An unknown height says nothing of the halt: the node is not in
		// sync, whatever the halt rules would make of height 0.
		{"rpc down before the halt rules", func(in *patchInputs) {
			in.nodeErr, in.height, in.haltHeight = errors.New("connection refused"), 0, 60
		}, "not-in-sync"},
		{"height 0 before the halt rules", func(in *patchInputs) { in.height = 0 }, "not-in-sync"},
		{"rpc down before unreadable params", func(in *patchInputs) { in.nodeErr, in.haltErr = errors.New("x"), errors.New("y") }, "not-in-sync"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := greenInputs()
			in.followers = append([]followerStatus(nil), in.followers...)
			tc.edit(&in)
			assert.Equal(t, tc.want, patchBlocked(in))
		})
	}
}

func TestReadFollower(t *testing.T) {
	status := map[string]string{
		"/ok":       `{"jsonrpc":"2.0","id":"","result":{"node_info":{"network":"test-chain-1","version":"v1.0.0-rc.0"},"build_version":"v1.2.1","sync_info":{"catching_up":false,"latest_block_time":"2026-12-22T07:59:59Z"}}}`,
		"/meta":     `{"result":{"node_info":{"network":"test-chain-1"},"build_version":"v1.2.1+abc","sync_info":{"catching_up":false,"latest_block_time":"2026-12-22T07:59:59Z"}}}`,
		"/other":    `{"result":{"node_info":{"network":"other-1"},"build_version":"v1.2.1","sync_info":{"catching_up":false,"latest_block_time":"2026-12-22T07:59:59Z"}}}`,
		"/master":   `{"result":{"node_info":{"network":"test-chain-1"},"build_version":"master","sync_info":{"catching_up":false,"latest_block_time":"2026-12-22T07:59:59Z"}}}`,
		"/catching": `{"result":{"node_info":{"network":"test-chain-1"},"build_version":"v1.2.1","sync_info":{"catching_up":true,"latest_block_time":"2026-12-22T07:59:59Z"}}}`,
		"/stale":    `{"result":{"node_info":{"network":"test-chain-1"},"build_version":"v1.2.1","sync_info":{"catching_up":false,"latest_block_time":"2026-12-22T07:50:00Z"}}}`,
		"/future":   `{"result":{"node_info":{"network":"test-chain-1"},"build_version":"v1.2.1","sync_info":{"catching_up":false,"latest_block_time":"2099-01-01T00:00:00Z"}}}`,
		"/skewed":   `{"result":{"node_info":{"network":"test-chain-1"},"build_version":"v1.2.1","sync_info":{"catching_up":false,"latest_block_time":"2026-12-22T08:00:30Z"}}}`,
		"/notime":   `{"result":{"node_info":{"network":"test-chain-1"},"build_version":"v1.2.1","sync_info":{"catching_up":false}}}`,
		"/error":    `{"jsonrpc":"2.0","id":"","error":{"code":-32603,"message":"internal"}}`,
		"/garbage":  `not json`,
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for prefix, body := range status {
			if r.URL.Path == prefix+"/status" {
				w.Write([]byte(body))
				return
			}
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()
	read := func(path string) followerStatus {
		return readFollower(context.Background(), srv.Client(), srv.URL+path, testChainID,
			time.Date(2026, 12, 22, 8, 0, 0, 0, time.UTC), 2*time.Minute)
	}

	ok := read("/ok")
	require.NoError(t, ok.Err)
	assert.Equal(t, "v1.2.1", ok.Version)
	assert.True(t, ok.InSync)
	assert.Equal(t, srv.URL+"/ok", ok.URL)

	trailing := read("/ok/")
	require.NoError(t, trailing.Err)
	assert.Equal(t, "v1.2.1", trailing.Version)

	meta := read("/meta")
	require.NoError(t, meta.Err)
	assert.Equal(t, "v1.2.1", meta.Version)

	skewed := read("/skewed")
	require.NoError(t, skewed.Err)
	assert.True(t, skewed.InSync, "30 s ahead of the clock: within the skew")

	catching := read("/catching")
	require.NoError(t, catching.Err)
	assert.False(t, catching.InSync)

	// catching_up false is no proof of sync: a node stalled with the
	// network, or with no peer, says it too. Its last block must be fresh.
	for _, path := range []string{"/stale", "/notime", "/future"} {
		f := read(path)
		require.NoError(t, f.Err, path)
		assert.Equal(t, "v1.2.1", f.Version, path)
		assert.False(t, f.InSync, path)
	}

	// Review Focus 5: another chain, or a build that is no release, is no
	// follower on the patch.
	for _, path := range []string{"/other", "/master", "/error", "/garbage", "/missing"} {
		f := read(path)
		assert.Error(t, f.Err, path)
		assert.False(t, followersOn([]followerStatus{f}, "v1.2.1"), path)
	}
	assert.True(t, followersOn([]followerStatus{ok, meta}, "v1.2.1"))
	assert.False(t, followersOn([]followerStatus{ok, catching}, "v1.2.1"))
	assert.False(t, followersOn([]followerStatus{ok}, "v1.2.2"))
	assert.False(t, followersOn(nil, "v1.2.1"))
}
