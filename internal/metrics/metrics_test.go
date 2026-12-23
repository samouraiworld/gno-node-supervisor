package metrics

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func scrape(t *testing.T, m *Metrics) string {
	t.Helper()
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	return rec.Body.String()
}

func TestMetrics(t *testing.T) {
	m := New()
	m.Version("v1.8.0")
	m.Version("v1.9.0")
	m.Pending(1900000, "v1.10.0")
	m.State(StateRunning)
	m.ChildUp(true)
	m.Node(1234, time.Now().Add(-3*time.Second))
	m.Condition("behind-stuck", false)
	m.Restart("behind-stuck", 2)
	m.Alert("heal-restart")
	m.Missed(4)

	out := scrape(t, m)
	for _, want := range []string{
		`gnosupervisor_running_version_info{version="v1.9.0"} 1`,
		`gnosupervisor_target_version_info{version="v1.10.0"} 1`,
		`gnosupervisor_pending_halt_height 1.9e+06`,
		`gnosupervisor_state{state="running"} 1`,
		`gnosupervisor_node_up 1`,
		`gnosupervisor_node_height 1234`,
		`gnosupervisor_heal_condition{condition="behind-stuck"} 1`,
		`gnosupervisor_heal_restarts_total{reason="behind-stuck"} 1`,
		`gnosupervisor_heal_budget_left 2`,
		`gnosupervisor_heal_blocked 0`,
		`gnosupervisor_alerts_total{event="heal-restart"} 1`,
		`gnosupervisor_validator_missed_blocks 4`,
		`gnosupervisor_last_block_age_seconds`,
	} {
		assert.Contains(t, out, want)
	}
	assert.NotContains(t, out, `version="v1.8.0"`, "an info gauge keeps one label")

	m.Pending(0, "")
	assert.NotContains(t, scrape(t, m), "gnosupervisor_target_version_info{")
}

func TestNilMetrics(t *testing.T) {
	var m *Metrics
	m.Version("v1")
	m.Pending(1, "v2")
	m.State(StateRunning)
	m.ChildUp(true)
	m.Node(1, time.Now())
	m.Condition("x", true)
	m.Restart("x", 1)
	m.BudgetLeft(1)
	m.Alert("x")
	m.Missed(1)
	m.PlannedRemoval(time.Now())
	m.PatchCandidate("v1")
	m.PatchApplyAfter(time.Now())
	m.PatchState("waiting")
	m.PatchSourceOK(time.Now())
}

func TestPlannedRemovalMetric(t *testing.T) {
	m := New()
	assert.Contains(t, scrape(t, m), "gnosupervisor_planned_removal_until_seconds 0")
	m.PlannedRemoval(time.Unix(1800000000, 0))
	assert.Contains(t, scrape(t, m), "gnosupervisor_planned_removal_until_seconds 1.8e+09")
	m.PlannedRemoval(time.Time{})
	assert.Contains(t, scrape(t, m), "gnosupervisor_planned_removal_until_seconds 0")
}

func TestServeReadOnly(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	require.NoError(t, ln.Close())

	m := New()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- m.Serve(ctx, addr, slog.New(slog.DiscardHandler)) }()
	var resp *http.Response
	require.Eventually(t, func() bool {
		resp, err = http.Get("http://" + addr + "/metrics")
		return err == nil
	}, 5*time.Second, 10*time.Millisecond)
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.True(t, strings.Contains(string(body), "gnosupervisor_node_up"))

	resp, err = http.Post("http://"+addr+"/metrics", "text/plain", nil)
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, http.StatusMethodNotAllowed, resp.StatusCode)

	cancel()
	require.NoError(t, <-done)
}

// The validator-set and sandbox gauges are served only once known.
func TestMetricsServedOnceKnown(t *testing.T) {
	t.Parallel()
	m := New()
	out := scrape(t, m)
	assert.NotContains(t, out, "gnosupervisor_validator_in_set")
	assert.NotContains(t, out, "gnosupervisor_version_sandbox_ok")
	m.InValidatorSet(false)
	m.VersionSandbox(true)
	m.VersionSandbox(true) // registered once
	out = scrape(t, m)
	assert.Contains(t, out, "gnosupervisor_validator_in_set 0")
	assert.Contains(t, out, "gnosupervisor_version_sandbox_ok 1")
}

// The patch gauges are served once auto-patch reports: a node without it
// has none.
func TestPatchMetrics(t *testing.T) {
	t.Parallel()
	m := New()
	assert.NotContains(t, scrape(t, m), "gnosupervisor_patch_")

	m.PatchState("waiting")
	m.PatchCandidate("v1.8.1")
	m.PatchApplyAfter(time.Unix(1800000000, 0))
	m.PatchSourceOK(time.Unix(1700000000, 0))
	out := scrape(t, m)
	for _, want := range []string{
		`gnosupervisor_patch_candidate_info{version="v1.8.1"} 1`,
		`gnosupervisor_patch_apply_after_seconds 1.8e+09`,
		`gnosupervisor_patch_state{state="waiting"} 1`,
		`gnosupervisor_patch_source_last_ok_seconds 1.7e+09`,
	} {
		assert.Contains(t, out, want)
	}

	m.PatchState("applying")
	m.PatchCandidate("v1.8.2")
	out = scrape(t, m)
	assert.Contains(t, out, `gnosupervisor_patch_state{state="applying"} 1`)
	assert.NotContains(t, out, `state="waiting"`, "one state at a time")
	assert.NotContains(t, out, `version="v1.8.1"`)

	m.PatchState("")
	m.PatchCandidate("")
	m.PatchApplyAfter(time.Time{})
	m.PatchSourceOK(time.Time{})
	out = scrape(t, m)
	assert.Contains(t, out, `gnosupervisor_patch_state{state="none"} 1`)
	assert.NotContains(t, out, "gnosupervisor_patch_candidate_info{")
	assert.Contains(t, out, "gnosupervisor_patch_apply_after_seconds 0")
	assert.Contains(t, out, "gnosupervisor_patch_source_last_ok_seconds 0")
}
