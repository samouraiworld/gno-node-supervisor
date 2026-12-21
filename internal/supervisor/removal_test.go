package supervisor

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/samouraiworld/gno-node-supervisor/internal/heal"
	"github.com/samouraiworld/gno-node-supervisor/internal/metrics"
)

func scrapeMetrics(t *testing.T, m *metrics.Metrics) string {
	t.Helper()
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	return rec.Body.String()
}

// Written by root for a supervisor that is not, a planned removal is
// still readable: it holds no secret.
func TestPlannedRemovalFileIsReadableByOthers(t *testing.T) {
	dir := t.TempDir()
	now := time.Now().UTC()
	require.NoError(t, WritePlannedRemoval(dir, PlannedRemoval{At: now, Until: now.Add(time.Hour)}))
	fi, err := os.Stat(filepath.Join(dir, PlannedRemovalFile))
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o644), fi.Mode().Perm())
}

func TestPlannedRemovalFile(t *testing.T) {
	dir := t.TempDir()
	p, err := ReadPlannedRemoval(dir)
	require.NoError(t, err)
	assert.Nil(t, p)

	at := time.Now().UTC().Truncate(time.Second)
	require.NoError(t, WritePlannedRemoval(dir, PlannedRemoval{Reason: "re-key", At: at, Until: at.Add(48 * time.Hour)}))
	p, err = ReadPlannedRemoval(dir)
	require.NoError(t, err)
	require.NotNil(t, p)
	assert.Equal(t, "re-key", p.Reason)
	assert.True(t, p.Until.Equal(at.Add(48*time.Hour)))

	// Written again: replaced, so a grace can be extended.
	require.NoError(t, WritePlannedRemoval(dir, PlannedRemoval{Reason: "longer", At: at, Until: at.Add(72 * time.Hour)}))
	p, err = ReadPlannedRemoval(dir)
	require.NoError(t, err)
	assert.Equal(t, "longer", p.Reason)

	require.ErrorContains(t, WritePlannedRemoval(dir, PlannedRemoval{Reason: strings.Repeat("x", MaxHoldReason+1), At: at, Until: at.Add(time.Hour)}),
		"longer than")
	require.ErrorContains(t, WritePlannedRemoval(dir, PlannedRemoval{At: at, Until: at.Add(MaxPlannedRemoval + time.Hour)}), "at most")
	require.ErrorContains(t, WritePlannedRemoval(dir, PlannedRemoval{At: at, Until: at}), "after")

	removed, err := RemovePlannedRemoval(dir)
	require.NoError(t, err)
	assert.True(t, removed)
	removed, err = RemovePlannedRemoval(dir)
	require.NoError(t, err)
	assert.False(t, removed)
	p, err = ReadPlannedRemoval(dir)
	require.NoError(t, err)
	assert.Nil(t, p)
}

// A file that cannot be trusted gives no grace: the read fails.
func TestPlannedRemovalFileInvalid(t *testing.T) {
	at := time.Now().UTC()
	for name, tc := range map[string]struct {
		content string
		mode    os.FileMode
		want    string
	}{
		"not json":          {"nope", 0o600, "invalid"},
		"no until":          {`{"at":"` + at.Format(time.RFC3339) + `"}`, 0o600, "no until"},
		"too long":          {`{"at":"` + at.Format(time.RFC3339) + `","until":"` + at.Add(MaxPlannedRemoval+time.Hour).Format(time.RFC3339) + `"}`, 0o600, "at most"},
		"set in the future": {`{"at":"` + at.Add(24*time.Hour).Format(time.RFC3339) + `","until":"` + at.Add(48*time.Hour).Format(time.RFC3339) + `"}`, 0o600, "in the future"},
		"ends too far":      {`{"at":"` + at.Add(-time.Hour).Format(time.RFC3339) + `","until":"` + at.Add(MaxPlannedRemoval+time.Hour).Format(time.RFC3339) + `"}`, 0o600, "at most"},
		"too large":         {`{"reason":"` + strings.Repeat("x", 8<<10) + `"}`, 0o600, "larger than"},
		"group writable":    {`{"at":"` + at.Format(time.RFC3339) + `","until":"` + at.Add(time.Hour).Format(time.RFC3339) + `"}`, 0o620, "writable by group or others"},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, PlannedRemovalFile)
			require.NoError(t, os.WriteFile(path, []byte(tc.content), 0o600))
			require.NoError(t, os.Chmod(path, tc.mode))
			_, err := ReadPlannedRemoval(dir)
			assert.ErrorContains(t, err, tc.want)
		})
	}
}

// During a planned removal, a key out of the validator set is only
// logged; once the grace expires, planned-removal-expired is raised once,
// then validator-not-in-set as usual. A file that cannot be read gives no
// grace, and says so.
func TestCheckSignaturesPlannedRemoval(t *testing.T) {
	dir := t.TempDir()
	logs := &syncBuffer{}
	al := &fakeAlerts{}
	p := &fakeProbe{signed: func(int64) (bool, bool) { return false, false }}
	c := Config{DataDir: dir, Probe: p, Alerts: al, Log: slogTo(logs), Role: RoleValidator,
		Heal: HealConfig{MissedBlocksAlert: 3, AlertRepeat: time.Hour}}
	rep := newRepeater(&c)
	sig := &signatures{}
	sample := func(h int64) heal.Sample { return heal.Sample{Height: h, Validator: "g1me"} }
	now := time.Now().UTC()

	// Out of the set before the plan: alerted.
	c.checkSignatures(context.Background(), rep, sig, sample(4))
	require.Len(t, al.named("validator-not-in-set"), 1)
	require.NoError(t, WritePlannedRemoval(dir, PlannedRemoval{Reason: "re-key", At: now, Until: now.Add(time.Hour)}))
	c.checkSignatures(context.Background(), rep, sig, sample(5))
	c.checkSignatures(context.Background(), rep, sig, sample(6))
	assert.Len(t, al.named("validator-not-in-set"), 1, "planned: no alert")
	// The grace itself is announced, once per plan.
	require.Len(t, al.named("planned-removal-set"), 1)
	require.NoError(t, WritePlannedRemoval(dir, PlannedRemoval{Reason: "re-key", At: now, Until: now.Add(2 * time.Hour)}))
	c.checkSignatures(context.Background(), rep, sig, sample(6))
	assert.Len(t, al.named("planned-removal-set"), 2, "a changed end is announced")
	require.NoError(t, WritePlannedRemoval(dir, PlannedRemoval{Reason: "re-key", At: now, Until: now.Add(time.Hour)}))
	assert.Empty(t, al.named("planned-removal-expired"))
	assert.Contains(t, logs.String(), "planned removal")

	// The grace expires with the key still out of the set.
	require.NoError(t, WritePlannedRemoval(dir, PlannedRemoval{Reason: "re-key", At: now.Add(-2 * time.Hour), Until: now.Add(-time.Minute)}))
	c.checkSignatures(context.Background(), rep, sig, sample(7))
	require.Len(t, al.named("planned-removal-expired"), 1)
	require.Len(t, al.named("validator-not-in-set"), 2, "raised at once, not AlertRepeat after the last alert")
	c.checkSignatures(context.Background(), rep, sig, sample(8))
	assert.Len(t, al.named("planned-removal-expired"), 1, "once")
	assert.Len(t, al.named("validator-not-in-set"), 2, "then every AlertRepeat")

	// A grace that ended long ago (a supervisor started later, a key that
	// left the set again weeks after) raises no planned-removal-expired.
	alOld := &fakeAlerts{}
	c.Alerts = alOld
	require.NoError(t, WritePlannedRemoval(dir, PlannedRemoval{At: now.Add(-3 * time.Hour), Until: now.Add(-2 * time.Hour)}))
	c.checkSignatures(context.Background(), newRepeater(&c), &signatures{}, sample(9))
	assert.Empty(t, alOld.named("planned-removal-expired"))
	assert.Len(t, alOld.named("validator-not-in-set"), 1)

	// Back in the set before the grace expires: nothing at expiry.
	al2 := &fakeAlerts{}
	c.Alerts = al2
	rep, sig = newRepeater(&c), &signatures{}
	require.NoError(t, WritePlannedRemoval(dir, PlannedRemoval{At: now, Until: now.Add(time.Hour)}))
	p.signed = func(int64) (bool, bool) { return true, true }
	c.checkSignatures(context.Background(), rep, sig, sample(20))
	require.NoError(t, WritePlannedRemoval(dir, PlannedRemoval{At: now.Add(-2 * time.Hour), Until: now.Add(-time.Minute)}))
	c.checkSignatures(context.Background(), rep, sig, sample(21))
	assert.Empty(t, al2.named("planned-removal-expired"))
	assert.Empty(t, al2.named("validator-not-in-set"))

	// The metric shows the plan at every poll, before any signature check.
	m := metrics.New()
	c.Metrics = m
	require.NoError(t, WritePlannedRemoval(dir, PlannedRemoval{At: now, Until: now.Add(time.Hour)}))
	c.plannedRemoval(newRepeater(&c), &signatures{})
	assert.Contains(t, scrapeMetrics(t, m), "gnosupervisor_planned_removal_until_seconds ")
	assert.NotContains(t, scrapeMetrics(t, m), "gnosupervisor_planned_removal_until_seconds 0\n")
	c.Metrics = nil

	// A file that cannot be parsed: no grace (fail closed).
	al3 := &fakeAlerts{}
	c.Alerts = al3
	rep, sig = newRepeater(&c), &signatures{}
	p.signed = func(int64) (bool, bool) { return false, false }
	require.NoError(t, os.WriteFile(filepath.Join(dir, PlannedRemovalFile), []byte("nope"), 0o600))
	c.checkSignatures(context.Background(), rep, sig, sample(30))
	assert.Len(t, al3.named("planned-removal-invalid"), 1)
	assert.Len(t, al3.named("validator-not-in-set"), 1)
}
