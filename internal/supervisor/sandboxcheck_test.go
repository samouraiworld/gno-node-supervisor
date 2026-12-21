package supervisor

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/samouraiworld/gno-node-supervisor/internal/metrics"
)

// gnosupervisor_version_sandbox_ok is 1 only when the self-test ran a
// binary in the sandbox and passed: a dry run alone proves no exec.
func TestVersionSandboxMetricNeedsAnExecutedSelfTest(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		executed bool
		want     string
	}{
		"executed": {true, "gnosupervisor_version_sandbox_ok 1"},
		"dry run":  {false, "gnosupervisor_version_sandbox_ok 0"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			m := metrics.New()
			c := Config{Log: discard, Metrics: m,
				VersionSandboxCheck: func(context.Context) (bool, error) { return tc.executed, nil }}
			c.checkVersionSandbox(context.Background(), sandboxAtStart)
			rec := httptest.NewRecorder()
			m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
			assert.Contains(t, rec.Body.String(), tc.want)
		})
	}
}
