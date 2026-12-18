//go:build linux

package main

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/samouraiworld/gno-node-supervisor/internal/supervisor"
)

func TestMain(m *testing.M) {
	supervisor.RunSandboxHelper()
	os.Exit(m.Run())
}

// The sandbox's self-test runs this binary, which links every package the
// supervisor does: their initialization must pass under the sandbox's
// limits. A dynamically linked test binary (cgo, -race) stops before.
func TestVersionSandboxSelfTestRunsTheSupervisor(t *testing.T) {
	t.Parallel()
	sb := supervisor.VersionSandbox{SameUser: true}
	if os.Geteuid() == 0 {
		// scripts/test-sandbox-container.sh: root with CAP_SETUID and
		// CAP_SETGID, as the Ansible role runs it.
		sb = supervisor.VersionSandbox{UID: 61000, GID: 61000}
	}
	s := &supervisor.Store{Dir: t.TempDir(), Sandbox: sb}
	executed, err := s.CheckVersionSandbox(context.Background())
	if err != nil && !executed {
		t.Skipf("the sandbox cannot run here: %v", err)
	}
	require.NoError(t, err)
	if !executed {
		t.Skip("dynamically linked test binary: the self-test stops before running it")
	}
	assert.True(t, executed)
}
