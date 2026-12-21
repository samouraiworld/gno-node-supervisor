package supervisor

import (
	"context"
	"sync"
	"time"
)

// When the version sandbox is tested (Config.VersionSandboxCheck).
const (
	sandboxAtStart  = "start"
	sandboxAtHalt   = "halt"   // a halt is scheduled: its release is prepared or checked again
	sandboxAtSwitch = "switch" // the node stopped at a halt; the next release starts
)

// sandboxState is what the supervisor remembers of the sandbox self-tests.
type sandboxState struct {
	mu        sync.Mutex
	failing   bool
	lastAlert time.Time
}

// sandboxAlertRepeat is how often a lasting self-test failure is raised
// again, when heal sets no repeat of its own.
const sandboxAlertRepeat = 30 * time.Minute

// checkVersionSandbox tests the release check's sandbox, records the
// result in the metrics, and raises version-sandbox-failed when it fails
// (again only every so often while it lasts). It changes nothing else:
// before a halt the release check refuses the release all the same, and at
// a switch the release was checked before.
func (c *Config) checkVersionSandbox(ctx context.Context, at string) {
	if c.VersionSandboxCheck == nil {
		return
	}
	executed, err := c.VersionSandboxCheck(ctx)
	if ctx.Err() != nil {
		return
	}
	// A dry run alone proves no exec: the gauge says 1 only after a binary
	// ran in the sandbox.
	c.Metrics.VersionSandbox(err == nil && executed)
	raise, recovered := c.sandboxState.record(err != nil, c.sandboxRepeat())
	if err != nil {
		note := "the release check most likely refuses every release until this is fixed"
		if at == sandboxAtSwitch {
			note = "the release starting now was checked before; the release check most likely refuses every later release until this is fixed"
		}
		c.Log.Error("the release check cannot run: every release will be refused until this is fixed", "at", at, "err", err)
		if raise {
			c.alert("version-sandbox-failed", "at", at, "err", err, "note", note)
		}
		return
	}
	if recovered {
		c.Log.Info("the release check's sandbox works again", "at", at)
	}
	if at != sandboxAtStart {
		return
	}
	c.Log.Info("release check sandbox ready", append(append([]any{}, c.VersionSandboxInfo...), "self_test_executed", executed)...)
	if !executed {
		c.Log.Warn("the sandbox self-test stopped before running a binary: this supervisor is dynamically linked (built with cgo); a policy that refuses only the exec is found at the first release")
	}
}

func (c *Config) sandboxRepeat() time.Duration {
	if c.Heal.AlertRepeat > 0 {
		return c.Heal.AlertRepeat
	}
	return sandboxAlertRepeat
}

// record notes a self-test's result. It says whether a failure is to be
// raised (the first of a run of failures, or one every repeat), and whether
// a pass ends a run of failures. A nil state raises every failure.
func (st *sandboxState) record(failed bool, repeat time.Duration) (raise, recovered bool) {
	if st == nil {
		return failed, false
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if !failed {
		recovered, st.failing = st.failing, false
		return false, recovered
	}
	if !st.failing || time.Since(st.lastAlert) >= repeat {
		raise = true
		st.lastAlert = time.Now()
	}
	st.failing = true
	return raise, false
}
