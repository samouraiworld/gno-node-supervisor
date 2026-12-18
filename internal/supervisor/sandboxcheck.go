package supervisor

import "context"

// When the version sandbox is tested (Config.VersionSandboxCheck).
const (
	sandboxAtStart  = "start"
	sandboxAtHalt   = "halt"   // a halt is scheduled: its release is prepared or checked again
	sandboxAtSwitch = "switch" // the node stopped at a halt; the next release starts
)

// checkVersionSandbox tests the release check's sandbox, records the
// result in the metrics, and raises version-sandbox-failed when it fails.
// It changes nothing else: before a halt the release check refuses the
// release all the same, and at a switch the release was checked before.
func (c *Config) checkVersionSandbox(ctx context.Context, at string) {
	if c.VersionSandboxCheck == nil {
		return
	}
	executed, err := c.VersionSandboxCheck(ctx)
	if ctx.Err() != nil {
		return
	}
	c.Metrics.VersionSandbox(err == nil)
	if err != nil {
		note := "every release is refused until this is fixed"
		if at == sandboxAtStart {
			c.Log.Error("the release check cannot run: every release will be refused until this is fixed", "err", err)
		}
		if at == sandboxAtSwitch {
			note = "the release starting now was checked before; every later release is refused until this is fixed"
		}
		c.alert("version-sandbox-failed", "at", at, "err", err, "note", note)
		return
	}
	if at != sandboxAtStart {
		return
	}
	c.Log.Info("release check sandbox ready", append(append([]any{}, c.VersionSandboxInfo...), "self_test_executed", executed)...)
	if !executed {
		c.Log.Warn("the sandbox self-test stopped before running a binary: this supervisor is dynamically linked (built with cgo); a policy that refuses only the exec is found at the first release")
	}
}
