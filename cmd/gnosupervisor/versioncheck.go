package main

import (
	"flag"
	"fmt"

	"github.com/samouraiworld/gno-node-supervisor/internal/supervisor"
)

// defaultVersionUser runs gnoland version: a uid and gid of their own. A
// container shares the host's users, so 65534 (nobody) would be shared with
// every other process running as nobody, which could signal or trace the
// run and its kill helper, or use up the run's process limit.
const defaultVersionUser = "61000:61000"

// sharedNobody is the uid the supervisor warns about.
const sharedNobody = 65534

// versionCheckCfg holds the flags of the sandbox that runs gnoland version
// on a release before any switch.
type versionCheckCfg struct {
	user            string
	sameUser        bool
	withoutLandlock bool
}

func (c *versionCheckCfg) RegisterFlags(fs *flag.FlagSet) {
	fs.StringVar(&c.user, "version-check-user", defaultVersionUser,
		"uid:gid that runs gnoland version on a release before the switch: not root, not the supervisor's user, used by no other process on the host (the supervisor needs CAP_SETUID and CAP_SETGID)")
	fs.BoolVar(&c.sameUser, "version-check-same-user", false,
		"run gnoland version as the supervisor's own (non-root) user, for a supervisor that cannot switch user (no CAP_SETUID): needs Landlock; --version-check-user is ignored")
	fs.BoolVar(&c.withoutLandlock, "version-check-without-landlock", false,
		"run gnoland version without Landlock on a kernel that lacks it: the binary then sees every file --version-check-user may read (default: such a kernel refuses every release)")
}

func (c *versionCheckCfg) sandbox() (supervisor.VersionSandbox, error) {
	uid, gid, err := supervisor.ParseVersionUser(c.user)
	if err != nil {
		return supervisor.VersionSandbox{}, fmt.Errorf("--version-check-user: %w", err)
	}
	return supervisor.VersionSandbox{UID: uid, GID: gid, SameUser: c.sameUser, WithoutLandlock: c.withoutLandlock}, nil
}
