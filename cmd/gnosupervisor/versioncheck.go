package main

import (
	"flag"
	"fmt"

	"github.com/samouraiworld/gno-node-supervisor/internal/supervisor"
)

// versionCheckCfg holds the flags of the sandbox that runs gnoland version
// on a release before any switch.
type versionCheckCfg struct {
	user            string
	sameUser        bool
	withoutLandlock bool
}

func (c *versionCheckCfg) RegisterFlags(fs *flag.FlagSet) {
	fs.StringVar(&c.user, "version-check-user", "65534:65534",
		"uid:gid that runs gnoland version on a release before the switch: not root, not the supervisor's user, used by no other process (the supervisor needs CAP_SETUID and CAP_SETGID)")
	fs.BoolVar(&c.sameUser, "version-check-same-user", false,
		"run gnoland version as the supervisor's own (non-root) user, for a supervisor that cannot switch user (a non-root container): needs Landlock, and the binary may not start a process; --version-check-user is ignored")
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
