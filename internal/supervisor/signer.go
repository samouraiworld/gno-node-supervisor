package supervisor

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

// SignerInfo is what the node's config says about its signer.
type SignerInfo struct {
	// External is set when the config names an external signer:
	// tmkms_listener.listen_addr (tmkms, Horcrux) or remote_signer (gnokms).
	External bool
	// LocalKey is the local signer's key file (priv_validator.local_signer).
	LocalKey string
	// Socket is the unix socket gnoland listens on for tmkms, when
	// tmkms_listener.listen_addr is unix://<absolute path>.
	Socket string
}

// Signer reads the signer settings of the node's config.
func (n *Node) Signer() SignerInfo {
	pv := n.cfg.Consensus.PrivValidator
	if pv == nil {
		return SignerInfo{}
	}
	var s SignerInfo
	s.LocalKey = pv.LocalSignerPath()
	if pv.RemoteSigner != nil && pv.RemoteSigner.ServerAddress != "" {
		s.External = true
	}
	if pv.TmkmsListener.IsEnabled() {
		s.External = true
		if path, ok := strings.CutPrefix(pv.TmkmsListener.ListenAddr, "unix://"); ok && filepath.IsAbs(path) {
			s.Socket = filepath.Clean(path)
		}
	}
	return s
}

// defaultKeyFile is where gnoland's default config puts the local signer's
// key: a release that does not read priv_validator.local_signer as this
// supervisor does reads it there.
const defaultKeyFile = "secrets/priv_validator_key.json"

// signerRefusal says why a new release may not start on this node: with an
// external signer, a local key file exists (a release that ignored the
// external signer setting would sign with it, from a stale sign state), or
// a node that ran with an external signer no longer names one. Empty
// reason: no refusal. The callers exempt what an operator decides in
// prepare-only mode (operatorDecides).
func (l *live) signerRefusal() (reason, detail string, err error) {
	c := l.c
	if c.Signer == nil {
		return "", "", nil
	}
	s, err := c.Signer()
	if err != nil {
		return "", "", err
	}
	l.mu.Lock()
	ran := l.st.ExternalSigner
	l.mu.Unlock()
	switch {
	case s.External:
		keys := []string{s.LocalKey}
		if def := filepath.Join(c.DataDir, defaultKeyFile); def != filepath.Clean(s.LocalKey) {
			keys = append(keys, def)
		}
		for _, k := range keys {
			_, err := os.Lstat(k)
			switch {
			case err == nil:
				return StopSwitchRefusedKeyFile, fmt.Sprintf(
					"the config names an external signer, and the local key file %s exists: a release that ignored the external signer would sign with it; "+
						"remove the file (keep a backup of the signer's own key), then run gnosupervisor resume", k), nil
			case !errors.Is(err, os.ErrNotExist):
				return "", "", fmt.Errorf("local key file %s: %w", k, err)
			}
		}
	case ran:
		return StopSwitchRefusedSigner,
			"the node ran with an external signer, and its config no longer names one (tmkms_listener or remote_signer); " +
				"fix config.toml, or, if the node signs with its local key on purpose, run gnosupervisor resume", nil
	}
	return "", "", nil
}

// operatorDecides reports whether signerRefusal does not apply to the start
// of version: in prepare-only mode the operator starts the new release of a
// halt. A rolling patch is applied with no operator in that mode too, so its
// first start is not exempt: a patch being applied, or, once Applying has
// expired (patchApplyBound), the recorded patch that never ran (unless it is
// the release of the switch the operator approved).
func (l *live) operatorDecides(version string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.c.PrepareOnly {
		return false
	}
	p, sw := l.st.Patch, l.st.Switching
	return p == nil || !p.Applying &&
		(p.Version != version || l.st.LastStarted == version || sw != nil && sw.Version == version)
}

// refuse stops the supervisor, at height, for a start or a switch the signer
// settings refuse. If the stop cannot be saved under the operator's hold, it
// is kept in memory and refuse returns errHeld. The settings are not checked
// again after the hold: what makes a start one to check may have changed.
func (l *live) refuse(reason, detail string, height int64) error {
	l.refusal = &Stop{Reason: reason, Height: height, Detail: detail}
	err := l.saveRefusal()
	if errors.Is(err, ErrStopped) {
		return err
	}
	if err = l.unsaved(err); errors.Is(err, errHeld) {
		l.c.Log.Error("the signer settings refuse the start of gnoland; the stop is saved as soon as it can be",
			"reason", reason, "height", height, "detail", detail)
	}
	return err
}

// saveRefusal records l.refusal, once, and returns it as an error, or why it
// could not be saved.
func (l *live) saveRefusal() error {
	l.mu.Lock()
	saved := l.st.Stopped != nil
	l.mu.Unlock()
	if saved {
		return l.stoppedError()
	}
	return l.stop(l.refusal.Reason, l.refusal.Height, l.refusal.Detail)
}

// checkSigner stops the supervisor, at height, when signerRefusal refuses a
// live switch.
func (l *live) checkSigner(height int64) error {
	if l.c.PrepareOnly {
		return nil
	}
	reason, detail, err := l.signerRefusal()
	if err != nil || reason == "" {
		return err
	}
	return l.refuse(reason, detail, height)
}

// beforeStart runs before each start of gnoland at height, right before it.
// A start of a new release (another one than the state file records as
// last started and run, or the first one after a switch or a rolling patch
// it records) goes through checkSigner: a live switch, a ledger halt, a
// rolling patch alike. A restart of the same release is checked only for a lost
// external signer (its settings changed); a key file beside the external
// signer is alerted then (that release ran with it), and refused at the next
// new release. It also records the external signer in the state file, and
// removes a stale tmkms socket. The external signer is recorded before the
// start, whatever it gives: a config that loses it later is refused. The
// release is not (see ran): a start that fails shows nothing of it.
func (l *live) beforeStart(leg Leg, height int64) error {
	c := l.c
	if c.Signer == nil {
		return nil
	}
	l.mu.Lock()
	l.startedFrom = height
	last := l.st.LastStarted
	newRelease := (last != "" && last != leg.Version) || l.st.Switching != nil ||
		(l.st.Patch != nil && l.st.Patch.Applying)
	l.mu.Unlock()
	var reason, detail string
	if !l.operatorDecides(leg.Version) {
		var err error
		if reason, detail, err = l.signerRefusal(); err != nil {
			return err
		}
	}
	switch {
	case reason == "":
	case newRelease || reason == StopSwitchRefusedSigner:
		return l.refuse(reason, detail, height)
	case !l.signerWarned:
		l.signerWarned = true
		c.alert("signer-refusal-ahead", "version", leg.Version, "refusal", reason, "detail", detail,
			"note", "this release starts (it ran with these settings); the next new release is refused")
	}
	s, err := c.Signer()
	if err != nil {
		return err
	}
	if err := l.update(func(st *State) bool {
		changed := false
		if st.LastStarted == "" {
			// A state file that names none: the release this node was on is
			// the one before a switch or a patch under way, or this one,
			// whose restart is not refused either way. Named now, so that
			// another release is a new one even if this one never runs.
			switch p := st.Patch; {
			case st.Switching != nil:
				st.LastStarted = st.Switching.From
			case p != nil && p.Applying:
				st.LastStarted = p.From
			default:
				st.LastStarted = leg.Version
			}
			changed = st.LastStarted != ""
		}
		if s.External && !st.ExternalSigner {
			st.ExternalSigner, changed = true, true
		}
		return changed
	}); err != nil {
		return err
	}
	if s.Socket != "" {
		removeStaleSocket(c, s.Socket)
	}
	return nil
}

// runs reports whether height, which the node reports or holds, shows that
// leg, not recorded yet, ran: it is two blocks past the height it was started
// at. gnoland loads its signer settings before the first; and the first may
// be the replay of a block stored before the start (at a halt, before it
// joins the network), so it shows no more than a process that started. The
// switch-done alert waits for the same two blocks.
func (l *live) runs(leg Leg, height int64) bool {
	if l.c.Signer == nil {
		return false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.startedFrom == 0 {
		// An empty db: gnoland sets the height before the chain's first
		// block, which need not be 1, without running any. Count from there.
		l.startedFrom = height
		return false
	}
	return height >= l.startedFrom+2 && l.st.LastStarted != leg.Version
}

// ran records leg as the last release started (State.LastStarted) once
// height, read from the node's db, shows that it ran.
func (l *live) ran(leg Leg, height int64) {
	if !l.runs(leg, height) {
		return
	}
	if err := l.update(func(st *State) bool { st.LastStarted = leg.Version; return true }); err != nil {
		l.c.Log.Error("could not record the release that runs", "version", leg.Version, "err", err)
	}
}

// ranOverRPC is ran for a height the RPC reported, which must be that of a
// node on leg's release: another node may have the port while leg starts.
func (l *live) ranOverRPC(ctx context.Context, leg Leg, height int64) {
	if !l.runs(leg, height) {
		return
	}
	if l.c.NodeVersion != nil {
		if v, err := l.c.NodeVersion(ctx); err != nil || versionLabel(v) != leg.Version {
			return
		}
	}
	l.ran(leg, height)
}

// removeStaleSocket removes path when it is a unix socket nobody listens
// on: gnoland does not remove it before it listens, so after a SIGKILL its
// next start fails with "address already in use".
func removeStaleSocket(c *Config, path string) {
	fi, err := os.Lstat(path)
	if err != nil || fi.Mode().Type() != os.ModeSocket {
		return
	}
	// Only a socket of this user: gnoland, which runs as the supervisor's
	// user, made it.
	if st, ok := fi.Sys().(*syscall.Stat_t); !ok || int(st.Uid) != os.Getuid() {
		c.Log.Warn("the signer socket belongs to another user: left in place", "socket", path)
		return
	}
	conn, err := net.DialTimeout("unix", path, time.Second)
	if err == nil {
		conn.Close()
		c.Log.Warn("the signer socket has a listener: left in place", "socket", path)
		return
	}
	if !errors.Is(err, syscall.ECONNREFUSED) {
		c.Log.Warn("the signer socket could not be checked: left in place", "socket", path, "err", err)
		return
	}
	if err := os.Remove(path); err != nil {
		c.Log.Warn("stale signer socket not removed", "socket", path, "err", err)
		return
	}
	c.Log.Info("removed a stale signer socket", "socket", path)
}
