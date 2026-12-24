package supervisor

import (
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

// checkSigner is the key check of a validator that switches by itself at
// a live halt, right before the switch is recorded: with an external
// signer, no local key file may exist (a release that ignored the external
// signer setting would sign with it, from a stale sign state), and a node
// that ran with an external signer must still name one.
func (l *live) checkSigner(height int64) error {
	c := l.c
	if c.Signer == nil || c.Role != RoleValidator || c.PrepareOnly {
		return nil
	}
	s, err := c.Signer()
	if err != nil {
		return err
	}
	l.mu.Lock()
	ran := l.st.ExternalSigner
	l.mu.Unlock()
	switch {
	case s.External:
		_, err := os.Lstat(s.LocalKey)
		switch {
		case err == nil:
			return l.stop(StopSwitchRefusedKeyFile, height, fmt.Sprintf(
				"the config names an external signer, and the local key file %s exists: a release that ignored the external signer would sign with it; "+
					"remove the file (keep a backup of the signer's own key), then run gnosupervisor resume", s.LocalKey))
		case !errors.Is(err, os.ErrNotExist):
			return fmt.Errorf("local key file %s: %w", s.LocalKey, err)
		}
	case ran:
		return l.stop(StopSwitchRefusedSigner, height,
			"the node ran with an external signer, and its config no longer names one (tmkms_listener or remote_signer); "+
				"fix config.toml, or, if the node signs with its local key on purpose, run gnosupervisor resume")
	}
	return nil
}

// beforeStart runs before each start of gnoland: it records an external
// signer in the state file, and removes a stale tmkms socket.
func (l *live) beforeStart() error {
	c := l.c
	if c.Signer == nil {
		return nil
	}
	s, err := c.Signer()
	if err != nil {
		c.Log.Warn("signer settings unreadable", "err", err)
		return nil
	}
	if s.External {
		if err := l.update(func(st *State) bool {
			if st.ExternalSigner {
				return false
			}
			st.ExternalSigner = true
			return true
		}); err != nil {
			return err
		}
	}
	if s.Socket != "" {
		removeStaleSocket(c, s.Socket)
	}
	return nil
}

// removeStaleSocket removes path when it is a unix socket nobody listens
// on: gnoland does not remove it before it listens, so after a SIGKILL its
// next start fails with "address already in use".
func removeStaleSocket(c *Config, path string) {
	fi, err := os.Lstat(path)
	if err != nil || fi.Mode().Type() != os.ModeSocket {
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
