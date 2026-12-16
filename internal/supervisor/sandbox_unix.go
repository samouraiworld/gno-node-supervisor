//go:build unix

package supervisor

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// sameUser says the run is the supervisor's own user: no credential
// change, and the supervisor's own signals reach the run.
func (sb VersionSandbox) sameUser() bool {
	if sb.SameUser {
		return true
	}
	return sb.UID != 0 && sb.GID != 0 && int(sb.UID) == os.Getuid() && int(sb.GID) == os.Getgid()
}

// command returns the helper's command, which runs bin version (or, for a
// dry run, applies the sandbox and exits), and the status pipe the helper
// reports a failure on (descriptor 4, closed when the binary executes).
func (sb VersionSandbox) command(bin *os.File, dryRun bool) (*exec.Cmd, *statusPipe, error) {
	r, w, err := os.Pipe()
	if err != nil {
		return nil, nil, err
	}
	cmd := exec.Command(sandboxSelf, append([]string{sandboxArg}, sb.helperArgs(dryRun).encode()...)...)
	cmd.ExtraFiles = []*os.File{bin, w}
	cmd.Dir = "/"
	// The helper's runtime, and gnoland's, start a thread per CPU: two
	// keep the run far below the container's process limit.
	cmd.Env = []string{versionGoMaxProcs}
	// Its own process group (see childAttrs), and SIGKILL if the
	// supervisor dies (the seccomp filter keeps the binary from clearing
	// it).
	cmd.SysProcAttr = sandboxAttrs()
	sb.setCredential(cmd)
	return cmd, &statusPipe{r: r, w: w}, nil
}

// statusPipe carries the version helper's failure, if any.
type statusPipe struct{ r, w *os.File }

// read closes the write end (the helper holds its own copy), then returns
// what the helper wrote, once it exited or executed the binary.
func (p *statusPipe) read() <-chan string {
	p.w.Close()
	c := make(chan string, 1)
	go func() {
		b, _ := io.ReadAll(io.LimitReader(p.r, 1<<10))
		p.r.Close()
		c <- string(b)
	}()
	return c
}

func (p *statusPipe) close() {
	p.w.Close()
	p.r.Close()
}

func (sb VersionSandbox) setCredential(cmd *exec.Cmd) {
	if sb.sameUser() {
		return
	}
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Credential = &syscall.Credential{Uid: sb.UID, Gid: sb.GID, Groups: []uint32{}}
}

// killer stops a run past its timeout by killing its process group. As
// the supervisor's own user, the supervisor signals the group itself. As
// another user, through the kill helper, started as that user before the
// run: the run cannot keep it from starting by using up the user's process
// limit or the container's.
type killer struct {
	cmd     *exec.Cmd // nil: the supervisor signals the group itself
	in      *os.File  // the helper's input: one process group a line
	replies chan string
	done    chan struct{} // closed by close: the reader stops
	exited  chan error
	stderr  *cappedBuffer
}

// startKiller starts the kill helper when the run is another user's. The
// helper exits when its input closes (killer.close), or after life.
func (sb VersionSandbox) startKiller(life time.Duration) (*killer, error) {
	if sb.sameUser() {
		return &killer{}, nil
	}
	inR, inW, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	outR, outW, err := os.Pipe()
	if err != nil {
		inR.Close()
		inW.Close()
		return nil, err
	}
	stderr := &cappedBuffer{max: stderrInError}
	cmd := exec.Command(sandboxSelf, sandboxKillArg, strconv.Itoa(os.Getuid()), strconv.FormatInt(life.Milliseconds(), 10))
	cmd.Dir = "/"
	cmd.Env = []string{"GOMAXPROCS=1"}
	cmd.Stdin, cmd.Stdout, cmd.Stderr = inR, outW, stderr
	// Its own process group, never the run's; killed if the supervisor
	// dies.
	cmd.SysProcAttr = sandboxAttrs()
	sb.setCredential(cmd)
	err = cmd.Start()
	inR.Close()
	outW.Close()
	if err != nil {
		inW.Close()
		outR.Close()
		return nil, fmt.Errorf("kill helper: %w", err)
	}
	k := &killer{cmd: cmd, in: inW, replies: make(chan string, 1), done: make(chan struct{}), exited: make(chan error, 1), stderr: stderr}
	go func() {
		defer outR.Close()
		defer close(k.replies)
		sc := bufio.NewScanner(io.LimitReader(outR, 64<<10))
		for sc.Scan() {
			select {
			case k.replies <- sc.Text():
			case <-k.done:
				return
			}
		}
	}()
	go func() { k.exited <- cmd.Wait() }()
	reply, err := k.reply()
	if err == nil && reply != killReady {
		err = fmt.Errorf("replied %q", reply)
	}
	if err != nil {
		if k.close() {
			return nil, fmt.Errorf("kill helper did not start: %w (%q)", err, stderr.String())
		}
		return nil, fmt.Errorf("kill helper did not start: %w", err)
	}
	return k, nil
}

const killReady = "ready"

func (k *killer) reply() (string, error) {
	select {
	case r, ok := <-k.replies:
		if !ok {
			return "", errors.New("exited")
		}
		return r, nil
	case <-time.After(killHelperTimeout):
		return "", errors.New("no reply")
	}
}

// kill sends SIGKILL to the process group pgid, which the run leads. The
// caller keeps the run's leader unreaped (waitExited), so the group's
// number cannot be another group's.
func (k *killer) kill(pgid int) error {
	if pgid <= 1 || pgid == syscall.Getpgrp() {
		return fmt.Errorf("refusing to signal process group %d", pgid)
	}
	if k.cmd == nil {
		if err := syscall.Kill(-pgid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
			return err
		}
		return nil
	}
	// A reply that came after its request timed out is stale.
	select {
	case <-k.replies:
	default:
	}
	if _, err := fmt.Fprintf(k.in, "%d\n", pgid); err != nil {
		return fmt.Errorf("kill helper: %w", err)
	}
	reply, err := k.reply()
	switch {
	case err != nil:
		return fmt.Errorf("kill helper: %w", err)
	case reply != "ok":
		return fmt.Errorf("kill helper: %q", reply)
	}
	return nil
}

// close ends the kill helper: it exits when its input closes. The
// supervisor may not be able to signal it (another user); a helper that
// does not exit at once ends at its own deadline. It says whether the
// helper exited (its error output is complete then).
func (k *killer) close() bool {
	if k.cmd == nil {
		return true
	}
	k.in.Close()
	close(k.done)
	select {
	case <-k.exited:
		return true
	case <-time.After(killHelperTimeout):
		return false
	}
}

// killHelperTimeout bounds a reply of the kill helper.
const killHelperTimeout = 2 * time.Second

// killerLife bounds the kill helper's life for a run of timeout: past it,
// the helper exits on its own.
func killerLife(timeout time.Duration) time.Duration {
	return timeout + maxKillAttempts*(time.Second+killHelperTimeout) + 10*time.Second
}

// parseKillArgs reads the kill helper's arguments: the uid of the
// supervisor that started it, and its life in milliseconds.
func parseKillArgs(args []string) (parent int, life time.Duration, err error) {
	if len(args) != 2 {
		return 0, 0, errors.New("usage: <parent uid> <life in milliseconds>")
	}
	if parent, err = strconv.Atoi(args[0]); err != nil {
		return 0, 0, fmt.Errorf("bad uid %q", args[0])
	}
	ms, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil || ms <= 0 {
		return 0, 0, fmt.Errorf("bad life %q", args[1])
	}
	return parent, time.Duration(ms) * time.Millisecond, nil
}

// sandboxKill is the kill helper: it signals the process groups it reads,
// one a line, as the sandbox's user, and replies "ok" or the error. It
// refuses to run as root or as the user it was started by (parent), so it
// can never signal the supervisor's own processes, and never signals its
// own group. It returns when its input ends.
func sandboxKill(parent int, in io.Reader, out io.Writer) error {
	if uid := os.Getuid(); uid == 0 || uid == parent || os.Geteuid() != uid {
		return fmt.Errorf("refusing to signal as uid %d (euid %d), started by uid %d", uid, os.Geteuid(), parent)
	}
	if _, err := fmt.Fprintln(out, killReady); err != nil {
		return err
	}
	sc := bufio.NewScanner(io.LimitReader(in, 64<<10))
	for sc.Scan() {
		reply := "ok"
		pgid, err := strconv.Atoi(strings.TrimSpace(sc.Text()))
		switch {
		case err != nil || pgid <= 1 || pgid == syscall.Getpgrp():
			reply = fmt.Sprintf("bad process group %q", sc.Text())
		default:
			if err := syscall.Kill(-pgid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
				reply = err.Error()
			}
		}
		if _, err := fmt.Fprintln(out, reply); err != nil {
			return err
		}
	}
	return sc.Err()
}
