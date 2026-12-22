// Package metrics exposes the supervisor's state to Prometheus (design spec
// 4.5): state, running and target version, pending halt height, heal
// counters, block age. The endpoint is read-only; it is served only when an
// address is given, on its own registry.
package metrics

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics holds the supervisor's gauges and counters. A nil *Metrics
// ignores every call, so the supervisor needs no check.
type Metrics struct {
	reg *prometheus.Registry
	// Gauges with no value until the first result: registered then, so
	// that no 0 is served for a state not known yet. The patch gauges are
	// registered at the watcher's first report: a node without --auto-patch
	// serves none.
	inSetOnce, sandboxOnce, patchOnce sync.Once

	mu      sync.Mutex
	version string
	target  string
	state   string
	cond    string
	step    string
	pver    string
	pstate  string

	running       *prometheus.GaugeVec
	targetVersion *prometheus.GaugeVec
	pendingHalt   prometheus.Gauge
	supState      *prometheus.GaugeVec
	childUp       prometheus.Gauge
	height        prometheus.Gauge
	blockAge      prometheus.Gauge
	condition     *prometheus.GaugeVec
	healRestarts  *prometheus.CounterVec
	budgetLeft    prometheus.Gauge
	healBlocked   prometheus.Gauge
	alerts        *prometheus.CounterVec
	missedBlocks  prometheus.Gauge
	inSet         prometheus.Gauge
	removalUntil  prometheus.Gauge
	sandboxOK     prometheus.Gauge
	restoreStep   *prometheus.GaugeVec
	restores      *prometheus.CounterVec
	restoresLeft  prometheus.Gauge

	patchCandidate  *prometheus.GaugeVec
	patchApplyAfter prometheus.Gauge
	patchState      *prometheus.GaugeVec
	patchSourceOK   prometheus.Gauge
}

// States the supervisor reports.
const (
	StateRunning       = "running"
	StateWaiting       = "waiting" // the node is stopped, the supervisor runs
	StateHealExhausted = "heal-exhausted"
	StateHeld          = "held" // the operator's hold keeps the node stopped
)

// New returns the metrics, registered on a fresh registry.
func New() *Metrics {
	m := &Metrics{
		reg: prometheus.NewRegistry(),
		running: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "gnosupervisor_running_version_info", Help: "The release the node runs (1 for the current version).",
		}, []string{"version"}),
		targetVersion: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "gnosupervisor_target_version_info", Help: "The release prepared for the pending halt (1 for that version).",
		}, []string{"version"}),
		pendingHalt: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "gnosupervisor_pending_halt_height", Help: "The halt height the chain scheduled (0: none).",
		}),
		supState: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "gnosupervisor_state", Help: "The supervisor's state (1 for the current one).",
		}, []string{"state"}),
		childUp: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "gnosupervisor_node_up", Help: "1 while the gnoland process runs.",
		}),
		height: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "gnosupervisor_node_height", Help: "The node's last committed block, from its RPC.",
		}),
		blockAge: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "gnosupervisor_last_block_age_seconds", Help: "Seconds since the time of the node's last committed block.",
		}),
		condition: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "gnosupervisor_heal_condition", Help: "The node's heal condition (1 for the current one).",
		}, []string{"condition"}),
		healRestarts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gnosupervisor_heal_restarts_total", Help: "Restarts made by heal or after a crash, by reason.",
		}, []string{"reason"}),
		budgetLeft: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "gnosupervisor_heal_budget_left", Help: "Restarts the budget still allows in its window.",
		}),
		healBlocked: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "gnosupervisor_heal_blocked", Help: "1 while the halt guard forbids a restart (halt, unknown halt state, switch).",
		}),
		alerts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gnosupervisor_alerts_total", Help: "Alerts raised, by event.",
		}, []string{"event"}),
		missedBlocks: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "gnosupervisor_validator_missed_blocks", Help: "Consecutive blocks whose commit lacks the node's validator signature.",
		}),
		inSet: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "gnosupervisor_validator_in_set", Help: "1 while the node's key is in the validator set of the latest block checked, 0 while it is not (--role validator).",
		}),
		removalUntil: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "gnosupervisor_planned_removal_until_seconds", Help: "Unix time the operator's planned removal from the validator set (gnosupervisor plan-removal) ends; 0: none, or a file that cannot be read.",
		}),
		sandboxOK: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "gnosupervisor_version_sandbox_ok", Help: "1 if the last self-test of the release check's sandbox ran a binary and passed, 0 if it failed or stopped at the dry run (dynamically linked supervisor).",
		}),
		restoreStep: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "gnosupervisor_restore_step", Help: "The step of the snapshot restore in progress (1 for the current one; none while no restore runs).",
		}, []string{"step"}),
		restores: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gnosupervisor_restores_total", Help: "Snapshot restores ended, by result (done, refused, failed, rolled-back).",
		}, []string{"result"}),
		restoresLeft: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "gnosupervisor_restore_budget_left", Help: "Automatic restores the budget still allows in its day.",
		}),
		patchCandidate: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "gnosupervisor_patch_candidate_info", Help: "The rolling patch the supervisor tracks (1 for that version; none when there is none).",
		}, []string{"version"}),
		patchApplyAfter: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "gnosupervisor_patch_apply_after_seconds", Help: "Unix time from which the rolling patch may restart the node: when it was seen plus --patch-delay (0: no patch waits).",
		}),
		patchState: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "gnosupervisor_patch_state", Help: "The rolling patch's state: none, waiting, deferred, applying, failed or vetoed (1 for the current one).",
		}, []string{"state"}),
		patchSourceOK: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "gnosupervisor_patch_source_last_ok_seconds", Help: "Unix time of the last fetch of the patch ledger that was accepted (0: none yet).",
		}),
	}
	m.reg.MustRegister(m.running, m.targetVersion, m.pendingHalt, m.supState, m.childUp, m.height,
		m.blockAge, m.condition, m.healRestarts, m.budgetLeft, m.healBlocked, m.alerts, m.missedBlocks,
		m.removalUntil, m.restoreStep, m.restores, m.restoresLeft)
	return m
}

// setInfo moves an info gauge from its old label to a new one.
func setInfo(g *prometheus.GaugeVec, old *string, v string) {
	if *old == v {
		return
	}
	if *old != "" {
		g.DeleteLabelValues(*old)
	}
	if v != "" {
		g.WithLabelValues(v).Set(1)
	}
	*old = v
}

// Version records the release the node runs.
func (m *Metrics) Version(v string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	setInfo(m.running, &m.version, v)
}

// Pending records the pending halt (0 and "" when none).
func (m *Metrics) Pending(height int64, target string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pendingHalt.Set(float64(height))
	setInfo(m.targetVersion, &m.target, target)
}

// State records the supervisor's state.
func (m *Metrics) State(s string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	setInfo(m.supState, &m.state, s)
}

// ChildUp records whether gnoland runs.
func (m *Metrics) ChildUp(up bool) {
	if m == nil {
		return
	}
	if up {
		m.childUp.Set(1)
	} else {
		m.childUp.Set(0)
	}
}

// Node records the node's height and the time of its last block.
func (m *Metrics) Node(height int64, blockTime time.Time) {
	if m == nil {
		return
	}
	m.height.Set(float64(height))
	// At height 0 tm2 reports the Unix epoch as the block time.
	if height > 0 && !blockTime.IsZero() {
		m.blockAge.Set(time.Since(blockTime).Seconds())
	}
}

// Condition records the heal condition and whether the guard blocks heal.
func (m *Metrics) Condition(c string, blocked bool) {
	if m == nil {
		return
	}
	m.mu.Lock()
	setInfo(m.condition, &m.cond, c)
	m.mu.Unlock()
	if blocked {
		m.healBlocked.Set(1)
	} else {
		m.healBlocked.Set(0)
	}
}

// Restart counts a restart and records the budget left.
func (m *Metrics) Restart(reason string, left int) {
	if m == nil {
		return
	}
	m.healRestarts.WithLabelValues(reason).Inc()
	m.budgetLeft.Set(float64(left))
}

// BudgetLeft records the restarts the budget still allows.
func (m *Metrics) BudgetLeft(left int) {
	if m == nil {
		return
	}
	m.budgetLeft.Set(float64(left))
}

// Alert counts an alert.
func (m *Metrics) Alert(event string) {
	if m == nil {
		return
	}
	m.alerts.WithLabelValues(event).Inc()
}

// Missed records the validator's consecutive missed signatures.
func (m *Metrics) Missed(n int) {
	if m == nil {
		return
	}
	m.missedBlocks.Set(float64(n))
}

// InValidatorSet records whether the node's key is in the validator set.
func (m *Metrics) InValidatorSet(in bool) {
	if m == nil {
		return
	}
	m.inSetOnce.Do(func() { m.reg.MustRegister(m.inSet) })
	m.inSet.Set(boolValue(in))
}

// PlannedRemoval records when the operator's planned removal from the
// validator set ends; the zero time is none.
func (m *Metrics) PlannedRemoval(until time.Time) {
	if m == nil {
		return
	}
	v := 0.0
	if !until.IsZero() {
		v = float64(until.Unix())
	}
	m.removalUntil.Set(v)
}

// VersionSandbox records the result of the sandbox self-test.
func (m *Metrics) VersionSandbox(ok bool) {
	if m == nil {
		return
	}
	m.sandboxOnce.Do(func() { m.reg.MustRegister(m.sandboxOK) })
	m.sandboxOK.Set(boolValue(ok))
}

func boolValue(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

// Handler serves the metrics.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{})
}

// Serve serves /metrics on addr until ctx ends. Only GET and HEAD are
// answered: the endpoint changes nothing.
func (m *Metrics) Serve(ctx context.Context, addr string, log *slog.Logger) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	if host, _, err := net.SplitHostPort(ln.Addr().String()); err == nil {
		if ip := net.ParseIP(host); ip == nil || !ip.IsLoopback() {
			log.Warn("the metrics endpoint listens beyond loopback; keep it off public interfaces", "addr", ln.Addr().String())
		}
	}
	mux := http.NewServeMux()
	h := m.Handler()
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		h.ServeHTTP(w, r)
	})
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		shut, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shut)
	}()
	log.Info("serving metrics", "addr", ln.Addr().String())
	if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// RestoreStep records the step of the restore in progress ("" when none
// runs).
func (m *Metrics) RestoreStep(step string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if step == "" {
		step = "none"
	}
	setInfo(m.restoreStep, &m.step, step)
}

// RestoreEnded counts a restore that ended with result.
func (m *Metrics) RestoreEnded(result string) {
	if m == nil {
		return
	}
	m.restores.WithLabelValues(result).Inc()
}

// RestoreBudgetLeft records the automatic restores still allowed.
func (m *Metrics) RestoreBudgetLeft(n int) {
	if m == nil {
		return
	}
	m.restoresLeft.Set(float64(n))
}

// registerPatch serves the patch gauges from the first patch report on.
func (m *Metrics) registerPatch() {
	m.patchOnce.Do(func() {
		m.reg.MustRegister(m.patchCandidate, m.patchApplyAfter, m.patchState, m.patchSourceOK)
	})
}

// unixOrZero is t in Unix seconds, 0 for the zero time.
func unixOrZero(t time.Time) float64 {
	if t.IsZero() {
		return 0
	}
	return float64(t.Unix())
}

// PatchCandidate records the rolling patch the supervisor tracks ("" when
// none).
func (m *Metrics) PatchCandidate(version string) {
	if m == nil {
		return
	}
	m.registerPatch()
	m.mu.Lock()
	defer m.mu.Unlock()
	setInfo(m.patchCandidate, &m.pver, version)
}

// PatchApplyAfter records when the rolling patch may restart the node; the
// zero time is none.
func (m *Metrics) PatchApplyAfter(t time.Time) {
	if m == nil {
		return
	}
	m.registerPatch()
	m.patchApplyAfter.Set(unixOrZero(t))
}

// PatchState records the rolling patch's state ("" is none).
func (m *Metrics) PatchState(state string) {
	if m == nil {
		return
	}
	m.registerPatch()
	if state == "" {
		state = "none"
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	setInfo(m.patchState, &m.pstate, state)
}

// PatchSourceOK records the last accepted fetch of the patch ledger; the
// zero time is none.
func (m *Metrics) PatchSourceOK(t time.Time) {
	if m == nil {
		return
	}
	m.registerPatch()
	m.patchSourceOK.Set(unixOrZero(t))
}
