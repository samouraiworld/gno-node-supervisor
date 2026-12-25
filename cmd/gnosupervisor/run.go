package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/gnolang/gno/tm2/pkg/commands"
	"github.com/samouraiworld/gno-node-supervisor/internal/alert"
	"github.com/samouraiworld/gno-node-supervisor/internal/metrics"
	"github.com/samouraiworld/gno-node-supervisor/internal/oci"
	"github.com/samouraiworld/gno-node-supervisor/internal/release"
	"github.com/samouraiworld/gno-node-supervisor/internal/snapshot"
	"github.com/samouraiworld/gno-node-supervisor/internal/supervisor"
)

type runCfg struct {
	versionCheck versionCheckCfg

	ledger      string
	dataDir     string
	genesis     string
	cacheDir    string
	platform    string
	registry    string
	stopTimeout time.Duration
	maxRestarts int
	logFormat   string
	continueAt  int64

	policy       string
	prepareOnly  bool
	approved     string
	webhookFile  string
	pollInterval time.Duration
	haltConfirm  time.Duration
	switchAfter  string
	switchWait   time.Duration

	heal            bool
	role            string
	nodeName        string
	trustedPeers    string
	stuckAfter      time.Duration
	maxRestartsHour int
	maxPlausibleGap int64
	missedBlocks    int
	downtimeAlert   time.Duration
	metricsAddr     string

	snapshotSource  string
	snapshotRestore bool
	restoreAfter    time.Duration
	maxRestoresDay  int
	restoreConfirm  time.Duration
	minFreeAfter    byteSize
	maxRegression   int64
	backupsKeep     int
	expandRatio     float64

	autoPatch     bool
	patchURL      string
	patchInterval time.Duration
	patchWindow   string
	patchDelay    time.Duration
	patchAfter    string
	patchSoak     time.Duration
}

// Defaults of the --auto-patch flags, shared with ignoredPatchFlags.
const (
	defaultPatchInterval = time.Hour
	defaultPatchWindow   = "07:00-11:00"
	defaultPatchDelay    = 24 * time.Hour
	defaultPatchSoak     = 2 * time.Hour
)

func (c *runCfg) RegisterFlags(fs *flag.FlagSet) {
	c.versionCheck.RegisterFlags(fs)
	fs.StringVar(&c.ledger, "ledger", "", "path to the chain's upgrades.json (required)")
	fs.StringVar(&c.dataDir, "data-dir", "gnoland-data", "gnoland data directory, passed to gnoland start")
	fs.StringVar(&c.genesis, "genesis", "genesis.json", "genesis file the ledger records, passed to gnoland start")
	fs.StringVar(&c.cacheDir, "cache-dir", "gnosupervisor-cache", "where release images are extracted")
	fs.StringVar(&c.platform, "platform", runtime.GOOS+"/"+runtime.GOARCH, "image platform to pull, os/arch")
	fs.StringVar(&c.registry, "registry", "", "registry base URL replacing https://<host> of the ledger's image references (a mirror)")
	fs.DurationVar(&c.stopTimeout, "stop-timeout", 60*time.Second, "how long gnoland gets to exit after SIGTERM")
	fs.IntVar(&c.maxRestarts, "max-restarts", 5, "unexpected exits in a row, with no block committed in between, before giving up")
	fs.StringVar(&c.logFormat, "log-format", "text", "supervisor log format: text or json")
	fs.Int64Var(&c.continueAt, "continue-after-halt", 0, "go on, on the same release, after a stop at this height that the ledger does not record as a halt (a pause)")
	fs.StringVar(&c.policy, "release-policy", "", "JSON file of the release policy for a live halt (signing identity, trusted root); default: gnolang's release workflow on the public-good Sigstore")
	fs.BoolVar(&c.prepareOnly, "prepare-only", false, "at a live halt, prepare and verify the release but do not switch: stop the node and wait for gnosupervisor switch")
	fs.StringVar(&c.switchAfter, "switch-after", "",
		"validator only: comma-separated RPC URLs of its sentries; at a live halt it starts the new release once all of them run it and hold the halt height")
	fs.DurationVar(&c.switchWait, "switch-wait", 10*time.Minute,
		"with --switch-after: how long the validator waits for its sentries at a live halt before it switches all the same (0: no limit)")
	fs.StringVar(&c.approved, "approved-releases", "", "file of the releases a live halt may switch to, one vX.Y.Z@sha256:<digest> per line, read again at every check; a release it does not list is not pulled nor run (default: every release the policy accepts)")
	fs.StringVar(&c.webhookFile, "webhook-url-file", "", "file holding the alert webhook URL, which often carries a token: one line, mode 600, owned by the supervisor's user; gnoland, which runs as that user, can read it (the other form is "+alert.EnvWebhookURL+", which gnoland cannot read); not both")
	fs.DurationVar(&c.pollInterval, "poll-interval", 5*time.Second, "how often the running node's height and the chain's halt params are read")
	fs.DurationVar(&c.haltConfirm, "halt-confirm-after", time.Minute, "how long the node must sit at a scheduled halt height before the halt is confirmed")

	fs.BoolVar(&c.heal, "heal", false, "restart a node at the chain's tip that is stuck, within a restart budget; off: detect and alert only")
	fs.StringVar(&c.role, "role", "", "the node's role: validator, sentry or snapshotter; required with --heal or --auto-patch (a validator is never restarted without trusted peers, and is alerted when down or not signing)")
	fs.StringVar(&c.nodeName, "node-name", "", "the node's name in alerts (default: the host name)")
	fs.StringVar(&c.trustedPeers, "trusted-peers", "", "comma-separated peer IDs whose heights count, beside the node's persistent_peers and private_peer_ids")
	fs.DurationVar(&c.stuckAfter, "stuck-after", 10*time.Minute, "how long a node must commit no block, in the same condition, before heal acts or alerts")
	fs.IntVar(&c.maxRestartsHour, "max-restarts-per-hour", 3, "with --heal: restarts (by heal or after a crash) allowed in any hour, kept in the state file")
	fs.Int64Var(&c.maxPlausibleGap, "max-plausible-gap", 10000, "a trusted peer claiming to be further ahead than this many blocks is ignored")
	fs.IntVar(&c.missedBlocks, "missed-blocks-alert", 20, "validator: consecutive blocks without its signature before an alert")
	fs.DurationVar(&c.downtimeAlert, "downtime-alert-after", 5*time.Minute, "validator: how long gnoland may be down before an alert")
	c.minFreeAfter = 10 << 30
	fs.StringVar(&c.snapshotSource, "snapshot-source", snapshot.DefaultSource,
		"where snapshots come from: an https:// URL or an absolute directory publishing index.json and <file>.sha256 (empty: no restore)")
	fs.BoolVar(&c.snapshotRestore, "snapshot-restore", false,
		"with --heal on a sentry: restore a snapshot when the node is still behind-stuck --restore-after a restart (a validator: operator only, gnosupervisor restore)")
	fs.DurationVar(&c.restoreAfter, "restore-after", 20*time.Minute, "how long a node must still be behind-stuck after a restart, at the same height, before a restore")
	fs.IntVar(&c.maxRestoresDay, "max-restores-per-day", 1, "automatic restores allowed in any 24 hours, kept in the state file")
	fs.DurationVar(&c.restoreConfirm, "restore-confirm-after", 20*time.Minute, "how long a restored node has to catch up before the restore is rolled back")
	fs.Var(&c.minFreeAfter, "min-free-after-restore", "free space a restore keeps on the volumes of the data directory and db/, e.g. 10GiB")
	fs.Int64Var(&c.maxRegression, "max-restore-regression", 2000, "a snapshot this many blocks below the node's committed height, or more, is refused")
	fs.IntVar(&c.backupsKeep, "backups-keep", 1, "moved-aside db/ and WAL directories kept once a restore is confirmed")
	fs.Float64Var(&c.expandRatio, "snapshot-expand-ratio", 3, "estimated unpacked size of a snapshot, as a multiple of its archive's size (only the archive's size is published)")
	fs.StringVar(&c.metricsAddr, "metrics-addr", "", "serve Prometheus metrics on this address, e.g. 127.0.0.1:9464 (default: off)")

	fs.BoolVar(&c.autoPatch, "auto-patch", false,
		"apply the rolling patches of the release the node runs, from the chain's published ledger, after --patch-delay and inside --patch-window; needs --role")
	fs.StringVar(&c.patchURL, "patch-ledger-url", "",
		"where the chain's ledger is fetched from (default: gno's chain/mainnet branch, for gnoland-1 and onyx-1 only); "+
			"only https:// URLs, or http://127.0.0.1 and http://[::1] for a local devnet (not localhost)")
	fs.DurationVar(&c.patchInterval, "patch-check-interval", defaultPatchInterval, "how often the ledger is fetched, plus up to 10% jitter; at least 1m")
	fs.StringVar(&c.patchWindow, "patch-window", defaultPatchWindow,
		"the time of day a patch may restart the node, HH:MM-HH:MM in UTC, every day; it may wrap past midnight; the same start and end is all day")
	fs.DurationVar(&c.patchDelay, "patch-delay", defaultPatchDelay,
		"how long after its announcement (patch-available) a patch may restart the node: the time to veto it with gnosupervisor patch-veto")
	fs.StringVar(&c.patchAfter, "patch-after", "",
		"validator only: comma-separated RPC URLs of its sentries; it patches only once all of them run the patch, in sync, for --patch-soak")
	fs.DurationVar(&c.patchSoak, "patch-soak", defaultPatchSoak, "with --patch-after: how long the sentries must run the patch, in sync, before the validator does")
}

var platformRE = regexp.MustCompile(`^[a-z0-9]+/[a-z0-9]+$`)

// Flags the supervisor sets on gnoland start itself.
var ownedFlags = []string{"data-dir", "genesis", "gnoroot-dir"}

func newRunCmd(io commands.IO) *commands.Command {
	cfg := &runCfg{}
	return commands.NewCommand(
		commands.Metadata{
			Name:       "run",
			ShortUsage: "run --ledger <upgrades.json> [flags] [-- <gnoland start flags>]",
			ShortHelp:  "run a node, switching release at each halt: past ones from the ledger, live ones from the chain",
			LongHelp: `Runs gnoland start as a child process, on the release the ledger assigns to the
node's next block. When the child stops at its range's halt height, the next
release starts on the same data directory. Releases are pulled from their
image digests in the ledger and verified; no container runtime is used.

At the chain's tip, a halt GovDAO schedules (node:p:halt_height and
node:p:halt_min_version) is prepared ahead: the version floor's image tag is
resolved to a digest, accepted only with a signature of the release policy's
identity for that tag, and pulled. When the node sits at the halt, it is
switched to that release. The state file in the data directory records it.

With --heal, a node at the tip that commits no block is restarted when its
trusted peers are ahead, it is stuck in block sync, or no trusted peer is
connected; never at a halt, never while the halt params cannot be read, never
while the trusted peers are at its height (a network stall). Restarts are
counted in the state file: at most --max-restarts-per-hour. Alerts are log
lines, and JSON (a message for a Discord webhook) posted to the webhook URL
read from --webhook-url-file or GNOSUPERVISOR_WEBHOOK_URL when set; try it
with gnosupervisor test-alert.

With --auto-patch, the chain's ledger is fetched every --patch-check-interval
from gno's published copy (or --patch-ledger-url). A rolling patch of the
release the node runs, signed like a live halt's release, is announced, then
applied after --patch-delay, inside --patch-window, when no halt is near and
the node is in sync; a validator with --patch-after waits for its sentries.
A patch that keeps exiting is rolled back. gnosupervisor patch-veto stops it.

Arguments after -- are passed to gnoland start, except --data-dir, --genesis
and --gnoroot-dir, which the supervisor sets.`,
		},
		cfg,
		func(ctx context.Context, args []string) error {
			return execRun(ctx, cfg, args, io)
		},
	)
}

func execRun(ctx context.Context, c *runCfg, extra []string, io commands.IO) error {
	// gnoland runs as the supervisor's user when the supervisor is not
	// root (deploy/compose.yml): it must not read the supervisor's memory,
	// nor its initial environment, through /proc.
	if err := supervisor.SetNotDumpable(); err != nil {
		return err
	}
	if c.ledger == "" {
		return errors.New("--ledger is required")
	}
	if !platformRE.MatchString(c.platform) {
		return fmt.Errorf("--platform %q is not os/arch", c.platform)
	}
	webhookURL, webhookFromEnv, err := alert.WebhookURL(c.webhookFile, os.Getenv)
	// gnoland gets no GNOSUPERVISOR_* variable (see the supervisor's
	// nodeEnv); unset here as well.
	if uerr := os.Unsetenv(alert.EnvWebhookURL); err == nil {
		err = uerr
	}
	if err != nil {
		return err
	}
	for _, a := range extra {
		name := strings.TrimLeft(strings.SplitN(a, "=", 2)[0], "-")
		for _, owned := range ownedFlags {
			if strings.HasPrefix(a, "-") && name == owned {
				return fmt.Errorf("--%s is set by the supervisor; use the supervisor's own flag", owned)
			}
		}
	}

	switch c.role {
	case supervisor.RoleValidator, supervisor.RoleSentry, supervisor.RoleSnapshotter:
	case "":
		if c.heal {
			return errors.New("--heal needs --role validator, sentry or snapshotter: the validator rules depend on it")
		}
	default:
		return fmt.Errorf("--role %q: want validator, sentry or snapshotter", c.role)
	}
	if c.heal && c.maxRestartsHour < 1 {
		return errors.New("--max-restarts-per-hour must be at least 1 with --heal")
	}
	if c.heal && c.maxPlausibleGap < 2 {
		return errors.New("--max-plausible-gap must be at least 2 with --heal")
	}
	if c.snapshotRestore {
		switch {
		case !c.heal:
			return errors.New("--snapshot-restore needs --heal")
		case c.role == supervisor.RoleValidator:
			return errors.New("--snapshot-restore: a validator is never restored automatically; its operator runs gnosupervisor restore")
		case c.role == supervisor.RoleSnapshotter:
			return errors.New("--snapshot-restore: a snapshotter makes snapshots; it is not restored from one")
		case c.snapshotSource == "":
			return errors.New("--snapshot-restore needs --snapshot-source")
		}
	}
	switch {
	case c.maxRestoresDay < 1:
		return errors.New("--max-restores-per-day must be at least 1")
	case c.restoreAfter < time.Minute || c.restoreConfirm < time.Minute:
		return errors.New("--restore-after and --restore-confirm-after must be at least 1m")
	case c.maxRegression < 1:
		return errors.New("--max-restore-regression must be at least 1")
	case c.backupsKeep < 0:
		return errors.New("--backups-keep must be 0 or more")
	case c.expandRatio < 1:
		return errors.New("--snapshot-expand-ratio must be at least 1")
	}
	if c.stuckAfter < time.Minute {
		return errors.New("--stuck-after must be at least 1m")
	}
	window, followers, err := c.checkPatchFlags()
	if err != nil {
		return err
	}
	switchAfter, err := c.checkSwitchFlags()
	if err != nil {
		return err
	}
	if c.nodeName == "" {
		c.nodeName, _ = os.Hostname()
	}

	var handler slog.Handler
	switch c.logFormat {
	case "text":
		handler = slog.NewTextHandler(io.Err(), nil)
	case "json":
		handler = slog.NewJSONHandler(io.Err(), nil)
	default:
		return fmt.Errorf("--log-format %q: want text or json", c.logFormat)
	}
	log := slog.New(handler).With("component", "gnosupervisor")

	dataDir, err := filepath.Abs(c.dataDir)
	if err != nil {
		return err
	}
	genesis, err := filepath.Abs(c.genesis)
	if err != nil {
		return err
	}
	cacheDir, err := filepath.Abs(c.cacheDir)
	if err != nil {
		return err
	}
	sandbox, err := c.versionCheck.sandbox()
	if err != nil {
		return err
	}

	plan, err := supervisor.LoadPlan(c.ledger, genesis)
	if err != nil {
		return err
	}
	lock, err := supervisor.Lock(dataDir)
	if err != nil {
		return err
	}
	defer lock.Close()
	node, err := supervisor.OpenNode(dataDir)
	if err != nil {
		return err
	}
	if err := node.CheckChain(plan.ChainID()); err != nil {
		return err
	}
	restore := supervisor.RestoreConfig{
		Auto:          c.snapshotRestore,
		After:         c.restoreAfter,
		MaxPerDay:     c.maxRestoresDay,
		ConfirmAfter:  c.restoreConfirm,
		MinFree:       uint64(c.minFreeAfter),
		MaxRegression: c.maxRegression,
		BackupsKeep:   c.backupsKeep,
		ExpandRatio:   c.expandRatio,
	}
	pathsErr := supervisor.CheckRestorePaths(dataDir, node)
	if pathsErr == nil {
		// Set even with restores off: a restore a previous run left before
		// its swap is dropped with it.
		restore.DB = node
	}
	if c.snapshotSource != "" {
		src, err := snapshot.ParseSource(c.snapshotSource)
		if err != nil {
			return fmt.Errorf("--snapshot-source: %w", err)
		}
		switch {
		case pathsErr != nil && c.snapshotRestore:
			return pathsErr
		case pathsErr != nil:
			log.Warn("no snapshot restore on this node", "err", pathsErr)
		default:
			restore.Source = src
		}
	}

	client := oci.NewClient()
	client.BaseURL = c.registry
	log.Info("supervising", "chain_id", plan.ChainID(), "data_dir", dataDir, "cache_dir", cacheDir, "prepare_only", c.prepareOnly)
	live := node.LiveHeight()
	if live == nil {
		log.Warn("the node's RPC does not listen on TCP: no live halt can be seen or switched; a halt reached outside block sync will not be noticed")
	}
	verifier, err := newVerifier(c.policy, plan.ChainID(), cacheDir, log)
	if err != nil {
		return err
	}
	src := &release.Source{Verifier: verifier, Client: client}
	var approvals *supervisor.Approvals
	if c.approved != "" {
		path, err := filepath.Abs(c.approved)
		if err != nil {
			return err
		}
		if approvals, err = supervisor.LoadApprovals(path); err != nil {
			return err
		}
		log.Info("approved releases: a live halt switches only to a release listed in the file", "file", path)
	} else {
		log.Info("approved releases: off; a live halt switches to any release the policy accepts")
	}

	probe := node.Probe()
	trusted := node.TrustedPeerIDs([]string{c.trustedPeers})
	switch {
	case probe == nil:
		log.Warn("the node's RPC does not listen on TCP: no health watch, no heal")
	case len(trusted) == 0 && noTrustedPeersErr(c.role, c.heal, c.autoPatch) != nil:
		return noTrustedPeersErr(c.role, c.heal, c.autoPatch)
	case len(trusted) == 0:
		log.Warn("no trusted peer (persistent_peers, private_peer_ids, --trusted-peers): a stuck node cannot be told from a stalled network")
	}
	log.Info("heal", "enabled", c.heal, "role", c.role, "trusted_peers", len(trusted), "stuck_after", c.stuckAfter,
		"max_restarts_per_hour", c.maxRestartsHour, "snapshot_source", c.snapshotSource, "snapshot_restore", c.snapshotRestore)

	var alerts supervisor.Alerter
	if webhookURL != "" {
		wh, err := alert.NewWebhook(webhookURL, log)
		if err != nil {
			return err
		}
		wh.Start()
		defer wh.Close(15 * time.Second)
		alerts = wh
		if webhookFromEnv {
			log.Info("alerts are sent to the webhook in " + alert.EnvWebhookURL)
		} else {
			log.Info("alerts are sent to the webhook in --webhook-url-file", "file", c.webhookFile)
		}
	}
	var m *metrics.Metrics
	if c.metricsAddr != "" {
		m = metrics.New()
		mctx, cancel := context.WithCancel(ctx)
		defer cancel()
		errc := make(chan error, 1)
		go func() { errc <- m.Serve(mctx, c.metricsAddr, log) }()
		select {
		case err := <-errc:
			if err != nil {
				return fmt.Errorf("--metrics-addr: %w", err)
			}
		case <-time.After(100 * time.Millisecond):
		}
	}

	store := &supervisor.Store{
		Dir:      cacheDir,
		Platform: c.platform,
		Client:   client,
		Log:      log,
		Verify:   verifier.Verify,
		Sandbox:  sandbox,
		FetchBundle: func(ctx context.Context, digest, version string) ([]byte, error) {
			return src.VerifyDigest(ctx, digest, version)
		},
	}
	if !sandbox.SameUser && (sandbox.UID == sharedNobody || sandbox.GID == sharedNobody) {
		log.Warn("the release check runs as nobody, which other processes on the host may share: set --version-check-user to a uid and gid of its own", "uid", sandbox.UID, "gid", sandbox.GID)
	}

	patch := supervisor.PatchConfig{
		Enabled:   c.autoPatch,
		Interval:  c.patchInterval,
		Delay:     c.patchDelay,
		Window:    window,
		Followers: followers,
		Soak:      c.patchSoak,
		// The tag of the entry's own image repository, through the client
		// the images are pulled with: --registry rewrites it the same way.
		ResolveTag: func(ctx context.Context, ref, version string) (string, error) {
			r, err := oci.ParseRef(ref)
			if err != nil {
				return "", err
			}
			return client.ResolveTag(ctx, r, version)
		},
	}
	if c.autoPatch {
		if patch.URL, err = patchLedgerURL(c.patchURL, plan.ChainID()); err != nil {
			return err
		}
		if probe == nil {
			log.Warn("auto-patch: the node's RPC does not listen on TCP: its sync cannot be read, so no patch is applied")
		}
		log.Info("auto-patch", "ledger_url", supervisor.RedactPatchURL(patch.URL), "check_interval", c.patchInterval, "delay", c.patchDelay,
			"window_utc", c.patchWindow, "patch_after", len(followers), "soak", c.patchSoak)
	} else if ignored := c.ignoredPatchFlags(); len(ignored) > 0 {
		log.Warn("patch flags given without --auto-patch do nothing: no patch is fetched nor applied", "flags", strings.Join(ignored, " "))
	}

	if c.prepareOnly && len(switchAfter) > 0 {
		log.Warn("--switch-after does nothing with --prepare-only: the operator's gnosupervisor switch is the go-ahead")
	}

	return supervisor.Run(ctx, supervisor.Config{
		Plan:        plan,
		Node:        node,
		Artifacts:   store,
		DataDir:     dataDir,
		Genesis:     genesis,
		ExtraArgs:   extra,
		LockFile:    lock,
		StopTimeout: c.stopTimeout,
		MaxRestarts: c.maxRestarts,
		BackoffMin:  2 * time.Second,
		BackoffMax:  time.Minute,

		Live:        live,
		HaltParams:  node.HaltParams(),
		NodeVersion: node.NodeVersion(),
		Releases:    src,
		PrepareOnly: c.prepareOnly,
		Approvals:   approvals,
		CheckConfig: func() error { _, err := supervisor.OpenNode(dataDir); return err },
		Signer: func() (supervisor.SignerInfo, error) {
			n, err := supervisor.OpenNode(dataDir)
			if err != nil {
				return supervisor.SignerInfo{}, err
			}
			return n.Signer(), nil
		},
		SwitchAfter:      switchAfter,
		SwitchWait:       c.switchWait,
		HaltConfirmAfter: c.haltConfirm,
		SwitchWaitAlert:  15 * time.Minute,

		PollInterval:      c.pollInterval,
		StuckAfter:        2 * time.Minute,
		StallAfter:        10 * time.Minute,
		ContinueAfterHalt: c.continueAt,
		Patch:             patch,

		Heal: supervisor.HealConfig{
			Enabled:            c.heal,
			StuckAfter:         c.stuckAfter,
			MaxRestarts:        c.maxRestartsHour,
			Window:             time.Hour,
			MaxPlausibleGap:    c.maxPlausibleGap,
			Trusted:            trusted,
			AlertRepeat:        30 * time.Minute,
			MissedBlocksAlert:  c.missedBlocks,
			DowntimeAlertAfter: c.downtimeAlert,
		},
		Restore:  restore,
		Probe:    probe,
		Alerts:   alerts,
		Metrics:  m,
		NodeName: c.nodeName,

		VersionSandboxCheck: store.CheckVersionSandbox,
		VersionSandboxInfo:  []any{"same_user", sandbox.SameUser, "uid", sandbox.UID, "gid", sandbox.GID, "landlock", !sandbox.WithoutLandlock},
		Role:                c.role,
		ChainID:             plan.ChainID(),

		Stdout: io.Out(),
		Stderr: io.Err(),
		Log:    log,
	})
}

// checkPatchFlags checks the --auto-patch flags that need no ledger, and
// returns the window and the followers they give.
func (c *runCfg) checkPatchFlags() (supervisor.PatchWindow, []string, error) {
	var none supervisor.PatchWindow
	switch {
	case c.autoPatch && c.role == "":
		return none, nil, errors.New("--auto-patch needs --role validator, sentry or snapshotter: a validator follows its sentries")
	case c.patchAfter != "" && c.role != supervisor.RoleValidator:
		return none, nil, errors.New("--patch-after: only a validator follows its sentries (--role validator)")
	case c.patchInterval < time.Minute:
		return none, nil, errors.New("--patch-check-interval must be at least 1m")
	case c.patchDelay < 0:
		return none, nil, errors.New("--patch-delay must be 0 or more")
	case c.patchSoak < 0:
		return none, nil, errors.New("--patch-soak must be 0 or more")
	}
	if c.patchURL != "" {
		if err := supervisor.ValidPatchURL(c.patchURL); err != nil {
			return none, nil, fmt.Errorf("--patch-ledger-url: %w", err)
		}
	}
	window, err := supervisor.ParsePatchWindow(c.patchWindow)
	if err != nil {
		return none, nil, fmt.Errorf("--patch-window: %w", err)
	}
	followers, err := patchFollowers(c.patchAfter)
	if err != nil {
		return none, nil, err
	}
	return window, followers, nil
}

// checkSwitchFlags checks --switch-after and --switch-wait, and returns the
// URLs --switch-after gives.
func (c *runCfg) checkSwitchFlags() ([]string, error) {
	switch {
	case c.switchAfter != "" && c.role != supervisor.RoleValidator:
		return nil, errors.New("--switch-after: only a validator waits for its sentries (--role validator)")
	case c.switchWait < 0:
		return nil, errors.New("--switch-wait must be 0 or more")
	}
	return rpcURLs("--switch-after", c.switchAfter)
}

// rpcURLs parses a comma-separated list of RPC URLs, http or https (a
// sentry's RPC is often on a private network). A URL with credentials, a
// query or a fragment is refused (/status is appended to the path); alerts
// quote the scheme and host only.
func rpcURLs(flagName, list string) ([]string, error) {
	if list == "" {
		return nil, nil
	}
	var out []string
	for _, raw := range strings.Split(list, ",") {
		raw = strings.TrimSpace(raw)
		u, err := url.Parse(raw)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil ||
			u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
			return nil, fmt.Errorf("%s %q: want an http:// or https:// RPC URL, with no credentials, query or fragment", flagName, raw)
		}
		if slices.Contains(out, u.String()) {
			continue
		}
		out = append(out, u.String())
	}
	if len(out) > maxRPCURLs {
		return nil, fmt.Errorf("%s: %d URLs, at most %d", flagName, len(out), maxRPCURLs)
	}
	return out, nil
}

// maxRPCURLs bounds --switch-after: each URL is read at every poll.
const maxRPCURLs = 16

// ignoredPatchFlags names the patch flags set away from their default while
// --auto-patch is off: a validator given --patch-after alone would
// otherwise believe it follows its sentries.
func (c *runCfg) ignoredPatchFlags() []string {
	if c.autoPatch {
		return nil
	}
	var out []string
	for _, f := range []struct {
		name string
		set  bool
	}{
		{"--patch-ledger-url", c.patchURL != ""},
		{"--patch-check-interval", c.patchInterval != defaultPatchInterval},
		{"--patch-window", c.patchWindow != defaultPatchWindow},
		{"--patch-delay", c.patchDelay != defaultPatchDelay},
		{"--patch-after", c.patchAfter != ""},
		{"--patch-soak", c.patchSoak != defaultPatchSoak},
	} {
		if f.set {
			out = append(out, f.name)
		}
	}
	return out
}

// patchLedgerURL is the ledger URL --auto-patch fetches: the operator's, or
// the one gno publishes for chainID.
func patchLedgerURL(flagURL, chainID string) (string, error) {
	if flagURL != "" {
		return flagURL, nil
	}
	return supervisor.DefaultPatchURL(chainID)
}

// patchFollowers parses --patch-after: RPC URLs, http or https (a sentry's
// RPC is often on a private network). A URL with credentials is refused:
// the URLs are quoted in alerts.
func patchFollowers(list string) ([]string, error) {
	if list == "" {
		return nil, nil
	}
	var out []string
	for _, raw := range strings.Split(list, ",") {
		raw = strings.TrimSpace(raw)
		u, err := url.Parse(raw)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
			return nil, fmt.Errorf("--patch-after %q: want an http:// or https:// RPC URL, with no credentials", raw)
		}
		out = append(out, raw)
	}
	return out, nil
}

// newVerifier loads the release policy for chainID and logs it: which
// identity may sign the releases this node will run is worth a line at
// every start.
func newVerifier(path, chainID, cacheDir string, log *slog.Logger) (*release.Verifier, error) {
	// The TUF cache under it holds the trusted root: checked before use.
	if err := os.MkdirAll(cacheDir, 0o700); err != nil {
		return nil, err
	}
	if err := supervisor.CheckPrivateDir(cacheDir); err != nil {
		return nil, fmt.Errorf("cache directory: %w", err)
	}
	p := release.DefaultPolicy(chainID)
	if path != "" {
		var err error
		if p, err = release.LoadPolicy(path, chainID); err != nil {
			return nil, err
		}
	}
	trusted := p.TrustedRoot
	if trusted == "" {
		trusted = "sigstore public-good (TUF)"
	}
	args := []any{"chain_id", p.ChainID, "repository", p.Repository, "identity", p.Identity, "issuer", p.Issuer,
		"source_repository", p.SourceRepository, "allow_prerelease", p.AllowPrerelease, "trusted_root", trusted}
	if path != "" {
		log.Warn("release policy from "+path+" replaces the default", args...)
	} else {
		log.Info("release policy", args...)
	}
	return &release.Verifier{Policy: p, TUFCache: filepath.Join(cacheDir, "tuf")}, nil
}

// byteSize is a flag value in bytes, given with an optional unit (KiB, MiB,
// GiB, TiB).
type byteSize uint64

func (b *byteSize) String() string { return strconv.FormatUint(uint64(*b), 10) }

func (b *byteSize) Set(v string) error {
	units := []struct {
		suffix string
		shift  uint
	}{{"TiB", 40}, {"GiB", 30}, {"MiB", 20}, {"KiB", 10}, {"B", 0}, {"", 0}}
	for _, u := range units {
		num, ok := strings.CutSuffix(v, u.suffix)
		if !ok {
			continue
		}
		n, err := strconv.ParseUint(strings.TrimSpace(num), 10, 64)
		if err != nil || n > (1<<64-1)>>u.shift {
			return fmt.Errorf("%q: want a number of bytes, e.g. 10GiB", v)
		}
		*b = byteSize(n << u.shift)
		return nil
	}
	return fmt.Errorf("%q: want a number of bytes, e.g. 10GiB", v)
}

// noTrustedPeersErr says why a node with role may not run with no trusted
// peer configured, or nil when it may. At run time a validator's patch also
// waits until a trusted peer works at its height, ± 1 (the gate's
// not-in-sync).
func noTrustedPeersErr(role string, heal, autoPatch bool) error {
	switch {
	case role != supervisor.RoleValidator:
		return nil
	case heal:
		return errors.New("--heal on a validator needs trusted peers (persistent_peers, private_peer_ids or --trusted-peers): " +
			"without them a stuck validator cannot be told from a stalled network")
	case autoPatch:
		return errors.New("--auto-patch on a validator needs trusted peers (persistent_peers, private_peer_ids or --trusted-peers): " +
			"its patch restarts only once one of them shows it is not behind the network")
	}
	return nil
}
