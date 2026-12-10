package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"time"

	"github.com/gnolang/gno/tm2/pkg/commands"
	"github.com/samouraiworld/gno-node-supervisor/internal/oci"
	"github.com/samouraiworld/gno-node-supervisor/internal/release"
	"github.com/samouraiworld/gno-node-supervisor/internal/supervisor"
)

type runCfg struct {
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
	pollInterval time.Duration
	haltConfirm  time.Duration
}

func (c *runCfg) RegisterFlags(fs *flag.FlagSet) {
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
	fs.DurationVar(&c.pollInterval, "poll-interval", 5*time.Second, "how often the running node's height and the chain's halt params are read")
	fs.DurationVar(&c.haltConfirm, "halt-confirm-after", time.Minute, "how long the node must sit at a scheduled halt height before the halt is confirmed")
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
	if c.ledger == "" {
		return errors.New("--ledger is required")
	}
	if !platformRE.MatchString(c.platform) {
		return fmt.Errorf("--platform %q is not os/arch", c.platform)
	}
	for _, a := range extra {
		name := strings.TrimLeft(strings.SplitN(a, "=", 2)[0], "-")
		for _, owned := range ownedFlags {
			if strings.HasPrefix(a, "-") && name == owned {
				return fmt.Errorf("--%s is set by the supervisor; use the supervisor's own flag", owned)
			}
		}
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

	return supervisor.Run(ctx, supervisor.Config{
		Plan: plan,
		Node: node,
		Artifacts: &supervisor.Store{
			Dir:      cacheDir,
			Platform: c.platform,
			Client:   client,
			Log:      log,
			Verify:   verifier.Verify,
			FetchBundle: func(ctx context.Context, digest, version string) ([]byte, error) {
				return src.VerifyDigest(ctx, digest, version)
			},
		},
		DataDir:     dataDir,
		Genesis:     genesis,
		ExtraArgs:   extra,
		LockFile:    lock,
		StopTimeout: c.stopTimeout,
		MaxRestarts: c.maxRestarts,
		BackoffMin:  2 * time.Second,
		BackoffMax:  time.Minute,

		Live:             live,
		HaltParams:       node.HaltParams(),
		NodeVersion:      node.NodeVersion(),
		Releases:         src,
		PrepareOnly:      c.prepareOnly,
		CheckConfig:      func() error { _, err := supervisor.OpenNode(dataDir); return err },
		HaltConfirmAfter: c.haltConfirm,
		SwitchWaitAlert:  15 * time.Minute,

		PollInterval:      c.pollInterval,
		StuckAfter:        2 * time.Minute,
		StallAfter:        10 * time.Minute,
		ContinueAfterHalt: c.continueAt,

		Stdout: io.Out(),
		Stderr: io.Err(),
		Log:    log,
	})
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
