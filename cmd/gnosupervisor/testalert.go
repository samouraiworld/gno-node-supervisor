package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/gnolang/gno/tm2/pkg/commands"
	"github.com/samouraiworld/gno-node-supervisor/internal/alert"
	"github.com/samouraiworld/gno-node-supervisor/internal/supervisor"
)

// testAlertTimeout bounds the command: two posts and the pause between them.
const testAlertTimeout = 30 * time.Second

type testAlertCfg struct {
	webhookFile string
	nodeName    string
}

func (c *testAlertCfg) RegisterFlags(fs *flag.FlagSet) {
	fs.StringVar(&c.webhookFile, "webhook-url-file", "", "file holding the alert webhook URL, as for gnosupervisor run (the other form is "+alert.EnvWebhookURL+"); not both")
	fs.StringVar(&c.nodeName, "node-name", "", "the node's name in the alert (default: the host name)")
}

func newTestAlertCmd(io commands.IO) *commands.Command {
	cfg := &testAlertCfg{}
	return commands.NewCommand(
		commands.Metadata{
			Name:       "test-alert",
			ShortUsage: "test-alert [--webhook-url-file <path>] [--node-name <name>]",
			ShortHelp:  "send one test alert to the webhook, and fail if the webhook refuses it",
			LongHelp: `Sends one alert, test-alert, to the webhook of gnosupervisor run, in the same
format, and waits for the answer (30 s at most, with one retry). It exits with
code 0 when the webhook accepted the alert, and 1 otherwise, with the status
and the reason the webhook gave.

The URL is read as run reads it: from --webhook-url-file or
GNOSUPERVISOR_WEBHOOK_URL, not both. It is never printed. Give this command
the flags run has: it does not know those of a running supervisor.

It is safe beside a running supervisor: it takes no lock, and reads and writes
nothing in the data directory. Run it as the supervisor's user, who owns the
URL file. With Docker, run it in a container of its own (docker compose run
--rm --no-deps): gnoland, in the node's container, then cannot see it.`,
		},
		cfg,
		func(ctx context.Context, _ []string) error {
			return execTestAlert(ctx, cfg, io)
		},
	)
}

func execTestAlert(ctx context.Context, c *testAlertCfg, io commands.IO) error {
	// As in run, against a gnoland of the same user. Unlike run, a gnoland
	// may run already: it could read this process's environment before this
	// line, unless the command runs in its own container (docs/heal.md).
	if err := supervisor.SetNotDumpable(); err != nil {
		return err
	}
	url, _, err := alert.WebhookURL(c.webhookFile, os.Getenv)
	if err != nil {
		return err
	}
	if url == "" {
		return errors.New("no webhook URL: set --webhook-url-file or " + alert.EnvWebhookURL)
	}
	wh, err := alert.NewWebhook(url, slog.New(slog.NewTextHandler(io.Err(), nil)))
	if err != nil {
		return err
	}
	name := c.nodeName
	if name == "" {
		if name, err = os.Hostname(); err != nil {
			return err
		}
	}
	ctx, cancel := context.WithTimeout(ctx, testAlertTimeout)
	defer cancel()
	err = wh.Deliver(ctx, alert.Event{
		Event:  "test-alert",
		Node:   name,
		Detail: "TEST sent by an operator with gnosupervisor test-alert: nothing is wrong, no action is needed",
		Time:   time.Now().UTC(),
	})
	if err != nil {
		return fmt.Errorf("test alert not delivered: %w", err)
	}
	io.Printf("test alert delivered: the webhook accepted it (node %q)\n", name)
	return nil
}
