// Package alert sends the supervisor's alerts to a webhook, as JSON (design
// spec 4.5). The webhook URL often carries a token (Slack, Discord, ...): it
// is never logged, and neither is an error that would quote it.
package alert

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// EnvWebhookURL is the environment variable the webhook URL may be read
// from, so it stays out of command lines and process listings; the other
// form is --webhook-url-file (WebhookURL).
const EnvWebhookURL = "GNOSUPERVISOR_WEBHOOK_URL"

// checkURL accepts an http or https URL with a host. The error never
// quotes the URL.
func checkURL(rawURL string) error {
	u, err := url.Parse(rawURL)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
		return errors.New("not an http(s) URL")
	}
	return nil
}

// Event is one alert, as the webhook receives it.
type Event struct {
	Event   string    `json:"event"`
	Node    string    `json:"node"`
	Role    string    `json:"role"`
	ChainID string    `json:"chain_id"`
	Height  int64     `json:"height"`
	Version string    `json:"version"`
	Detail  string    `json:"detail"`
	Time    time.Time `json:"time"`
}

// Webhook posts events to a URL from a background goroutine: Send never
// blocks the supervisor. Events queued beyond its capacity are dropped and
// logged.
type Webhook struct {
	url    string
	client *http.Client
	log    *slog.Logger
	queue  chan Event
	wg     sync.WaitGroup
	mu     sync.Mutex
	closed bool
}

const queueSize = 64

// NewWebhook validates rawURL (http or https, with a host) and returns a
// webhook that is not started yet. The error never quotes the URL.
func NewWebhook(rawURL string, log *slog.Logger) (*Webhook, error) {
	if err := checkURL(rawURL); err != nil {
		return nil, fmt.Errorf("the webhook URL: %w", err)
	}
	if strings.HasPrefix(rawURL, "http:") {
		log.Warn("the alert webhook is plain http: alerts and the URL's token travel unencrypted")
	}
	return &Webhook{
		url: rawURL,
		client: &http.Client{
			Timeout: 10 * time.Second,
			// A redirect would resend the alert, and the URL's token in the
			// Referer, to another target: a 3xx is a failed delivery.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		log:   log,
		queue: make(chan Event, queueSize),
	}, nil
}

// Start posts queued events until Close.
func (w *Webhook) Start() {
	w.wg.Go(func() {
		for e := range w.queue {
			w.post(e)
		}
	})
}

// Send queues e. After Close, e is dropped.
func (w *Webhook) Send(e Event) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return
	}
	select {
	case w.queue <- e:
	default:
		w.log.Error("alert webhook queue full; dropping an alert", "event", e.Event)
	}
}

// Close posts what is queued, for at most timeout, and stops.
func (w *Webhook) Close(timeout time.Duration) {
	w.mu.Lock()
	if !w.closed {
		w.closed = true
		close(w.queue)
	}
	w.mu.Unlock()
	done := make(chan struct{})
	go func() { w.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(timeout):
		w.log.Warn("alert webhook: some alerts were not sent before exit")
	}
}

func (w *Webhook) post(e Event) {
	body, err := json.Marshal(e)
	if err != nil {
		w.log.Error("alert webhook: encode", "event", e.Event, "err", err)
		return
	}
	// One retry: a webhook that is down must not hold alerts back for long.
	for attempt := 1; attempt <= 2; attempt++ {
		err = w.postOnce(body)
		if err == nil {
			return
		}
		if attempt == 1 {
			time.Sleep(2 * time.Second)
		}
	}
	w.log.Error("alert webhook: not delivered", "event", e.Event, "err", err)
}

func (w *Webhook) postOnce(body []byte) error {
	ctx, cancel := context.WithTimeout(context.Background(), w.client.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.url, bytes.NewReader(body))
	if err != nil {
		return Redact(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := w.client.Do(req)
	if err != nil {
		return Redact(err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return fmt.Errorf("status %d", resp.StatusCode)
	}
	return nil
}

// Redact drops the URL net/http puts in its errors.
func Redact(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		return fmt.Errorf("%s webhook: %w", ue.Op, ue.Err)
	}
	return err
}
