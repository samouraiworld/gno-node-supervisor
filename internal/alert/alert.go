// Package alert sends the supervisor's alerts to a webhook, as JSON (design
// spec 4.5), or as a message when the webhook is a Discord one. The webhook URL often carries a token (Slack, Discord, ...): it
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
	"strconv"
	"sync"
	"time"
)

// EnvWebhookURL is the environment variable the webhook URL may be read
// from, so it stays out of command lines and process listings; the other
// form is --webhook-url-file (WebhookURL).
const EnvWebhookURL = "GNOSUPERVISOR_WEBHOOK_URL"

// checkURL accepts an http or https URL with a host. The error never
// quotes the URL.
func checkURL(rawURL string) (*url.URL, error) {
	u, err := url.Parse(rawURL)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
		return nil, errors.New("not an http(s) URL")
	}
	return u, nil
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
	url     string
	discord bool
	secrets secrets
	client  *http.Client
	log     *slog.Logger
	queue   chan Event
	wg      sync.WaitGroup
	mu      sync.Mutex
	closed  bool
	closing chan struct{} // closed by Close, after closeBy is set
	closeBy time.Time
	// notBefore is the end of the pause the last 429 asked for: it holds
	// for the webhook, not only for the alert that got it.
	notBefore time.Time
}

const (
	queueSize = 64
	// retryPause is the pause before the retry, unless the webhook asks for
	// another one (429).
	retryPause = 2 * time.Second
	// maxRetryAfter is the longest pause a 429 gets. It holds back only the
	// alerts queued behind: Send does not wait, and Close cuts it short.
	maxRetryAfter = time.Minute
	// maxRateLimit bounds how long the webhook's word is taken for. Alerts
	// due more than maxRetryAfter before its end are not sent.
	maxRateLimit = time.Hour
)

// NewWebhook validates rawURL (http or https, with a host) and returns a
// webhook that is not started yet. The error never quotes the URL.
func NewWebhook(rawURL string, log *slog.Logger) (*Webhook, error) {
	u, err := checkURL(rawURL)
	if err != nil {
		return nil, fmt.Errorf("the webhook URL: %w", err)
	}
	if u.Scheme == "http" {
		log.Warn("the alert webhook is plain http: alerts and the URL's token travel unencrypted")
	}
	w := &Webhook{
		url:     rawURL,
		discord: isDiscord(u),
		secrets: newSecrets(u),
		client: &http.Client{
			Timeout: 10 * time.Second,
			// A redirect would resend the alert, and the URL's token in the
			// Referer, to another target: a 3xx is a failed delivery.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		log:     log,
		queue:   make(chan Event, queueSize),
		closing: make(chan struct{}),
	}
	if w.discord {
		w.url = discordPostURL(u)
	}
	return w, nil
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

// Close posts what is queued, for at most timeout, and stops. A retry that
// would come after that is given up at once.
func (w *Webhook) Close(timeout time.Duration) {
	w.mu.Lock()
	if !w.closed {
		w.closed = true
		w.closeBy = time.Now().Add(timeout)
		close(w.closing)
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
	if err := w.Deliver(context.Background(), e); err != nil {
		w.log.Error("alert webhook: not delivered", "event", e.Event, "err", err)
	}
}

// Deliver posts e and waits for the webhook's answer, without the queue. It
// retries once: a webhook that is down must not hold alerts back for long.
// The error gives the status and a short reason, never the URL.
func (w *Webhook) Deliver(ctx context.Context, e Event) error {
	body, err := w.encode(e)
	if err != nil {
		return fmt.Errorf("encode: %w", err)
	}
	if d := w.rateLimited(); d > 0 && !w.pause(ctx, d) {
		return fmt.Errorf("not sent: the webhook limits the rate for another %s", d.Round(time.Second))
	}
	for attempt := 1; ; attempt++ {
		err = w.postOnce(ctx, body)
		if err == nil {
			return nil
		}
		pause := retryPause
		var se *statusError
		if errors.As(err, &se) {
			if se.retryAfter > 0 {
				pause = se.retryAfter
				w.mu.Lock()
				w.notBefore = time.Now().Add(pause)
				w.mu.Unlock()
			}
			if w.discord && se.permanent() {
				return err
			}
		}
		if attempt == 2 || !w.pause(ctx, pause) {
			return err
		}
	}
}

// rateLimited is what is left of the pause the last 429 asked for.
func (w *Webhook) rateLimited() time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	return time.Until(w.notBefore)
}

func (w *Webhook) encode(e Event) ([]byte, error) {
	if w.discord {
		return discordBody(e)
	}
	return json.Marshal(e)
}

// pause waits for d, and reports whether it did: not when d is above
// maxRetryAfter, nor when ctx ends, or Close gives up, before then.
func (w *Webhook) pause(ctx context.Context, d time.Duration) bool {
	if d > maxRetryAfter {
		return false
	}
	until := time.Now().Add(d)
	if end, ok := ctx.Deadline(); ok && end.Before(until) {
		return false
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	case <-w.closing:
	}
	if w.closeBy.Before(until) {
		return false
	}
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// statusError is an answer that is not a success.
type statusError struct {
	code       int
	reason     string        // from the body, cleaned; may be empty
	retryAfter time.Duration // what a 429 asks for; 0: nothing
}

// permanent reports whether a retry would get the same answer.
func (e *statusError) permanent() bool {
	return e.code >= 400 && e.code < 500 && e.code != http.StatusRequestTimeout && e.code != http.StatusTooManyRequests
}

func (e *statusError) Error() string {
	if e.reason == "" {
		return fmt.Sprintf("status %d", e.code)
	}
	return fmt.Sprintf("status %d: %s", e.code, e.reason)
}

func (w *Webhook) postOnce(ctx context.Context, body []byte) error {
	ctx, cancel := context.WithTimeout(ctx, w.client.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.url, bytes.NewReader(body))
	if err != nil {
		return w.secrets.err(err)
	}
	req.Header.Set("Content-Type", "application/json")
	if w.discord {
		req.Header.Set("User-Agent", discordUserAgent())
	}
	resp, err := w.client.Do(req)
	if err != nil {
		return w.secrets.err(err)
	}
	defer resp.Body.Close()
	answer, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 60<<10))
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return &statusError{
			code:       resp.StatusCode,
			reason:     w.secrets.clean(string(answer)),
			retryAfter: retryAfter(resp, answer),
		}
	}
	return nil
}

// retryAfter is the pause a 429 asks for, at most maxRateLimit: the longer
// of the Retry-After header (seconds, or a date) and, on Discord, the body's
// retry_after. 0 is no usable pause.
func retryAfter(resp *http.Response, answer []byte) time.Duration {
	if resp.StatusCode != http.StatusTooManyRequests {
		return 0
	}
	var b struct {
		RetryAfter float64 `json:"retry_after"`
	}
	_ = json.Unmarshal(answer, &b)
	secs := b.RetryAfter
	header := resp.Header.Get("Retry-After")
	if h, err := strconv.ParseFloat(header, 64); err == nil && h > secs {
		secs = h
	} else if at, err := http.ParseTime(header); err == nil {
		secs = max(secs, time.Until(at).Seconds())
	}
	switch {
	case secs > maxRateLimit.Seconds():
		return maxRateLimit
	case secs > 0:
		return time.Duration(secs * float64(time.Second))
	}
	return 0
}
