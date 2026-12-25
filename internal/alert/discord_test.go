package alert

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf16"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	discordID    = "123456789012345678"
	discordToken = "aB3dEf-GhIjKlMnOpQrStUvWxYz_0123456789"
	discordURL   = "https://discord.com/api/webhooks/" + discordID + "/" + discordToken
)

// discordMessage is the part of Discord's message the tests read.
type discordMessage struct {
	Content         string `json:"content"`
	AllowedMentions *struct {
		Parse []string `json:"parse"`
	} `json:"allowed_mentions"`
}

// fakeDiscord answers as Discord documents for Execute Webhook: a message
// needs a content of at most 2000 characters, or it is refused with a 400.
type fakeDiscord struct {
	mu       sync.Mutex
	requests []*http.Request
	messages []discordMessage
}

func (d *fakeDiscord) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.requests = append(d.requests, r)
	refuse := func(body string) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, body)
	}
	var m discordMessage
	if err := json.NewDecoder(r.Body).Decode(&m); err != nil {
		refuse(`{"message": "The request body contains invalid JSON.", "code": 50109}`)
		return
	}
	switch {
	case strings.TrimSpace(m.Content) == "":
		refuse(`{"message": "Cannot send an empty message", "code": 50006}`)
		return
	case len(utf16.Encode([]rune(m.Content))) > 2000:
		refuse(`{"message": "Invalid Form Body", "code": 50035, "errors": {"content": {"_errors": [{"code": "BASE_TYPE_MAX_LENGTH", "message": "Must be 2000 or fewer in length."}]}}}`)
		return
	}
	d.messages = append(d.messages, m)
	if r.URL.Query().Get("wait") != "true" {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	_, _ = io.WriteString(w, `{"id": "1"}`)
}

// toServer sends every request to srv, whatever its URL: the tests give
// the webhook a real Discord URL.
type toServer struct{ srv *url.URL }

func (t toServer) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.URL.Scheme, r.URL.Host = t.srv.Scheme, t.srv.Host
	return http.DefaultTransport.RoundTrip(r)
}

// webhookTo returns a webhook of URL rawURL whose requests reach h, and
// its log.
func webhookTo(t *testing.T, rawURL string, h http.Handler) (*Webhook, *bytes.Buffer) {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	u, err := url.Parse(srv.URL)
	require.NoError(t, err)
	logs := &bytes.Buffer{}
	wh, err := NewWebhook(rawURL, slog.New(slog.NewTextHandler(logs, nil)))
	require.NoError(t, err)
	wh.client.Transport = toServer{u}
	return wh, logs
}

var healEvent = Event{
	Event: "heal-restart", Node: "sentry-1", Role: "sentry", ChainID: "gnoland-1", Height: 1700123, Version: "v1.9.0",
	Detail: "condition=behind-stuck for=10m2s", Time: time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC),
}

// Discord refuses a body with no content: the raw event got a 400.
func TestDiscordAcceptsTheAlert(t *testing.T) {
	d := &fakeDiscord{}
	wh, logs := webhookTo(t, discordURL, d)
	wh.Start()
	wh.Send(healEvent)
	wh.Close(10 * time.Second)

	require.Len(t, d.messages, 1, "refused: %s", logs)
	assert.NotContains(t, logs.String(), "not delivered")
	assert.Contains(t, logs.String(), "format=discord")
}

func TestDiscordMessage(t *testing.T) {
	d := &fakeDiscord{}
	wh, _ := webhookTo(t, discordURL+"?thread_id=42", d)
	require.NoError(t, wh.Deliver(t.Context(), healEvent))

	require.Len(t, d.messages, 1)
	assert.Equal(t, "**`heal-restart`** on `sentry-1`\n```\n"+
		"role: sentry\nchain: gnoland-1\nheight: 1700123\nversion: v1.9.0\ntime: 2026-12-10T12:00:00Z\n"+
		"detail: condition=behind-stuck for=10m2s\n```", d.messages[0].Content)
	require.NotNil(t, d.messages[0].AllowedMentions)
	assert.Equal(t, []string{}, d.messages[0].AllowedMentions.Parse, "an empty list, not null: nobody is mentioned")

	r := d.requests[0]
	assert.Equal(t, "/api/v10/webhooks/"+discordID+"/"+discordToken, r.URL.Path)
	assert.Equal(t, url.Values{"thread_id": {"42"}, "wait": {"true"}}, r.URL.Query())
	assert.Equal(t, "application/json", r.Header.Get("Content-Type"))
	assert.Regexp(t, `^DiscordBot \(https://\S+, \S+\)$`, r.Header.Get("User-Agent"))
}

// Whatever the values hold, the message is accepted and its markup is ours.
func TestDiscordMessageHostileValues(t *testing.T) {
	for name, text := range map[string]string{
		"long":      strings.Repeat("x", 5000),
		"emoji":     strings.Repeat("😀", 3000), // two UTF-16 units each
		"markup":    "``` @everyone <@1> [a](https://evil.example)\n```\n**bold**",
		"invalid":   strings.Repeat("\xff\x00", 3000),
		"invisible": strings.Repeat("\u202e\u200b", 3000),
	} {
		t.Run(name, func(t *testing.T) {
			d := &fakeDiscord{}
			wh, logs := webhookTo(t, discordURL, d)
			require.NoError(t, wh.Deliver(t.Context(), Event{Event: text, Node: text, Role: text, ChainID: text, Version: text,
				Height: 1 << 62, Detail: text, Time: healEvent.Time}))
			require.Len(t, d.messages, 1, "refused: %s", logs)
			c := d.messages[0].Content
			assert.Equal(t, 2, strings.Count(c, "```"), "one code block")
			assert.True(t, strings.HasSuffix(c, "\n```"))
			assert.Contains(t, c, "time: 2026-12-10T12:00:00Z")
			assert.NotContains(t, c, "\u202e")
			assert.LessOrEqual(t, strings.Count(c, "\n"), 9, "a value adds no line")
		})
	}
	c := discordContent(Event{Event: "x", Detail: strings.Repeat("y", 5000)})
	assert.Equal(t, discordMaxContent, utf16Len(c), "the detail gets all the room")
	assert.Contains(t, c, "... (truncated)")
}

// Every URL but a Discord webhook gets the event's JSON, byte for byte.
func TestGenericBodyUnchanged(t *testing.T) {
	const want = `{"event":"heal-restart","node":"sentry-1","role":"sentry","chain_id":"gnoland-1","height":1700123,` +
		`"version":"v1.9.0","detail":"condition=behind-stuck for=10m2s","time":"2026-12-10T12:00:00Z"}`
	for _, u := range []string{
		"https://alerts.example.com/hook/secret-token?a=b",
		"https://discord.com.example.com/api/webhooks/1/token",
		"https://notdiscord.com/api/webhooks/1/token",
		"https://example.com/discord.com/api/webhooks/1/token",
		"https://discord.com@example.com/api/webhooks/1/token",
		"https://discord.com:8443/api/webhooks/1/token",
		"https://other.discord.com/api/webhooks/1/token",
		"https://discord.com/api/webhooks/1/token/slack",
		"https://discord.com/api/webhooks/1/token/github",
	} {
		var body, uri, agent string
		wh, _ := webhookTo(t, u, http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			b, _ := io.ReadAll(r.Body)
			body, uri, agent = string(b), r.URL.RequestURI(), r.UserAgent()
		}))
		require.NoError(t, wh.Deliver(t.Context(), healEvent))
		assert.Equal(t, want, body, u)
		assert.True(t, strings.HasSuffix(u, uri), "the URL is posted to as given: %s", uri)
		assert.NotContains(t, agent, "DiscordBot")
	}
	for _, u := range []string{
		discordURL,
		"https://discordapp.com/api/webhooks/1/token",
		"https://discord.com./api/webhooks/1/token",
		"https://ptb.discord.com/api/webhooks/1/token",
		"https://Canary.Discord.com:443/api/v10/webhooks/1/token/",
	} {
		d := &fakeDiscord{}
		wh, _ := webhookTo(t, u, d)
		require.NoError(t, wh.Deliver(t.Context(), healEvent), u)
		assert.Regexp(t, `^/api/v10/webhooks/[0-9]+/[^/]+$`, d.requests[0].URL.Path)
	}
}

// A refusal is logged with its reason.
func TestRefusalReason(t *testing.T) {
	wh, logs := webhookTo(t, discordURL, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, "{\n  \"message\": \"Unknown Webhook\",\r\n  \"code\": 10015\x1b[31m}"+strings.Repeat(" more", 500))
	}))
	wh.Start()
	wh.Send(healEvent)
	wh.Close(10 * time.Second)
	assert.Contains(t, logs.String(), `status 404: { \"message\": \"Unknown Webhook\", \"code\": 10015[31m} more`)
	assert.Contains(t, logs.String(), "(truncated)")
	assert.Less(t, logs.Len(), 700)
}

// The answer, or an error net/http builds from it, may quote the URL.
func TestReasonHidesTheURL(t *testing.T) {
	const secret = "s3cr3tT0kenValue"
	urls := map[string]string{
		"discord":  "https://discord.com/api/webhooks/" + discordID + "/" + secret,
		"path":     "https://alerts.example.com/hook/" + secret,
		"query":    "https://alerts.example.com/hook?token=" + secret,
		"bare":     "https://alerts.example.com/hook?" + secret,
		"userinfo": "https://bot:" + secret + "@alerts.example.com/hook",
		"key":      "https://alerts.example.com/hook?" + secret + "=1",
		"host":     "https://" + secret + ".example.com/hook",
	}
	for name, u := range urls {
		t.Run(name, func(t *testing.T) {
			parsed, err := url.Parse(u)
			require.NoError(t, err)
			s := newSecrets(parsed)
			for _, text := range []string{
				u,
				"no hook at " + parsed.RequestURI(),
				"token " + secret + " is unknown",
				strings.ToUpper(secret),
				secret[:10] + "...",
				secret[:8] + "\x00" + secret[8:],
				secret[:8] + "\u200b" + secret[8:],
				strings.Repeat(secret, 100),
				`{"url":"` + strings.ReplaceAll(u, "/", `\/`) + `"}`,
			} {
				got := strings.ToLower(s.clean(text))
				for i := 0; i+secretWindow <= len(secret); i++ {
					assert.NotContains(t, got, strings.ToLower(secret[i:i+secretWindow]), "%q", text)
				}
				assert.NotContains(t, got, "https://"+parsed.Host, "%q", text)
			}
		})
	}

	// Discord's own words stay readable.
	u, err := url.Parse(urls["discord"])
	require.NoError(t, err)
	const forum = `{"message": "Webhooks posted to forum channels must have a thread_name or thread_id", "code": 220001}`
	assert.Equal(t, forum, newSecrets(u).clean(forum))

	// An encoded token, quoted decoded.
	u, err = url.Parse("https://alerts.example.com/h/ab%2Fcd%2Bef?t=x%26y%3Dzz")
	require.NoError(t, err)
	assert.Equal(t, "a [redacted] b [redacted] c [redacted]", newSecrets(u).clean("a ab/cd+ef b x&y=zz c ab%2Fcd%2Bef"))

	// The same, escaped by a JSON encoder; a part too short to be cut; the
	// credentials as net/http sends them.
	assert.Equal(t, `{"url":"[redacted]"}`, newSecrets(u).clean(`{"url":"x\u0026y\u003dzz"}`))
	u, err = url.Parse("https://bot:pw@alerts.example.com/abc")
	require.NoError(t, err)
	assert.Equal(t, "no [redacted] in abcd, Basic [redacted]", newSecrets(u).clean("no abc in abcd, Basic Ym90OnB3"))

	// net/http quotes a Location it cannot parse.
	wh, _ := webhookTo(t, urls["path"], http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Location", "http://[bad/"+secret)
		w.WriteHeader(http.StatusTemporaryRedirect)
	}))
	err = wh.postOnce(t.Context(), []byte(`{}`))
	require.ErrorContains(t, err, "Location")
	assert.NotContains(t, err.Error(), secret)
}

// limited answers 429 once, asking for a pause, then accepts.
type limited struct {
	header, body string
	mu           sync.Mutex
	at           []time.Time
}

func (l *limited) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.at = append(l.at, time.Now())
	if len(l.at) > 1 {
		return
	}
	if l.header != "" {
		w.Header().Set("Retry-After", l.header)
	}
	w.WriteHeader(http.StatusTooManyRequests)
	_, _ = io.WriteString(w, l.body)
}

func (l *limited) calls() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.at)
}

func TestRateLimitIsRespected(t *testing.T) {
	l := &limited{body: `{"message": "You are being rate limited.", "retry_after": 0.3, "global": false}`}
	wh, _ := webhookTo(t, discordURL, l)
	require.NoError(t, wh.Deliver(t.Context(), healEvent))
	require.Len(t, l.at, 2)
	assert.GreaterOrEqual(t, l.at[1].Sub(l.at[0]), 300*time.Millisecond)
	assert.Less(t, l.at[1].Sub(l.at[0]), retryPause, "the pause asked for, not the default one")
}

// The pause holds for the alerts queued behind too.
func TestRateLimitHoldsForTheQueue(t *testing.T) {
	for name, tc := range map[string]struct {
		header string
		calls  int
	}{"longer than Close waits": {"300", 1}, "waited for": {"1", 5}} {
		t.Run(name, func(t *testing.T) {
			l := &limited{header: tc.header}
			wh, logs := webhookTo(t, discordURL, l)
			for range 4 {
				wh.Send(healEvent)
			}
			wh.Start()
			wh.Close(10 * time.Second)
			assert.Equal(t, tc.calls, l.calls())
			if tc.calls == 1 {
				assert.Equal(t, 4, strings.Count(logs.String(), "not delivered"))
				assert.Equal(t, 3, strings.Count(logs.String(), "limits the rate for another 5m0s"))
			}
		})
	}
}

// Discord asks not to post again to a webhook that is gone.
func TestDiscordRefusalIsNotRetried(t *testing.T) {
	calls := 0
	wh, _ := webhookTo(t, discordURL, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls++
		w.WriteHeader(http.StatusNotFound)
	}))
	require.ErrorContains(t, wh.Deliver(t.Context(), healEvent), "status 404")
	assert.Equal(t, 1, calls)
}

func TestRetryAfter(t *testing.T) {
	for _, tc := range []struct {
		code         int
		header, body string
		want         time.Duration
	}{
		{429, "2", "", 2 * time.Second},
		{429, "65", `{"retry_after": 64.57}`, 65 * time.Second},
		{429, "1", `{"retry_after": 1.5}`, 1500 * time.Millisecond},
		{429, "1e300", "", maxRetryAfter},
		{429, "NaN", "", 0},
		{429, "-5", "", 0},
		{429, "soon", "not json", 0},
		{429, "Mon, 01 Jan 2024 00:00:00 GMT", "", 0},
		{400, "5", "", 0},
	} {
		resp := &http.Response{StatusCode: tc.code, Header: http.Header{"Retry-After": {tc.header}}}
		assert.Equal(t, tc.want, retryAfter(resp, []byte(tc.body), true), "%+v", tc)
	}
	generic := &http.Response{StatusCode: 429, Header: http.Header{"Retry-After": {"1"}}}
	assert.Equal(t, time.Second, retryAfter(generic, []byte(`{"retry_after": 1200}`), false), "the body's field is Discord's")
	resp := &http.Response{StatusCode: 429, Header: http.Header{"Retry-After": {time.Now().Add(40 * time.Second).UTC().Format(http.TimeFormat)}}}
	assert.InDelta(t, 40, retryAfter(resp, nil, true).Seconds(), 5, "a date")
}

// A pause that ends after Close's timeout is cut short; one that ends
// before is waited for: the last alert before an exit is the one that tells
// why.
func TestCloseDuringARateLimit(t *testing.T) {
	for name, tc := range map[string]struct {
		header string
		calls  int
	}{"longer than the timeout": {"30", 1}, "shorter": {"1", 2}} {
		t.Run(name, func(t *testing.T) {
			l := &limited{header: tc.header}
			wh, _ := webhookTo(t, discordURL, l)
			wh.Start()
			wh.Send(healEvent)
			require.Eventually(t, func() bool { return l.calls() == 1 }, 5*time.Second, 5*time.Millisecond)
			start := time.Now()
			wh.Close(10 * time.Second)
			assert.Less(t, time.Since(start), 5*time.Second)
			assert.Equal(t, tc.calls, l.calls())
		})
	}
}

func TestDeliverStopsWithItsContext(t *testing.T) {
	l := &limited{header: "30"}
	wh, _ := webhookTo(t, discordURL, l)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	start := time.Now()
	require.ErrorContains(t, wh.Deliver(ctx, healEvent), "status 429")
	assert.Less(t, time.Since(start), 2*time.Second)
}
