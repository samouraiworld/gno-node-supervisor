package alert

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestWebhookPostsTheEvent(t *testing.T) {
	got := make(chan Event, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "application/json", r.Header.Get("Content-Type"))
		var e Event
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&e))
		got <- e
	}))
	defer srv.Close()

	wh, err := NewWebhook(srv.URL+"/hook/secret-token", slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	wh.Start()
	want := Event{Event: "heal-restart", Node: "n1", Role: "sentry", ChainID: "gnoland-1", Height: 42, Version: "v1.8.0",
		Detail: "condition=behind-stuck", Time: time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)}
	wh.Send(want)
	wh.Close(5 * time.Second)
	select {
	case e := <-got:
		assert.Equal(t, want, e)
	default:
		t.Fatal("no event posted")
	}

	// The JSON field names are the spec's (4.5).
	b, err := json.Marshal(want)
	require.NoError(t, err)
	for _, k := range []string{"event", "node", "role", "chain_id", "height", "version", "detail", "time"} {
		assert.Contains(t, string(b), `"`+k+`":`)
	}
}

// The webhook URL carries a token: no log line names it, not even the
// errors net/http writes with the URL in them.
func TestWebhookNeverLogsTheURL(t *testing.T) {
	var logs bytes.Buffer
	log := slog.New(slog.NewTextHandler(&logs, nil))

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	url := srv.URL + "/hook/secret-token"
	wh, err := NewWebhook(url, log)
	require.NoError(t, err)
	wh.Start()
	wh.Send(Event{Event: "a"})
	wh.Close(10 * time.Second)
	srv.Close()

	// A server that is gone: a connection error, which quotes the URL.
	wh, err = NewWebhook(url, log)
	require.NoError(t, err)
	wh.Start()
	wh.Send(Event{Event: "b"})
	wh.Close(10 * time.Second)

	assert.Contains(t, logs.String(), "not delivered")
	assert.NotContains(t, logs.String(), "secret-token")
	assert.NotContains(t, logs.String(), srv.URL)

	_, err = NewWebhook("ftp://secret-token@host/", log)
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "secret-token")
}

func TestWebhookDropsWhenFull(t *testing.T) {
	var logs bytes.Buffer
	block := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		<-block
	}))
	defer srv.Close()
	defer close(block)
	wh, err := NewWebhook(srv.URL, slog.New(slog.NewTextHandler(&logs, nil)))
	require.NoError(t, err)
	wh.Start()
	for range queueSize + 5 {
		wh.Send(Event{Event: "x"})
	}
	assert.True(t, strings.Contains(logs.String(), "queue full"), "Send never blocks: %s", logs.String())
}

// A redirect is a failed delivery: the alert and the token in the Referer
// are not resent elsewhere.
func TestWebhookDoesNotFollowRedirects(t *testing.T) {
	var followed bool
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { followed = true }))
	defer other.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL, http.StatusTemporaryRedirect)
	}))
	defer srv.Close()
	var logs bytes.Buffer
	wh, err := NewWebhook(srv.URL+"/secret-token", slog.New(slog.NewTextHandler(&logs, nil)))
	require.NoError(t, err)
	assert.ErrorContains(t, wh.postOnce(t.Context(), []byte(`{}`)), "status 307")
	assert.False(t, followed)
	wh.Close(time.Second)
	wh.Send(Event{Event: "after close"}) // dropped, no panic
}

// The plain http warning does not depend on the scheme's case.
func TestWebhookWarnsOnPlainHTTP(t *testing.T) {
	for _, u := range []string{"http://hooks.example.org/x", "HTTP://hooks.example.org/x"} {
		var logs bytes.Buffer
		_, err := NewWebhook(u, slog.New(slog.NewTextHandler(&logs, nil)))
		require.NoError(t, err)
		assert.Contains(t, logs.String(), "plain http", u)
	}
}
