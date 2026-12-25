package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gnolang/gno/tm2/pkg/commands"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/samouraiworld/gno-node-supervisor/internal/alert"
)

func TestTestAlert(t *testing.T) {
	status := http.StatusOK
	var got []alert.Event
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var e alert.Event
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&e))
		got = append(got, e)
		w.WriteHeader(status)
		_, _ = w.Write([]byte("nothing here: " + r.URL.Path))
	}))
	defer srv.Close()
	url := srv.URL + "/hook/secret-token"

	run := func(args ...string) (string, error) {
		tio := commands.NewTestIO()
		out := &strings.Builder{}
		tio.SetOut(commands.WriteNopCloser(out))
		tio.SetErr(commands.WriteNopCloser(out))
		err := newTestAlertCmd(tio).ParseAndRun(context.Background(), args)
		if err != nil {
			out.WriteString(err.Error())
		}
		assert.NotContains(t, out.String(), "secret-token")
		return out.String(), err
	}

	t.Setenv(alert.EnvWebhookURL, "")
	_, err := run()
	require.ErrorContains(t, err, "no webhook URL")

	t.Setenv(alert.EnvWebhookURL, url)
	out, err := run("--node-name", "sentry-1")
	require.NoError(t, err)
	assert.Contains(t, out, "delivered")
	require.Len(t, got, 1)
	assert.Equal(t, "test-alert", got[0].Event)
	assert.Equal(t, "sentry-1", got[0].Node)
	assert.Contains(t, got[0].Detail, "TEST")
	assert.False(t, got[0].Time.IsZero())

	file := filepath.Join(t.TempDir(), "webhook-url")
	require.NoError(t, os.WriteFile(file, []byte(url+"\n"), 0o600))
	_, err = run("--webhook-url-file", file)
	require.ErrorContains(t, err, "not both")

	t.Setenv(alert.EnvWebhookURL, "")
	_, err = run("--webhook-url-file", file)
	require.NoError(t, err)
	require.Len(t, got, 2)
	host, err := os.Hostname()
	require.NoError(t, err)
	assert.Equal(t, host, got[1].Node)

	status = http.StatusNotFound
	_, err = run("--webhook-url-file", file)
	require.ErrorContains(t, err, "status 404: nothing here: /[redacted]")
	assert.Equal(t, 1, exitCode(err, 0))
}
