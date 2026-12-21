package alert

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const secretURL = "https://hooks.example.org/hook/secret-token"

func writeURLFile(t *testing.T, content string, mode os.FileMode) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "webhook-url")
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	require.NoError(t, os.Chmod(path, mode))
	return path
}

func TestReadURLFileTrimsTheTrailingNewline(t *testing.T) {
	for name, content := range map[string]string{
		"newline":      secretURL + "\n",
		"crlf":         secretURL + "\r\n",
		"no newline":   secretURL,
		"blank spaces": secretURL + " \n\n",
	} {
		t.Run(name, func(t *testing.T) {
			for _, mode := range []os.FileMode{0o600, 0o400} {
				got, err := ReadURLFile(writeURLFile(t, content, mode))
				require.NoError(t, err, "mode %v", mode)
				assert.Equal(t, secretURL, got)
			}
		})
	}
}

// A webhook URL file others can read leaks the token; one others can
// write sends the alerts elsewhere. Both are refused, and the error says
// why, without the URL.
func TestReadURLFileRefusesGroupOrOthers(t *testing.T) {
	for _, mode := range []os.FileMode{0o640, 0o604, 0o644, 0o620, 0o602, 0o660} {
		path := writeURLFile(t, secretURL+"\n", mode)
		_, err := ReadURLFile(path)
		require.Error(t, err, "mode %v", mode)
		assert.ErrorContains(t, err, "group or others")
		assert.ErrorContains(t, err, "chmod 600")
		assert.ErrorContains(t, err, path)
		assert.NotContains(t, err.Error(), "secret-token")
	}
}

func TestReadURLFileRefusesBadFiles(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.Chmod(dir, 0o700))
	for name, tc := range map[string]struct {
		path string
		want string
	}{
		"missing":    {filepath.Join(dir, "nope"), "no such file"},
		"directory":  {dir, "not a regular file"},
		"empty":      {writeURLFile(t, "", 0o600), "is empty"},
		"blank":      {writeURLFile(t, " \n", 0o600), "is empty"},
		"two lines":  {writeURLFile(t, secretURL+"\nhttps://other.example.org/\n", 0o600), "one line"},
		"too large":  {writeURLFile(t, "https://h/"+string(make([]byte, maxURLFile)), 0o600), "larger than"},
		"no http(s)": {writeURLFile(t, "ftp://hooks.example.org/secret-token\n", 0o600), "not an http(s) URL"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := ReadURLFile(tc.path)
			require.Error(t, err)
			assert.ErrorContains(t, err, tc.want)
			assert.NotContains(t, err.Error(), "secret-token")
		})
	}
}

func TestWebhookURLSource(t *testing.T) {
	file := writeURLFile(t, secretURL+"\n", 0o600)
	env := func(v string) func(string) string {
		return func(k string) string {
			if k == EnvWebhookURL {
				return v
			}
			return ""
		}
	}

	got, fromEnv, err := WebhookURL(file, env(""))
	require.NoError(t, err)
	assert.Equal(t, secretURL, got)
	assert.False(t, fromEnv)

	got, fromEnv, err = WebhookURL("", env("https://env.example.org/hook"))
	require.NoError(t, err)
	assert.Equal(t, "https://env.example.org/hook", got)
	assert.True(t, fromEnv)

	got, fromEnv, err = WebhookURL("", env(""))
	require.NoError(t, err)
	assert.Empty(t, got)
	assert.False(t, fromEnv)

	_, _, err = WebhookURL(file, env("https://env.example.org/hook"))
	assert.ErrorContains(t, err, "not both")
}
