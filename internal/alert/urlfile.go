package alert

import (
	"fmt"
	"io"
	"strings"
)

// maxURLFile bounds the webhook URL file.
const maxURLFile = 8 << 10

// WebhookURL returns the webhook URL: from file (--webhook-url-file) when
// it is set, else from EnvWebhookURL, read with getenv; fromEnv reports
// the latter. Both set at once is an error. No webhook is "".
//
// The two forms hide the URL from different readers. gnoland runs as the
// supervisor's user, so it can read the file; the variable is removed
// before gnoland starts, and the supervisor is not dumpable, so gnoland
// cannot read it, but the container's or the unit's configuration shows
// it (docker inspect, the environment file).
func WebhookURL(file string, getenv func(string) string) (url string, fromEnv bool, err error) {
	env := getenv(EnvWebhookURL)
	switch {
	case file != "" && env != "":
		return "", false, fmt.Errorf("set the webhook URL with --webhook-url-file or %s, not both", EnvWebhookURL)
	case file != "":
		url, err := ReadURLFile(file)
		if err != nil {
			return "", false, fmt.Errorf("--webhook-url-file: %w", err)
		}
		return url, false, nil
	case env != "":
		return env, true, nil
	}
	return "", false, nil
}

// ReadURLFile reads a webhook URL from path: one line, trailing blanks and
// newline trimmed. The file must be a regular file (a symbolic link to one
// is followed, as for a Docker or systemd credential), owned by root or by
// this user, with no permission for group or others: the URL carries a
// token, and whoever can rewrite it gets the alerts. No error quotes the
// file's content.
func ReadURLFile(path string) (string, error) {
	f, err := openSecretFile(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, maxURLFile+1))
	if err != nil {
		return "", err
	}
	if len(b) > maxURLFile {
		return "", fmt.Errorf("%s is larger than %d bytes", path, maxURLFile)
	}
	s := strings.TrimRight(string(b), " \t\r\n")
	switch {
	case s == "":
		return "", fmt.Errorf("%s is empty", path)
	case strings.ContainsAny(s, "\r\n"):
		return "", fmt.Errorf("%s must hold one line, the webhook URL", path)
	}
	if err := checkURL(s); err != nil {
		return "", fmt.Errorf("%s: %w", path, err)
	}
	return s, nil
}
