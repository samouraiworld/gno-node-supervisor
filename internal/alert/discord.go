package alert

import (
	"encoding/json"
	"net/url"
	"regexp"
	"runtime/debug"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"
)

// Discord's documented limits and rules for Execute Webhook
// (https://docs.discord.com/developers/resources/webhook#execute-webhook).
const (
	// discordMaxContent is the longest content Discord accepts, in
	// characters. Discord does not say how it counts them: the message is
	// measured in UTF-16 units, never fewer than the code points.
	discordMaxContent = 2000
	// discordMaxField bounds every field but the detail, so that the
	// detail always has room left.
	discordMaxField = 150
)

// discordPath is the path of a Discord webhook, with or without the API's
// version. The /slack and /github forms take other bodies: they do not match.
var discordPath = regexp.MustCompile(`^/api(?:/v[0-9]+)?/webhooks/([^/]+)/([^/]+)/?$`)

// isDiscord reports whether u is a Discord webhook, which refuses the
// event's own JSON.
func isDiscord(u *url.URL) bool {
	if p := u.Port(); p != "" && p != "443" {
		return false
	}
	host := strings.ToLower(strings.TrimSuffix(u.Hostname(), "."))
	for _, client := range []string{"ptb.", "canary."} { // Discord's test clients
		host = strings.TrimPrefix(host, client)
	}
	return (host == "discord.com" || host == "discordapp.com") && discordPath.MatchString(u.EscapedPath())
}

// discordPostURL is u on the API's version 10, with wait=true. Discord does
// not say which version a URL without one gets, and those before 8 give a
// 429's pause in milliseconds. Without wait, Discord reports no error for a
// message it did not save. Other parameters (thread_id) are kept.
func discordPostURL(u *url.URL) string {
	m := discordPath.FindStringSubmatch(u.EscapedPath())
	q := u.Query()
	q.Set("wait", "true")
	return u.Scheme + "://" + u.Host + "/api/v10/webhooks/" + m[1] + "/" + m[2] + "?" + q.Encode()
}

// discordUserAgent is the User-Agent form Discord asks of its API's
// clients; it may block the others.
func discordUserAgent() string {
	version := "dev"
	if bi, ok := debug.ReadBuildInfo(); ok && strings.HasPrefix(bi.Main.Version, "v") {
		version = bi.Main.Version
	}
	return "DiscordBot (https://github.com/samouraiworld/gno-node-supervisor, " + version + ")"
}

// discordBody is e as a Discord message. The values, which can hold node or
// network data, are in code spans, where Discord renders no markup and no
// link, and allowed_mentions lets the message mention nobody.
func discordBody(e Event) ([]byte, error) {
	type mentions struct {
		Parse []string `json:"parse"`
	}
	return json.Marshal(struct {
		Content         string   `json:"content"`
		AllowedMentions mentions `json:"allowed_mentions"`
	}{discordContent(e), mentions{Parse: []string{}}})
}

func discordContent(e Event) string {
	field := func(s string) string { return truncate(codeText(s), discordMaxField) }
	var b strings.Builder
	b.WriteString("**`" + field(e.Event) + "`**")
	if e.Node != "" {
		b.WriteString(" on `" + field(e.Node) + "`")
	}
	b.WriteString("\n```\n")
	line := func(name, value string) {
		if value != "" {
			b.WriteString(name + ": " + value + "\n")
		}
	}
	line("role", field(e.Role))
	line("chain", field(e.ChainID))
	if e.Height != 0 {
		line("height", strconv.FormatInt(e.Height, 10))
	}
	line("version", field(e.Version))
	line("time", e.Time.UTC().Format(time.RFC3339))
	const name, end = "detail", "```"
	room := discordMaxContent - utf16Len(b.String()) - len(name+": \n"+end)
	line(name, truncate(codeText(e.Detail), room))
	b.WriteString(end)
	return b.String()
}

// codeText is s on one line, without the backquotes that would end a code
// span or block.
func codeText(s string) string { return strings.ReplaceAll(oneLine(s), "`", "'") }

func utf16Len(s string) int {
	n := 0
	for _, r := range s {
		n += utf16.RuneLen(r)
	}
	return n
}

// truncate cuts s to limit UTF-16 units, and says so.
func truncate(s string, limit int) string {
	if utf16Len(s) <= limit {
		return s
	}
	const mark = "... (truncated)"
	n := 0
	for i, r := range s {
		if n += utf16.RuneLen(r); n > limit-len(mark) {
			return s[:i] + mark
		}
	}
	return s
}
