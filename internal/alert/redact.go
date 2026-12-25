package alert

import (
	"errors"
	"fmt"
	"net/url"
	"strings"
	"unicode"
)

const (
	redacted = "[redacted]"
	// maxReason bounds what a log or an error quotes of the webhook's answer.
	maxReason = 300
	// secretWindow is the length from which a piece of a secret is hidden:
	// an answer may quote a token cut short.
	secretWindow = 8
	// minSecret is the shortest part of the URL hidden: "v1" is no secret,
	// and hiding it would garble the reason.
	minSecret = 4
)

// secrets hides the webhook URL in text the webhook, or net/http, wrote.
type secrets struct {
	origin string   // scheme://host, in lower case
	parts  []string // what the URL adds to it, in lower case
}

// newSecrets lists the parts of u that may be a token: the user info, each
// segment of the path and each value of the query, as written in the URL
// and decoded.
func newSecrets(u *url.URL) secrets {
	s := secrets{origin: lowerASCII(u.Scheme + "://" + u.Host)}
	add := func(p string) {
		if len(p) >= minSecret {
			s.parts = append(s.parts, lowerASCII(p))
		}
	}
	path, decoded := u.EscapedPath(), u.Path
	if m := discordPath.FindStringSubmatch(path); m != nil && isDiscord(u) {
		// The rest of the path is Discord's own, and its messages use the
		// word "webhooks".
		path, decoded = m[1]+"/"+m[2], ""
	}
	for _, p := range strings.Split(path, "/") {
		add(p)
		if d, err := url.PathUnescape(p); err == nil && d != p {
			add(d)
		}
	}
	for _, p := range strings.Split(decoded, "/") {
		add(p)
	}
	for _, kv := range strings.Split(u.RawQuery, "&") {
		k, v, ok := strings.Cut(kv, "=")
		if !ok {
			v = k // a bare token
		}
		add(v)
		if d, err := url.QueryUnescape(v); err == nil && d != v {
			add(d)
		}
	}
	if u.User != nil {
		add(u.User.Username())
		pw, _ := u.User.Password()
		add(pw)
		add(u.User.String())
	}
	return s
}

// clean is text on one short line, without the webhook's URL nor any piece
// of its token.
func (s secrets) clean(text string) string {
	text = oneLine(text) // first: a token split by a control character is not whole
	low := lowerASCII(text)
	hide := make([]bool, len(text))
	mark := func(from, n int) {
		for i := from; i < from+n; i++ {
			hide[i] = true
		}
	}
	for i := 0; ; {
		j := strings.Index(low[i:], s.origin)
		if j < 0 {
			break
		}
		mark(i+j, len(s.origin))
		i += j + len(s.origin)
	}
	for _, p := range s.parts {
		n := min(len(p), secretWindow)
		for i := 0; i+n <= len(low); i++ {
			if strings.Contains(p, low[i:i+n]) {
				mark(i, n)
			}
		}
	}
	var b strings.Builder
	for i := range len(text) {
		switch {
		case !hide[i]:
			b.WriteByte(text[i])
		case i == 0 || !hide[i-1]:
			b.WriteString(redacted)
		}
	}
	return truncate(strings.ToValidUTF8(b.String(), "?"), maxReason)
}

// err is e without the URL net/http puts in its errors, nor what they quote
// of the webhook's answer (a Location, a malformed status line).
func (s secrets) err(e error) error {
	var ue *url.Error
	if errors.As(e, &ue) {
		return fmt.Errorf("%s webhook: %s", ue.Op, s.clean(ue.Err.Error()))
	}
	return errors.New(s.clean(e.Error()))
}

// lowerASCII is strings.ToLower on ASCII letters only: it keeps every
// byte's position.
func lowerASCII(s string) string {
	b := []byte(s)
	for i, c := range b {
		if 'A' <= c && c <= 'Z' {
			b[i] = c + 'a' - 'A'
		}
	}
	return string(b)
}

// oneLine is s as valid UTF-8 on one line: control and invisible formatting
// characters are dropped or, for the blank ones, turned into a space.
func oneLine(s string) string {
	s = strings.Map(func(r rune) rune {
		switch {
		case unicode.IsSpace(r):
			return ' '
		case unicode.IsControl(r), unicode.Is(unicode.Cf, r):
			return -1
		}
		return r
	}, strings.ToValidUTF8(s, "?"))
	return strings.Join(strings.Fields(s), " ")
}
