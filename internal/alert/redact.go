package alert

import (
	"encoding/base64"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strconv"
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
	// shortSecret is the length below which a part of the URL is hidden
	// only as a whole word: "v1" would garble every reason otherwise.
	shortSecret = 4
)

// secrets hides the webhook URL in text the webhook, or net/http, wrote.
type secrets struct {
	origin string   // scheme://host, in lower case
	parts  []string // what the URL adds to it, in lower case
}

// newSecrets lists the parts of u that may be a token: the user info, the
// host, each segment of the path, each key and value of the query, as
// written in the URL and decoded. On Discord, only the webhook's id and
// token and the query's values: its messages use the other words.
func newSecrets(u *url.URL) secrets {
	s := secrets{origin: lowerASCII(u.Scheme + "://" + u.Host)}
	add := func(p string) {
		if p != "" {
			s.parts = append(s.parts, lowerASCII(p))
		}
	}
	path, decoded := u.EscapedPath(), u.Path
	discord := isDiscord(u)
	if discord {
		m := discordPath.FindStringSubmatch(path)
		path, decoded = m[1]+"/"+m[2], ""
	} else {
		add(u.Hostname())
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
		k, v, _ := strings.Cut(kv, "=")
		if discord && v != "" {
			k = ""
		}
		for _, p := range []string{k, v} {
			add(p)
			if d, err := url.QueryUnescape(p); err == nil && d != p {
				add(d)
			}
		}
	}
	if u.User != nil {
		add(u.User.Username())
		pw, _ := u.User.Password()
		add(pw)
		add(u.User.String())
		// As net/http sends it, in the Authorization header.
		add(base64.StdEncoding.EncodeToString([]byte(u.User.Username() + ":" + pw)))
	}
	return s
}

// clean is text on one short line, without the webhook's URL nor any piece
// of its token of secretWindow characters or more. It is meant for a server
// that quotes the request, not for one set on leaking a token it was given:
// that one can always write it in a form not known here.
func (s secrets) clean(text string) string {
	// First: a token split by an escape or a control character is not whole.
	text = oneLine(unescapeJSON(text))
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
			if n < shortSecret && !wholeWord(low, i, n) {
				continue
			}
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

// wholeWord reports whether no letter or digit is next to s[i:i+n].
func wholeWord(s string, i, n int) bool {
	alnum := func(c byte) bool { return 'a' <= c && c <= 'z' || '0' <= c && c <= '9' }
	return (i == 0 || !alnum(s[i-1])) && (i+n == len(s) || !alnum(s[i+n]))
}

var jsonEscape = regexp.MustCompile(`\\u00[0-7][0-9a-fA-F]`)

// unescapeJSON undoes the escapes a JSON encoder may put in a URL: \/, and
// \u0026 and the like.
func unescapeJSON(s string) string {
	s = strings.ReplaceAll(s, `\/`, "/")
	return jsonEscape.ReplaceAllStringFunc(s, func(e string) string {
		c, err := strconv.ParseUint(e[2:], 16, 8)
		if err != nil {
			return e
		}
		return string(rune(c))
	})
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
