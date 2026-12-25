package guest

import (
	"bytes"
	"cmp"
	"encoding/json/jsontext"
	"errors"
	"io"
	"slices"
	"strings"
)

// wipeCut is a part of a file that a rewrite takes out: data[from:to].
type wipeCut struct{ from, to int }

// wipeWithout returns data without the cuts, which may touch but not overlap.
func wipeWithout(data []byte, cuts []wipeCut) []byte {
	slices.SortFunc(cuts, func(a, b wipeCut) int { return cmp.Compare(a.from, b.from) })
	out := make([]byte, 0, len(data))
	at := 0
	for _, c := range cuts {
		out = append(out, data[at:c.from]...)
		at = c.to
	}
	return append(out, data[at:]...)
}

// wipeGitConfig takes the logins out of a git configuration file:
//
//   - every [credential] section, with or without a URL;
//   - every [url "<url>"] section whose <url> has a login (wipeURLLogin);
//   - every http.extraHeader that is an Authorization header;
//   - the login in every remote.*.url, remote.*.pushurl and submodule.*.url.
//
// It reads the file as git does (a section anywhere in a line, names in any
// case, quotes, escapes, continued lines), so that no spelling git understands
// hides a login. All other bytes stay as they are. Git refuses a whole file
// with a syntax error; here only the rest of that line counts for nothing, and
// what follows is still cleaned.
func wipeGitConfig(data []byte) ([]byte, bool) {
	var cuts []wipeCut
	s := gitConfigScanner{data: data}
	if bytes.HasPrefix(data, []byte("\uFEFF")) {
		s.pos = len("\uFEFF")
	}
	section, dropFrom := "", -1
	for s.pos < len(data) {
		c, at := s.next()
		switch {
		case c == '[':
			from := s.lineStart(at)
			if dropFrom >= 0 {
				cuts = append(cuts, wipeCut{dropFrom, from})
				dropFrom = -1
			}
			var sub string
			section, sub = s.header()
			if section == "credential" || section == "url" && hasURLLogin(sub) {
				dropFrom = from
			}
		case isGitAlpha(c):
			key, value := s.variable(at)
			if dropFrom >= 0 {
				continue
			}
			switch section + "." + key {
			case "http.extraheader":
				name, _, ok := strings.Cut(string(value.text), ":")
				if ok && strings.EqualFold(strings.TrimSpace(name), "authorization") {
					cuts = append(cuts, s.wholeLine(at, value))
				}
			case "remote.url", "remote.pushurl", "submodule.url":
				from, to := wipeURLLogin(string(value.text))
				cuts = append(cuts, value.raw[from:to]...)
			}
		case !isGitSpace(c):
			s.pos = at
			s.skipLine() // a comment, or nothing git knows
		}
	}
	if dropFrom >= 0 {
		cuts = append(cuts, wipeCut{dropFrom, len(data)})
	}
	return wipeWithout(data, cuts), true
}

// gitConfigScanner reads a git configuration file with the grammar of git's
// config.c. Names of sections and variables come back in lower case.
type gitConfigScanner struct {
	data []byte
	pos  int
}

// next returns the next character and where it starts. As for git, CR LF is
// one line feed, and the end of the file is another.
func (s *gitConfigScanner) next() (c byte, at int) {
	at = s.pos
	if at >= len(s.data) {
		return '\n', at
	}
	s.pos++
	if s.data[at] == '\r' && s.pos < len(s.data) && s.data[s.pos] == '\n' {
		s.pos++
		return '\n', at
	}
	return s.data[at], at
}

// skipLine goes to the end of the line, before its line feed.
func (s *gitConfigScanner) skipLine() {
	if i := bytes.IndexByte(s.data[s.pos:], '\n'); i >= 0 {
		s.pos += i
	} else {
		s.pos = len(s.data)
	}
}

// lineStart returns the start of the line that at lies in if only blanks are in
// between, else at.
func (s *gitConfigScanner) lineStart(at int) int {
	start := at
	for start > 0 && (s.data[start-1] == ' ' || s.data[start-1] == '\t') {
		start--
	}
	if s.startsLine(start) {
		return start
	}
	return at
}

// startsLine reports whether a line starts at at.
func (s *gitConfigScanner) startsLine(at int) bool { return at == 0 || s.data[at-1] == '\n' }

// header reads a section header after its "[": [name], [name "sub"] or the old
// [name.sub]. A broken one gives what could be read of it; if that sub has no
// login, sub is the raw text between the name and the "]" or the end of the
// line. So [url.https://...], which git refuses, does not hide one.
func (s *gitConfigScanner) header() (name, sub string) {
	c, at := s.next()
	blanks := func() {
		for isGitSpace(c) && c != '\n' {
			c, at = s.next()
		}
	}
	blanks()
	rest := at // where the text after the name starts, once it is read
	var b strings.Builder
	for isGitKeyChar(c) || c == '.' {
		b.WriteByte(c)
		c, at = s.next()
	}
	name, sub, _ = strings.Cut(b.String(), ".")
	rest += len(name)
	name = strings.ToLower(name)
	blanks()
	if c == '"' {
		b.Reset()
		c, at = s.next()
		for c != '"' && c != '\n' {
			if c == '\\' {
				if c, at = s.next(); c == '\n' {
					break
				}
			}
			b.WriteByte(c)
			c, at = s.next()
		}
		sub = b.String()
		if c == '"' {
			c, at = s.next()
		}
	}
	if c != ']' {
		if !hasURLLogin(sub) {
			raw := s.data[rest:]
			if i := bytes.IndexAny(raw, "]\n"); i >= 0 {
				raw = raw[:i]
			}
			sub = strings.TrimLeft(string(raw), ". \t\"")
		}
		s.pos = at
		s.skipLine()
	}
	return name, sub
}

// gitConfigValue is the value of a variable as git understands it. raw has, for
// each byte of text, the bytes of the file that say it.
type gitConfigValue struct {
	text []byte
	raw  []wipeCut
	end  int // where the line feed after it is
}

// variable reads the variable whose name starts at at, with its line feed.
func (s *gitConfigScanner) variable(at int) (key string, v gitConfigValue) {
	s.pos = at
	c, end := s.next()
	for isGitKeyChar(c) {
		c, end = s.next()
	}
	key = strings.ToLower(string(s.data[at:end]))
	for c == ' ' || c == '\t' {
		c, end = s.next()
	}
	if c == '=' {
		return key, s.value()
	}
	if c != '\n' {
		s.pos = end
		s.skipLine()
		_, end = s.next()
	}
	return key, gitConfigValue{end: end}
}

func (s *gitConfigScanner) value() (v gitConfigValue) {
	quoted, comment := false, false
	for {
		c, at := s.next()
		switch {
		case c == '\n':
			v.end = at
			return v
		case comment:
			continue
		case !quoted && isGitSpace(c):
			if len(v.text) == 0 {
				continue
			}
		case !quoted && (c == '#' || c == ';'):
			comment = true
			continue
		case c == '"':
			quoted = !quoted
			continue
		case c == '\\':
			switch c, _ = s.next(); c {
			case '\n':
				continue // the value goes on in the next line
			case 'n':
				c = '\n'
			case 't':
				c = '\t'
			case 'b':
				c = '\b'
			}
		}
		v.text = append(v.text, c)
		v.raw = append(v.raw, wipeCut{at, s.pos})
	}
}

// wholeLine returns the cut that takes out the variable at at with its value:
// its whole lines, or only itself when something is in front of it.
func (s *gitConfigScanner) wholeLine(at int, v gitConfigValue) wipeCut {
	if start := s.lineStart(at); s.startsLine(start) {
		return wipeCut{start, s.pos}
	}
	return wipeCut{at, v.end}
}

func isGitSpace(c byte) bool { return c == ' ' || c == '\t' || c == '\n' || c == '\r' }

func isGitAlpha(c byte) bool { return 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' }

func isGitKeyChar(c byte) bool { return isGitAlpha(c) || '0' <= c && c <= '9' || c == '-' }

func hasURLLogin(u string) bool {
	from, to := wipeURLLogin(u)
	return from < to
}

// wipeURLLogin returns the part of u, as u[from:to], that has to go so that it
// holds no login: for http and https all user information with its "@", because
// a token and a user name look the same there; for any other scheme only a
// password with its ":", so that ssh://git@host stays. It is empty for a URL
// without a login.
func wipeURLLogin(u string) (from, to int) {
	scheme, rest, ok := strings.Cut(u, "://")
	if !ok {
		return 0, 0
	}
	start := len(scheme) + len("://")
	if i := strings.IndexAny(rest, "/?#"); i >= 0 {
		rest = rest[:i]
	}
	at := strings.LastIndexByte(rest, '@')
	if at < 0 {
		return 0, 0
	}
	if _, last, ok := strings.CutLast(scheme, "::"); ok {
		scheme = last // <helper>::<url>
	}
	if strings.EqualFold(scheme, "http") || strings.EqualFold(scheme, "https") {
		return start, start + at + 1
	}
	if colon := strings.IndexByte(rest[:at], ':'); colon >= 0 {
		return start + colon, start + at
	}
	return 0, 0
}

// wipeNpmrc takes out the lines of an .npmrc whose key is _authToken, _auth or
// _password, alone or after a registry prefix. For npm a CR ends a line too.
func wipeNpmrc(data []byte) ([]byte, bool) {
	var cuts []wipeCut
	for at := 0; at < len(data); {
		end := len(data)
		if i := bytes.IndexAny(data[at:], "\r\n"); i >= 0 {
			end = at + i + 1
		}
		if data[end-1] == '\r' && end < len(data) && data[end] == '\n' {
			end++
		}
		if key, _, ok := bytes.Cut(data[at:end], []byte("=")); ok {
			// npm takes a key in quotes too.
			k := strings.TrimSpace(strings.Trim(strings.TrimSpace(string(key)), `"'`))
			switch k[strings.LastIndexByte(k, ':')+1:] {
			case "_authToken", "_auth", "_password":
				cuts = append(cuts, wipeCut{at, end})
			}
		}
		at = end
	}
	return wipeWithout(data, cuts), true
}

// wipeDockerConfig empties the "auths" object of a config.json, in any case, as
// its reader takes it; the rest keeps its bytes. A file that is not one JSON
// object goes whole.
func wipeDockerConfig(data []byte) ([]byte, bool) {
	dec := jsontext.NewDecoder(bytes.NewReader(data))
	if tok, err := dec.ReadToken(); err != nil || tok.Kind() != '{' {
		return nil, false
	}
	var out []byte
	at := 0
	for dec.PeekKind() != '}' {
		name, err := dec.ReadToken()
		if err != nil {
			return nil, false
		}
		auths := strings.EqualFold(name.String(), "auths")
		value, err := dec.ReadValue()
		if err != nil {
			return nil, false
		}
		if !auths || value.Kind() == '{' && len(bytes.TrimSpace(value[1:len(value)-1])) == 0 {
			continue
		}
		end := int(dec.InputOffset())
		out = append(append(out, data[at:end-len(value)]...), "{}"...)
		at = end
	}
	if _, err := dec.ReadToken(); err != nil {
		return nil, false
	}
	if _, err := dec.ReadToken(); !errors.Is(err, io.EOF) {
		return nil, false
	}
	return append(out, data[at:]...), true
}

// wipeClaudeConfig takes the saved API key and the signed-in account out of a
// .claude.json: the members primaryApiKey and oauthAccount of its object. The
// rest, the user's settings and the tool's state, keeps its bytes. A file that
// is not one JSON object goes whole. Repeated names and half a surrogate pair
// in an escape are no reason for that: the tool can write the second and reads
// both.
func wipeClaudeConfig(data []byte) ([]byte, bool) {
	dec := jsontext.NewDecoder(bytes.NewReader(data), jsontext.AllowDuplicateNames(true), jsontext.AllowInvalidUTF8(true))
	if tok, err := dec.ReadToken(); err != nil || tok.Kind() != '{' {
		return nil, false
	}
	var cuts []wipeCut
	kept := false // a member before this one stays
	at := int(dec.InputOffset())
	for dec.PeekKind() != '}' {
		tok, err := dec.ReadToken()
		if err != nil {
			return nil, false
		}
		name := tok.String()
		if _, err := dec.ReadValue(); err != nil {
			return nil, false
		}
		// data[at:end] is the member with the comma before it, if it has one.
		end := int(dec.InputOffset())
		switch {
		case name == "primaryApiKey" || name == "oauthAccount":
			cuts = append(cuts, wipeCut{at, end})
		case !kept:
			kept = true
			if len(cuts) > 0 { // now the first member: its comma goes
				comma := at + bytes.IndexByte(data[at:end], ',')
				cuts = append(cuts, wipeCut{comma, comma + 1})
			}
		}
		at = end
	}
	if _, err := dec.ReadToken(); err != nil {
		return nil, false
	}
	if _, err := dec.ReadToken(); !errors.Is(err, io.EOF) {
		return nil, false
	}
	return wipeWithout(data, cuts), true
}
