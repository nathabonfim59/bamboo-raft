package guestcalls

import (
	"net/http"
	"strings"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

// selfSegment is the path segment a guest uses for its own sandbox id.
const selfSegment = "self"

// segKind is what one segment of a route accepts.
type segKind int

const (
	segLiteral segKind = iota // exactly text
	segSandbox                // "self" or exactly the stamped sandbox id
	segPort                   // 1 to 5 ASCII digits
)

type segment struct {
	kind segKind
	text string // for segLiteral
}

// route is one allowlisted path shape and the methods it takes.
type route struct {
	// pattern names the route in the audit log; never the raw path.
	pattern string
	method  string
	segs    []segment
}

// allowlist is every route a guest may call, and nothing else (D4). A
// route here must also exist on the handler the pump is given; one the
// handler has but this list lacks answers 404 without reaching it.
var allowlist = []route{
	newRoute(http.MethodPost, "/api/v1/sandboxes/{S}/host"),
	newRoute(http.MethodGet, "/api/v1/sandboxes/{S}"),
	newRoute(http.MethodGet, "/api/bbraft/sandboxes/{S}/hosts"),
	newRoute(http.MethodDelete, "/api/bbraft/sandboxes/{S}/hosts/{port}"),
	// The git credential helper's question (D8). The handler answers only a
	// guest call, and is not mounted at all until the sandbox's environment pin
	// is wired.
	newRoute(http.MethodPost, "/api/bbraft/sandboxes/{S}/git-credential"),
	// The agent server's hello and event batches (agentwire). The handlers
	// answer only a guest call.
	newRoute(http.MethodPost, "/api/bbraft/sandboxes/{S}/agent/hello"),
	newRoute(http.MethodPost, "/api/bbraft/sandboxes/{S}/agent/events"),
}

// newRoute parses a route template: {S} is the sandbox segment, {port} a
// port number, anything else a literal segment. Only called on the fixed
// allowlist above, so a malformed template is a programmer error.
func newRoute(method, tmpl string) route {
	r := route{pattern: method + " " + tmpl, method: method}
	for s := range strings.SplitSeq(strings.TrimPrefix(tmpl, "/"), "/") {
		switch s {
		case "{S}":
			r.segs = append(r.segs, segment{kind: segSandbox})
		case "{port}":
			r.segs = append(r.segs, segment{kind: segPort})
		case "":
			panic("guestcalls: empty segment in route " + tmpl)
		default:
			r.segs = append(r.segs, segment{kind: segLiteral, text: s})
		}
	}
	return r
}

// matchResult is the outcome of matching a guest call against the
// allowlist.
type matchResult struct {
	status  int    // 0 when allowed; otherwise 404 or 405
	pattern string // the matched route's pattern, "" when none matched
	path    string // the path to execute, {S} replaced by the stamped id
	allow   string // Allow header value for a 405
}

// match decides whether a guest call may run. It never normalizes: a path
// that is not already in its one canonical form is refused (404), as is
// any sandbox segment other than "self" or the stamped id, and a stamped
// id that is not a well-formed sandbox id. An allowlisted path with
// another method is 405.
func match(stamped, method, rawPath string) matchResult {
	notFound := matchResult{status: http.StatusNotFound}
	if !ids.ValidSandbox(stamped) || !cleanPath(rawPath) {
		return notFound
	}
	parts := strings.Split(rawPath[1:], "/")
	var allowed []string
	var pathMatch *route
	for i := range allowlist {
		r := &allowlist[i]
		if !r.matches(parts, stamped) {
			continue
		}
		if r.method == method {
			return matchResult{pattern: r.pattern, path: r.rewrite(parts, stamped)}
		}
		pathMatch = r
		allowed = append(allowed, r.method)
	}
	if pathMatch == nil {
		return notFound
	}
	return matchResult{status: http.StatusMethodNotAllowed, pattern: pathMatch.pattern, allow: strings.Join(allowed, ", ")}
}

// matches reports whether parts fit the route with stamped as the only
// sandbox id besides "self".
func (r *route) matches(parts []string, stamped string) bool {
	if len(parts) != len(r.segs) {
		return false
	}
	for i, s := range r.segs {
		p := parts[i]
		switch s.kind {
		case segLiteral:
			if p != s.text {
				return false
			}
		case segSandbox:
			if p != selfSegment && p != stamped {
				return false
			}
		case segPort:
			if !portSegment(p) {
				return false
			}
		}
	}
	return true
}

// rewrite returns the path with the sandbox segment set to stamped.
func (r *route) rewrite(parts []string, stamped string) string {
	out := make([]string, len(parts))
	for i, s := range r.segs {
		if s.kind == segSandbox {
			out[i] = stamped
		} else {
			out[i] = parts[i]
		}
	}
	return "/" + strings.Join(out, "/")
}

// portSegment reports whether s is 1 to 5 ASCII digits. The handler checks
// the numeric range.
func portSegment(s string) bool {
	if len(s) < 1 || len(s) > 5 {
		return false
	}
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// cleanPath reports whether p is an absolute path with nothing a router or
// proxy could reinterpret: no "..", no empty segment ("//"), no escapes,
// query or fragment, no backslash, no control or non-ASCII bytes and no
// trailing slash.
func cleanPath(p string) bool {
	if len(p) < 2 || p[0] != '/' || p[len(p)-1] == '/' {
		return false
	}
	if strings.Contains(p, "..") || strings.Contains(p, "//") {
		return false
	}
	for i := range len(p) {
		c := p[i]
		if c < 0x20 || c >= 0x7f {
			return false
		}
		switch c {
		case '%', '?', '#', '\\', ';':
			return false
		}
	}
	return true
}
