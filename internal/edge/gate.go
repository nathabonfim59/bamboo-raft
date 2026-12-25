package edge

import (
	"crypto/sha256"
	"crypto/subtle"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

const (
	// tokenParam is the query parameter of an access link.
	tokenParam = "_token"
	// tokenCookie keeps the token after the access link was opened. The
	// __Host- prefix makes browsers bind it to exactly one host name.
	tokenCookie = "__Host-bbraft_token"
	// defaultURLPort is the port an https origin has when it names none.
	defaultURLPort = 443
)

// admit reports whether r may reach a route of subdomain: it carries the
// route's token in the query (an access link) or in the cookie. When it may not,
// admit has already answered: with 401, or with 403 for another site's page.
//
// A browser navigating to an access link is not admitted either, but redirected
// to the same address without the token, which moves into the cookie. That
// keeps the token out of the address bar, and the cookie admits the page's own
// requests, which do not carry it. Every other client is admitted as it asks:
// a script such as curl would need a cookie jar to follow the redirect, a
// redirected POST loses its body, and WebSocket clients follow no redirects.
func (s *Server) admit(w http.ResponseWriter, r *http.Request, host hostTarget, route db.EdgeRoute) (bool, watchSpec) {
	if route.Public {
		return true, s.publicWatch(kindPort, host.subdomain, host.port)
	}
	valid := func(token string) bool { return tokenMatches(token, route.TokenSHA256) }
	rest, fromQuery := splitQueryToken(r.URL.RawQuery)
	if i := slices.IndexFunc(fromQuery, valid); i >= 0 {
		if browserNavigation(r) {
			redirectWithCookie(w, r, rest, fromQuery[i])
			return false, watchSpec{}
		}
		return s.admitOrigin(w, r, host.subdomain), s.portWatch(host.subdomain, host.port, fromQuery[i])
	}
	_, fromCookie := splitCookieToken(r.Header.Values("Cookie"))
	if i := slices.IndexFunc(fromCookie, valid); i >= 0 {
		return s.admitOrigin(w, r, host.subdomain), s.portWatch(host.subdomain, host.port, fromCookie[i])
	}
	writePage(w, http.StatusUnauthorized, pagePrivate)
	return false, watchSpec{}
}

// browserNavigation reports whether r is a browser loading an address as a
// page: a GET or HEAD that says so in Sec-Fetch-Mode or, from a browser that
// does not send that header, that accepts HTML.
func browserNavigation(r *http.Request) bool {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		return false
	}
	if modes := r.Header.Values("Sec-Fetch-Mode"); len(modes) > 0 {
		return modes[0] == "navigate"
	}
	return slices.ContainsFunc(r.Header.Values("Accept"), func(accept string) bool {
		return strings.Contains(accept, "text/html")
	})
}

// admitOrigin reports whether the page that made r, if any, may use the access
// r carries, and answers 403 when it may not. A browser attaches the cookie
// whichever page made the request, so upgrades and writes must come from the
// sandbox's own pages, by token or by cookie alike.
func (s *Server) admitOrigin(w http.ResponseWriter, r *http.Request, subdomain string) bool {
	return s.admitOriginScheme(w, r, subdomain, "https://")
}

// admitOriginScheme is admitOrigin for origins that start with scheme.
func (s *Server) admitOriginScheme(w http.ResponseWriter, r *http.Request, subdomain, scheme string) bool {
	if needsOwnOrigin(r) && !s.ownOrigins(r.Header.Values("Origin"), subdomain, scheme) {
		writePage(w, http.StatusForbidden, pageCrossSite)
		return false
	}
	return true
}

// needsOwnOrigin reports whether another site could act through r: it upgrades
// the connection (a WebSocket, which browsers let any page open), or its method
// is not one that only reads.
func needsOwnOrigin(r *http.Request) bool {
	if len(r.Header.Values("Upgrade")) > 0 {
		return true
	}
	switch r.Method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		return false
	default:
		return true
	}
}

// ownOrigins reports whether every Origin header names the sandbox of
// subdomain. No header at all passes: browsers always send one with the
// requests checked here, so the client is not a browser.
func (s *Server) ownOrigins(origins []string, subdomain, scheme string) bool {
	for _, origin := range origins {
		if !s.ownOrigin(origin, subdomain, scheme) {
			return false
		}
	}
	return true
}

// ownOrigin reports whether origin is https://<name>[:URL port] with <name>
// one of the hosted names of subdomain: any of its ports, its desktop or its
// browser view. The
// name is parsed rather than prefix matched, because another sandbox may be
// called <subdomain>-something. "null" is not an origin of any sandbox.
func (s *Server) ownOrigin(origin, subdomain, scheme string) bool {
	name, ok := strings.CutPrefix(origin, scheme)
	if !ok {
		return false
	}
	port := defaultURLPort
	if before, after, found := strings.CutLast(name, ":"); found {
		n, err := strconv.Atoi(after)
		if err != nil || !allDigits(after) {
			return false
		}
		name, port = before, n
	}
	if port != s.urlPort || strings.Contains(name, ":") {
		return false
	}
	host := s.parseHost(name)
	return (host.kind == kindPort || host.kind == kindDesktop || host.kind == kindBrowser) && host.subdomain == subdomain
}

// tokenMatches compares a presented token with the stored hash in constant
// time. A route without a hash matches nothing.
func tokenMatches(token string, hash []byte) bool {
	sum := sha256.Sum256([]byte(token))
	return subtle.ConstantTimeCompare(sum[:], hash) == 1
}

// redirectWithCookie sends the client to the address it asked for, without the
// token, and stores the token in a cookie.
func redirectWithCookie(w http.ResponseWriter, r *http.Request, query, token string) {
	path := r.URL.EscapedPath()
	if !strings.HasPrefix(path, "/") {
		path = "/"
	}
	// Absolute, so that a path starting with // cannot send the client to
	// another host.
	location := "https://" + r.Host + path
	if query != "" {
		location += "?" + query
	}
	h := w.Header()
	h.Set("Set-Cookie", tokenCookie+"="+token+"; Secure; HttpOnly; SameSite=Lax; Path=/")
	h.Set("Location", location)
	h.Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusFound)
}

// splitQueryToken separates the token parameters from a raw query. The other
// parameters keep their order and encoding.
func splitQueryToken(raw string) (rest string, tokens []string) {
	if raw == "" {
		return "", nil
	}
	var kept []string
	for param := range strings.SplitSeq(raw, "&") {
		found := false
		// Some servers also separate parameters with a semicolon, so a token
		// behind one must not slip through.
		for part := range strings.SplitSeq(param, ";") {
			name, value, _ := strings.Cut(part, "=")
			if decoded, err := url.QueryUnescape(name); err != nil || decoded != tokenParam {
				continue
			}
			found = true
			if decoded, err := url.QueryUnescape(value); err == nil {
				tokens = append(tokens, decoded)
			}
		}
		if !found {
			kept = append(kept, param)
		}
	}
	return strings.Join(kept, "&"), tokens
}

// splitCookieToken separates the token cookie from the Cookie header lines.
// The other cookies are kept as they were sent.
func splitCookieToken(lines []string) (rest, tokens []string) {
	return splitNamedCookie(lines, tokenCookie)
}

// splitNamedCookie separates the cookie called name from the Cookie header
// lines. The other cookies are kept as they were sent.
func splitNamedCookie(lines []string, name string) (rest, values []string) {
	for _, line := range lines {
		var kept []string
		for pair := range strings.SplitSeq(line, ";") {
			pair = strings.Trim(pair, " \t")
			if pair == "" {
				continue
			}
			pairName, value, _ := strings.Cut(pair, "=")
			if strings.Trim(pairName, " \t") == name {
				values = append(values, strings.Trim(value, ` "`))
				continue
			}
			kept = append(kept, pair)
		}
		if len(kept) > 0 {
			rest = append(rest, strings.Join(kept, "; "))
		}
	}
	return rest, values
}
