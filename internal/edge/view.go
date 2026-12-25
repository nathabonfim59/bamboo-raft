package edge

import (
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// The gate of the desktop and browser-only view hosts.
//
// Their URL is https://<host>/vnc.html?...#token=<ticket>: the ticket is an
// open ticket the API minted for that call (see package db), in the fragment,
// so it never reaches a log, a Referer or the sandbox. A browser opening the
// URL gets a small page of the edge. The page reads the fragment, removes it
// from the address bar, posts the ticket in a request body to [openPath], and
// reloads the same address without it. The edge accepts the ticket there only
// within [db.OpenTicketWindow] of its issue and only for the view it was
// issued for and its current epoch, and answers with the ticket as a host-only
// session cookie. The cookie admits every later request, WebSocket included,
// with no window, until the view's epoch moves or the person the ticket was
// issued to may no longer use the sandbox. An open request is checked again
// while it lasts (watch.go).
//
// The old form, a ?_token query, is refused on these hosts, so a stale link
// never ends in an open page without a gate.

const (
	// viewCookie carries the ticket after it was presented. The __Host- prefix
	// binds it to exactly one host name, so a desktop's cookie is never sent to
	// the browser host nor the reverse. It needs Secure, so an edge that serves
	// no TLS (development) uses viewCookiePlain instead: also host-only, but
	// without the prefix and without Secure, which browsers would not store.
	viewCookie      = "__Host-bbraft_view"
	viewCookiePlain = "bbraft_view"
	// openPath is where the bootstrap page presents the ticket. The edge
	// answers it itself; it is never relayed into a sandbox.
	openPath = "/__bbraft/open"
	// maxTicketBody bounds the body of an open request.
	maxTicketBody = 256
)

// The pages of the view gate.
const (
	pageOldLink = "This address uses an old link form that carries its access token in the query. " +
		"Request a new link."
	pageViewExpired = "This link has expired or was replaced. Request a new link."
)

// bootstrapScript runs on the bootstrap page. It touches the ticket only
// through the fragment, a request body and history.replaceState; it writes it
// nowhere else.
const bootstrapScript = `(function () {
  var note = document.getElementById("note");
  function fail(text) { note.textContent = text; }
  var found = /^#token=([A-Za-z0-9_-]{16,128})$/.exec(location.hash);
  if (!found) { fail("This link is incomplete. Request a new link."); return; }
  var ticket = found[1];
  history.replaceState(null, "", location.pathname + location.search);
  fetch("` + openPath + `", {
    method: "POST",
    credentials: "same-origin",
    cache: "no-store",
    referrerPolicy: "no-referrer",
    headers: { "Content-Type": "text/plain" },
    body: ticket
  }).then(function (response) {
    if (response.status === 204) { location.replace(location.pathname + location.search); }
    else { fail("This link has expired or was replaced. Request a new link."); }
  }).catch(function () { fail("Could not open the link. Try again."); });
})();`

// bootstrap returns the bootstrap page and the Content-Security-Policy that
// allows exactly its script.
var bootstrap = sync.OnceValues(func() (page, policy string) {
	sum := sha256.Sum256([]byte(bootstrapScript))
	policy = "default-src 'none'; script-src 'sha256-" + base64.StdEncoding.EncodeToString(sum[:]) +
		"'; connect-src 'self'; base-uri 'none'; form-action 'none'"
	page = "<!doctype html><html lang=\"en\"><head><meta charset=\"utf-8\">" +
		"<meta name=\"referrer\" content=\"no-referrer\"><title>Opening</title></head>" +
		"<body><p id=\"note\">Opening…</p><noscript>This page needs JavaScript.</noscript>" +
		"<script>" + bootstrapScript + "</script></body></html>\n"
	return page, policy
})

// secure reports whether the edge serves TLS, itself or through r: then the
// view cookie is Secure and its origins are https.
func (s *Server) secure(r *http.Request) bool { return s.getCertificate != nil || r.TLS != nil }

// viewCookieName is the name of the view cookie in the mode r arrives in.
func (s *Server) viewCookieName(r *http.Request) string {
	if s.secure(r) {
		return viewCookie
	}
	return viewCookiePlain
}

// viewScheme is the scheme of the origins of the view's own pages.
func (s *Server) viewScheme(r *http.Request) string {
	if s.secure(r) {
		return "https://"
	}
	return "http://"
}

// viewKindOf is the view a host kind serves.
func viewKindOf(kind routeKind) db.ViewKind {
	if kind == kindBrowser {
		return db.ViewBrowser
	}
	return db.ViewDesktop
}

// admitView reports whether r may reach the desktop or browser view route of
// host. When it may not, admitView has already answered. An admitted request
// comes with the watch that ends it once the ticket's person loses the view, or,
// on a public view, once the view is no longer public.
func (s *Server) admitView(w http.ResponseWriter, r *http.Request, host hostTarget, route db.EdgeRoute) (bool, watchSpec) {
	if route.Public {
		return true, s.publicWatch(host.kind, host.subdomain, host.routeKey())
	}
	if rest, _ := splitQueryToken(r.URL.RawQuery); rest != r.URL.RawQuery {
		writePage(w, http.StatusGone, pageOldLink)
		return false, watchSpec{}
	}
	if r.URL.Path == openPath {
		s.openView(w, r, host)
		return false, watchSpec{}
	}
	_, cookies := splitNamedCookie(r.Header.Values("Cookie"), s.viewCookieName(r))
	for _, value := range cookies {
		found, ok, err := s.ticketAdmits(r, host, value, false)
		if err != nil {
			writePage(w, http.StatusServiceUnavailable, pageUnavailable)
			return false, watchSpec{}
		}
		if ok {
			return s.admitOriginScheme(w, r, host.subdomain, s.viewScheme(r)), s.viewWatch(host.kind, found)
		}
	}
	if browserNavigation(r) {
		writeBootstrap(w, r)
		return false, watchSpec{}
	}
	writePage(w, http.StatusUnauthorized, pagePrivate)
	return false, watchSpec{}
}

// ticketAdmits reports whether ticket belongs to the view of host and to its
// current epoch, whether its person may still use the sandbox (the store
// answers an unknown ticket otherwise) and, when opening, whether it was issued
// no more than the window ago. A store failure other than an unknown ticket is
// returned.
func (s *Server) ticketAdmits(r *http.Request, host hostTarget, ticket string, opening bool) (db.OpenTicket, bool, error) {
	sum := sha256.Sum256([]byte(ticket))
	found, err := s.routes.EdgeOpenTicket(r.Context(), host.subdomain, sum[:])
	switch {
	case errors.Is(err, db.ErrNotFound):
		return db.OpenTicket{}, false, nil
	case err != nil:
		if r.Context().Err() == nil {
			// Not the error: database errors can carry connection details.
			s.logger.Warn("edge: ticket lookup failed", "host", r.Host)
		}
		return db.OpenTicket{}, false, err
	}
	if found.Kind != viewKindOf(host.kind) || !found.Current {
		return db.OpenTicket{}, false, nil
	}
	if opening && s.now().Sub(found.IssuedAt) > db.OpenTicketWindow {
		return db.OpenTicket{}, false, nil
	}
	return found, true, nil
}

// openView answers the request of the bootstrap page: it exchanges a ticket
// for the session cookie. Nothing of it reaches the sandbox.
func (s *Server) openView(w http.ResponseWriter, r *http.Request, host hostTarget) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writePage(w, http.StatusMethodNotAllowed, "Method not allowed.")
		return
	}
	if !s.admitOriginScheme(w, r, host.subdomain, s.viewScheme(r)) {
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxTicketBody+1))
	ticket := strings.TrimSpace(string(body))
	if err != nil || len(body) > maxTicketBody || ticket == "" {
		writePage(w, http.StatusUnauthorized, pageViewExpired)
		return
	}
	_, ok, err := s.ticketAdmits(r, host, ticket, true)
	switch {
	case err != nil:
		writePage(w, http.StatusServiceUnavailable, pageUnavailable)
	case !ok:
		writePage(w, http.StatusUnauthorized, pageViewExpired)
	default:
		h := w.Header()
		cookie := s.viewCookieName(r) + "=" + ticket + "; HttpOnly; SameSite=Strict; Path=/"
		if s.secure(r) {
			cookie += "; Secure"
		}
		h.Set("Set-Cookie", cookie)
		h.Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusNoContent)
	}
}

// writeBootstrap writes the page that presents the fragment's ticket.
func writeBootstrap(w http.ResponseWriter, r *http.Request) {
	page, policy := bootstrap()
	h := w.Header()
	h.Set("Content-Type", "text/html; charset=utf-8")
	h.Set("Cache-Control", "no-store")
	h.Set("Referrer-Policy", "no-referrer")
	h.Set("Content-Security-Policy", policy)
	h.Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = io.WriteString(w, page)
	}
}
