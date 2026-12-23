package edge

// Tests of the gate of the desktop and browser-only view hosts: the open
// ticket, its 10-minute window, the session cookie, the refusal of the old
// _token query form and the bootstrap page.

import (
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

const (
	viewDesktopHost = "my-app-desktop." + testDomain
	viewBrowserHost = "my-app-browser." + testDomain
	viewOtherTicket = "ZYXWVUTSRQPONMLKJIHGFEDCBA9876543210zyxwvut"
)

// viewHarness is an edge with a private desktop and a private browser view of
// sandbox bx_a, and a ticket for each, issued now.
func viewHarness(t *testing.T, adjust func(*Options)) (*harness, *upstream) {
	t.Helper()
	h := newHarness(t, adjust)
	h.store.set("my-app", desktopRouteKey, privateRoute("bx_a"))
	h.store.set("my-app", browserRouteKey, privateRoute("bx_a"))
	h.store.issue("my-app", testTicket, db.OpenTicket{Kind: db.ViewDesktop, IssuedAt: h.clock.Now(), Current: true})
	h.store.issue("my-app", viewOtherTicket, db.OpenTicket{Kind: db.ViewBrowser, IssuedAt: h.clock.Now(), Current: true})
	return h, h.serve("bx_a")
}

// TestViewTicketOpensOnlyItsHost: a ticket opens the view it was issued for
// and no other, by the open endpoint and as a cookie alike.
func TestViewTicketOpensOnlyItsHost(t *testing.T) {
	h, up := viewHarness(t, nil)
	for _, tt := range []struct {
		name         string
		host, ticket string
		status       int
	}{
		{"desktop ticket on the desktop", viewDesktopHost, testTicket, http.StatusNoContent},
		{"browser ticket on the browser", viewBrowserHost, viewOtherTicket, http.StatusNoContent},
		{"desktop ticket on the browser", viewBrowserHost, testTicket, http.StatusUnauthorized},
		{"browser ticket on the desktop", viewDesktopHost, viewOtherTicket, http.StatusUnauthorized},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got := h.open(tt.host, tt.ticket, "")
			if got.status != tt.status {
				t.Errorf("open: status = %d, want %d", got.status, tt.status)
			}
			if (got.header.Get("Set-Cookie") != "") != (tt.status == http.StatusNoContent) {
				t.Errorf("open: Set-Cookie = %q", got.header.Get("Set-Cookie"))
			}
			cookie := http.Header{"Cookie": {viewCookiePlain + "=" + tt.ticket}}
			wantStatus := http.StatusOK
			if tt.status != http.StatusNoContent {
				wantStatus = http.StatusUnauthorized
			}
			if got := h.get(tt.host, "/vnc.html?vnc=1", cookie); got.status != wantStatus {
				t.Errorf("cookie: status = %d, want %d", got.status, wantStatus)
			}
		})
	}
	// Each host reached its own screen.
	want := []dialCall{
		{"node-a", "bx_a", DesktopPort, true},
		{"node-a", "bx_a", BrowserPort, true},
	}
	if calls := h.dialer.dialed(); !slices.Equal(calls, want) {
		t.Errorf("dialed %+v, want %+v", calls, want)
	}
	if n := len(up.requests()); n != 2 {
		t.Errorf("the sandbox received %d requests, want 2", n)
	}
}

// TestViewTicketOfAnotherSandbox: a ticket is looked up on the sandbox of the
// host it is presented to.
func TestViewTicketOfAnotherSandbox(t *testing.T) {
	h, _ := viewHarness(t, nil)
	h.store.set("other-app", desktopRouteKey, privateRoute("bx_b"))
	if got := h.open("other-app-desktop."+testDomain, testTicket, ""); got.status != http.StatusUnauthorized {
		t.Errorf("status = %d, want 401", got.status)
	}
}

// TestViewOpenWindow: a ticket opens the view only within ten minutes of its
// issue, and the session it started goes on past that.
func TestViewOpenWindow(t *testing.T) {
	h, _ := viewHarness(t, nil)
	h.clock.Advance(db.OpenTicketWindow - time.Second)
	opened := h.open(viewDesktopHost, testTicket, "")
	if opened.status != http.StatusNoContent {
		t.Fatalf("just inside the window: status = %d, want 204", opened.status)
	}
	cookie, _, _ := strings.Cut(opened.header.Get("Set-Cookie"), ";")

	h.clock.Advance(2 * time.Second)
	if got := h.open(viewDesktopHost, testTicket, ""); got.status != http.StatusUnauthorized || got.header.Get("Set-Cookie") != "" {
		t.Errorf("just outside the window: status = %d, Set-Cookie = %q, want 401 without a cookie", got.status, got.header.Get("Set-Cookie"))
	}
	h.clock.Advance(48 * time.Hour)
	if got := h.get(viewDesktopHost, "/websockify", http.Header{"Cookie": {cookie}}); got.status != http.StatusOK {
		t.Errorf("the open session two days later: status = %d, want 200", got.status)
	}
}

// TestViewEpochEndsSessions: a ticket of a view whose epoch moved opens
// nothing, and ends the sessions it started.
func TestViewEpochEndsSessions(t *testing.T) {
	h, _ := viewHarness(t, nil)
	opened := h.open(viewDesktopHost, testTicket, "")
	cookie, _, _ := strings.Cut(opened.header.Get("Set-Cookie"), ";")
	h.store.issue("my-app", testTicket, db.OpenTicket{Kind: db.ViewDesktop, IssuedAt: h.clock.Now(), Current: false})
	if got := h.get(viewDesktopHost, "/", http.Header{"Cookie": {cookie}}); got.status != http.StatusUnauthorized {
		t.Errorf("session after the epoch moved: status = %d, want 401", got.status)
	}
	if got := h.open(viewDesktopHost, testTicket, ""); got.status != http.StatusUnauthorized {
		t.Errorf("open after the epoch moved: status = %d, want 401", got.status)
	}
}

// TestViewOldTokenQuery: the old ?_token form is refused with an error page on
// both view hosts, whatever else the request carries, and never proxied.
func TestViewOldTokenQuery(t *testing.T) {
	h, up := viewHarness(t, nil)
	for _, host := range []string{viewDesktopHost, viewBrowserHost} {
		for _, tt := range []struct {
			name   string
			target string
			header http.Header
		}{
			{"navigation", "/vnc.html?autoconnect=1&resize=remote&_token=" + testToken, navigation()},
			{"plain request", "/vnc.html" + testLink, nil},
			{"empty value", "/vnc.html?_token=", nil},
			{"semicolon form", "/vnc.html?a=1;_token=" + testToken, nil},
			{"with a valid cookie", "/vnc.html" + testLink, http.Header{"Cookie": {testViewCookiePlain}}},
		} {
			t.Run(strings.SplitN(host, ".", 2)[0]+" "+tt.name, func(t *testing.T) {
				got := h.get(host, tt.target, tt.header)
				if got.status != http.StatusGone || got.body != pageOldLink+"\n" {
					t.Fatalf("status = %d, body = %q, want 410 with the old link page", got.status, got.body)
				}
				if got.header.Get("Set-Cookie") != "" || got.header.Get("Location") != "" {
					t.Errorf("headers = %v, want no cookie and no redirect", got.header)
				}
			})
		}
	}
	if n := len(up.requests()); n != 0 {
		t.Errorf("the sandbox received %d requests, want 0", n)
	}
	// Hosted ports keep the query form.
	h.store.set("my-app", 3000, privateRoute("bx_a"))
	if got := h.get(testHost, "/"+testLink, navigation()); got.status != http.StatusFound {
		t.Errorf("hosted port: status = %d, want 302", got.status)
	}
}

// TestViewBootstrapPage: a browser without the cookie gets the same static
// page whatever it sent, which carries no ticket and allows only its own
// script.
func TestViewBootstrapPage(t *testing.T) {
	h, up := viewHarness(t, nil)
	first := h.get(viewDesktopHost, "/vnc.html?autoconnect=1&resize=remote", navigation())
	other := navigation()
	other.Set("Referer", "https://example.com/?x="+testTicket)
	other.Set("Cookie", viewCookiePlain+"="+testTicket+"x; a=b")
	second := h.get(viewDesktopHost, "/other/path", other)
	if first.status != http.StatusOK || second.status != http.StatusOK {
		t.Fatalf("status = %d and %d, want 200", first.status, second.status)
	}
	if first.body != second.body {
		t.Error("the page depends on the request")
	}
	if strings.Contains(first.body, testTicket) {
		t.Error("the page holds a ticket")
	}
	header := first.header
	if header.Get("Referrer-Policy") != "no-referrer" || header.Get("Cache-Control") != "no-store" ||
		!strings.HasPrefix(header.Get("Content-Type"), "text/html") {
		t.Errorf("headers = %v", header)
	}
	sum := sha256.Sum256([]byte(bootstrapScript))
	wantHash := "'sha256-" + base64.StdEncoding.EncodeToString(sum[:]) + "'"
	policy := header.Get("Content-Security-Policy")
	if !strings.Contains(policy, "script-src "+wantHash) || strings.Contains(policy, "unsafe") || !strings.Contains(policy, "default-src 'none'") {
		t.Errorf("Content-Security-Policy = %q, want only the page's own script (%s)", policy, wantHash)
	}
	if !strings.Contains(first.body, "<script>"+bootstrapScript+"</script>") {
		t.Error("the page does not carry the hashed script")
	}
	// The script moves the ticket from the fragment into a request body and
	// out of the address bar; it puts it in no URL.
	for _, want := range []string{"history.replaceState", "body: ticket", `method: "POST"`, `referrerPolicy: "no-referrer"`} {
		if !strings.Contains(bootstrapScript, want) {
			t.Errorf("the script lacks %q", want)
		}
	}
	for _, bad := range []string{"+ ticket", "ticket +", "?token", "localStorage", "document.cookie", "sessionStorage"} {
		if strings.Contains(bootstrapScript, bad) {
			t.Errorf("the script holds %q", bad)
		}
	}
	// A request that is not a navigation gets no page.
	if got := h.get(viewDesktopHost, "/vnc.html", nil); got.status != http.StatusUnauthorized {
		t.Errorf("non-navigation: status = %d, want 401", got.status)
	}
	if n := len(up.requests()); n != 0 {
		t.Errorf("the sandbox received %d requests, want 0", n)
	}
}

// TestViewNeverLogsTicket: neither a ticket, the old token nor a cookie value
// reaches the access log, the error pages or the sandbox.
func TestViewNeverLogsTicket(t *testing.T) {
	h, up := viewHarness(t, nil)
	opened := h.open(viewDesktopHost, testTicket, "")
	cookie, _, _ := strings.Cut(opened.header.Get("Set-Cookie"), ";")
	h.get(viewDesktopHost, "/vnc.html?a=1&_token="+testToken, http.Header{"Cookie": {cookie}})
	h.open(viewDesktopHost, viewOtherTicket, "")
	h.store.fail(errors.New("database says " + testTicket))
	failed := h.open(viewDesktopHost, testTicket, "")
	h.store.fail(nil)
	if failed.status != http.StatusServiceUnavailable || failed.header.Get("Set-Cookie") != "" {
		t.Errorf("a lookup failure: status = %d, Set-Cookie = %q, want 503 without a cookie", failed.status, failed.header.Get("Set-Cookie"))
	}
	h.get(viewDesktopHost, "/websockify", http.Header{"Cookie": {cookie, "other=1"}})
	for _, secret := range []string{testTicket, viewOtherTicket, testToken} {
		if strings.Contains(h.logs.String(), secret) {
			t.Errorf("the log carries %q", secret)
		}
		for _, got := range up.requests() {
			if strings.Contains(got.query+got.path+strings.Join(got.header.Values("Cookie"), ";"), secret) {
				t.Errorf("the sandbox saw %q", secret)
			}
		}
	}
	for _, got := range up.requests() {
		if strings.Contains(strings.Join(got.header.Values("Cookie"), ";"), viewCookiePlain) {
			t.Errorf("the sandbox saw the view cookie: %v", got.header.Values("Cookie"))
		}
	}
	if cookies := up.requests(); len(cookies) == 0 || !slices.Contains(cookies[len(cookies)-1].header.Values("Cookie"), "other=1") {
		t.Error("a cookie of the sandbox's own did not reach it")
	}
}

// cookieAttributes splits a Set-Cookie line into its name=value pair and its
// lowercase attributes.
func cookieAttributes(line string) (pair string, attrs []string) {
	parts := strings.Split(line, ";")
	for _, part := range parts[1:] {
		attrs = append(attrs, strings.ToLower(strings.TrimSpace(part)))
	}
	return strings.TrimSpace(parts[0]), attrs
}

// TestViewCookieAttributes: the cookie is HttpOnly, SameSite=Strict, host-only
// and a session cookie; with TLS it is Secure and __Host- prefixed, without it
// it is neither, so a browser stores it.
func TestViewCookieAttributes(t *testing.T) {
	for _, tt := range []struct {
		name       string
		adjust     func(*Options)
		wantName   string
		wantSecure bool
	}{
		{"tls", withTLS, viewCookie, true},
		{"plain", nil, viewCookiePlain, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h, _ := viewHarness(t, tt.adjust)
			got := h.open(viewDesktopHost, testTicket, "")
			if got.status != http.StatusNoContent {
				t.Fatalf("status = %d, want 204", got.status)
			}
			lines := got.header.Values("Set-Cookie")
			if len(lines) != 1 {
				t.Fatalf("Set-Cookie = %v, want one cookie", lines)
			}
			pair, attrs := cookieAttributes(lines[0])
			if pair != tt.wantName+"="+testTicket {
				t.Errorf("cookie = %q, want %s=<ticket>", pair, tt.wantName)
			}
			for _, want := range []string{"httponly", "samesite=strict", "path=/"} {
				if !slices.Contains(attrs, want) {
					t.Errorf("attributes %v lack %q", attrs, want)
				}
			}
			if slices.Contains(attrs, "secure") != tt.wantSecure {
				t.Errorf("attributes %v: Secure = %v, want %v", attrs, !tt.wantSecure, tt.wantSecure)
			}
			for _, attr := range attrs {
				for _, banned := range []string{"domain", "max-age", "expires"} {
					if strings.HasPrefix(attr, banned) {
						t.Errorf("attributes %v hold %q: the cookie must be host-only and last for the session", attrs, banned)
					}
				}
			}
			if got.header.Get("Cache-Control") != "no-store" || strings.Contains(got.body, testTicket) {
				t.Errorf("headers = %v, body = %q", got.header, got.body)
			}
			// Only the cookie of its own mode admits.
			wrong := viewCookie
			if tt.wantName == viewCookie {
				wrong = viewCookiePlain
			}
			if got := h.get(viewDesktopHost, "/", http.Header{"Cookie": {wrong + "=" + testTicket}}); got.status != http.StatusUnauthorized {
				t.Errorf("the other mode's cookie: status = %d, want 401", got.status)
			}
			if got := h.get(viewDesktopHost, "/", http.Header{"Cookie": {tt.wantName + "=" + testTicket}}); got.status != http.StatusOK {
				t.Errorf("the cookie: status = %d, want 200", got.status)
			}
		})
	}
}

// TestViewOpenRefusals: what the open endpoint refuses.
func TestViewOpenRefusals(t *testing.T) {
	h, up := viewHarness(t, nil)
	for _, tt := range []struct {
		name   string
		ticket string
		origin string
		status int
	}{
		{"unknown ticket", viewOtherTicket + "x", "", http.StatusUnauthorized},
		{"empty body", "", "", http.StatusUnauthorized},
		{"oversized body", strings.Repeat("a", maxTicketBody+1), "", http.StatusUnauthorized},
		{"another site's page", testTicket, "https://www.example.com", http.StatusForbidden},
		{"null origin", testTicket, "null", http.StatusForbidden},
		{"another sandbox's page", testTicket, "http://other-app-3000." + testDomain, http.StatusForbidden},
		{"https page on a plain edge", testTicket, "https://" + viewDesktopHost, http.StatusForbidden},
		{"its own page", testTicket, "http://" + viewDesktopHost, http.StatusNoContent},
		{"the browser view's page", testTicket, "http://" + viewBrowserHost, http.StatusNoContent},
		{"another port's page", testTicket, "http://my-app-3000." + testDomain, http.StatusNoContent},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got := h.open(viewDesktopHost, tt.ticket, tt.origin)
			if got.status != tt.status {
				t.Errorf("status = %d, want %d", got.status, tt.status)
			}
			if tt.status != http.StatusNoContent && got.header.Get("Set-Cookie") != "" {
				t.Errorf("a refusal set a cookie: %v", got.header)
			}
			if strings.Contains(got.body, tt.ticket) && tt.ticket != "" {
				t.Error("the answer echoes the ticket")
			}
		})
	}
	// Only POST opens, and nothing is relayed to the sandbox.
	if got := h.get(viewDesktopHost, openPath, nil); got.status != http.StatusMethodNotAllowed || got.header.Get("Allow") != "POST" {
		t.Errorf("GET open: status = %d, headers = %v, want 405 with Allow: POST", got.status, got.header)
	}
	if n := len(up.requests()); n != 0 {
		t.Errorf("the sandbox received %d requests, want 0", n)
	}
}

// TestViewTLSOrigins: with TLS the view's own pages are https.
func TestViewTLSOrigins(t *testing.T) {
	h, _ := viewHarness(t, withTLS)
	if got := h.open(viewDesktopHost, testTicket, "https://"+viewDesktopHost); got.status != http.StatusNoContent {
		t.Errorf("https page: status = %d, want 204", got.status)
	}
	if got := h.open(viewDesktopHost, testTicket, "http://"+viewDesktopHost); got.status != http.StatusForbidden {
		t.Errorf("http page: status = %d, want 403", got.status)
	}
}

// TestViewPublic: a public view needs no ticket.
func TestViewPublic(t *testing.T) {
	h := newHarness(t, nil)
	h.store.set("my-app", browserRouteKey, publicRoute("bx_a"))
	h.serve("bx_a")
	if got := h.get(viewBrowserHost, "/vnc.html", nil); got.status != http.StatusOK {
		t.Errorf("status = %d, want 200", got.status)
	}
	if want := []dialCall{{"node-a", "bx_a", BrowserPort, true}}; !slices.Equal(h.dialer.dialed(), want) {
		t.Errorf("dialed %+v, want %+v", h.dialer.dialed(), want)
	}
}
