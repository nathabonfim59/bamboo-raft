package edge

import (
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// TestCrossSiteRequests checks who may use a private port's cookie: for
// upgrades and writes, only pages of the same sandbox and clients that are not
// browsers.
func TestCrossSiteRequests(t *testing.T) {
	const (
		own         = "my-app-3000." + testDomain
		ownDesktop  = "my-app-desktop." + testDomain
		public      = "my-app-8000." + testDomain
		otherPublic = "https://other-app-3000." + testDomain
	)
	h := newHarness(t, func(o *Options) {
		withTLS(o)
		o.APIHost, o.APIUpstream = "api."+testDomain, "127.0.0.1:1"
	})
	h.store.set("my-app", 3000, privateRoute("bx_a"))
	h.store.set("my-app", desktopRouteKey, privateRoute("bx_a"))
	h.store.issue("my-app", testTicket, db.OpenTicket{Kind: db.ViewDesktop, IssuedAt: h.clock.Now(), Current: true})
	h.store.set("my-app", 8000, publicRoute("bx_a"))
	up := h.serve("bx_a")

	websocket := http.Header{"Connection": {"Upgrade"}, "Upgrade": {"websocket"}}
	tests := []struct {
		name    string
		method  string
		host    string
		upgrade bool
		origins []string // nil sends no Origin header
		status  int
	}{
		// Writes from the sandbox's own pages, and from non-browsers.
		{"no Origin", "POST", own, false, nil, 200},
		{"same name", "POST", own, false, []string{"https://" + own}, 200},
		{"another port of the sandbox", "POST", own, false, []string{"https://my-app-5173." + testDomain}, 200},
		{"the sandbox's desktop", "POST", own, false, []string{"https://" + ownDesktop}, 200},
		{"mixed case", "POST", own, false, []string{"https://My-App-5173.On.Example.Test"}, 200},
		{"explicit default port", "POST", own, false, []string{"https://" + own + ":443"}, 200},

		// Everyone else.
		{"another sandbox", "POST", own, false, []string{otherPublic}, 403},
		{"a sandbox whose name starts the same", "POST", own, false, []string{"https://my-app-x-3000." + testDomain}, 403},
		{"a sandbox whose name is a prefix", "POST", own, false, []string{"https://my-3000." + testDomain}, 403},
		{"null", "POST", own, false, []string{"null"}, 403},
		{"empty", "POST", own, false, []string{""}, 403},
		{"another site", "POST", own, false, []string{"https://www.example.com"}, 403},
		{"the bare domain", "POST", own, false, []string{"https://" + testDomain}, 403},
		{"the API host", "POST", own, false, []string{"https://api." + testDomain}, 403},
		{"no hosted name", "POST", own, false, []string{"https://my-app." + testDomain}, 403},
		{"plain HTTP", "POST", own, false, []string{"http://" + own}, 403},
		{"no scheme", "POST", own, false, []string{own}, 403},
		{"another URL port", "POST", own, false, []string{"https://" + own + ":8443"}, 403},
		{"two ports", "POST", own, false, []string{"https://" + own + ":1:443"}, 403},
		{"trailing path", "POST", own, false, []string{"https://" + own + "/"}, 403},
		{"our name as a suffix", "POST", own, false, []string{"https://" + own + ".example.com"}, 403},
		{"our name as user info", "POST", own, false, []string{"https://" + own + "@www.example.com"}, 403},
		{"a good and a bad Origin", "POST", own, false, []string{"https://" + own, otherPublic}, 403},

		// Which requests are checked.
		{"PUT", "PUT", own, false, []string{otherPublic}, 403},
		{"PATCH", "PATCH", own, false, []string{otherPublic}, 403},
		{"DELETE", "DELETE", own, false, []string{otherPublic}, 403},
		{"unusual method", "PROPFIND", own, false, []string{otherPublic}, 403},
		{"GET reads", "GET", own, false, []string{otherPublic}, 200},
		{"HEAD reads", "HEAD", own, false, []string{otherPublic}, 200},
		{"OPTIONS reads", "OPTIONS", own, false, []string{otherPublic}, 200},

		// WebSockets are GET requests that any page may open.
		{"websocket from another sandbox", "GET", own, true, []string{otherPublic}, 403},
		{"desktop websocket from another sandbox", "GET", ownDesktop, true, []string{otherPublic}, 403},
		{"desktop websocket from null", "GET", ownDesktop, true, []string{"null"}, 403},
		{"desktop websocket from the desktop", "GET", ownDesktop, true, []string{"https://" + ownDesktop}, 200},
		{"websocket from another port of the sandbox", "GET", own, true, []string{"https://my-app-5173." + testDomain}, 200},
		{"websocket without Origin", "GET", own, true, nil, 200},

		// A public port has no cookie to abuse.
		{"public write", "POST", public, false, []string{otherPublic}, 200},
		{"public websocket", "GET", public, true, []string{"null"}, 200},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := len(up.requests())
			// Both cookies: each host takes its own and ignores the other.
			cookies := testCookie + "; " + testViewCookie
			header := http.Header{"Cookie": {cookies}}
			if tt.upgrade {
				header = websocket.Clone()
				header.Set("Cookie", cookies)
			}
			if tt.origins != nil {
				header["Origin"] = tt.origins
			}
			got := h.request(tt.method, tt.host, "/", header)
			if got.status != tt.status {
				t.Fatalf("status = %d, want %d", got.status, tt.status)
			}
			reached := len(up.requests()) - before
			if tt.status == http.StatusOK {
				if reached != 1 {
					t.Errorf("the sandbox received %d requests, want 1", reached)
				}
				return
			}
			if reached != 0 {
				t.Error("a refused request reached the sandbox")
			}
			if got.body != pageCrossSite+"\n" || got.header.Get("Cache-Control") != "no-store" {
				t.Errorf("body = %q, headers = %v", got.body, got.header)
			}
		})
	}

	t.Run("without a cookie it is still 401", func(t *testing.T) {
		got := h.request("POST", own, "/", http.Header{"Origin": {otherPublic}})
		if got.status != http.StatusUnauthorized {
			t.Errorf("status = %d, want 401", got.status)
		}
	})
	t.Run("an access link does not lift the rule", func(t *testing.T) {
		got := h.request("POST", own, "/"+testLink, http.Header{"Origin": {otherPublic}, "Cookie": {testCookie}})
		if got.status != http.StatusForbidden {
			t.Errorf("status = %d, want 403", got.status)
		}
	})
}

// TestOpenThenCrossSite follows a browser: opening a view with its ticket
// gives the cookie whatever page the opening came from, and every later request
// made with that cookie is held to the Origin rule.
func TestOpenThenCrossSite(t *testing.T) {
	const (
		desktop = "my-app-desktop." + testDomain
		foreign = "https://other-app-3000." + testDomain
	)
	h := newHarness(t, withTLS)
	h.store.set("my-app", desktopRouteKey, privateRoute("bx_a"))
	h.store.issue("my-app", testTicket, db.OpenTicket{Kind: db.ViewDesktop, IssuedAt: h.clock.Now(), Current: true})
	up := h.serve("bx_a")

	// Presenting the ticket from another sandbox's page is refused, and
	// nothing is proxied.
	if got := h.open(desktop, testTicket, foreign); got.status != http.StatusForbidden || got.header.Get("Set-Cookie") != "" {
		t.Fatalf("open from another sandbox: status = %d, headers = %v, want 403 without a cookie", got.status, got.header)
	}
	opened := h.open(desktop, testTicket, "https://"+desktop)
	if opened.status != http.StatusNoContent || opened.header.Get("Set-Cookie") == "" {
		t.Fatalf("open: status = %d, headers = %v, want 204 with the cookie", opened.status, opened.header)
	}
	if n := len(up.requests()); n != 0 {
		t.Fatalf("opening reached the sandbox %d times", n)
	}
	cookie, _, _ := strings.Cut(opened.header.Get("Set-Cookie"), ";")

	steps := []struct {
		name    string
		method  string
		upgrade bool
		origin  string
		status  int
	}{
		{"upgrade from another sandbox", "GET", true, foreign, 403},
		{"upgrade from a null origin", "GET", true, "null", 403},
		{"write from another sandbox", "POST", false, foreign, 403},
		{"write from a null origin", "POST", false, "null", 403},
		{"upgrade from the desktop page", "GET", true, "https://" + desktop, 200},
		{"upgrade from another port of the sandbox", "GET", true, "https://my-app-3000." + testDomain, 200},
		{"write from the desktop page", "POST", false, "https://" + desktop, 200},
	}
	for _, step := range steps {
		header := http.Header{"Cookie": {cookie}, "Origin": {step.origin}}
		if step.upgrade {
			header.Set("Connection", "Upgrade")
			header.Set("Upgrade", "websocket")
		}
		before := len(up.requests())
		if got := h.request(step.method, desktop, "/websockify", header); got.status != step.status {
			t.Errorf("%s: status = %d, want %d", step.name, got.status, step.status)
		}
		if reached := len(up.requests()) > before; reached != (step.status == 200) {
			t.Errorf("%s: reached the sandbox = %v", step.name, reached)
		}
	}
}

// TestCrossSiteRequestsURLPort checks that own origins carry the configured
// URL port.
func TestCrossSiteRequestsURLPort(t *testing.T) {
	h := newHarness(t, func(o *Options) { o.URLPort = 8443 })
	h.store.set("my-app", 3000, privateRoute("bx_a"))
	h.serve("bx_a")
	for origin, want := range map[string]int{
		"https://" + testHost + ":8443":                  200,
		"https://my-app-desktop." + testDomain + ":8443": 200,
		"https://" + testHost:                            403,
		"https://" + testHost + ":443":                   403,
		"https://other-app-3000." + testDomain + ":8443": 403,
	} {
		got := h.request("POST", testHost+":8443", "/", http.Header{"Cookie": {testCookie}, "Origin": {origin}})
		if got.status != want {
			t.Errorf("Origin %s: status = %d, want %d", origin, got.status, want)
		}
	}
}

// request is get with any method.
func (h *harness) request(method, host, target string, header http.Header) answer {
	h.t.Helper()
	request, err := http.NewRequestWithContext(h.t.Context(), method, h.front.URL+target, nil)
	if err != nil {
		h.t.Fatal(err)
	}
	request.Host = host
	request.Header = header
	response, err := h.client.Do(request)
	if err != nil {
		h.t.Fatalf("%s %s: %v", method, host, err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		h.t.Fatalf("%s %s: read: %v", method, host, err)
	}
	return answer{response.StatusCode, response.Header, string(body)}
}

// open posts a ticket to the open endpoint of host, as the bootstrap page does,
// from a page of origin ("" sends no Origin).
func (h *harness) open(host, ticket, origin string) answer {
	h.t.Helper()
	request, err := http.NewRequestWithContext(h.t.Context(), http.MethodPost, h.front.URL+openPath, strings.NewReader(ticket))
	if err != nil {
		h.t.Fatal(err)
	}
	request.Host = host
	if origin != "" {
		request.Header.Set("Origin", origin)
	}
	response, err := h.client.Do(request)
	if err != nil {
		h.t.Fatalf("open %s: %v", host, err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		h.t.Fatalf("open %s: read: %v", host, err)
	}
	return answer{response.StatusCode, response.Header, string(body)}
}
