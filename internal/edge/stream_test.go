package edge

// Tests of the desktop video stream at the edge: its route to the streamer's
// port, the refusals around it and the viewer page. Driving the real page in a
// browser (WebCodecs, input, fallback) is not possible in unit tests; the KVM
// stage of the desktop stream does it.

import (
	"net/http"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

func viewCookieHeader(extra ...string) http.Header {
	h := http.Header{"Cookie": {testViewCookiePlain}}
	for i := 0; i+1 < len(extra); i += 2 {
		h.Set(extra[i], extra[i+1])
	}
	return h
}

// TestStreamRouteReachesStreamerPort: with the cookie, the two stream paths go
// to port 6082 and everything else, noVNC's own page included, to 6080.
func TestStreamRouteReachesStreamerPort(t *testing.T) {
	h, up := viewHarness(t, nil)
	for _, tt := range []struct {
		name, target string
		port         uint32
	}{
		{"websocket path", "/__bbraft/stream?fps=30", StreamPort},
		{"health", "/__bbraft/stream/health", StreamPort},
		{"websockify", "/websockify", DesktopPort},
		{"novnc page", "/vnc.html?vnc=1", DesktopPort},
		{"novnc asset", "/app/ui.js", DesktopPort},
		{"stream prefix only", "/__bbraft/stream/other", DesktopPort},
		{"stream with a slash", "/__bbraft/stream/", DesktopPort},
		{"stream lookalike", "/__bbraft/streams", DesktopPort},
	} {
		t.Run(tt.name, func(t *testing.T) {
			// An idle connection to the same port would serve the request without a dial.
			h.server.closeIdle()
			before := len(h.dialer.dialed())
			got := h.get(viewDesktopHost, tt.target, viewCookieHeader())
			if got.status != http.StatusOK || !strings.HasPrefix(got.body, "hello from") {
				t.Fatalf("status = %d, body = %q, want the sandbox's answer", got.status, got.body)
			}
			calls := h.dialer.dialed()[before:]
			want := []dialCall{{"node-a", "bx_a", tt.port, true}}
			if !slices.Equal(calls, want) {
				t.Errorf("dialed %+v, want %+v", calls, want)
			}
		})
	}
	// The query reaches the streamer: fps asks for a lower frame rate.
	var sawFPS bool
	for _, r := range up.requests() {
		if r.path == streamPath && r.query == "fps=30" {
			sawFPS = true
		}
	}
	if !sawFPS {
		t.Errorf("the streamer did not receive fps=30: %+v", up.requests())
	}
}

// TestStreamWithoutUpgrade: a plain GET of the stream path with a valid cookie
// is the streamer's to answer (here: the fake sandbox), never the viewer page.
func TestStreamWithoutUpgrade(t *testing.T) {
	h, _ := viewHarness(t, nil)
	got := h.get(viewDesktopHost, "/__bbraft/stream", viewCookieHeader())
	if strings.Contains(got.body, "<canvas") || got.header.Get("Content-Security-Policy") != "" {
		t.Fatalf("the stream path answered with the viewer page: %q", got.body)
	}
	if want := []dialCall{{"node-a", "bx_a", StreamPort, true}}; !slices.Equal(h.dialer.dialed(), want) {
		t.Errorf("dialed %+v, want %+v", h.dialer.dialed(), want)
	}
	// A navigation to it is not turned into the viewer either.
	nav := viewCookieHeader("Sec-Fetch-Mode", "navigate")
	if got := h.get(viewDesktopHost, "/__bbraft/stream", nav); strings.Contains(got.body, "<canvas") {
		t.Errorf("a navigation got the viewer page")
	}
}

// TestStreamNeedsCookie: without a valid view cookie the stream paths answer
// 401 and nothing is dialed; an old-epoch or unknown ticket fails as before.
func TestStreamNeedsCookie(t *testing.T) {
	h, up := viewHarness(t, nil)
	for _, tt := range []struct {
		name   string
		header http.Header
	}{
		{"no cookie", nil},
		{"upgrade without a cookie", http.Header{"Upgrade": {"websocket"}, "Connection": {"Upgrade"}}},
		{"unknown ticket", http.Header{"Cookie": {viewCookiePlain + "=" + viewOtherTicket + "x"}}},
		{"another view's ticket", http.Header{"Cookie": {viewCookiePlain + "=" + viewOtherTicket}}},
		{"the wrong mode's cookie", http.Header{"Cookie": {viewCookie + "=" + testTicket}}},
		{"the old token cookie", http.Header{"Cookie": {testCookie}}},
	} {
		for _, path := range []string{streamPath, streamHealthPath} {
			t.Run(tt.name+path, func(t *testing.T) {
				if got := h.get(viewDesktopHost, path, tt.header); got.status != http.StatusUnauthorized {
					t.Errorf("status = %d, want 401", got.status)
				}
			})
		}
	}
	// The ticket moved on: its cookie no longer opens the stream.
	h.store.issue("my-app", testTicket, db.OpenTicket{Kind: db.ViewDesktop, IssuedAt: h.clock.Now(), Current: false})
	if got := h.get(viewDesktopHost, streamHealthPath, viewCookieHeader()); got.status != http.StatusUnauthorized {
		t.Errorf("old epoch: status = %d, want 401", got.status)
	}
	// An aged ticket opens no new session, as before.
	h.store.issue("my-app", testTicket, db.OpenTicket{Kind: db.ViewDesktop, IssuedAt: h.clock.Now(), Current: true})
	h.clock.Advance(db.OpenTicketWindow + time.Second)
	if got := h.open(viewDesktopHost, testTicket, ""); got.status != http.StatusUnauthorized {
		t.Errorf("aged ticket: open status = %d, want 401", got.status)
	}
	if calls := h.dialer.dialed(); len(calls) != 0 || len(up.requests()) != 0 {
		t.Errorf("the sandbox was reached: %+v", calls)
	}
}

// TestStreamRefusedOnBrowserHost: the browser-only view has no streamer, so
// its stream paths are 404 for someone admitted and 401 for everyone else, and
// never dial port 6082 nor 6081.
func TestStreamRefusedOnBrowserHost(t *testing.T) {
	h, up := viewHarness(t, nil)
	browserCookie := http.Header{"Cookie": {viewCookiePlain + "=" + viewOtherTicket}}
	for _, path := range []string{streamPath, streamHealthPath} {
		if got := h.get(viewBrowserHost, path, browserCookie); got.status != http.StatusNotFound {
			t.Errorf("%s with the cookie: status = %d, want 404", path, got.status)
		}
		if got := h.get(viewBrowserHost, path, nil); got.status != http.StatusUnauthorized {
			t.Errorf("%s without a cookie: status = %d, want 401", path, got.status)
		}
		// The desktop's cookie opens nothing on the browser host.
		if got := h.get(viewBrowserHost, path, viewCookieHeader()); got.status != http.StatusUnauthorized {
			t.Errorf("%s with the desktop's cookie: status = %d, want 401", path, got.status)
		}
	}
	// A public browser view is refused too.
	h.store.set("pub-app", browserRouteKey, publicRoute("bx_a"))
	if got := h.get("pub-app-browser."+testDomain, streamPath, nil); got.status != http.StatusNotFound {
		t.Errorf("public browser view: status = %d, want 404", got.status)
	}
	if calls := h.dialer.dialed(); len(calls) != 0 || len(up.requests()) != 0 {
		t.Errorf("the sandbox was reached: %+v", calls)
	}
	// A hosted port keeps the path as its own.
	h.store.set("my-app", 3000, publicRoute("bx_a"))
	if got := h.get(testHost, streamPath, nil); got.status != http.StatusOK {
		t.Errorf("hosted port: status = %d, want 200", got.status)
	}
	if want := []dialCall{{"node-a", "bx_a", 3000, false}}; !slices.Equal(h.dialer.dialed(), want) {
		t.Errorf("dialed %+v, want %+v", h.dialer.dialed(), want)
	}
}

// TestStreamOrigin: the stream accepts only the desktop host's own origin, or
// none at all (not a browser).
func TestStreamOrigin(t *testing.T) {
	h, up := viewHarness(t, nil)
	own := "http://" + viewDesktopHost
	for _, tt := range []struct {
		name    string
		origins []string
		status  int
	}{
		{"no Origin", nil, 200},
		{"own origin", []string{own}, 200},
		{"own origin, other case", []string{"http://My-App-Desktop." + testDomain}, 200},
		{"another site", []string{"https://www.example.com"}, 403},
		{"null", []string{"null"}, 403},
		{"empty", []string{""}, 403},
		{"the browser view", []string{"http://" + viewBrowserHost}, 403},
		{"a port of the same sandbox", []string{"http://my-app-3000." + testDomain}, 403},
		{"another sandbox's desktop", []string{"http://other-app-desktop." + testDomain}, 403},
		{"https on a plain edge", []string{"https://" + viewDesktopHost}, 403},
		{"explicit port", []string{own + ":443"}, 403},
		{"own and foreign", []string{own, "https://www.example.com"}, 403},
	} {
		for _, path := range []string{streamPath, streamHealthPath} {
			t.Run(tt.name+path, func(t *testing.T) {
				header := viewCookieHeader()
				header["Origin"] = tt.origins
				if got := h.get(viewDesktopHost, path, header); got.status != tt.status {
					t.Errorf("status = %d, want %d", got.status, tt.status)
				}
			})
		}
	}
	for _, r := range up.requests() {
		if len(r.header.Values("Origin")) != 0 && !slices.Contains(r.header.Values("Origin"), own) &&
			!strings.EqualFold(r.header.Get("Origin"), own) {
			t.Errorf("a foreign Origin reached the streamer: %v", r.header.Values("Origin"))
		}
	}
	// A public desktop is checked the same way.
	h.store.set("pub-app", desktopRouteKey, publicRoute("bx_a"))
	pub := "pub-app-desktop." + testDomain
	if got := h.get(pub, streamPath, http.Header{"Origin": {"https://www.example.com"}}); got.status != http.StatusForbidden {
		t.Errorf("public desktop, foreign origin: status = %d, want 403", got.status)
	}
	if got := h.get(pub, streamPath, http.Header{"Origin": {"http://" + pub}}); got.status != http.StatusOK {
		t.Errorf("public desktop, own origin: status = %d, want 200", got.status)
	}
}

// TestStreamOriginTLS: with TLS the own origin is https.
func TestStreamOriginTLS(t *testing.T) {
	h, _ := viewHarness(t, withTLS)
	cookie := func(origin string) http.Header {
		return http.Header{"Cookie": {viewCookie + "=" + testTicket}, "Origin": {origin}}
	}
	if got := h.get(viewDesktopHost, streamPath, cookie("https://"+viewDesktopHost)); got.status != http.StatusOK {
		t.Errorf("https origin: status = %d, want 200", got.status)
	}
	if got := h.get(viewDesktopHost, streamPath, cookie("http://"+viewDesktopHost)); got.status != http.StatusForbidden {
		t.Errorf("http origin: status = %d, want 403", got.status)
	}
}

// TestViewerPage: the desktop's default view is the embedded page, served at
// the API URL's path with the policy that allows only its own script and style;
// ?vnc=1 and every other path still reach noVNC on 6080.
func TestViewerPage(t *testing.T) {
	h, up := viewHarness(t, nil)
	for _, target := range []string{"/vnc.html", "/vnc.html?autoconnect=1&resize=remote", "/", "/vnc.html?stats=1"} {
		for _, method := range []string{http.MethodGet, http.MethodHead} {
			got := h.request(method, viewDesktopHost, target, viewCookieHeader())
			if got.status != http.StatusOK || !strings.HasPrefix(got.header.Get("Content-Type"), "text/html") {
				t.Fatalf("%s %s: status = %d, headers = %v", method, target, got.status, got.header)
			}
			if got.header.Get("Cache-Control") != "no-store" || got.header.Get("X-Content-Type-Options") != "nosniff" ||
				got.header.Get("Referrer-Policy") != "no-referrer" {
				t.Errorf("%s %s: headers = %v", method, target, got.header)
			}
			if method == http.MethodGet && !strings.Contains(got.body, `<canvas id="screen"`) {
				t.Errorf("%s: the page is not the viewer: %q", target, got.body)
			}
			if method == http.MethodHead && got.body != "" {
				t.Errorf("HEAD %s: body = %q", target, got.body)
			}
		}
	}
	if calls := h.dialer.dialed(); len(calls) != 0 || len(up.requests()) != 0 {
		t.Errorf("the viewer reached the sandbox: %+v", calls)
	}
	// The viewer is not served without the gate.
	if got := h.get(viewDesktopHost, "/vnc.html", nil); got.status != http.StatusUnauthorized {
		t.Errorf("no cookie: status = %d, want 401", got.status)
	}
	// ?vnc=1 is noVNC's, for GET and HEAD alike, and so is any other value or path.
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		for _, target := range []string{"/vnc.html?vnc=1", "/vnc.html?autoconnect=1&vnc=1&resize=remote", "/?vnc=1"} {
			// An idle connection to the same port would serve the request without a dial.
			h.server.closeIdle()
			before := len(h.dialer.dialed())
			got := h.request(method, viewDesktopHost, target, viewCookieHeader())
			if got.status != http.StatusOK || strings.Contains(got.body, "<canvas") {
				t.Errorf("%s %s: status = %d, body = %q, want noVNC's answer", method, target, got.status, got.body)
			}
			if want := []dialCall{{"node-a", "bx_a", DesktopPort, true}}; !slices.Equal(h.dialer.dialed()[before:], want) {
				t.Errorf("%s %s: dialed %+v, want port 6080", method, target, h.dialer.dialed()[before:])
			}
		}
	}
	if got := h.request(http.MethodPost, viewDesktopHost, "/vnc.html", viewCookieHeader()); strings.Contains(got.body, "<canvas") {
		t.Errorf("POST got the viewer page")
	}
	// The browser-only view keeps noVNC as its page.
	bro := h.get(viewBrowserHost, "/vnc.html", http.Header{"Cookie": {viewCookiePlain + "=" + viewOtherTicket}})
	if bro.status != http.StatusOK || strings.Contains(bro.body, "<canvas") {
		t.Errorf("browser host: status = %d, body = %q, want the sandbox's answer", bro.status, bro.body)
	}
	// A stopped sandbox gets the usual page, not the viewer.
	h.store.set("idle-app", desktopRouteKey, db.EdgeRoute{SandboxID: "bx_c", State: db.StateArchived, Public: true})
	if got := h.get("idle-app-desktop."+testDomain, "/vnc.html", nil); got.status != http.StatusServiceUnavailable {
		t.Errorf("stopped sandbox: status = %d, want 503", got.status)
	}
}

// TestViewerPageSelfContained: the page names no other address, carries no
// inline event handler and its policy lists its own hashes only.
func TestViewerPageSelfContained(t *testing.T) {
	page, policy := viewer()
	if strings.Contains(page, "{{") {
		t.Error("a placeholder was left in the page")
	}
	for _, bad := range []string{"http://", "https://", "//cdn", "src=", "href=", "@import", "url(", "eval(", "new Function", "innerHTML", "document.write"} {
		if strings.Contains(page, bad) {
			t.Errorf("the page holds %q", bad)
		}
	}
	if m := regexp.MustCompile(`(?i)\son[a-z]+\s*=`).FindString(page); m != "" {
		t.Errorf("the page has an inline event handler: %q", m)
	}
	if strings.Count(page, "<script") != 1 || strings.Count(page, "<style") != 1 {
		t.Error("the page must carry exactly one script and one style")
	}
	for _, want := range []string{"default-src 'none'", "script-src 'sha256-", "style-src 'sha256-", "connect-src 'self'", "frame-ancestors 'none'", "base-uri 'none'"} {
		if !strings.Contains(policy, want) {
			t.Errorf("policy %q lacks %q", policy, want)
		}
	}
	if strings.Contains(policy, "unsafe") || strings.Contains(policy, "*") || strings.Contains(policy, "http") {
		t.Errorf("policy %q is too open", policy)
	}
	// The script's addresses are the same-origin stream and the noVNC fallback.
	for _, want := range []string{"/__bbraft/stream", "/__bbraft/stream/health", "isConfigSupported", `"vnc"`, "1011", "avc1"} {
		if !strings.Contains(viewerJS, want) {
			t.Errorf("the script lacks %q", want)
		}
	}
	for _, u := range regexp.MustCompile(`["']([a-z]+:)?//[^"']+["']`).FindAllString(viewerJS, -1) {
		t.Errorf("the script names an address: %s", u)
	}
}
