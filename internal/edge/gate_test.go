package edge

import (
	"bufio"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestBrowserNavigation(t *testing.T) {
	const (
		browser = "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"
		absent  = "-" // the header is not sent
	)
	tests := []struct {
		name   string
		method string
		mode   string // Sec-Fetch-Mode
		accept []string
		want   bool
	}{
		{"navigation", "GET", "navigate", []string{browser}, true},
		{"navigation without Accept", "GET", "navigate", nil, true},
		{"navigation accepting anything", "GET", "navigate", []string{"*/*"}, true},
		{"HEAD navigation", "HEAD", "navigate", nil, true},
		{"HTML without Sec-Fetch-Mode", "GET", absent, []string{browser}, true},
		{"HEAD accepting HTML", "HEAD", absent, []string{"text/html"}, true},
		{"HTML on a second Accept line", "GET", absent, []string{"image/png", "text/html"}, true},

		{"nothing", "GET", absent, nil, false},
		{"curl", "GET", absent, []string{"*/*"}, false},
		{"JSON", "GET", absent, []string{"application/json"}, false},
		{"fetch", "GET", "cors", []string{browser}, false},
		{"same-origin fetch", "GET", "same-origin", []string{browser}, false},
		{"no-cors subresource", "GET", "no-cors", []string{browser}, false},
		{"websocket", "GET", "websocket", nil, false},
		{"empty Sec-Fetch-Mode is not absent", "GET", "", []string{browser}, false},
		{"form submission", "POST", "navigate", []string{browser}, false},
		{"POST accepting HTML", "POST", absent, []string{browser}, false},
		{"PUT", "PUT", "navigate", []string{browser}, false},
		{"OPTIONS", "OPTIONS", "navigate", []string{browser}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r, err := http.NewRequestWithContext(t.Context(), tt.method, "https://"+testHost+"/", nil)
			if err != nil {
				t.Fatal(err)
			}
			if tt.mode != absent {
				r.Header.Set("Sec-Fetch-Mode", tt.mode)
			}
			for _, accept := range tt.accept {
				r.Header.Add("Accept", accept)
			}
			if got := browserNavigation(r); got != tt.want {
				t.Errorf("browserNavigation = %v, want %v", got, tt.want)
			}
		})
	}
}

// TestAccessLinkAdmitsNonBrowsers checks that a valid access link used by
// anything but a browser navigation reaches the sandbox at once, without the
// token and without being given a cookie.
func TestAccessLinkAdmitsNonBrowsers(t *testing.T) {
	h := newHarness(t, nil)
	h.store.set("my-app", 3000, privateRoute("bx_a"))
	up := h.serve("bx_a")

	tests := []struct {
		name   string
		method string
		header http.Header
		body   string
	}{
		{"curl", "GET", http.Header{"Accept": {"*/*"}}, ""},
		{"no headers", "GET", http.Header{}, ""},
		{"HEAD without Accept", "HEAD", http.Header{}, ""},
		{"a page's fetch", "GET", http.Header{"Sec-Fetch-Mode": {"cors"}, "Accept": {"text/html"}}, ""},
		{"POST with a body", "POST", http.Header{"Accept": {"*/*"}}, `{"k":"v"}`},
		{"form submission", "POST", http.Header{"Sec-Fetch-Mode": {"navigate"}, "Accept": {"text/html"}}, "a=1&b=2"},
		{"PUT with a body", "PUT", http.Header{}, "content"},
		{"DELETE", "DELETE", http.Header{}, ""},
		{"POST from the sandbox's own page", "POST", http.Header{"Origin": {"https://" + testHost}}, "x"},
		{"GET from another site", "GET", http.Header{"Origin": {"https://www.example.com"}}, ""},
		{"with a stale cookie", "GET", http.Header{"Cookie": {tokenCookie + "=stale; keep=1"}}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := len(up.requests())
			request, err := http.NewRequestWithContext(t.Context(), tt.method,
				h.front.URL+"/p?a=1&_token="+testToken+"&b=2", strings.NewReader(tt.body))
			if err != nil {
				t.Fatal(err)
			}
			request.Host = testHost
			request.Header = tt.header.Clone()
			response, err := h.client.Do(request)
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			body, err := io.ReadAll(response.Body)
			if err != nil {
				t.Fatal(err)
			}
			if response.StatusCode != http.StatusOK {
				t.Fatalf("status = %d, want 200", response.StatusCode)
			}
			if tt.method != http.MethodHead && string(body) != "hello from bx_a" {
				t.Errorf("body = %q, want the sandbox's", body)
			}
			if set := response.Header.Values("Set-Cookie"); len(set) != 0 {
				t.Errorf("Set-Cookie = %q, want none", set)
			}
			seen := up.requests()
			if len(seen) != before+1 {
				t.Fatalf("the sandbox received %d requests, want 1", len(seen)-before)
			}
			r := seen[before]
			if r.method != tt.method || r.query != "a=1&b=2" || r.body != tt.body {
				t.Errorf("method, query, body = %q, %q, %q, want %q, %q, %q",
					r.method, r.query, r.body, tt.method, "a=1&b=2", tt.body)
			}
			var wantCookie []string
			if tt.header.Get("Cookie") != "" {
				wantCookie = []string{"keep=1"}
			}
			if cookies := r.header.Values("Cookie"); !slices.Equal(cookies, wantCookie) {
				t.Errorf("Cookie = %q, want %q", cookies, wantCookie)
			}
		})
	}
}

// TestAccessLinkRedirectsBrowsers checks that a browser navigation turns the
// access link into a cookie and never reaches the sandbox.
func TestAccessLinkRedirectsBrowsers(t *testing.T) {
	h := newHarness(t, nil)
	h.store.set("my-app", 3000, privateRoute("bx_a"))
	up := h.serve("bx_a")
	const accept = "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"

	tests := []struct {
		name   string
		method string
		header http.Header
	}{
		{"navigation", "GET", http.Header{"Sec-Fetch-Mode": {"navigate"}, "Accept": {accept}}},
		{"navigation by Sec-Fetch-Mode alone", "GET", http.Header{"Sec-Fetch-Mode": {"navigate"}}},
		{"Accept without Sec-Fetch-Mode", "GET", http.Header{"Accept": {accept}}},
		{"HEAD navigation", "HEAD", http.Header{"Sec-Fetch-Mode": {"navigate"}}},
		{"followed from another site", "GET", http.Header{"Sec-Fetch-Mode": {"navigate"}, "Origin": {"null"}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := h.request(tt.method, testHost, "/p?a=1&_token="+testToken, tt.header)
			if got.status != http.StatusFound {
				t.Fatalf("status = %d, want 302", got.status)
			}
			if location, want := got.header.Get("Location"), "https://"+testHost+"/p?a=1"; location != want {
				t.Errorf("Location = %q, want %q", location, want)
			}
			if cookie, _, _ := strings.Cut(got.header.Get("Set-Cookie"), ";"); cookie != testCookie {
				t.Error("the redirect does not set the token cookie")
			}
		})
	}
	if n := len(up.requests()); n != 0 {
		t.Errorf("the sandbox received %d redirected requests", n)
	}
}

// TestAccessLinkRefusesCrossSite checks that the Origin rule holds for requests
// admitted by the token in the query, with or without the cookie beside it.
func TestAccessLinkRefusesCrossSite(t *testing.T) {
	const foreign = "https://other-app-3000." + testDomain
	h := newHarness(t, nil)
	h.store.set("my-app", 3000, privateRoute("bx_a"))
	up := h.serve("bx_a")
	upgrade := func(origin string) http.Header {
		return http.Header{"Connection": {"Upgrade"}, "Upgrade": {"websocket"}, "Origin": {origin}}
	}

	tests := []struct {
		name   string
		method string
		header http.Header
	}{
		{"POST", "POST", http.Header{"Origin": {foreign}}},
		{"POST from null", "POST", http.Header{"Origin": {"null"}}},
		{"POST with the cookie too", "POST", http.Header{"Origin": {foreign}, "Cookie": {testCookie}}},
		{"DELETE", "DELETE", http.Header{"Origin": {foreign}}},
		{"form submission", "POST", http.Header{"Origin": {foreign}, "Sec-Fetch-Mode": {"navigate"}}},
		{"websocket", "GET", upgrade(foreign)},
		{"websocket from null", "GET", upgrade("null")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := h.request(tt.method, testHost, "/"+testLink, tt.header)
			if got.status != http.StatusForbidden || got.body != pageCrossSite+"\n" {
				t.Errorf("got %d %q, want 403", got.status, got.body)
			}
			if got.header.Get("Set-Cookie") != "" {
				t.Error("a refused request was given the cookie")
			}
		})
	}
	if n := len(up.requests()); n != 0 {
		t.Errorf("the sandbox received %d refused requests", n)
	}
}

// TestWebSocketWithAccessLink checks that a WebSocket client that is not a
// browser connects with the access link itself.
func TestWebSocketWithAccessLink(t *testing.T) {
	h := newHarness(t, nil)
	h.store.set("my-app", 3000, privateRoute("bx_a"))
	up := newUpstream(t, "bx_a")
	up.Config.Handler = http.HandlerFunc(echoUpgrade)
	h.dialer.addrs["bx_a"] = up.addr()

	// open sends an upgrade request carrying the access link.
	open := func(t *testing.T, extra string) (net.Conn, *bufio.Reader, *http.Response) {
		t.Helper()
		var dialer net.Dialer
		conn, err := dialer.DialContext(t.Context(), "tcp", h.front.Listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		if err := conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
			t.Fatal(err)
		}
		// echoUpgrade accepts only the query v=1: the token must be gone.
		if _, err := io.WriteString(conn, "GET /ws?v=1&_token="+testToken+" HTTP/1.1\r\nHost: "+testHost+
			"\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n"+extra+"\r\n"); err != nil {
			t.Fatal(err)
		}
		reader := bufio.NewReader(conn)
		response, err := http.ReadResponse(reader, nil)
		if err != nil {
			t.Fatal(err)
		}
		return conn, reader, response
	}

	t.Run("without Origin it echoes", func(t *testing.T) {
		conn, reader, response := open(t, "")
		if response.StatusCode != http.StatusSwitchingProtocols {
			t.Fatalf("status = %d, want 101", response.StatusCode)
		}
		if _, err := io.WriteString(conn, "ping\n"); err != nil {
			t.Fatal(err)
		}
		if got, err := reader.ReadString('\n'); err != nil || got != "ping\n" {
			t.Fatalf("echo = %q, %v", got, err)
		}
	})
	t.Run("with a foreign Origin it is refused", func(t *testing.T) {
		_, _, response := open(t, "Origin: https://www.example.com\r\n")
		defer response.Body.Close()
		if response.StatusCode != http.StatusForbidden {
			t.Errorf("status = %d, want 403", response.StatusCode)
		}
	})
}
