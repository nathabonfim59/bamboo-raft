package edge

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

func TestNewRefusals(t *testing.T) {
	valid := func() Options {
		return Options{Domain: testDomain, Routes: newFakeStore(), Dialer: &testDialer{}}
	}
	tests := []struct {
		name   string
		adjust func(*Options)
	}{
		{"no domain", func(o *Options) { o.Domain = "" }},
		{"no routes", func(o *Options) { o.Routes = nil }},
		{"no dialer", func(o *Options) { o.Dialer = nil }},
		{"API host without upstream", func(o *Options) { o.APIHost = "api.example.test" }},
		{"URL port", func(o *Options) { o.URLPort = 70000 }},
		{"negative TTL", func(o *Options) { o.CacheTTL = -time.Second }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o := valid()
			tt.adjust(&o)
			if _, err := New(o); err == nil {
				t.Error("New accepted it")
			}
		})
	}
	if _, err := New(valid()); err != nil {
		t.Errorf("New(valid) = %v", err)
	}
}

func TestGate(t *testing.T) {
	h := newHarness(t, nil)
	h.store.set("my-app", 3000, privateRoute("bx_a"))
	up := h.serve("bx_a")
	cookie := func(value string) http.Header { return http.Header{"Cookie": {value}} }
	wrong := strings.Repeat("z", len(testToken))

	refused := []struct {
		name   string
		target string
		header http.Header
	}{
		{"nothing", "/", nil},
		{"wrong token", "/?_token=" + wrong, nil},
		{"empty token", "/?_token=", nil},
		{"token prefix", "/?_token=" + testToken[:31], nil},
		{"wrong cookie", "/", cookie(tokenCookie + "=" + wrong)},
		{"token under another cookie name", "/", cookie("bbraft_token=" + testToken)},
		{"token under another parameter", "/?token=" + testToken, nil},
	}
	for _, tt := range refused {
		t.Run("401 "+tt.name, func(t *testing.T) {
			got := h.get(testHost, tt.target, tt.header)
			if got.status != http.StatusUnauthorized {
				t.Fatalf("status = %d, want 401", got.status)
			}
			if got.body != "This port is private. Open it with its access link.\n" {
				t.Errorf("body = %q", got.body)
			}
			if got.header.Get("Cache-Control") != "no-store" || got.header.Get("Set-Cookie") != "" {
				t.Errorf("headers = %v", got.header)
			}
		})
	}
	if n := len(up.requests()); n != 0 {
		t.Fatalf("the sandbox received %d refused requests", n)
	}
	if n := len(h.dialer.dialed()); n != 0 {
		t.Fatalf("refused requests dialed %d times", n)
	}

	redirects := []struct {
		name     string
		target   string
		location string
	}{
		{"token only", "/" + testLink, "https://" + testHost + "/"},
		{
			"other parameters keep order and encoding",
			"/a%20b/c?z=1&_token=" + testToken + "&a=%2F+x&flag&z=2",
			"https://" + testHost + "/a%20b/c?z=1&a=%2F+x&flag&z=2",
		},
		{"encoded parameter name", "/?%5Ftoken=" + testToken + "&k=v", "https://" + testHost + "/?k=v"},
		{"a wrong token beside the right one", "/?_token=" + wrong + "&_token=" + testToken, "https://" + testHost + "/"},
		{"path that looks like another host", "//elsewhere.example.com/x" + testLink, "https://" + testHost + "//elsewhere.example.com/x"},
	}
	for _, tt := range redirects {
		t.Run("302 "+tt.name, func(t *testing.T) {
			got := h.get(testHost, tt.target, navigation())
			if got.status != http.StatusFound {
				t.Fatalf("status = %d, want 302", got.status)
			}
			if location := got.header.Get("Location"); location != tt.location {
				t.Errorf("Location = %q, want %q", location, tt.location)
			}
			want := []string{"__Host-bbraft_token=" + testToken + "; Secure; HttpOnly; SameSite=Lax; Path=/"}
			if set := got.header.Values("Set-Cookie"); !slices.Equal(set, want) {
				t.Errorf("Set-Cookie = %q, want %q", set, want)
			}
		})
	}
	if n := len(up.requests()); n != 0 {
		t.Fatalf("the sandbox received %d redirected requests", n)
	}

	t.Run("redirect keeps the port of the Host", func(t *testing.T) {
		got := h.get(testHost+":8443", "/x"+testLink, navigation())
		if want := "https://" + testHost + ":8443/x"; got.header.Get("Location") != want {
			t.Errorf("Location = %q, want %q", got.header.Get("Location"), want)
		}
	})

	t.Run("cookie proxies", func(t *testing.T) {
		got := h.get(testHost, "/page", cookie(testCookie))
		if got.status != http.StatusOK || got.body != "hello from bx_a" {
			t.Fatalf("got %d %q", got.status, got.body)
		}
	})

	t.Run("cookie wins over a wrong token", func(t *testing.T) {
		before := len(up.requests())
		got := h.get(testHost, "/page?a=1&_token="+wrong+"&b=2", cookie(testCookie))
		if got.status != http.StatusOK {
			t.Fatalf("status = %d, want 200", got.status)
		}
		seen := up.requests()
		if len(seen) != before+1 || seen[before].query != "a=1&b=2" {
			t.Errorf("the sandbox saw %+v", seen[before:])
		}
	})
}

// TestUpstreamRequest checks what the sandbox receives: never the token or the
// gate cookie, always the client's Host and the edge's forwarding headers.
func TestUpstreamRequest(t *testing.T) {
	h := newHarness(t, nil)
	h.store.set("my-app", 3000, privateRoute("bx_a"))
	h.store.set("my-app", 4000, publicRoute("bx_a"))
	up := h.serve("bx_a")

	tests := []struct {
		name       string
		host       string
		target     string
		cookies    []string
		wantQuery  string
		wantCookie []string
	}{
		{
			name:       "gate cookie between others",
			host:       testHost,
			target:     "/p?x=1",
			cookies:    []string{"a=1; " + testCookie + "; b=\"two words\"; c"},
			wantQuery:  "x=1",
			wantCookie: []string{"a=1; b=\"two words\"; c"},
		},
		{
			name:    "gate cookie alone",
			host:    testHost,
			target:  "/p",
			cookies: []string{testCookie},
		},
		{
			name:       "gate cookie on its own header line, twice",
			host:       testHost,
			target:     "/p",
			cookies:    []string{"a=1", testCookie, tokenCookie + "=stale;d=4"},
			wantCookie: []string{"a=1", "d=4"},
		},
		{
			name:       "public port strips them too",
			host:       "my-app-4000." + testDomain,
			target:     "/p?q=1&_token=" + testToken + "&r=2&x=1;_token=" + testToken,
			cookies:    []string{testCookie + "; keep=1"},
			wantQuery:  "q=1&r=2",
			wantCookie: []string{"keep=1"},
		},
		{
			name:      "mixed case Host with a port is kept as sent",
			host:      "My-App-4000.On.Example.Test:8443",
			target:    "/p?b=2&a=1;c=3",
			wantQuery: "b=2&a=1;c=3",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := len(up.requests())
			header := http.Header{
				"X-Forwarded-For":   {"198.51.100.7"},
				"X-Forwarded-Proto": {"gopher"},
				"X-Forwarded-Host":  {"forged.example.com"},
				"Forwarded":         {"for=198.51.100.7"},
				"X-Custom":          {"kept"},
			}
			for _, line := range tt.cookies {
				header.Add("Cookie", line)
			}
			if got := h.get(tt.host, tt.target, header); got.status != http.StatusOK {
				t.Fatalf("status = %d, want 200", got.status)
			}
			seen := up.requests()
			if len(seen) != before+1 {
				t.Fatalf("the sandbox received %d requests, want 1", len(seen)-before)
			}
			r := seen[before]
			if r.host != tt.host {
				t.Errorf("Host = %q, want %q", r.host, tt.host)
			}
			if r.path != "/p" || r.query != tt.wantQuery {
				t.Errorf("path, query = %q, %q, want /p, %q", r.path, r.query, tt.wantQuery)
			}
			if cookies := r.header.Values("Cookie"); !slices.Equal(cookies, tt.wantCookie) {
				t.Errorf("Cookie = %q, want %q", cookies, tt.wantCookie)
			}
			for name, want := range map[string]string{
				"X-Forwarded-For":   "127.0.0.1",
				"X-Forwarded-Proto": "https",
				"X-Forwarded-Host":  tt.host,
				"Forwarded":         "",
				"X-Custom":          "kept",
				"Accept-Encoding":   "",
			} {
				if got := strings.Join(r.header.Values(name), "|"); got != want {
					t.Errorf("%s = %q, want %q", name, got, want)
				}
			}
			if dump := fmt.Sprint(r); strings.Contains(dump, testToken) {
				t.Error("the sandbox received the token")
			}
		})
	}
	for _, call := range h.dialer.dialed() {
		if call.nodeID != "node-a" || call.sandboxID != "bx_a" || call.localhost || (call.port != 3000 && call.port != 4000) {
			t.Errorf("dialed %+v", call)
		}
	}
}

func TestRouteAnswers(t *testing.T) {
	h := newHarness(t, nil)
	h.serve("bx_a")
	port := 1000
	add := func(change func(*db.EdgeRoute)) string {
		port++
		route := publicRoute("bx_a")
		change(&route)
		h.store.set("my-app", port, route)
		return fmt.Sprintf("my-app-%d.%s", port, testDomain)
	}
	state := func(s db.SandboxState) string { return add(func(r *db.EdgeRoute) { r.State = s }) }

	tests := []struct {
		name   string
		host   string
		status int
		page   string
	}{
		{"ready", state(db.StateReady), 200, ""},
		{"idle", state(db.StateIdle), 200, ""},
		{"running", state(db.StateRunning), 200, ""},
		{"init", state(db.StateInit), 503, pageNotRunning},
		{"provisioning", state(db.StateProvisioning), 503, pageNotRunning},
		{"provisioned", state(db.StateProvisioned), 503, pageNotRunning},
		{"cloning", state(db.StateCloning), 503, pageNotRunning},
		{"archiving", state(db.StateArchiving), 503, pageNotRunning},
		{"stopped", state(db.StateArchived), 503, pageNotRunning},
		{"error", state(db.StateError), 503, pageNotRunning},
		{"cancelled", state(db.StateCancelled), 503, pageNotRunning},
		{"no node", add(func(r *db.EdgeRoute) { r.NodeID = nil }), 503, pageNotRunning},
		{"empty node", add(func(r *db.EdgeRoute) { r.NodeID = new("") }), 503, pageNotRunning},
		{"hidden", add(func(r *db.EdgeRoute) { r.Hidden = true }), 404, pageNotFound},
		{
			"hidden and private looks unknown",
			add(func(r *db.EdgeRoute) { r.Hidden, r.Public = true, false }), 404, pageNotFound,
		},
		{
			"private and stopped does not tell without a token",
			add(func(r *db.EdgeRoute) { r.Public, r.State = false, db.StateArchived }), 401, pagePrivate,
		},
		{"unknown port", "my-app-9." + testDomain, 404, pageNotFound},
		{"unknown subdomain", "other-app-3000." + testDomain, 404, pageNotFound},
		{"unknown host", "www.example.com", 404, pageNotFound},
		{"API host not configured", "api.example.test", 404, pageNotFound},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := len(h.dialer.dialed())
			got := h.get(tt.host, "/", nil)
			if got.status != tt.status {
				t.Fatalf("status = %d, want %d", got.status, tt.status)
			}
			if tt.status == 200 {
				return
			}
			if got.body != tt.page+"\n" || got.header.Get("Cache-Control") != "no-store" {
				t.Errorf("body = %q, Cache-Control = %q", got.body, got.header.Get("Cache-Control"))
			}
			if len(h.dialer.dialed()) != before {
				t.Error("it dialed")
			}
		})
	}
}

func TestRouteLookupFailure(t *testing.T) {
	h := newHarness(t, nil)
	h.store.fail(errors.New("dial database-detail-marker: refused"))
	got := h.get(testHost, "/", nil)
	if got.status != http.StatusServiceUnavailable || got.body != pageUnavailable+"\n" {
		t.Fatalf("got %d %q", got.status, got.body)
	}
	if strings.Contains(h.logs.String(), "database-detail-marker") {
		t.Error("the database error reached the log")
	}
}

func TestDialErrors(t *testing.T) {
	h := newHarness(t, nil)
	h.store.set("my-app", 3000, publicRoute("bx_a"))
	tests := []struct {
		name   string
		err    error
		status int
		page   string
	}{
		{"not running", ErrSandboxNotRunning, 503, pageNotRunning},
		{"refused", ErrUpstreamRefused, 502, pageRefused},
		{"timeout", ErrUpstreamTimeout, 504, pageTimeout},
		{"too many streams", ErrTooManyStreams, 503, pageTooMany},
		{"anything else", errors.New("rpc: node-a.internal exploded"), 502, pageRefused},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h.dialer.fail(fmt.Errorf("portconn: open: %w", tt.err))
			got := h.get(testHost, "/", nil)
			if got.status != tt.status || got.body != tt.page+"\n" {
				t.Errorf("got %d %q, want %d %q", got.status, got.body, tt.status, tt.page)
			}
			if got.header.Get("Cache-Control") != "no-store" {
				t.Errorf("Cache-Control = %q", got.header.Get("Cache-Control"))
			}
		})
	}
}

// TestDialTimeout checks that a dial the dialer never finishes ends in 504.
func TestDialTimeout(t *testing.T) {
	h := newHarness(t, nil)
	h.server.dialTimeout = 50 * time.Millisecond
	h.dialer.block = true
	h.store.set("my-app", 3000, publicRoute("bx_a"))
	if got := h.get(testHost, "/", nil); got.status != http.StatusGatewayTimeout {
		t.Errorf("status = %d, want 504", got.status)
	}
}

// TestConnectionsStayInTheirSandbox checks that a pooled upstream connection
// is never used for another target, even for the same port number.
func TestConnectionsStayInTheirSandbox(t *testing.T) {
	h := newHarness(t, nil)
	h.store.set("alpha", 3000, publicRoute("bx_a"))
	h.store.set("beta", 3000, publicRoute("bx_b"))
	h.serve("bx_a")
	h.serve("bx_b")
	for range 4 {
		for name, sandbox := range map[string]string{"alpha": "bx_a", "beta": "bx_b"} {
			got := h.get(name+"-3000."+testDomain, "/", nil)
			if got.body != "hello from "+sandbox {
				t.Fatalf("%s answered %q, want sandbox %s", name, got.body, sandbox)
			}
		}
	}
	if n := len(h.dialer.dialed()); n >= 8 {
		t.Errorf("%d dials for 8 requests: connections are not reused, so this test proves nothing", n)
	}

	// The same sandbox on another node is another target.
	moved := publicRoute("bx_a")
	moved.NodeID = new("node-b")
	h.store.set("alpha", 3000, moved)
	h.server.cache.drop("alpha")
	before := len(h.dialer.dialed())
	h.get("alpha-3000."+testDomain, "/", nil)
	calls := h.dialer.dialed()
	if len(calls) != before+1 || calls[before].nodeID != "node-b" {
		t.Errorf("after the move, dials = %+v", calls[before:])
	}
}

func TestPoolHostDistinguishesTargets(t *testing.T) {
	base := dialTarget{nodeID: "node-a", sandboxID: "bx_a", port: 80}
	others := []dialTarget{
		{nodeID: "node-b", sandboxID: "bx_a", port: 80},
		{nodeID: "node-a", sandboxID: "bx_b", port: 80},
		{nodeID: "node-a", sandboxID: "bx_a", port: 81},
		{nodeID: "node-a", sandboxID: "bx_a", port: 80, localhost: true},
		{nodeID: `node-a" "bx_a`, sandboxID: "", port: 80},
	}
	for _, other := range others {
		if other.poolHost() == base.poolHost() {
			t.Errorf("%+v shares a pool with %+v", other, base)
		}
	}
}

func TestLocalhostRoute(t *testing.T) {
	h := newHarness(t, nil)
	route := publicRoute("bx_a")
	route.Localhost = true
	h.store.set("my-app", 5173, route)
	h.serve("bx_a")
	if got := h.get("my-app-5173."+testDomain, "/", nil); got.status != 200 {
		t.Fatalf("status = %d", got.status)
	}
	want := []dialCall{{"node-a", "bx_a", 5173, true}}
	if calls := h.dialer.dialed(); !slices.Equal(calls, want) {
		t.Errorf("dialed %+v, want %+v", calls, want)
	}
}

func TestDesktopRoute(t *testing.T) {
	h := newHarness(t, nil)
	route := privateRoute("bx_a")
	// The desktop always goes to the loopback, whatever the row says.
	route.Localhost = false
	h.store.set("my-app", desktopRouteKey, route)
	h.store.issue("my-app", testTicket, db.OpenTicket{Kind: db.ViewDesktop, IssuedAt: h.clock.Now(), Current: true})
	h.serve("bx_a")
	host := "my-app-desktop." + testDomain

	if got := h.get(host, "/vnc.html", nil); got.status != http.StatusUnauthorized {
		t.Fatalf("without a cookie: %d, want 401", got.status)
	}
	if got := h.get(host, "/vnc.html", http.Header{"Cookie": {viewCookiePlain + "=" + "wrong" + testTicket}}); got.status != http.StatusUnauthorized {
		t.Fatalf("with an unknown ticket: %d, want 401", got.status)
	}
	if got := h.get(host, "/vnc.html?vnc=1", http.Header{"Cookie": {testViewCookiePlain}}); got.status != 200 {
		t.Fatalf("with the cookie: %d, want 200", got.status)
	}
	want := []dialCall{{"node-a", "bx_a", DesktopPort, true}}
	if calls := h.dialer.dialed(); !slices.Equal(calls, want) {
		t.Errorf("dialed %+v, want %+v", calls, want)
	}

	// A desktop nobody holds a ticket for is opened by nothing: not the old
	// token cookie, not the token of a port.
	h.store.set("no-token", desktopRouteKey, route)
	for _, header := range []http.Header{nil, {"Cookie": {testCookie}}, {"Cookie": {testViewCookiePlain}}} {
		if got := h.get("no-token-desktop."+testDomain, "/", header); got.status != http.StatusUnauthorized {
			t.Errorf("%v: status = %d, want 401", header, got.status)
		}
	}
}

// echoUpgrade is a minimal protocol upgrade: it answers 101 and echoes.
func echoUpgrade(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Upgrade") != "websocket" || r.Header.Get("Cookie") != "" || r.URL.RawQuery != "v=1" {
		http.Error(w, "unexpected request", http.StatusBadRequest)
		return
	}
	conn, rw, err := http.NewResponseController(w).Hijack()
	if err != nil {
		return
	}
	defer conn.Close()
	_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n")
	if rw.Flush() != nil {
		return
	}
	_, _ = io.Copy(conn, rw)
}

func TestWebSocketEcho(t *testing.T) {
	h := newHarness(t, nil)
	h.store.set("my-app", 3000, privateRoute("bx_a"))
	up := newUpstream(t, "bx_a")
	up.Config.Handler = http.HandlerFunc(echoUpgrade)
	h.dialer.addrs["bx_a"] = up.addr()

	var dialer net.Dialer
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	conn, err := dialer.DialContext(ctx, "tcp", h.front.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	_, err = io.WriteString(conn, "GET /ws?v=1 HTTP/1.1\r\nHost: "+testHost+
		"\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nCookie: "+testCookie+"\r\n\r\n")
	if err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(conn)
	response, err := http.ReadResponse(reader, nil)
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("status = %d, want 101", response.StatusCode)
	}
	for _, message := range []string{"first\n", "second\n"} {
		if _, err := io.WriteString(conn, message); err != nil {
			t.Fatal(err)
		}
		got, err := reader.ReadString('\n')
		if err != nil || got != message {
			t.Fatalf("echo = %q, %v, want %q", got, err, message)
		}
	}
	conn.Close()
	// The access log line is written once the tunnel ends.
	deadline := time.Now().Add(10 * time.Second)
	for !strings.Contains(h.logs.String(), "status=101") {
		if time.Now().After(deadline) {
			t.Fatalf("no access log line with status 101:\n%s", h.logs.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestAPIPassthrough(t *testing.T) {
	api := newUpstream(t, "api")
	h := newHarness(t, func(o *Options) {
		o.APIHost = "api.example.test"
		o.APIUpstream = api.addr()
	})

	query := "b=2&a=1&_token=" + testToken + "&c=x;y"
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, h.front.URL+"/api/v1/a%2Fb?"+query, strings.NewReader(`{"k":1}`))
	if err != nil {
		t.Fatal(err)
	}
	request.Host = "API.example.test:8443"
	request.Header.Set("Cookie", testCookie+"; s=1")
	request.Header.Set("Authorization", "Bearer test-key")
	request.Header.Set("X-Forwarded-For", "198.51.100.7")
	response, err := h.client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(response.Body)
	response.Body.Close()
	if response.StatusCode != 200 || string(body) != "hello from api" {
		t.Fatalf("got %d %q", response.StatusCode, body)
	}
	seen := api.requests()
	if len(seen) != 1 {
		t.Fatalf("the API received %d requests", len(seen))
	}
	r := seen[0]
	if r.method != "POST" || r.path != "/api/v1/a%2Fb" || r.query != query || r.body != `{"k":1}` {
		t.Errorf("method, path, query, body = %q %q %q %q", r.method, r.path, r.query, r.body)
	}
	for name, want := range map[string]string{
		"Cookie":            testCookie + "; s=1",
		"Authorization":     "Bearer test-key",
		"X-Forwarded-For":   "127.0.0.1",
		"X-Forwarded-Proto": "https",
		"X-Forwarded-Host":  "API.example.test:8443",
	} {
		if got := r.header.Get(name); got != want {
			t.Errorf("%s = %q, want %q", name, got, want)
		}
	}
	if r.host != "API.example.test:8443" {
		t.Errorf("Host = %q", r.host)
	}
	if h.store.queryCount() != 0 || len(h.dialer.dialed()) != 0 {
		t.Error("the passthrough looked up a route or dialed a sandbox")
	}
	h.front.Close()
	if logs := h.logs.String(); !strings.Contains(logs, "route=api") || strings.Contains(logs, "test-key") || strings.Contains(logs, testToken) {
		t.Errorf("access log:\n%s", logs)
	}
}

// TestAPIUnavailable: an API upstream that refuses the connection answers the
// unavailable page. The address is held for the whole test (edgeRefusingAddr),
// so no parallel test or other process can take its port and answer or hang.
func TestAPIUnavailable(t *testing.T) {
	addr := edgeRefusingAddr(t)
	h := newHarness(t, func(o *Options) {
		o.APIHost = "api.example.test"
		o.APIUpstream = addr
	})
	got := h.get("api.example.test", "/api/v1/sandboxes", nil)
	if got.status != http.StatusBadGateway || got.body != pageAPIUnavailable+"\n" || got.header.Get("Cache-Control") != "no-store" {
		t.Errorf("got %d %q %v", got.status, got.body, got.header)
	}
}

// TestEdgeRefusingAddrHeld forces the race TestAPIUnavailable once lost
// under load: another socket tries to take the refusing address's port, which
// must fail while the test holds it, and a dial must be refused at once.
func TestEdgeRefusingAddrHeld(t *testing.T) {
	addr := edgeRefusingAddr(t)
	ln, err := net.Listen("tcp", addr)
	if err == nil {
		ln.Close()
		t.Fatalf("another listener took %s: the address is not held", addr)
	}
	if !errors.Is(err, syscall.EADDRINUSE) {
		t.Fatalf("listen %s: %v, want address in use", addr, err)
	}
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err == nil {
		conn.Close()
		t.Fatalf("a dial to %s connected, want refused", addr)
	}
	if !errors.Is(err, syscall.ECONNREFUSED) {
		t.Fatalf("dial %s: %v, want connection refused", addr, err)
	}
}

// TestAccessLog runs a whole gated flow and checks that each request is logged
// and that neither tokens, cookies nor query strings ever are.
func TestAccessLog(t *testing.T) {
	h := newHarness(t, nil)
	h.store.set("my-app", 3000, privateRoute("bx_a"))
	h.serve("bx_a")
	const wrong = "wrongwrongwrongwrongwrongwrong22"
	cookies := http.Header{"Cookie": {testCookie + "; session=cookie-secret"}}

	h.get(testHost, "/dash?_token="+testToken+"&q=query-secret", nil)
	h.get(testHost, "/dash?q=query-secret", cookies)
	h.get(testHost, "/dash?_token="+wrong, nil)
	h.get(testHost, "/dash?_token="+wrong, cookies)
	h.dialer.fail(ErrUpstreamRefused)
	h.server.closeIdle()
	h.get(testHost, "/dash"+testLink, navigation())
	h.get(testHost, "/dash", cookies)
	h.get("nothing.example.com", "/dash"+testLink, nil)
	h.front.Close() // waits for the handlers, and so for their log lines

	logs := h.logs.String()
	for _, secret := range []string{testToken, wrong, "query-secret", "cookie-secret", "_token", "bbraft_token"} {
		if strings.Contains(logs, secret) {
			t.Errorf("the log contains %q:\n%s", secret, logs)
		}
	}
	var lines []string
	for line := range strings.Lines(logs) {
		if strings.Contains(line, `msg="edge: request"`) {
			lines = append(lines, line)
		}
	}
	if len(lines) != 7 {
		t.Fatalf("%d access log lines, want 7:\n%s", len(lines), logs)
	}
	for _, want := range []string{"host=" + testHost, "method=GET", "path=/dash ", "status=200", "bytes=15", "duration=", "route=port"} {
		if !strings.Contains(lines[1], want) {
			t.Errorf("line %q lacks %q", lines[1], want)
		}
	}
	if !strings.Contains(lines[6], "route=unknown") || !strings.Contains(lines[6], "status=404") {
		t.Errorf("line %q", lines[6])
	}
}
