package edge

// The re-check of open requests (watch.go): a view stream ends once its
// ticket's person loses the view, a hosted stream once its token retires, a
// stream a public route let in once the route is protected again, a failed
// check ends nothing, and the streams one check decides share it.

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// s17Every is the check interval of these tests.
const s17Every = 20 * time.Millisecond

// s17Harness is an edge with fast checks, a desktop ticket of person and a
// protected hosted port, both served by an echoing upgrade.
func s17Harness(t *testing.T) (*harness, uuid.UUID) {
	t.Helper()
	h := newHarness(t, func(o *Options) { o.watchEvery = s17Every })
	person := uuid.NewV7()
	h.store.set("my-app", desktopRouteKey, privateRoute("bx_a"))
	h.store.set("my-app", 3000, privateRoute("bx_a"))
	h.store.issue("my-app", testTicket, db.OpenTicket{
		SandboxID: "bx_a", Person: person, Kind: db.ViewDesktop, IssuedAt: h.clock.Now(), Current: true,
	})
	up := newUpstream(t, "bx_a")
	up.Config.Handler = http.HandlerFunc(echoUpgrade)
	h.dialer.addrs["bx_a"] = up.addr()
	return h, person
}

// s17Tunnel opens an upgraded connection through the edge to host with cookie
// (none when "": a public route forwards a cookie, and echoUpgrade refuses one)
// and checks that it echoes.
func s17Tunnel(t *testing.T, h *harness, host, path, cookie string) (net.Conn, *bufio.Reader) {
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
	header := ""
	if cookie != "" {
		header = "Cookie: " + cookie + "\r\n"
	}
	if _, err := io.WriteString(conn, "GET "+path+" HTTP/1.1\r\nHost: "+host+
		"\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n"+header+"\r\n"); err != nil {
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
	s17Echo(t, conn, reader, "hello\n")
	return conn, reader
}

func s17Echo(t *testing.T, conn net.Conn, reader *bufio.Reader, message string) {
	t.Helper()
	if _, err := io.WriteString(conn, message); err != nil {
		t.Fatalf("write %q: %v", message, err)
	}
	if got, err := reader.ReadString('\n'); err != nil || got != message {
		t.Fatalf("echo = %q, %v, want %q", got, err, message)
	}
}

// s17Ends waits for the edge to close the tunnel and fails with what if it
// does not within a second.
func s17Ends(t *testing.T, conn net.Conn, reader *bufio.Reader, what string) {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	_, err := reader.ReadString('\n')
	if ne, ok := errors.AsType[net.Error](err); ok && ne.Timeout() {
		t.Fatal(what)
	}
	if err == nil {
		t.Fatalf("%s: it still sent data", what)
	}
}

// s17Groups is how many checks run.
func s17Groups(h *harness) int {
	h.server.watches.mu.Lock()
	defer h.server.watches.mu.Unlock()
	return len(h.server.watches.groups)
}

func (f *fakeStore) s17Deny(person uuid.UUID) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.s17Denied == nil {
		f.s17Denied = map[uuid.UUID]bool{}
	}
	f.s17Denied[person] = true
}

func (f *fakeStore) s17FailAccess(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.s17AccessErr = err
}

func (f *fakeStore) s17Calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.s17AccessCalls
}

// TestS17ViewStreamEndsWhenAccessEnds: an open desktop stream ends once the
// person its ticket was issued to may no longer use the sandbox, and the watch
// is gone once it has.
func TestS17ViewStreamEndsWhenAccessEnds(t *testing.T) {
	h, person := s17Harness(t)
	conn, reader := s17Tunnel(t, h, viewDesktopHost, "/websockify?v=1", testViewCookiePlain)
	h.store.s17Deny(person)
	s17Ends(t, conn, reader, "the view stream outlived its ticket")
	deadline := time.Now().Add(5 * time.Second)
	for s17Groups(h) != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("%d checks still run after the stream ended", s17Groups(h))
		}
		time.Sleep(s17Every)
	}
}

// TestS17ViewStreamSurvivesFailedCheck: a check that fails ends nothing; the
// next one that says no does.
func TestS17ViewStreamSurvivesFailedCheck(t *testing.T) {
	h, person := s17Harness(t)
	conn, reader := s17Tunnel(t, h, viewDesktopHost, "/websockify?v=1", testViewCookiePlain)
	h.store.s17FailAccess(errors.New("database unreachable"))
	before := h.store.s17Calls()
	deadline := time.Now().Add(5 * time.Second)
	for h.store.s17Calls() < before+3 {
		if time.Now().After(deadline) {
			t.Fatal("the watch does not check")
		}
		time.Sleep(s17Every)
	}
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	s17Echo(t, conn, reader, "still here\n") // "a failed check ended the stream" if it fails
	h.store.s17FailAccess(nil)
	h.store.s17Deny(person)
	s17Ends(t, conn, reader, "the view stream outlived its ticket after failed checks")
}

// TestS17ViewStreamsShareOneCheck: two streams of one person on one view are one
// check, and the check stops with the last of them.
func TestS17ViewStreamsShareOneCheck(t *testing.T) {
	h, _ := s17Harness(t)
	first, _ := s17Tunnel(t, h, viewDesktopHost, "/websockify?v=1", testViewCookiePlain)
	second, _ := s17Tunnel(t, h, viewDesktopHost, "/websockify?v=1", testViewCookiePlain)
	if got := s17Groups(h); got != 1 {
		t.Fatalf("two streams of one person run %d checks, want 1", got)
	}
	_ = first.Close()
	_ = second.Close()
	deadline := time.Now().Add(5 * time.Second)
	for s17Groups(h) != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("%d checks still run after the streams closed", s17Groups(h))
		}
		time.Sleep(s17Every)
	}
}

// TestS17HostedStreamEndsWhenTokenRetired: an open stream of a hosted port ends
// once the token that admitted it is retired; until then it stays.
func TestS17HostedStreamEndsWhenTokenRetired(t *testing.T) {
	h, _ := s17Harness(t)
	conn, reader := s17Tunnel(t, h, testHost, "/ws?v=1", testCookie)
	time.Sleep(10 * s17Every)
	s17Echo(t, conn, reader, "unchanged route\n") // the token still matches
	retired := privateRoute("bx_a")
	retired.TokenSHA256 = nil
	h.store.set("my-app", 3000, retired)
	h.server.cache.drop("my-app") // what the hosted_ports trigger announces
	s17Ends(t, conn, reader, "the hosted stream outlived its retired token")
}

// s17PublicHarness is s17Harness with the desktop view and port 3000 public.
func s17PublicHarness(t *testing.T) *harness {
	t.Helper()
	h, _ := s17Harness(t)
	h.store.set("my-app", desktopRouteKey, publicRoute("bx_a"))
	h.store.set("my-app", 3000, publicRoute("bx_a"))
	h.server.cache.drop("my-app")
	return h
}

// s17Protect makes the route of key private again, as the API's protected call
// does, and drops the cache as its trigger announces.
func s17Protect(h *harness, key int) {
	h.store.set("my-app", key, privateRoute("bx_a"))
	h.server.cache.drop("my-app")
}

// TestS17PublicViewStreamEndsWhenProtected: a desktop stream that a public view
// let in, without a cookie, ends once the view is protected again; while it
// stays public the stream goes on.
func TestS17PublicViewStreamEndsWhenProtected(t *testing.T) {
	h := s17PublicHarness(t)
	conn, reader := s17Tunnel(t, h, viewDesktopHost, "/websockify?v=1", "")
	time.Sleep(3 * s17Every)
	s17Echo(t, conn, reader, "still public\n")
	s17Protect(h, desktopRouteKey)
	s17Ends(t, conn, reader, "the public view stream outlived its re-protect")
}

// TestS17PublicPortStreamEndsWhenProtected: the same for a hosted port.
func TestS17PublicPortStreamEndsWhenProtected(t *testing.T) {
	h := s17PublicHarness(t)
	conn, reader := s17Tunnel(t, h, testHost, "/ws?v=1", "")
	time.Sleep(3 * s17Every)
	s17Echo(t, conn, reader, "still public\n")
	s17Protect(h, 3000)
	s17Ends(t, conn, reader, "the public port stream outlived its re-protect")
}

// TestS17PublicStreamStaysWhilePublic: a route that stays public keeps its
// streams across checks.
func TestS17PublicStreamStaysWhilePublic(t *testing.T) {
	h := s17PublicHarness(t)
	view, viewReader := s17Tunnel(t, h, viewDesktopHost, "/websockify?v=1", "")
	port, portReader := s17Tunnel(t, h, testHost, "/ws?v=1", "")
	for tick := range 3 {
		time.Sleep(2 * s17Every)
		h.server.cache.drop("my-app") // every check reads the store again
		if err := view.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
			t.Fatal(err)
		}
		if err := port.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
			t.Fatal(err)
		}
		// "a public stream ended while its route stayed public" if either fails.
		s17Echo(t, view, viewReader, fmt.Sprintf("tick %d\n", tick))
		s17Echo(t, port, portReader, fmt.Sprintf("tick %d\n", tick))
	}
}

// TestS17PublicStreamsCheckEach: one public stream of a view and one of a port
// of the same subdomain are a check each, and both stop with their streams.
func TestS17PublicStreamsCheckEach(t *testing.T) {
	h := s17PublicHarness(t)
	view, _ := s17Tunnel(t, h, viewDesktopHost, "/websockify?v=1", "")
	port, _ := s17Tunnel(t, h, testHost, "/ws?v=1", "")
	if got := s17Groups(h); got != 2 {
		t.Fatalf("a public view stream and a public port stream run %d checks, want 2", got)
	}
	_ = view.Close()
	_ = port.Close()
	deadline := time.Now().Add(5 * time.Second)
	for s17Groups(h) != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("%d public checks still run after the streams closed", s17Groups(h))
		}
		time.Sleep(s17Every)
	}
}

// TestS17WatchJoinWithoutCheck: a spec without a check starts no watch.
func TestS17WatchJoinWithoutCheck(t *testing.T) {
	w := newAccessWatches(s17Every, slog.New(slog.DiscardHandler))
	ctx, leave := w.join(context.Background(), watchSpec{})
	leave()
	if ctx.Err() == nil {
		t.Error("leaving does not end the request's context")
	}
	if len(w.groups) != 0 {
		t.Error("a request without a check started one")
	}
}
