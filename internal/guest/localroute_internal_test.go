package guest

import (
	"context"
	"encoding/json/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/guest/guestcall"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// localServe serves h on a unix socket (so the peer's credentials are
// recorded) and returns a client for it.
func localServe(t *testing.T, h *socketHandler) *http.Client {
	t.Helper()
	path := filepath.Join(gcallSocketDir(t), "guest.sock")
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	srv := h.httpServer(ctx)
	go srv.Serve(ln)
	t.Cleanup(func() {
		cancel()
		srv.Close()
	})
	client := guestcall.NewClient(path)
	t.Cleanup(client.CloseIdleConnections)
	return client
}

// TestGuestLocalRoutes: /local/ paths are answered by the agent itself and
// never reach the node; POST /local/desktop starts the desktop.
func TestGuestLocalRoutes(t *testing.T) {
	e := gcallNewEnv(t, nil)
	node := e.open(t)
	h := e.svc.newSocketHandler()
	var starts atomic.Int32
	var fail atomic.Bool
	h.desktop = func(context.Context) (*nodev1.Desktop, error) {
		starts.Add(1)
		if fail.Load() {
			return nil, status.Error(codes.Unimplemented, "this image has no desktop")
		}
		return &nodev1.Desktop{Message: "starting"}, nil
	}
	client := localServe(t, h)
	do := func(method, path string) gcallReply {
		t.Helper()
		return gcallAwait(t, gcallStart(t.Context(), client, method, guestcall.BaseURL+path, []byte("ignored")))
	}

	for _, p := range []string{guestcall.LocalDesktopPath, "/local/desktop?x=1", "/x/../local/desktop", "/local//desktop"} {
		r := do("POST", p)
		var d guestcall.Desktop
		if r.status != http.StatusOK || r.header.Get(guestcall.CodeHeader) != "" || json.Unmarshal(r.body, &d) != nil ||
			d.Ready || d.Message != "starting" {
			t.Fatalf("POST %s: %d %q %s", p, r.status, r.header.Get(guestcall.CodeHeader), r.body)
		}
	}
	if n := starts.Load(); n != 4 {
		t.Fatalf("desktop started %d times, want 4", n)
	}

	r := do("GET", guestcall.LocalDesktopPath)
	gcallWantFailure(t, r, http.StatusMethodNotAllowed, "INVALID_ARGUMENT")
	if r.header.Get("Allow") != "POST" {
		t.Fatalf("Allow %q", r.header.Get("Allow"))
	}
	gcallWantFailure(t, do("POST", "/local/nope"), http.StatusNotFound, "NOT_FOUND")
	gcallWantFailure(t, do("POST", "/local"), http.StatusNotFound, "NOT_FOUND")
	gcallWantFailure(t, do("GET", "/local/"), http.StatusNotFound, "NOT_FOUND")
	fail.Store(true)
	gcallWantFailure(t, do("POST", guestcall.LocalDesktopPath), http.StatusNotImplemented, "UNIMPLEMENTED")
	if n := starts.Load(); n != 5 {
		t.Fatalf("desktop started %d times, want 5", n)
	}

	// None of it reached the node: the next ordinary call is the first one
	// it sees.
	if n := e.pending(); n != 0 {
		t.Fatalf("%d calls pending at the node", n)
	}
	reply := gcallStart(t.Context(), client, "GET", guestcall.BaseURL+"/api/v1/sandboxes/self", nil)
	call := node.recv(t)
	if call.Path != "/api/v1/sandboxes/self" {
		t.Fatalf("the node's first call is %s", call.Path)
	}
	node.send(t, &nodev1.GuestCallResult{CallId: call.CallId, Status: 200})
	gcallAwait(t, reply)
}

// TestGuestLocalRoutesPeer: only the allowed uids may use the local routes;
// a connection whose peer is unknown (not a unix socket) may not either.
func TestGuestLocalRoutesPeer(t *testing.T) {
	e := gcallNewEnv(t, nil)
	h := e.svc.newSocketHandler()
	var starts atomic.Int32
	h.desktop = func(context.Context) (*nodev1.Desktop, error) {
		starts.Add(1)
		return &nodev1.Desktop{Ready: true, Port: 6080}, nil
	}
	if want := []int{0, e.svc.uid}; len(h.localUIDs) != 2 || h.localUIDs[0] != want[0] || h.localUIDs[1] != want[1] {
		t.Fatalf("local uids %v, want root and the sandbox user %v", h.localUIDs, want)
	}
	h.localUIDs = []int{os.Getuid() + 1} // not this process, nor root unless it is
	client := localServe(t, h)
	r := gcallAwait(t, gcallStart(t.Context(), client, "POST", guestcall.BaseURL+guestcall.LocalDesktopPath, nil))
	gcallWantFailure(t, r, http.StatusForbidden, "PERMISSION_DENIED")
	// Unknown routes are refused the same way: nothing is told to others.
	r = gcallAwait(t, gcallStart(t.Context(), client, "POST", guestcall.BaseURL+"/local/nope", nil))
	gcallWantFailure(t, r, http.StatusForbidden, "PERMISSION_DENIED")

	h2 := e.svc.newSocketHandler()
	h2.desktop = h.desktop
	tcp := httptest.NewServer(h2)
	t.Cleanup(tcp.Close)
	r = gcallAwait(t, gcallStart(t.Context(), tcp.Client(), "POST", tcp.URL+guestcall.LocalDesktopPath, nil))
	gcallWantFailure(t, r, http.StatusForbidden, "PERMISSION_DENIED")
	if n := starts.Load(); n != 0 {
		t.Fatalf("desktop started %d times by refused callers", n)
	}
}
