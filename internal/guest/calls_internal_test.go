package guest

// Guest-call tests: the agent's unix socket on one side, a test "node" holding
// the Calls stream over bufconn on the other. No root and no VM.

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/nathabonfim59/bamboo-raft/internal/guest/guestcall"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

type gcallFreezer struct{}

func (gcallFreezer) Freeze() error { return nil }
func (gcallFreezer) Thaw() error   { return nil }

// gcallEnv is a service registered on a bufconn gRPC server.
type gcallEnv struct {
	svc    *Service
	server *grpc.Server
	client guestv1.GuestClient
}

func gcallNewEnv(t *testing.T, log *slog.Logger) *gcallEnv {
	t.Helper()
	svc, err := New(Config{
		Log:         log,
		UID:         os.Getuid(),
		GID:         os.Getgid(),
		NoSetGroups: true,
		HomeRoot:    t.TempDir(),
		TmpRoot:     t.TempDir(),
		Freezer:     gcallFreezer{},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := svc.Shutdown(context.Background()); err != nil {
			t.Errorf("shutdown: %v", err)
		}
	})
	lis := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	svc.Register(server)
	go server.Serve(lis)
	t.Cleanup(server.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		// Fixed windows, so a node that stops reading blocks the guest's Send.
		grpc.WithInitialWindowSize(1<<16),
		grpc.WithInitialConnWindowSize(1<<16))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return &gcallEnv{svc: svc, server: server, client: guestv1.NewGuestClient(conn)}
}

func (e *gcallEnv) active() *callStream {
	e.svc.calls.mu.Lock()
	defer e.svc.calls.mu.Unlock()
	return e.svc.calls.current
}

func (e *gcallEnv) pending() int {
	e.svc.calls.mu.Lock()
	defer e.svc.calls.mu.Unlock()
	if e.svc.calls.current == nil {
		return 0
	}
	return len(e.svc.calls.current.pending)
}

// gcallNode is the node's end of one Calls stream.
type gcallNode struct {
	stream grpc.BidiStreamingClient[nodev1.GuestCallResult, nodev1.GuestCall]
	cancel context.CancelFunc
}

// open opens a Calls stream and waits until the guest made it the active one.
func (e *gcallEnv) open(t *testing.T) *gcallNode {
	t.Helper()
	previous := e.active()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	t.Cleanup(cancel)
	stream, err := e.client.Calls(ctx)
	if err != nil {
		t.Fatal(err)
	}
	gcallWait(t, "the new stream to become active", func() bool {
		current := e.active()
		return current != nil && current != previous
	})
	return &gcallNode{stream: stream, cancel: cancel}
}

func (n *gcallNode) recv(t *testing.T) *nodev1.GuestCall {
	t.Helper()
	call, err := n.stream.Recv()
	if err != nil {
		t.Fatalf("node recv: %v", err)
	}
	return call
}

func (n *gcallNode) send(t *testing.T, res *nodev1.GuestCallResult) {
	t.Helper()
	if err := n.stream.Send(res); err != nil {
		t.Fatalf("node send: %v", err)
	}
}

func gcallWait(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// gcallSocketDir is a short temp directory: unix socket paths are limited to
// about 100 bytes, which t.TempDir can exceed.
func gcallSocketDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "gc")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	return dir
}

// serveAt runs ServeSocket until the returned stop, which reports its error.
func (e *gcallEnv) serveAt(t *testing.T, path string) (stop func() error) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- e.svc.ServeSocket(ctx, path) }()
	stop = sync.OnceValue(func() error {
		cancel()
		select {
		case err := <-done:
			return err
		case <-time.After(10 * time.Second):
			return errors.New("ServeSocket did not return")
		}
	})
	t.Cleanup(func() { stop() })
	gcallWait(t, "the socket", func() bool {
		info, err := os.Stat(path)
		if err != nil || info.Mode().Type() != fs.ModeSocket || info.Mode().Perm() != 0o666 {
			return false
		}
		conn, err := net.Dial("unix", path)
		if err != nil {
			return false
		}
		conn.Close()
		return true
	})
	return stop
}

// serve starts the socket and returns a client for it.
func (e *gcallEnv) serve(t *testing.T) *http.Client {
	t.Helper()
	path := filepath.Join(gcallSocketDir(t), "guest.sock")
	e.serveAt(t, path)
	client := guestcall.NewClient(path)
	t.Cleanup(client.CloseIdleConnections)
	return client
}

type gcallReply struct {
	status int
	header http.Header
	body   []byte
	err    error
}

// gcallStart sends one request in the background.
func gcallStart(ctx context.Context, client *http.Client, method, url string, body []byte) <-chan gcallReply {
	out := make(chan gcallReply, 1)
	go func() {
		req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(body))
		if err != nil {
			out <- gcallReply{err: err}
			return
		}
		resp, err := client.Do(req)
		if err != nil {
			out <- gcallReply{err: err}
			return
		}
		defer resp.Body.Close()
		data, err := io.ReadAll(resp.Body)
		out <- gcallReply{status: resp.StatusCode, header: resp.Header, body: data, err: err}
	}()
	return out
}

func gcallAwait(t *testing.T, ch <-chan gcallReply) gcallReply {
	t.Helper()
	select {
	case r := <-ch:
		if r.err != nil {
			t.Fatalf("request: %v", r.err)
		}
		return r
	case <-time.After(10 * time.Second):
		t.Fatal("no response")
		return gcallReply{}
	}
}

func gcallWantFailure(t *testing.T, r gcallReply, httpStatus int, code string) guestcall.Failure {
	t.Helper()
	if r.status != httpStatus || r.header.Get(guestcall.CodeHeader) != code {
		t.Fatalf("status %d, code %q, body %s; want %d %s",
			r.status, r.header.Get(guestcall.CodeHeader), r.body, httpStatus, code)
	}
	if ct := r.header.Get("Content-Type"); ct != "application/json" {
		t.Fatalf("Content-Type %q", ct)
	}
	var f guestcall.Failure
	if err := json.Unmarshal(r.body, &f); err != nil {
		t.Fatalf("failure body %q: %v", r.body, err)
	}
	if f.Code != code || f.Message == "" {
		t.Fatalf("failure body %+v, want code %s and a message", f, code)
	}
	return f
}

func TestGuestCallRoundTrip(t *testing.T) {
	e := gcallNewEnv(t, nil)
	client := e.serve(t)
	node := e.open(t)

	reply := gcallStart(t.Context(), client, "POST",
		guestcall.BaseURL+"/api/v1/sandboxes/self/host?port=80&a=%2F", []byte(`{"port":80}`))
	call := node.recv(t)
	if call.SandboxId != "" {
		t.Errorf("sandbox_id %q, want empty", call.SandboxId)
	}
	if call.CallId != 1 || call.Method != "POST" || call.Path != "/api/v1/sandboxes/self/host?port=80&a=%2F" ||
		string(call.Body) != `{"port":80}` {
		t.Errorf("call %v", call)
	}
	// A result nobody waits for is ignored.
	node.send(t, &nodev1.GuestCallResult{CallId: 999, Status: 500, Body: []byte("not yours")})
	node.send(t, &nodev1.GuestCallResult{CallId: call.CallId, Status: 201, ContentType: "application/json", Body: []byte(`{"ok":true}`)})
	r := gcallAwait(t, reply)
	if r.status != 201 || r.header.Get("Content-Type") != "application/json" || string(r.body) != `{"ok":true}` {
		t.Fatalf("response %d %v %q", r.status, r.header, r.body)
	}
	if _, ok := r.header[guestcall.CodeHeader]; ok {
		t.Fatalf("platform answer carries %s", guestcall.CodeHeader)
	}
	// A duplicate of a finished call's result is ignored too.
	node.send(t, &nodev1.GuestCallResult{CallId: call.CallId, Status: 500})

	// Two calls at once get their own ids and their own answers, in any order.
	first := gcallStart(t.Context(), client, "GET", guestcall.BaseURL+"/first", nil)
	a := node.recv(t)
	second := gcallStart(t.Context(), client, "DELETE", guestcall.BaseURL+"/second", nil)
	b := node.recv(t)
	if a.CallId != 2 || b.CallId != 3 || a.SandboxId != "" || b.SandboxId != "" {
		t.Fatalf("calls %v, %v", a, b)
	}
	node.send(t, &nodev1.GuestCallResult{CallId: b.CallId, Status: 404, Body: []byte("<html>second")})
	r = gcallAwait(t, second)
	if r.status != 404 || string(r.body) != "<html>second" {
		t.Fatalf("second: %d %q", r.status, r.body)
	}
	if ct, ok := r.header["Content-Type"]; ok {
		t.Fatalf("Content-Type %q invented for a result without one", ct)
	}
	node.send(t, &nodev1.GuestCallResult{CallId: a.CallId, Status: 200, Body: []byte("first")})
	if r = gcallAwait(t, first); r.status != 200 || string(r.body) != "first" {
		t.Fatalf("first: %d %q", r.status, r.body)
	}
}

func TestGuestCallNoStream(t *testing.T) {
	e := gcallNewEnv(t, nil)
	client := e.serve(t)
	start := time.Now()
	r := gcallAwait(t, gcallStart(t.Context(), client, "GET", guestcall.BaseURL+"/x", nil))
	gcallWantFailure(t, r, http.StatusServiceUnavailable, "UNAVAILABLE")
	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("took %s, want an immediate answer", took)
	}
}

// gcallFrames counts the stack frames of all goroutines naming fn.
func gcallFrames(fn string) int {
	buf := make([]byte, 4<<20)
	n := runtime.Stack(buf, true)
	return strings.Count(string(buf[:n]), fn)
}

// gcallRecvGoroutines counts the receive goroutines of Calls streams.
func gcallRecvGoroutines() int { return gcallFrames("guest.(*Service).Calls.func") }

// A node that stops reading blocks the guest's Send on flow control. Calls
// queued behind it must still honor their timeout and their client's cancel,
// and a call that gave up is never sent.
func TestGuestCallBlockedSend(t *testing.T) {
	e := gcallNewEnv(t, nil)
	client := e.serve(t)
	h := e.svc.newSocketHandler()
	h.timeout = 100 * time.Millisecond
	short := httptest.NewServer(h)
	t.Cleanup(short.Close)
	node := e.open(t)
	big := make([]byte, guestcall.MaxBody)

	// The first send fits in gRPC's write buffer; the second one blocks.
	first := gcallStart(t.Context(), client, "POST", guestcall.BaseURL+"/first", big)
	gcallWait(t, "the first call", func() bool { return e.pending() == 1 })
	second := gcallStart(t.Context(), client, "POST", guestcall.BaseURL+"/second", big)
	gcallWait(t, "the second call", func() bool { return e.pending() == 2 })
	time.Sleep(200 * time.Millisecond)
	if gcallFrames("guest.(*guestCalls).send(") != 1 {
		t.Fatal("no call is blocked in Send")
	}

	r := gcallAwait(t, gcallStart(t.Context(), short.Client(), "GET", short.URL+"/times-out", nil))
	gcallWantFailure(t, r, http.StatusGatewayTimeout, "DEADLINE_EXCEEDED")

	ctx, cancel := context.WithCancel(t.Context())
	canceled := gcallStart(ctx, client, "GET", guestcall.BaseURL+"/canceled", nil)
	gcallWait(t, "the third call", func() bool { return e.pending() == 3 })
	cancel()
	<-canceled
	gcallWait(t, "the canceled call to be dropped", func() bool { return e.pending() == 2 })

	// The node reads again: it gets the two live calls and then the next one,
	// never those that gave up.
	for _, want := range []string{"/first", "/second"} {
		call := node.recv(t)
		if call.Path != want {
			t.Fatalf("node got %s, want %s", call.Path, want)
		}
		node.send(t, &nodev1.GuestCallResult{CallId: call.CallId, Status: 200})
	}
	gcallAwait(t, first)
	gcallAwait(t, second)
	next := gcallStart(t.Context(), client, "GET", guestcall.BaseURL+"/next", nil)
	call := node.recv(t)
	if call.Path != "/next" {
		t.Fatalf("node got %s, want /next", call.Path)
	}
	node.send(t, &nodev1.GuestCallResult{CallId: call.CallId, Status: 200})
	gcallAwait(t, next)
}

func TestGuestCallStreamReplaced(t *testing.T) {
	e := gcallNewEnv(t, nil)
	client := e.serve(t)
	old := e.open(t)
	reply := gcallStart(t.Context(), client, "POST", guestcall.BaseURL+"/old", []byte("{}"))
	old.recv(t)

	node := e.open(t)
	gcallWantFailure(t, gcallAwait(t, reply), http.StatusServiceUnavailable, "UNAVAILABLE")
	if _, err := old.stream.Recv(); status.Code(err) != codes.Aborted {
		t.Fatalf("replaced stream ended with %v, want Aborted", err)
	}

	// The old call is not sent again: the first thing the new stream sees is
	// the next call, numbered from 1.
	next := gcallStart(t.Context(), client, "GET", guestcall.BaseURL+"/new", nil)
	call := node.recv(t)
	if call.Path != "/new" || call.CallId != 1 {
		t.Fatalf("new stream got %v", call)
	}
	node.send(t, &nodev1.GuestCallResult{CallId: 1, Status: 204})
	if r := gcallAwait(t, next); r.status != 204 {
		t.Fatalf("status %d", r.status)
	}

	// No receive goroutine outlives its replaced stream, even though the old
	// clients never hang up.
	for range 20 {
		replaced := node
		node = e.open(t)
		if _, err := replaced.stream.Recv(); status.Code(err) != codes.Aborted {
			t.Fatalf("replaced stream ended with %v, want Aborted", err)
		}
	}
	gcallWait(t, "one receive goroutine", func() bool { return gcallRecvGoroutines() == 1 })
	node.cancel()
	gcallWait(t, "no receive goroutine", func() bool { return gcallRecvGoroutines() == 0 })
}

func TestGuestCallStreamEnded(t *testing.T) {
	for _, tt := range []struct {
		name string
		end  func(t *testing.T, n *gcallNode)
	}{
		{"half-close", func(t *testing.T, n *gcallNode) {
			if err := n.stream.CloseSend(); err != nil {
				t.Fatal(err)
			}
			if _, err := n.stream.Recv(); !errors.Is(err, io.EOF) {
				t.Fatalf("handler returned %v, want OK", err)
			}
		}},
		{"cancel", func(_ *testing.T, n *gcallNode) { n.cancel() }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := gcallNewEnv(t, nil)
			client := e.serve(t)
			node := e.open(t)
			first := gcallStart(t.Context(), client, "POST", guestcall.BaseURL+"/one", []byte("{}"))
			second := gcallStart(t.Context(), client, "POST", guestcall.BaseURL+"/two", []byte("{}"))
			node.recv(t)
			node.recv(t)
			tt.end(t, node)
			gcallWantFailure(t, gcallAwait(t, first), http.StatusServiceUnavailable, "UNAVAILABLE")
			gcallWantFailure(t, gcallAwait(t, second), http.StatusServiceUnavailable, "UNAVAILABLE")
			gcallWait(t, "no active stream", func() bool { return e.active() == nil })
			r := gcallAwait(t, gcallStart(t.Context(), client, "GET", guestcall.BaseURL+"/gone", nil))
			gcallWantFailure(t, r, http.StatusServiceUnavailable, "UNAVAILABLE")

			// Neither lost call is sent again on the next stream.
			again := e.open(t)
			next := gcallStart(t.Context(), client, "GET", guestcall.BaseURL+"/three", nil)
			call := again.recv(t)
			if call.Path != "/three" {
				t.Fatalf("new stream got %v", call)
			}
			again.send(t, &nodev1.GuestCallResult{CallId: call.CallId, Status: 200})
			gcallAwait(t, next)
		})
	}
}

func TestGuestCallFailureResults(t *testing.T) {
	e := gcallNewEnv(t, nil)
	client := e.serve(t)
	node := e.open(t)
	for _, tt := range []struct {
		name       string
		result     *nodev1.GuestCallResult
		httpStatus int
		code       string
	}{
		{"unavailable", &nodev1.GuestCallResult{Code: uint32(codes.Unavailable), Message: "m"}, 503, "UNAVAILABLE"},
		{"deadline", &nodev1.GuestCallResult{Code: uint32(codes.DeadlineExceeded), Message: "m"}, 504, "DEADLINE_EXCEEDED"},
		{"exhausted", &nodev1.GuestCallResult{Code: uint32(codes.ResourceExhausted), Message: "m"}, 429, "RESOURCE_EXHAUSTED"},
		{"invalid", &nodev1.GuestCallResult{Code: uint32(codes.InvalidArgument), Message: "m"}, 400, "INVALID_ARGUMENT"},
		{"internal", &nodev1.GuestCallResult{Code: uint32(codes.Internal), Message: "m"}, 502, "INTERNAL"},
		{"unexpected code", &nodev1.GuestCallResult{Code: uint32(codes.NotFound), Message: "m"}, 502, "INTERNAL"},
		{"code beats status", &nodev1.GuestCallResult{Code: uint32(codes.Unavailable), Message: "m", Status: 200}, 503, "UNAVAILABLE"},
		{"no status", &nodev1.GuestCallResult{}, 502, "INTERNAL"},
		{"status too low", &nodev1.GuestCallResult{Status: 99}, 502, "INTERNAL"},
		{"status too high", &nodev1.GuestCallResult{Status: 600}, 502, "INTERNAL"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			reply := gcallStart(t.Context(), client, "GET", guestcall.BaseURL+"/x", nil)
			tt.result.CallId = node.recv(t).CallId
			node.send(t, tt.result)
			f := gcallWantFailure(t, gcallAwait(t, reply), tt.httpStatus, tt.code)
			if tt.result.Code != 0 && f.Message != "m" {
				t.Fatalf("message %q, want the node's", f.Message)
			}
		})
	}
}

func TestGuestCallTimeout(t *testing.T) {
	e := gcallNewEnv(t, nil)
	h := e.svc.newSocketHandler()
	if h.timeout != 35*time.Second {
		t.Fatalf("default timeout %s, want 35s", h.timeout)
	}
	h.timeout = 50 * time.Millisecond
	short := httptest.NewServer(h)
	t.Cleanup(short.Close)
	node := e.open(t)

	reply := gcallStart(t.Context(), short.Client(), "GET", short.URL+"/slow", nil)
	call := node.recv(t)
	gcallWantFailure(t, gcallAwait(t, reply), http.StatusGatewayTimeout, "DEADLINE_EXCEEDED")
	if n := e.pending(); n != 0 {
		t.Fatalf("%d calls still pending after the timeout", n)
	}

	// The late result is ignored and the stream keeps working.
	node.send(t, &nodev1.GuestCallResult{CallId: call.CallId, Status: 200, Body: []byte("late")})
	client := e.serve(t)
	next := gcallStart(t.Context(), client, "GET", guestcall.BaseURL+"/next", nil)
	node.send(t, &nodev1.GuestCallResult{CallId: node.recv(t).CallId, Status: 200, Body: []byte("next")})
	if r := gcallAwait(t, next); string(r.body) != "next" {
		t.Fatalf("body %q", r.body)
	}
}

func TestGuestCallClientGone(t *testing.T) {
	e := gcallNewEnv(t, nil)
	client := e.serve(t)
	node := e.open(t)
	ctx, cancel := context.WithCancel(t.Context())
	reply := gcallStart(ctx, client, "GET", guestcall.BaseURL+"/x", nil)
	node.recv(t)
	cancel()
	if r := <-reply; !errors.Is(r.err, context.Canceled) {
		t.Fatalf("request error %v", r.err)
	}
	gcallWait(t, "the call to be dropped", func() bool { return e.pending() == 0 })
}

func TestGuestCallBodyLimit(t *testing.T) {
	e := gcallNewEnv(t, nil)
	client := e.serve(t)
	node := e.open(t)

	r := gcallAwait(t, gcallStart(t.Context(), client, "POST", guestcall.BaseURL+"/over", make([]byte, guestcall.MaxBody+1)))
	gcallWantFailure(t, r, http.StatusRequestEntityTooLarge, "INVALID_ARGUMENT")

	// Exactly the limit goes through, both ways, and is the first call the
	// node sees.
	big := bytes.Repeat([]byte("a"), guestcall.MaxBody)
	reply := gcallStart(t.Context(), client, "POST", guestcall.BaseURL+"/max", big)
	call := node.recv(t)
	if call.Path != "/max" || !bytes.Equal(call.Body, big) {
		t.Fatalf("node got %s with %d bytes", call.Path, len(call.Body))
	}
	node.send(t, &nodev1.GuestCallResult{CallId: call.CallId, Status: 200, Body: big})
	if r := gcallAwait(t, reply); !bytes.Equal(r.body, big) {
		t.Fatalf("got %d bytes back", len(r.body))
	}
}

func TestGuestCallInFlightLimit(t *testing.T) {
	e := gcallNewEnv(t, nil)
	client := e.serve(t)
	node := e.open(t)

	replies := make([]<-chan gcallReply, 64)
	ids := make([]uint64, len(replies))
	for i := range replies {
		replies[i] = gcallStart(t.Context(), client, "GET", guestcall.BaseURL+"/held", nil)
	}
	for i := range ids {
		ids[i] = node.recv(t).CallId
	}
	for _, body := range [][]byte{nil, make([]byte, guestcall.MaxBody)} {
		r := gcallAwait(t, gcallStart(t.Context(), client, "POST", guestcall.BaseURL+"/65th", body))
		gcallWantFailure(t, r, http.StatusTooManyRequests, "RESOURCE_EXHAUSTED")
	}
	for _, id := range ids {
		node.send(t, &nodev1.GuestCallResult{CallId: id, Status: 200})
	}
	for _, reply := range replies {
		if r := gcallAwait(t, reply); r.status != 200 {
			t.Fatalf("status %d %s", r.status, r.body)
		}
	}
	// The slots are free again.
	next := gcallStart(t.Context(), client, "GET", guestcall.BaseURL+"/after", nil)
	node.send(t, &nodev1.GuestCallResult{CallId: node.recv(t).CallId, Status: 200})
	if r := gcallAwait(t, next); r.status != 200 {
		t.Fatalf("status %d %s", r.status, r.body)
	}
}

// A path that is not a path, or cannot travel in a protobuf string, is refused
// without harming the stream.
func TestGuestCallBadPath(t *testing.T) {
	e := gcallNewEnv(t, nil)
	path := filepath.Join(gcallSocketDir(t), "guest.sock")
	e.serveAt(t, path)
	node := e.open(t)
	for _, target := range []string{"mailto:someone@example.test", "/a?q=\xff"} {
		conn, err := net.Dial("unix", path)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		conn.SetDeadline(time.Now().Add(10 * time.Second))
		if _, err := io.WriteString(conn, "GET "+target+" HTTP/1.1\r\nHost: guest\r\nConnection: close\r\n\r\n"); err != nil {
			t.Fatal(err)
		}
		resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		gcallWantFailure(t, gcallReply{status: resp.StatusCode, header: resp.Header, body: body},
			http.StatusBadRequest, "INVALID_ARGUMENT")
	}
	client := guestcall.NewClient(path)
	t.Cleanup(client.CloseIdleConnections)
	reply := gcallStart(t.Context(), client, "GET", guestcall.BaseURL+"/fine", nil)
	call := node.recv(t)
	if call.Path != "/fine" {
		t.Fatalf("node got %v", call)
	}
	node.send(t, &nodev1.GuestCallResult{CallId: call.CallId, Status: 200})
	gcallAwait(t, reply)
}

// gcallBrokenStream is a stream whose Send fails.
type gcallBrokenStream struct {
	grpc.BidiStreamingServer[nodev1.GuestCallResult, nodev1.GuestCall]
}

func (gcallBrokenStream) Send(*nodev1.GuestCall) error { return errors.New("broken") }

func TestGuestCallSendFailure(t *testing.T) {
	var calls guestCalls
	cs := newCallStream(gcallBrokenStream{})
	if err := calls.attach(cs); err != nil {
		t.Fatal(err)
	}
	res := calls.do(t.Context(), time.Minute, "GET", "/x", nil)
	if codes.Code(res.Code) != codes.Unavailable {
		t.Fatalf("result %v", res)
	}
	if len(cs.pending) != 0 {
		t.Fatalf("%d calls still pending", len(cs.pending))
	}
}

func TestGuestCallShutdownEndsStream(t *testing.T) {
	e := gcallNewEnv(t, nil)
	client := e.serve(t)
	node := e.open(t)
	reply := gcallStart(t.Context(), client, "GET", guestcall.BaseURL+"/x", nil)
	node.recv(t)

	if err := e.svc.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	gcallWantFailure(t, gcallAwait(t, reply), http.StatusServiceUnavailable, "UNAVAILABLE")
	if _, err := node.stream.Recv(); status.Code(err) != codes.Unavailable {
		t.Fatalf("stream ended with %v, want Unavailable", err)
	}
	late, err := e.client.Calls(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := late.Recv(); status.Code(err) != codes.Unavailable {
		t.Fatalf("stream opened after shutdown ended with %v, want Unavailable", err)
	}
	// With the stream gone a graceful stop does not wait for the node.
	stopped := make(chan struct{})
	go func() {
		e.server.GracefulStop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("GracefulStop still waiting")
	}
}

// gcallLogBuffer collects log output written from handler goroutines.
type gcallLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *gcallLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *gcallLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestGuestCallLogsNoBodyOrQuery(t *testing.T) {
	var logs gcallLogBuffer
	e := gcallNewEnv(t, slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	client := e.serve(t)
	node := e.open(t)
	reply := gcallStart(t.Context(), client, "POST", guestcall.BaseURL+"/api/thing?token=query-secret", []byte("request-secret"))
	node.send(t, &nodev1.GuestCallResult{CallId: node.recv(t).CallId, Status: 201, Body: []byte("response-secret")})
	gcallAwait(t, reply)
	gcallWait(t, "the log line", func() bool { return strings.Contains(logs.String(), "guest call") })
	out := logs.String()
	for _, want := range []string{"method=POST", "path=/api/thing", "status=201", "duration="} {
		if !strings.Contains(out, want) {
			t.Errorf("log lacks %q: %s", want, out)
		}
	}
	if strings.Contains(out, "secret") {
		t.Errorf("log leaks a body or the query: %s", out)
	}
}

func TestServeSocketLifecycle(t *testing.T) {
	e := gcallNewEnv(t, nil)
	dir := filepath.Join(gcallSocketDir(t), "run", "bbraft")
	path := filepath.Join(dir, "guest.sock")

	stop := e.serveAt(t, path) // waits for mode 0666
	info, err := os.Stat(dir)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o755 {
		t.Errorf("parent mode %v, want 0755", info.Mode().Perm())
	}
	if err := stop(); err != nil {
		t.Fatalf("ServeSocket: %v", err)
	}
	if _, err := os.Lstat(path); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("socket left behind: %v", err)
	}

	// A socket an earlier agent left behind is replaced.
	stale, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	stale.SetUnlinkOnClose(false)
	stale.Close()
	stop = e.serveAt(t, path)
	client := guestcall.NewClient(path)
	t.Cleanup(client.CloseIdleConnections)
	r := gcallAwait(t, gcallStart(t.Context(), client, "GET", guestcall.BaseURL+"/x", nil))
	gcallWantFailure(t, r, http.StatusServiceUnavailable, "UNAVAILABLE")
	if err := stop(); err != nil {
		t.Fatalf("ServeSocket: %v", err)
	}
}

func TestServeSocketErrors(t *testing.T) {
	e := gcallNewEnv(t, nil)
	dir := gcallSocketDir(t)
	file := filepath.Join(dir, "file")
	if err := os.WriteFile(file, []byte("keep me"), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, path := range map[string]string{
		"not a socket":     file,
		"parent is a file": filepath.Join(file, "guest.sock"),
		"path too long":    filepath.Join(dir, strings.Repeat("x", 200)),
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			if err := e.svc.ServeSocket(ctx, path); err == nil {
				t.Fatal("no error")
			}
		})
	}
	if data, err := os.ReadFile(file); err != nil || string(data) != "keep me" {
		t.Fatalf("regular file damaged: %q, %v", data, err)
	}
}
