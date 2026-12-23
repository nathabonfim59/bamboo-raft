package guestcalls

// The pump against nodefake over real gRPC: nodefake.GuestCall plays the
// in-VM tool, a stub mux plays the api role's protected routes.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	encjson "encoding/json/v2"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const (
	gcNodeID = "node-a"
	gcOwner  = "0193a5c4-0000-7000-8000-00000000a11c"
)

// gcSeen is one request the stub handler received.
type gcSeen struct {
	method, path, pattern, contentType, body, requestID string
	identity                                            auth.Identity
	hasIdentity                                         bool
}

// gcLogBuffer is a goroutine-safe log sink.
type gcLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *gcLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *gcLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// gcHarness is a nodefake served over gRPC on loopback, a pump dialing it
// and a stub handler.
type gcHarness struct {
	t    *testing.T
	fake *nodefake.Node
	addr string
	logs *gcLogBuffer

	mu       sync.Mutex
	seen     []gcSeen
	reply    func(w http.ResponseWriter, r *http.Request) // nil: echo 200
	targets  map[string][2]string                         // sandbox → owner, node
	ownerErr error
	kill     context.CancelFunc // ends the current stream
	nodes    []string

	dials atomic.Int64
}

// gcStart starts a nodefake gRPC server and returns a harness whose pump
// is not running yet.
func gcStart(t *testing.T) *gcHarness {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	fake := nodefake.New(gcNodeID, t.TempDir())
	fake.Register(srv)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	return &gcHarness{
		t: t, fake: fake, addr: lis.Addr().String(), logs: &gcLogBuffer{},
		targets: map[string][2]string{}, nodes: []string{gcNodeID},
	}
}

// gcVM creates a READY VM and registers it in the owner table on node.
func (h *gcHarness) gcVM(node string) string {
	h.t.Helper()
	id := ids.Sandbox()
	if _, err := h.fake.CreateVM(h.t.Context(), &nodev1.CreateVMRequest{SandboxId: id}); err != nil {
		h.t.Fatalf("create vm: %v", err)
	}
	h.mu.Lock()
	h.targets[id] = [2]string{gcOwner, node}
	h.mu.Unlock()
	return id
}

// gcClient is a test GuestCallsClient whose stream the harness can end.
type gcClient struct {
	nodev1.NodeClient
	cc *grpc.ClientConn
	h  *gcHarness
}

func (c *gcClient) GuestCalls(ctx context.Context, opts ...grpc.CallOption) (grpc.BidiStreamingClient[nodev1.GuestCallResult, nodev1.GuestCall], error) {
	ctx, cancel := context.WithCancel(ctx)
	c.h.mu.Lock()
	c.h.kill = cancel
	c.h.mu.Unlock()
	return c.NodeClient.GuestCalls(ctx, opts...)
}

func (c *gcClient) Close() error { return c.cc.Close() }

// gcDialer dials addr for any node id.
func (h *gcHarness) gcDialer(addr string) func(string) (GuestCallsClient, error) {
	return func(string) (GuestCallsClient, error) {
		h.dials.Add(1)
		cc, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, err
		}
		return &gcClient{NodeClient: nodev1.NewNodeClient(cc), cc: cc, h: h}, nil
	}
}

// gcHandler is the stub of the api role's protected mux: the allowlisted
// routes and some it must never reach.
func (h *gcHarness) gcHandler() http.Handler {
	mux := http.NewServeMux()
	record := func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		id, ok := auth.IdentityFrom(r.Context())
		h.mu.Lock()
		h.seen = append(h.seen, gcSeen{
			method: r.Method, path: r.URL.Path, pattern: r.Pattern, contentType: r.Header.Get("Content-Type"),
			body: string(body), requestID: apierr.RequestIDFrom(r.Context()), identity: id, hasIdentity: ok,
		})
		reply := h.reply
		h.mu.Unlock()
		r.Body = io.NopCloser(bytes.NewReader(body))
		if reply != nil {
			reply(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write(fmt.Appendf(nil, `{"ok":true,"path":%q,"body":%q}`, r.URL.Path, body))
	}
	for _, p := range []string{
		"POST /api/v1/sandboxes/{id}/host",
		"GET /api/v1/sandboxes/{id}",
		"DELETE /api/v1/sandboxes/{id}",
		"GET /api/v1/sandboxes",
		"POST /api/v1/sandboxes/{id}/exec",
		"GET /api/bbraft/sandboxes/{id}/hosts",
		"DELETE /api/bbraft/sandboxes/{id}/hosts/{port}",
		"POST /api/bbraft/sandboxes/{id}/git-credential",
	} {
		mux.HandleFunc(p, record)
	}
	return mux
}

// gcOptions are the pump options of the harness with fast seams.
func (h *gcHarness) gcOptions() Options {
	return Options{
		Nodes: func(context.Context) ([]string, error) {
			h.mu.Lock()
			defer h.mu.Unlock()
			return append([]string(nil), h.nodes...), nil
		},
		Dial: h.gcDialer(h.addr),
		Owner: func(_ context.Context, id string) (string, string, error) {
			h.mu.Lock()
			defer h.mu.Unlock()
			tgt, ok := h.targets[id]
			if h.ownerErr != nil {
				// values alongside an error must not be trusted
				return tgt[0], tgt[1], h.ownerErr
			}
			if !ok {
				return "", "", errors.New("not found")
			}
			return tgt[0], tgt[1], nil
		},
		Handler:            h.gcHandler(),
		Logger:             slog.New(slog.NewJSONHandler(h.logs, nil)),
		RefreshInterval:    20 * time.Millisecond,
		MinBackoff:         10 * time.Millisecond,
		MaxBackoff:         50 * time.Millisecond,
		UnimplementedRetry: time.Hour,
	}
}

// gcRun starts a pump with opts and stops it at cleanup. stop ends it
// early and waits for Run to return.
func (h *gcHarness) gcRun(opts Options) (stop func()) {
	h.t.Helper()
	p, err := New(opts)
	if err != nil {
		h.t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- p.Run(ctx) }()
	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			select {
			case err := <-done:
				if err != nil {
					h.t.Errorf("Run: %v", err)
				}
			case <-time.After(10 * time.Second):
				h.t.Error("Run did not return after cancel")
			}
		})
	}
	h.t.Cleanup(stop)
	return stop
}

// gcCall makes a guest call, waiting out "no stream yet" and the fake's
// per-VM rate limit.
func (h *gcHarness) gcCall(sandbox, method, path string, body []byte) (*nodev1.GuestCallResult, error) {
	h.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		res, err := h.fake.GuestCall(h.t.Context(), sandbox, method, path, body)
		c := status.Code(err)
		if (c == codes.Unavailable && strings.Contains(err.Error(), "no server stream")) || c == codes.ResourceExhausted {
			if time.Now().After(deadline) {
				return nil, err
			}
			time.Sleep(20 * time.Millisecond)
			continue
		}
		return res, err
	}
}

// gcMustCall is gcCall that fails the test on a gRPC error.
func (h *gcHarness) gcMustCall(sandbox, method, path string, body []byte) *nodev1.GuestCallResult {
	h.t.Helper()
	res, err := h.gcCall(sandbox, method, path, body)
	if err != nil {
		h.t.Fatalf("guest call %s %s: %v", method, path, err)
	}
	return res
}

func (h *gcHarness) gcSeen() []gcSeen {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]gcSeen(nil), h.seen...)
}

// gcEnvelope decodes an error envelope's status, code and request id.
func gcEnvelope(t *testing.T, res *nodev1.GuestCallResult) (int, string, string) {
	t.Helper()
	var env struct {
		OK        bool   `json:"ok"`
		Status    int    `json:"status"`
		Code      string `json:"code"`
		RequestID string `json:"requestId"`
	}
	if err := encjson.Unmarshal(res.GetBody(), &env); err != nil {
		t.Fatalf("result body is not an envelope: %v: %q", err, res.GetBody())
	}
	if env.OK || env.Status != int(res.GetStatus()) || !strings.HasPrefix(env.RequestID, "req_") {
		t.Fatalf("envelope %+v for status %d", env, res.GetStatus())
	}
	return env.Status, env.Code, env.RequestID
}

// TestGuestCallReachesHandler: an allowlisted call runs on the handler as
// the stamped sandbox's owner, with the path rewritten, a request id and a
// JSON content type, for "self" and the stamped id alike; the result goes
// back with status, content type and body.
func TestGuestCallReachesHandler(t *testing.T) {
	h := gcStart(t)
	id := h.gcVM(gcNodeID)
	h.gcRun(h.gcOptions())

	for i, seg := range []string{"self", id} {
		body := fmt.Appendf(nil, `{"port":%d}`, 3000+i)
		res := h.gcMustCall(id, "POST", "/api/v1/sandboxes/"+seg+"/host", body)
		if res.GetStatus() != 200 || res.GetContentType() != "application/json" {
			t.Fatalf("%s: result %d %q", seg, res.GetStatus(), res.GetContentType())
		}
		want := "/api/v1/sandboxes/" + id + "/host"
		if !strings.Contains(string(res.GetBody()), want) {
			t.Fatalf("%s: body %q lacks rewritten path", seg, res.GetBody())
		}
		seen := h.gcSeen()
		if len(seen) != i+1 {
			t.Fatalf("%s: handler saw %d requests", seg, len(seen))
		}
		got := seen[i]
		if got.path != want || got.method != "POST" || got.pattern != "POST /api/v1/sandboxes/{id}/host" {
			t.Fatalf("%s: handler saw %+v", seg, got)
		}
		if !got.hasIdentity || got.identity.Owner != gcOwner || got.identity.KeyID != GuestCallKeyID {
			t.Fatalf("%s: identity %+v (present %v)", seg, got.identity, got.hasIdentity)
		}
		if got.contentType != "application/json" || got.body != string(body) || !strings.HasPrefix(got.requestID, "req_") {
			t.Fatalf("%s: request %+v", seg, got)
		}
	}

	// Without a body: no content type; other routes rewrite too.
	for _, c := range []struct{ method, path, want string }{
		{"GET", "/api/v1/sandboxes/self", "/api/v1/sandboxes/" + id},
		{"GET", "/api/bbraft/sandboxes/self/hosts", "/api/bbraft/sandboxes/" + id + "/hosts"},
		{"DELETE", "/api/bbraft/sandboxes/self/hosts/3000", "/api/bbraft/sandboxes/" + id + "/hosts/3000"},
	} {
		before := len(h.gcSeen())
		res := h.gcMustCall(id, c.method, c.path, nil)
		seen := h.gcSeen()
		if res.GetStatus() != 200 || len(seen) != before+1 {
			t.Fatalf("%s %s: status %d, handler calls %d", c.method, c.path, res.GetStatus(), len(seen)-before)
		}
		if got := seen[before]; got.path != c.want || got.method != c.method || got.contentType != "" || got.identity.Owner != gcOwner {
			t.Fatalf("%s %s: handler saw %+v", c.method, c.path, got)
		}
	}
}

// TestGuestCallRefusals: everything the pump refuses answers without
// reaching the handler, as an error envelope with the right status and
// code. Routes the stub mux has but the allowlist lacks are among them.
func TestGuestCallRefusals(t *testing.T) {
	h := gcStart(t)
	id := h.gcVM(gcNodeID)
	foreign := h.gcVM(gcNodeID)   // a real sandbox of the same owner, same node
	elsewhere := h.gcVM("node-b") // the DB places it on another node
	nodeless := h.gcVM("")        // the DB places it on no node
	unknown := h.gcVM(gcNodeID)   // the DB has no live row
	h.mu.Lock()
	delete(h.targets, unknown)
	h.mu.Unlock()
	h.gcRun(h.gcOptions())

	tests := []struct {
		name, sandbox, method, path string
		status                      int
		code                        string
	}{
		{"foreign id get", id, "GET", "/api/v1/sandboxes/" + foreign, 404, apierr.CodeNotFound},
		{"foreign id host", id, "POST", "/api/v1/sandboxes/" + foreign + "/host", 404, apierr.CodeNotFound},
		{"foreign id hosts", id, "GET", "/api/bbraft/sandboxes/" + foreign + "/hosts", 404, apierr.CodeNotFound},
		{"foreign id unhost", id, "DELETE", "/api/bbraft/sandboxes/" + foreign + "/hosts/80", 404, apierr.CodeNotFound},
		{"mux route not allowlisted: list", id, "GET", "/api/v1/sandboxes", 404, apierr.CodeNotFound},
		{"mux route not allowlisted: exec", id, "POST", "/api/v1/sandboxes/self/exec", 404, apierr.CodeNotFound},
		{"mux route wrong method: delete", id, "DELETE", "/api/v1/sandboxes/self", 405, codeMethodNotAllowed},
		{"wrong method", id, "PUT", "/api/v1/sandboxes/self/host", 405, codeMethodNotAllowed},
		{"dotdot", id, "GET", "/api/v1/sandboxes/self/../" + foreign, 404, apierr.CodeNotFound},
		{"query", id, "GET", "/api/v1/sandboxes/self?x=1", 404, apierr.CodeNotFound},
		{"percent", id, "GET", "/api/v1/sandboxes/%73elf", 404, apierr.CodeNotFound},
		{"trailing slash", id, "GET", "/api/v1/sandboxes/self/", 404, apierr.CodeNotFound},
		{"sandbox on another node", elsewhere, "GET", "/api/v1/sandboxes/self", 404, apierr.CodeNotFound},
		{"sandbox on no node", nodeless, "GET", "/api/v1/sandboxes/self", 404, apierr.CodeNotFound},
		{"unknown or deleted sandbox", unknown, "GET", "/api/v1/sandboxes/self", 404, apierr.CodeNotFound},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			before := len(h.gcSeen())
			res := h.gcMustCall(tc.sandbox, tc.method, tc.path, nil)
			if int(res.GetStatus()) != tc.status {
				t.Fatalf("status %d, want %d (%q)", res.GetStatus(), tc.status, res.GetBody())
			}
			if _, code, _ := gcEnvelope(t, res); code != tc.code {
				t.Fatalf("code %q, want %q", code, tc.code)
			}
			if n := len(h.gcSeen()) - before; n != 0 {
				t.Fatalf("handler was called %d times", n)
			}
		})
	}
}

// TestGuestCallOwnerLookupFails: a database error answers 404 and never
// reaches the handler.
func TestGuestCallOwnerLookupFails(t *testing.T) {
	h := gcStart(t)
	id := h.gcVM(gcNodeID)
	noOwner := h.gcVM(gcNodeID)
	h.mu.Lock()
	h.targets[noOwner] = [2]string{"", gcNodeID}
	h.mu.Unlock()
	h.gcRun(h.gcOptions())

	// An empty owner without an error is refused too.
	res := h.gcMustCall(noOwner, "GET", "/api/v1/sandboxes/self", nil)
	if res.GetStatus() != 404 || len(h.gcSeen()) != 0 {
		t.Fatalf("empty owner: status %d, handler calls %d", res.GetStatus(), len(h.gcSeen()))
	}
	// An error answers 404 even when owner and node came with it.
	h.mu.Lock()
	h.ownerErr = errors.New("connection refused")
	h.mu.Unlock()
	res = h.gcMustCall(id, "GET", "/api/v1/sandboxes/self", nil)
	if res.GetStatus() != 404 || len(h.gcSeen()) != 0 {
		t.Fatalf("lookup error: status %d, handler calls %d", res.GetStatus(), len(h.gcSeen()))
	}
}

// TestGuestCallSizes: a response over 1 MiB answers 502
// guest_call_too_large, never a truncated body; exactly 1 MiB passes. A
// request body over 1 MiB (which the node refuses first) answers 413
// without reaching the handler.
func TestGuestCallSizes(t *testing.T) {
	h := gcStart(t)
	id := h.gcVM(gcNodeID)
	var size atomic.Int64
	h.reply = func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		n := int(size.Load())
		chunk := bytes.Repeat([]byte{'x'}, 64<<10)
		for n > 0 {
			k := min(n, len(chunk))
			if _, err := w.Write(chunk[:k]); err != nil {
				return
			}
			n -= k
		}
	}
	h.gcRun(h.gcOptions())

	size.Store(MaxBody)
	res := h.gcMustCall(id, "GET", "/api/v1/sandboxes/self", nil)
	if res.GetStatus() != 200 || len(res.GetBody()) != MaxBody {
		t.Fatalf("1 MiB: status %d, %d bytes", res.GetStatus(), len(res.GetBody()))
	}
	size.Store(MaxBody + 1)
	res = h.gcMustCall(id, "GET", "/api/v1/sandboxes/self", nil)
	if res.GetStatus() != 502 || res.GetContentType() != "application/json" {
		t.Fatalf("1 MiB + 1: status %d %q", res.GetStatus(), res.GetContentType())
	}
	if _, code, _ := gcEnvelope(t, res); code != CodeTooLarge {
		t.Fatalf("1 MiB + 1: code %q", code)
	}

	// The node refuses an oversize body itself; the pump's own check runs
	// on the call directly.
	p, err := New(h.gcOptions())
	if err != nil {
		t.Fatal(err)
	}
	before := len(h.gcSeen())
	out := p.serve(t.Context(), gcNodeID, &nodev1.GuestCall{
		CallId: 1, SandboxId: id, Method: "POST", Path: "/api/v1/sandboxes/self/host",
		Body: make([]byte, MaxBody+1),
	})
	if out.status != 413 || len(h.gcSeen()) != before {
		t.Fatalf("oversize request: status %d, handler calls %d", out.status, len(h.gcSeen())-before)
	}
	res = &nodev1.GuestCallResult{Status: uint32(out.status), Body: out.body}
	if _, code, _ := gcEnvelope(t, res); code != CodeTooLarge {
		t.Fatalf("oversize request: code %q", code)
	}
}

// TestGuestCallPanicRecovered: a panicking handler answers 500 and the
// pump keeps serving.
func TestGuestCallPanicRecovered(t *testing.T) {
	h := gcStart(t)
	id := h.gcVM(gcNodeID)
	var panicNow atomic.Bool
	panicNow.Store(true)
	h.reply = func(w http.ResponseWriter, _ *http.Request) {
		if panicNow.Load() {
			panic("boom SECRET-PANIC-VALUE")
		}
		w.WriteHeader(204)
	}
	h.gcRun(h.gcOptions())
	if res := h.gcMustCall(id, "GET", "/api/v1/sandboxes/self", nil); res.GetStatus() != 500 {
		t.Fatalf("panic: status %d", res.GetStatus())
	}
	panicNow.Store(false)
	if res := h.gcMustCall(id, "GET", "/api/v1/sandboxes/self", nil); res.GetStatus() != 204 {
		t.Fatalf("after panic: status %d", res.GetStatus())
	}
	// Both audit lines are written after the answers went back: wait for
	// them, so the check reads every line the calls produce.
	if logs, _ := gcAuditLog(t, h, 2); strings.Contains(logs, "SECRET-PANIC-VALUE") {
		t.Fatal("panic value logged")
	}
}

// TestGuestCallConcurrent: calls run concurrently, each result goes back
// with its own call_id (each guest gets its own body back).
func TestGuestCallConcurrent(t *testing.T) {
	h := gcStart(t)
	const n = 8 // two VMs, four calls each: under the fake's per-VM bounds
	vms := []string{h.gcVM(gcNodeID), h.gcVM(gcNodeID)}
	var arrived sync.WaitGroup
	arrived.Add(n)
	release := make(chan struct{})
	h.reply = func(w http.ResponseWriter, r *http.Request) {
		arrived.Done()
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		body, _ := io.ReadAll(r.Body)
		w.Write(body)
	}
	h.gcRun(h.gcOptions())
	// Open the stream first so the calls do not wait on the rate limit.
	if _, err := h.gcCall(vms[0], "GET", "/nope", nil); err != nil {
		t.Fatal(err)
	}

	type result struct {
		want string
		res  *nodev1.GuestCallResult
		err  error
	}
	results := make(chan result, n)
	for i := range n {
		go func() {
			want := fmt.Sprintf(`{"call":%d}`, i)
			res, err := h.fake.GuestCall(t.Context(), vms[i%2], "POST", "/api/v1/sandboxes/self/host", []byte(want))
			results <- result{want, res, err}
		}()
	}
	waited := make(chan struct{})
	go func() { arrived.Wait(); close(waited) }()
	select {
	case <-waited: // all n calls are in the handler at once
	case <-time.After(10 * time.Second):
		t.Fatal("calls did not run concurrently")
	}
	close(release)
	for range n {
		r := <-results
		if r.err != nil || r.res.GetStatus() != 200 || string(r.res.GetBody()) != r.want {
			t.Fatalf("call %s: %v %d %q", r.want, r.err, r.res.GetStatus(), r.res.GetBody())
		}
	}
}

// TestGuestCallBusy: past MaxInFlight calls on a stream, a call answers
// 503 at once without reaching the handler.
func TestGuestCallBusy(t *testing.T) {
	h := gcStart(t)
	id := h.gcVM(gcNodeID)
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	h.reply = func(w http.ResponseWriter, r *http.Request) {
		entered <- struct{}{}
		select {
		case <-release:
		case <-r.Context().Done():
		}
		w.WriteHeader(204)
	}
	opts := h.gcOptions()
	opts.MaxInFlight = 1
	h.gcRun(opts)
	if _, err := h.gcCall(id, "GET", "/nope", nil); err != nil { // stream open
		t.Fatal(err)
	}

	first := make(chan *nodev1.GuestCallResult, 1)
	go func() {
		res, _ := h.fake.GuestCall(t.Context(), id, "GET", "/api/v1/sandboxes/self", nil)
		first <- res
	}()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("first call never reached the handler")
	}
	res := h.gcMustCall(id, "GET", "/api/v1/sandboxes/self", nil)
	if res.GetStatus() != 503 {
		t.Fatalf("second call: status %d", res.GetStatus())
	}
	if _, code, _ := gcEnvelope(t, res); code != CodeBusy {
		t.Fatalf("second call: code %q", code)
	}
	if len(h.gcSeen()) != 1 {
		t.Fatalf("handler calls %d, want 1", len(h.gcSeen()))
	}
	close(release)
	if r := <-first; r.GetStatus() != 204 {
		t.Fatalf("first call: status %d", r.GetStatus())
	}
}

// TestGuestCallStreamLoss: when the stream ends with a call in flight the
// guest sees UNAVAILABLE (the call is not re-sent), and the pump re-opens
// the stream so the next call works.
func TestGuestCallStreamLoss(t *testing.T) {
	h := gcStart(t)
	id := h.gcVM(gcNodeID)
	entered := make(chan struct{}, 1)
	var block atomic.Bool
	block.Store(true)
	h.reply = func(w http.ResponseWriter, r *http.Request) {
		if block.Load() {
			entered <- struct{}{}
			<-r.Context().Done() // the pump cancels calls of a dead stream
			return
		}
		w.WriteHeader(204)
	}
	h.gcRun(h.gcOptions())
	if _, err := h.gcCall(id, "GET", "/nope", nil); err != nil {
		t.Fatal(err)
	}
	dialsBefore := h.dials.Load()

	lost := make(chan error, 1)
	go func() {
		_, err := h.fake.GuestCall(t.Context(), id, "GET", "/api/v1/sandboxes/self", nil)
		lost <- err
	}()
	<-entered
	h.mu.Lock()
	kill := h.kill
	h.mu.Unlock()
	kill()
	select {
	case err := <-lost:
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("in-flight call after stream loss: %v, want UNAVAILABLE", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("in-flight call never failed")
	}

	block.Store(false)
	res := h.gcMustCall(id, "GET", "/api/v1/sandboxes/self", nil)
	if res.GetStatus() != 204 {
		t.Fatalf("after reconnect: status %d", res.GetStatus())
	}
	if h.dials.Load() <= dialsBefore {
		t.Fatal("pump did not dial again")
	}
	if n := len(h.gcSeen()); n != 2 {
		t.Fatalf("handler calls %d, want 2 (the lost call is not re-sent)", n)
	}
}

// gcUnimplemented is a node server with no Phase 3 RPCs.
type gcUnimplemented struct{ nodev1.UnimplementedNodeServer }

// TestGuestCallUnimplementedBackoff: a node answering UNIMPLEMENTED is
// left alone for UnimplementedRetry, while other failures retry on the
// short backoff.
func TestGuestCallUnimplementedBackoff(t *testing.T) {
	h := gcStart(t)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	nodev1.RegisterNodeServer(srv, gcUnimplemented{})
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)

	opts := h.gcOptions()
	opts.Dial = h.gcDialer(lis.Addr().String())
	stop := h.gcRun(opts)
	gcEventually(t, func() bool { return h.dials.Load() >= 1 })
	time.Sleep(300 * time.Millisecond) // many MinBackoffs
	stop()
	if n := h.dials.Load(); n != 1 {
		t.Fatalf("UNIMPLEMENTED node dialed %d times, want 1", n)
	}
	if !strings.Contains(h.logs.String(), "does not take guest calls") {
		t.Fatal("no log line for the UNIMPLEMENTED node")
	}

	// Control: a node that fails otherwise is retried on the short backoff.
	h2 := gcStart(t)
	var dials atomic.Int64
	opts2 := h2.gcOptions()
	opts2.Dial = func(string) (GuestCallsClient, error) {
		dials.Add(1)
		return nil, status.Error(codes.Unavailable, "node not connected")
	}
	h2.gcRun(opts2)
	gcEventually(t, func() bool { return dials.Load() >= 3 })
}

// TestGuestCallNodeSet: a node that leaves the list has its stream
// closed; one that comes back gets a new one.
func TestGuestCallNodeSet(t *testing.T) {
	h := gcStart(t)
	id := h.gcVM(gcNodeID)
	h.gcRun(h.gcOptions())
	if res := h.gcMustCall(id, "GET", "/api/v1/sandboxes/self", nil); res.GetStatus() != 200 {
		t.Fatalf("status %d", res.GetStatus())
	}
	h.mu.Lock()
	h.nodes = nil
	h.mu.Unlock()
	gcEventually(t, func() bool {
		_, err := h.fake.GuestCall(t.Context(), id, "GET", "/api/v1/sandboxes/self", nil)
		return status.Code(err) == codes.Unavailable
	})
	h.mu.Lock()
	h.nodes = []string{gcNodeID}
	h.mu.Unlock()
	if res := h.gcMustCall(id, "GET", "/api/v1/sandboxes/self", nil); res.GetStatus() != 200 {
		t.Fatalf("after re-add: status %d", res.GetStatus())
	}
}

// gcChanges is a Changes seam: the returned function reports a change. It
// works once the pump listens.
func gcChanges(t *testing.T, opts *Options) (report func(nodeID string)) {
	t.Helper()
	ready := make(chan func(string), 1)
	opts.Changes = func(ctx context.Context, changed func(string)) {
		ready <- changed
		<-ctx.Done()
	}
	get := sync.OnceValue(func() func(string) { return <-ready })
	return func(nodeID string) { get()(nodeID) }
}

// TestGuestCallNodeArrives: a node that connects after the pump's look gets
// its stream when it is reported, not at the next interval.
func TestGuestCallNodeArrives(t *testing.T) {
	for name, reported := range map[string]string{"by id": gcNodeID, "any node": ""} {
		t.Run(name, func(t *testing.T) {
			h := gcStart(t)
			id := h.gcVM(gcNodeID)
			h.nodes = nil
			var looks atomic.Int64
			opts := h.gcOptions()
			list := opts.Nodes
			opts.Nodes = func(ctx context.Context) ([]string, error) {
				defer looks.Add(1)
				return list(ctx)
			}
			opts.RefreshInterval, opts.MinRefreshGap = time.Hour, 10*time.Millisecond
			report := gcChanges(t, &opts)
			h.gcRun(opts)
			gcEventually(t, func() bool { return looks.Load() == 1 })

			h.mu.Lock()
			h.nodes = []string{gcNodeID}
			h.mu.Unlock()
			report(reported)
			if res := h.gcMustCall(id, "GET", "/api/v1/sandboxes/self", nil); res.GetStatus() != 200 {
				t.Fatalf("status %d", res.GetStatus())
			}
		})
	}
}

// TestGuestCallNodeBack: a node that is reported back is dialed at once,
// however long its backoff still is, and only that node. A list that fails in
// between loses nothing.
func TestGuestCallNodeBack(t *testing.T) {
	for name, code := range map[string]codes.Code{"unavailable": codes.Unavailable, "unimplemented": codes.Unimplemented} {
		t.Run(name, func(t *testing.T) {
			h := gcStart(t)
			var mu sync.Mutex
			dials := map[string]int{}
			count := func(id string) int {
				mu.Lock()
				defer mu.Unlock()
				return dials[id]
			}
			var listFails atomic.Bool
			opts := h.gcOptions()
			opts.Nodes = func(context.Context) ([]string, error) {
				if listFails.CompareAndSwap(true, false) {
					return nil, errors.New("no database")
				}
				return []string{"node-a", "node-b"}, nil
			}
			opts.Dial = func(id string) (GuestCallsClient, error) {
				mu.Lock()
				defer mu.Unlock()
				dials[id]++
				return nil, status.Error(code, "refused")
			}
			opts.RefreshInterval, opts.MinRefreshGap = time.Hour, 10*time.Millisecond
			opts.MinBackoff, opts.MaxBackoff, opts.UnimplementedRetry = time.Hour, time.Hour, time.Hour
			report := gcChanges(t, &opts)
			h.gcRun(opts)
			gcEventually(t, func() bool { return count("node-a") == 1 && count("node-b") == 1 })

			report("node-a")
			gcEventually(t, func() bool { return count("node-a") == 2 })

			listFails.Store(true)
			report("node-a")
			gcEventually(t, func() bool { return !listFails.Load() })
			report("") // the next look, for whatever reason
			gcEventually(t, func() bool { return count("node-a") == 3 })
			if n := count("node-b"); n != 1 {
				t.Errorf("node-b was dialed %d times, want 1: it was never reported", n)
			}
		})
	}
}

// TestGuestCallFlappingNode: a node that comes and goes without pause costs
// one look and one dial per gap.
func TestGuestCallFlappingNode(t *testing.T) {
	h := gcStart(t)
	const gap = 100 * time.Millisecond
	var looks, dials, reports atomic.Int64
	opts := h.gcOptions()
	opts.Nodes = func(context.Context) ([]string, error) {
		// On the list every other time.
		if looks.Add(1)%2 == 0 {
			return nil, nil
		}
		return []string{"node-a", "node-b"}, nil
	}
	opts.Dial = func(string) (GuestCallsClient, error) {
		dials.Add(1)
		return nil, status.Error(codes.Unavailable, "gone again")
	}
	opts.RefreshInterval, opts.MinRefreshGap = time.Hour, gap
	opts.MinBackoff, opts.MaxBackoff = time.Hour, time.Hour
	report := gcChanges(t, &opts)
	start := time.Now()
	stop := h.gcRun(opts)
	for time.Since(start) < 10*gap {
		report("node-a")
		report("node-b")
		reports.Add(2)
	}
	stop()
	most := int64(time.Since(start)/gap) + 1
	if n := looks.Load(); n < 3 || n > most {
		t.Errorf("%d looks for %d reports, want 3 to %d", n, reports.Load(), most)
	}
	if n := dials.Load(); n > 2*most {
		t.Errorf("%d dials for %d reports, want at most %d", n, reports.Load(), 2*most)
	}
	if reports.Load() < 100*most {
		t.Errorf("only %d reports: the test proves little", reports.Load())
	}
}

// TestGuestCallNoGoroutineLeak: after Run returns, every goroutine the
// pump started (node loops, calls in flight, gRPC clients) is gone.
func TestGuestCallNoGoroutineLeak(t *testing.T) {
	h := gcStart(t)
	id := h.gcVM(gcNodeID)
	h.reply = func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done() // stays in flight until the pump stops
	}
	baseline := gcGoroutines()
	stop := h.gcRun(h.gcOptions())
	if _, err := h.gcCall(id, "GET", "/nope", nil); err != nil {
		t.Fatal(err)
	}
	inFlight := make(chan error, 1)
	go func() {
		_, err := h.fake.GuestCall(t.Context(), id, "GET", "/api/v1/sandboxes/self", nil)
		inFlight <- err
	}()
	gcEventually(t, func() bool { return len(h.gcSeen()) == 1 })
	stop()
	if err := <-inFlight; status.Code(err) != codes.Unavailable {
		t.Fatalf("in-flight call at shutdown: %v", err)
	}
	var now int
	for range 200 {
		if now = gcGoroutines(); now <= baseline {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	buf := make([]byte, 1<<20)
	t.Fatalf("goroutines: %d after stop, %d before start\n%s", now, baseline, buf[:runtime.Stack(buf, true)])
}

func gcGoroutines() int {
	runtime.GC()
	return runtime.NumGoroutine()
}

// TestGuestCallAuditLog: every call leaves one Info line with the node,
// sandbox, method, route pattern and status; no body (request or
// response), query string or raw path ever appears.
func TestGuestCallAuditLog(t *testing.T) {
	h := gcStart(t)
	id := h.gcVM(gcNodeID)
	h.reply = func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"secret":"SECRET-RESPONSE-BODY"}`))
	}
	h.gcRun(h.gcOptions())
	h.gcMustCall(id, "POST", "/api/v1/sandboxes/self/host", []byte(`{"token":"SECRET-REQUEST-BODY"}`))
	h.gcMustCall(id, "GET", "/api/v1/sandboxes/self?token=SECRET-QUERY", nil)
	h.gcMustCall(id, "GET", "/api/v1/sandboxes/SECRET-PATH-SEGMENT", nil)
	h.gcMustCall(id, "POST", "/api/v1/sandboxes/self/exec", []byte(`{"cmd":"SECRET-REFUSED-BODY"}`))

	// answer writes a call's audit line after its result went back (the line
	// carries send_error), so the last lines may still be on their way.
	logs, lines := gcAuditLog(t, h, 4)
	for _, secret := range []string{"SECRET-REQUEST-BODY", "SECRET-RESPONSE-BODY", "SECRET-QUERY", "SECRET-PATH-SEGMENT", "SECRET-REFUSED-BODY", "token"} {
		if strings.Contains(logs, secret) {
			t.Fatalf("log contains %q:\n%s", secret, logs)
		}
	}
	// The lines are found by what they describe, not by position: each is
	// written by its own answer after the result went back, so two lines may
	// land in either order.
	gcLine := func(what string, match func(map[string]any) bool) map[string]any {
		t.Helper()
		for _, m := range lines {
			if match(m) {
				return m
			}
		}
		t.Fatalf("no audit line for the %s:\n%s", what, logs)
		return nil
	}
	first := gcLine("host call", func(m map[string]any) bool { return m["route"] == "POST /api/v1/sandboxes/{S}/host" })
	if first["level"] != "INFO" || first["node_id"] != gcNodeID || first["sandbox_id"] != id ||
		first["method"] != "POST" || first["status"] != float64(200) {
		t.Fatalf("audit line %v", first)
	}
	for _, k := range []string{"duration", "request_id"} {
		if _, ok := first[k]; !ok {
			t.Fatalf("audit line lacks %s: %v", k, first)
		}
	}
	refused := gcLine("refused call", func(m map[string]any) bool { return m["method"] == "POST" && m["route"] == "-" })
	if refused["status"] != float64(404) || refused["reason"] != reasonRoute {
		t.Fatalf("refused call audit line %v", refused)
	}
}

// TestGuestCallGitCredentialAudit: the credential route's answer carries the
// token through the pump to the guest, and the token (also the one a request
// quotes) reaches no log line: the audit line names the route pattern, the
// status and the request id, nothing of the body.
func TestGuestCallGitCredentialAudit(t *testing.T) {
	h := gcStart(t)
	id := h.gcVM(gcNodeID)
	const planted = "ghp_PLANTED-token-for-the-pump-4f2a"
	h.reply = func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"ok":true,"type":"git_credential","username":"x-access-token","password":"` + planted + `"}`))
	}
	h.gcRun(h.gcOptions())
	res := h.gcMustCall(id, "POST", "/api/bbraft/sandboxes/self/git-credential",
		[]byte(`{"protocol":"https","host":"github.com","path":"owner/`+planted+`.git"}`))
	if res.GetStatus() != 200 || !strings.Contains(string(res.GetBody()), planted) {
		t.Fatalf("the answer lost the token on its way: %d %q", res.GetStatus(), res.GetBody())
	}
	// A call with another method is refused and logged too.
	h.gcMustCall(id, "GET", "/api/bbraft/sandboxes/self/git-credential", nil)

	logs, lines := gcAuditLog(t, h, 2)
	if strings.Contains(logs, planted) || strings.Contains(logs, "owner/") {
		t.Fatalf("a log line holds what the call carried:\n%s", logs)
	}
	var audited bool
	for _, m := range lines {
		if m["route"] == "POST /api/bbraft/sandboxes/{S}/git-credential" && m["method"] == "POST" {
			audited = m["status"] == float64(200) && m["sandbox_id"] == id
		}
	}
	if !audited {
		t.Fatalf("no audit line for the credential call:\n%s", logs)
	}
}

// TestNewRequiresOptions: missing dependencies and bad seams are refused.
func TestNewRequiresOptions(t *testing.T) {
	h := gcStart(t)
	good := h.gcOptions()
	for name, mutate := range map[string]func(*Options){
		"no nodes":       func(o *Options) { o.Nodes = nil },
		"no dial":        func(o *Options) { o.Dial = nil },
		"no owner":       func(o *Options) { o.Owner = nil },
		"no handler":     func(o *Options) { o.Handler = nil },
		"negative":       func(o *Options) { o.CallTimeout = -1 },
		"max below min":  func(o *Options) { o.MinBackoff, o.MaxBackoff = time.Second, time.Millisecond },
		"negative slots": func(o *Options) { o.MaxInFlight = -1 },
		"negative gap":   func(o *Options) { o.MinRefreshGap = -1 },
	} {
		o := good
		mutate(&o)
		if _, err := New(o); err == nil {
			t.Errorf("%s: New accepted", name)
		}
	}
	p, err := New(good)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := p.Run(ctx); err != nil {
		t.Fatalf("first Run: %v", err)
	}
	if err := p.Run(ctx); err == nil {
		t.Fatal("second Run accepted")
	}
}

// gcEventually polls cond for up to 10 s.
func gcEventually(t *testing.T, cond func() bool) {
	t.Helper()
	for range 400 {
		if cond() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatal("condition not met in 10 s")
}

// gcAuditLog waits, at most 10 s, until the log holds at least n "guest
// call" audit lines and returns the whole log and those lines. Pump.answer
// writes a call's line after sending its result, so a test that has its
// answers may read the log before the last lines are written.
func gcAuditLog(t *testing.T, h *gcHarness, n int) (string, []map[string]any) {
	t.Helper()
	var logs string
	var lines []map[string]any
	for range 400 {
		logs, lines = h.logs.String(), nil
		for line := range strings.SplitSeq(strings.TrimSpace(logs), "\n") {
			if line == "" {
				continue
			}
			var m map[string]any
			if err := encjson.Unmarshal([]byte(line), &m); err != nil {
				t.Fatalf("log line %q: %v", line, err)
			}
			if m["msg"] == "guest call" {
				lines = append(lines, m)
			}
		}
		if len(lines) >= n {
			return logs, lines
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("%d audit lines after 10 s, want at least %d:\n%s", len(lines), n, logs)
	return "", nil
}

// gcSendRecorder is a GuestCalls client stream that records Sends.
type gcSendRecorder struct {
	grpc.ClientStream // nil: only Send is used
	mu                sync.Mutex
	sent              []*nodev1.GuestCallResult
}

func (s *gcSendRecorder) Send(res *nodev1.GuestCallResult) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sent = append(s.sent, res)
	return nil
}

func (s *gcSendRecorder) Recv() (*nodev1.GuestCall, error) { return nil, io.EOF }

// TestGuestCallAbandonedNotAnswered: a call whose context ended (its
// stream died, the pump stopped, or its 30 s ran out) is not answered: a
// handler that gave up writes nothing, and that must not go back to the
// guest as a 200.
func TestGuestCallAbandonedNotAnswered(t *testing.T) {
	h := gcStart(t)
	id := h.gcVM(gcNodeID)
	h.reply = func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done() // gives up without writing
	}
	p, err := New(h.gcOptions())
	if err != nil {
		t.Fatal(err)
	}
	rec := &gcSendRecorder{}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	p.answer(ctx, &callStream{stream: rec}, gcNodeID,
		&nodev1.GuestCall{CallId: 7, SandboxId: id, Method: "GET", Path: "/api/v1/sandboxes/self"}, p.serve)
	if len(h.gcSeen()) != 1 {
		t.Fatalf("handler calls %d, want 1", len(h.gcSeen()))
	}
	if len(rec.sent) != 0 {
		t.Fatalf("abandoned call answered: status %d", rec.sent[0].GetStatus())
	}
	if !strings.Contains(h.logs.String(), reasonAbandoned) {
		t.Fatalf("no audit line for the abandoned call:\n%s", h.logs.String())
	}
}
