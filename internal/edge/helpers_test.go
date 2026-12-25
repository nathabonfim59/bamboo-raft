package edge

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

const (
	testDomain = "on.example.test"
	// testToken has the shape of a real port token and is not one.
	testToken = "abcdefghijklmnopqrstuvwxyz234567"
	testLink  = "?_token=" + testToken
	// testTicket has the shape of a real open ticket and is not one.
	testTicket = "abcdefghijklmnopqrstuvwxyz0123456789ABCDEFG"
)

// navigation is the header that marks a request as a browser loading a page.
func navigation() http.Header { return http.Header{"Sec-Fetch-Mode": {"navigate"}} }

// testCookie is the gate cookie carrying testToken.
const testCookie = tokenCookie + "=" + testToken

// testViewCookie is the view cookie carrying testTicket on an edge serving
// TLS; testViewCookiePlain is the one of an edge without it.
const (
	testViewCookie      = viewCookie + "=" + testTicket
	testViewCookiePlain = viewCookiePlain + "=" + testTicket
)

// withTLS makes the edge serve TLS, as far as the view gate can tell: the
// harness still speaks plain HTTP, and the certificate function is never called.
func withTLS(o *Options) {
	o.GetCertificate = func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
		return nil, errors.New("no certificate in tests")
	}
}

func tokenHash(token string) []byte {
	sum := sha256.Sum256([]byte(token))
	return sum[:]
}

// privateRoute is a running sandbox's gated route.
func privateRoute(sandboxID string) db.EdgeRoute {
	return db.EdgeRoute{
		SandboxID:   sandboxID,
		NodeID:      new("node-a"),
		State:       db.StateReady,
		TokenSHA256: tokenHash(testToken),
	}
}

// publicRoute is a running sandbox's open route.
func publicRoute(sandboxID string) db.EdgeRoute {
	route := privateRoute(sandboxID)
	route.Public, route.TokenSHA256 = true, nil
	return route
}

type fakeRouteID struct {
	subdomain string
	port      int
}

// fakeStore is a RouteStore in memory.
type fakeStore struct {
	mu      sync.Mutex
	routes  map[fakeRouteID]db.EdgeRoute
	tickets map[fakeTicketID]db.OpenTicket
	queries int
	err     error
	// gate, when set, holds every query after it has read its answer.
	gate chan struct{}
	// queryErr records the query context's state when a gated query resumed.
	queryErr error
	// s17Denied are the people who lost the use of every sandbox: their tickets
	// are unknown and EdgeViewAccess answers false. s17AccessErr fails
	// EdgeViewAccess; s17AccessCalls counts it.
	s17Denied      map[uuid.UUID]bool
	s17AccessErr   error
	s17AccessCalls int
}

func newFakeStore() *fakeStore {
	return &fakeStore{routes: map[fakeRouteID]db.EdgeRoute{}, tickets: map[fakeTicketID]db.OpenTicket{}}
}

type fakeTicketID struct {
	subdomain string
	hash      [sha256.Size]byte
}

// issue stores an open ticket of subdomain.
func (f *fakeStore) issue(subdomain, ticket string, t db.OpenTicket) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tickets[fakeTicketID{subdomain, sha256.Sum256([]byte(ticket))}] = t
}

func (f *fakeStore) EdgeOpenTicket(_ context.Context, subdomain string, hash []byte) (db.OpenTicket, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return db.OpenTicket{}, f.err
	}
	id := fakeTicketID{subdomain: subdomain}
	copy(id.hash[:], hash)
	t, ok := f.tickets[id]
	if !ok || f.s17Denied[t.Person] {
		return db.OpenTicket{}, db.ErrNotFound
	}
	return t, nil
}

func (f *fakeStore) EdgeViewAccess(_ context.Context, _ string, person uuid.UUID, _ db.ViewKind, _ uint) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.s17AccessCalls++
	if f.s17AccessErr != nil {
		return false, f.s17AccessErr
	}
	return !f.s17Denied[person], nil
}

func (f *fakeStore) EdgeBrowserRoute(ctx context.Context, subdomain string) (db.EdgeRoute, error) {
	return f.EdgeRoute(ctx, subdomain, browserRouteKey)
}

// set stores the route of a port, or of the desktop or browser view for
// desktopRouteKey or browserRouteKey.
func (f *fakeStore) set(subdomain string, port int, route db.EdgeRoute) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.routes[fakeRouteID{subdomain, port}] = route
}

func (f *fakeStore) remove(subdomain string, port int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.routes, fakeRouteID{subdomain, port})
}

func (f *fakeStore) fail(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err = err
}

// hold makes later queries wait for gate.
func (f *fakeStore) hold(gate chan struct{}) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.gate = gate
}

func (f *fakeStore) queryCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.queries
}

func (f *fakeStore) EdgeRoute(ctx context.Context, subdomain string, port int) (db.EdgeRoute, error) {
	f.mu.Lock()
	f.queries++
	route, ok := f.routes[fakeRouteID{subdomain, port}]
	err, gate := f.err, f.gate
	f.mu.Unlock()
	if gate != nil {
		<-gate
		f.mu.Lock()
		f.queryErr = ctx.Err()
		f.mu.Unlock()
	}
	switch {
	case err != nil:
		return db.EdgeRoute{}, err
	case !ok:
		return db.EdgeRoute{}, db.ErrNotFound
	default:
		return route, nil
	}
}

func (f *fakeStore) EdgeDesktopRoute(ctx context.Context, subdomain string) (db.EdgeRoute, error) {
	return f.EdgeRoute(ctx, subdomain, desktopRouteKey)
}

type dialCall struct {
	nodeID    string
	sandboxID string
	port      uint32
	localhost bool
}

// testDialer is a PortDialer over the host's loopback: each sandbox port maps
// to a local address.
type testDialer struct {
	mu    sync.Mutex
	addrs map[string]string // by sandbox id
	calls []dialCall
	err   error
	// block makes dials hang until their context ends.
	block bool
}

func (d *testDialer) DialPort(ctx context.Context, nodeID, sandboxID string, port uint32, localhost bool) (net.Conn, error) {
	d.mu.Lock()
	d.calls = append(d.calls, dialCall{nodeID, sandboxID, port, localhost})
	addr, err, block := d.addrs[sandboxID], d.err, d.block
	d.mu.Unlock()
	switch {
	case block:
		<-ctx.Done()
		return nil, ctx.Err()
	case err != nil:
		return nil, err
	case addr == "":
		return nil, ErrUpstreamRefused
	}
	var dialer net.Dialer
	return dialer.DialContext(ctx, "tcp", addr)
}

func (d *testDialer) fail(err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.err = err
}

func (d *testDialer) dialed() []dialCall {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.calls)
}

// received is what an upstream saw of one request.
type received struct {
	method string
	host   string
	path   string
	query  string
	header http.Header
	body   string
}

// upstream is a service inside a sandbox, or the api role.
type upstream struct {
	*httptest.Server
	mu   sync.Mutex
	seen []received
}

// newUpstream starts a service that records what it receives and answers
// "hello from <name>".
func newUpstream(t *testing.T, name string) *upstream {
	t.Helper()
	u := &upstream{}
	u.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		u.mu.Lock()
		u.seen = append(u.seen, received{r.Method, r.Host, r.URL.EscapedPath(), r.URL.RawQuery, r.Header.Clone(), string(body)})
		u.mu.Unlock()
		_, _ = io.WriteString(w, "hello from "+name)
	}))
	t.Cleanup(u.Close)
	return u
}

func (u *upstream) addr() string { return u.Listener.Addr().String() }

func (u *upstream) requests() []received {
	u.mu.Lock()
	defer u.mu.Unlock()
	return slices.Clone(u.seen)
}

// edgeRefusingAddr is a loopback address that refuses every connection for
// the rest of the test: a TCP socket is bound to its port and never listens,
// so a connect gets a reset (connection refused) and no other socket, in this
// process or another, can bind the port until the test's cleanup closes it.
// Closing a listener and reusing its address instead frees the port for a
// parallel test, whose server may then answer or never answer.
func edgeRefusingAddr(t *testing.T) string {
	t.Helper()
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, 0)
	if err != nil {
		t.Fatalf("socket: %v", err)
	}
	syscall.CloseOnExec(fd)
	t.Cleanup(func() { _ = syscall.Close(fd) })
	// No SO_REUSEADDR: a listener that sets it still cannot share the port.
	if err := syscall.Bind(fd, &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}); err != nil {
		t.Fatalf("bind 127.0.0.1:0: %v", err)
	}
	sa, err := syscall.Getsockname(fd)
	if err != nil {
		t.Fatalf("getsockname: %v", err)
	}
	in4, ok := sa.(*syscall.SockaddrInet4)
	if !ok || in4.Port == 0 {
		t.Fatalf("getsockname: %#v", sa)
	}
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(in4.Port))
}

// logBuffer collects log output from concurrent handlers.
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// fakeClock moves only when told to.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// harness is an edge served over plain HTTP with in-memory routes.
type harness struct {
	t      *testing.T
	store  *fakeStore
	dialer *testDialer
	server *Server
	front  *httptest.Server
	logs   *logBuffer
	clock  *fakeClock
	client *http.Client
}

// newHarness starts an edge. adjust, which may be nil, changes the options
// before New.
func newHarness(t *testing.T, adjust func(*Options)) *harness {
	t.Helper()
	h := &harness{
		t:      t,
		store:  newFakeStore(),
		dialer: &testDialer{addrs: map[string]string{}},
		logs:   &logBuffer{},
		clock:  newFakeClock(),
	}
	options := Options{
		Domain:  testDomain,
		URLPort: 443,
		Routes:  h.store,
		Dialer:  h.dialer,
		Logger:  slog.New(slog.NewTextHandler(h.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		Now:     h.clock.Now,
	}
	if adjust != nil {
		adjust(&options)
	}
	server, err := New(options)
	if err != nil {
		t.Fatal(err)
	}
	h.server = server
	h.front = httptest.NewServer(server.Handler())
	t.Cleanup(h.front.Close)
	t.Cleanup(server.closeIdle)
	transport := &http.Transport{DisableCompression: true}
	t.Cleanup(transport.CloseIdleConnections)
	h.client = &http.Client{
		Transport:     transport,
		Timeout:       10 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return h
}

// serve registers an upstream as the service of sandboxID.
func (h *harness) serve(sandboxID string) *upstream {
	h.t.Helper()
	u := newUpstream(h.t, sandboxID)
	h.dialer.mu.Lock()
	defer h.dialer.mu.Unlock()
	h.dialer.addrs[sandboxID] = u.addr()
	return u
}

type answer struct {
	status int
	header http.Header
	body   string
}

// get requests target (a path with optional query) from the edge under host.
// header may be nil.
func (h *harness) get(host, target string, header http.Header) answer {
	h.t.Helper()
	request, err := http.NewRequestWithContext(h.t.Context(), http.MethodGet, h.front.URL+target, nil)
	if err != nil {
		h.t.Fatal(err)
	}
	request.Host = host
	if header != nil {
		request.Header = header
	}
	response, err := h.client.Do(request)
	if err != nil {
		h.t.Fatalf("GET %s: %v", host, err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		h.t.Fatalf("GET %s: read: %v", host, err)
	}
	return answer{response.StatusCode, response.Header, string(body)}
}

// host is the public name of a port of subdomain "my-app".
const testHost = "my-app-3000." + testDomain
