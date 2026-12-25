package aiproxy

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"os"
	"path/filepath"
	"runtime/pprof"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// aiproxyHeldBound is the failsafe of the held close and of the provider that
// waits for it: a hang guard that fails the test with its own text, never what
// decides the order. No passing run depends on it running out.
const aiproxyHeldBound = 10 * time.Second

// aiproxyLateClose is how long a late-close hold stalls the proxy after it has
// written its close notification. It only widens the window in which the
// provider's answer is already back before the proxy has entered Close; it
// forces nothing, and the order does not depend on it.
const aiproxyLateClose = 200 * time.Millisecond

// aiproxyHold is what one case shares with the proxy's connections to the
// provider and with the provider's handler.
//
// The provider's handler arms it (arm) once it has the whole request. The
// proxy's HTTP/1 transport writes nothing to the connection after that, until
// the request is cancelled: it then closes the connection, and crypto/tls
// writes close_notify first and calls the connection's Close after. The first
// Write after arming is therefore the close notification, and the held
// connection marks its close as started before the bytes of that Write reach
// the provider. The provider can only answer a close it was told of, so the
// provider's answer to the cancel is always read after the close was marked:
// the order is made by that sequence, not by a schedule.
//
// That holds only if crypto/tls does send close_notify, and it does not when
// the connection is closed while one of its Writes is still in flight
// (conn.go, Close: activeCall != 0 closes at once). The request's Write is
// still "in flight" for crypto/tls after its bytes have left, until the
// function returns, and a woken provider can run before the proxy's writing
// goroutine does. So the transport is given a TLS dialer (aiproxyHoldProviderClose)
// that returns the connection under a wrapper which counts Writes above TLS;
// written is closed once the hold is armed and none is in flight, and a case
// that cancels at once (the stopped ones) waits for it first.
type aiproxyHold struct {
	conns chan *aiproxyHeldConn
	// late is how long a Write after arming sleeps once its bytes are written
	// (zero: not at all). A widener for the red run of the old hold, see
	// [aiproxyLateClose].
	late time.Duration

	// writing counts the Writes in flight above TLS; written is closed, once, by
	// the first moment the hold is armed and writing is zero.
	writing     atomic.Int32
	written     chan struct{}
	writtenOnce sync.Once

	armed atomic.Bool
	// armedWrites counts the Writes after arming: only the close notification.
	armedWrites atomic.Int32
	// providerMajor is the HTTP major version the provider saw.
	providerMajor atomic.Int32
	// providerWaitedOut is set when the provider's handler left by its failsafe
	// and not because its request was cancelled.
	providerWaitedOut atomic.Bool

	// mu guards what is only read when a case has failed: the connections the
	// hold wrapped, the order of what happened (events, in microseconds from the
	// hold's making; the order and the facts, no request data) and the goroutine
	// stacks taken when a close ran out of its bound.
	mu     sync.Mutex
	events []string
	all    []*aiproxyHeldConn
	stacks string

	// start is when the hold was made: the events' clock.
	start      time.Time
	stacksOnce sync.Once
}

func newAIProxyHold(late time.Duration) *aiproxyHold {
	return &aiproxyHold{conns: make(chan *aiproxyHeldConn, 4), written: make(chan struct{}), late: late, start: time.Now()}
}

// checkWritten closes written when the hold is armed and no Write is in
// flight above TLS. It is called at arm and after every such Write: whichever
// comes last sees the other's atomic store, so the channel does close, and
// only when the request's last Write has returned from crypto/tls.
func (h *aiproxyHold) checkWritten() {
	if h.armed.Load() && h.writing.Load() == 0 {
		h.writtenOnce.Do(func() {
			h.note("the request is written: no Write is in flight above TLS")
			close(h.written)
		})
	}
}

// aiproxyCountedConn is the TLS connection the transport gets: it counts the
// Writes in flight above crypto/tls, whose Write has returned, and its own
// bookkeeping with it, when the count falls to zero. Everything else is the
// *tls.Conn's.
type aiproxyCountedConn struct {
	net.Conn
	hold *aiproxyHold
}

func (c *aiproxyCountedConn) Write(p []byte) (int, error) {
	c.hold.writing.Add(1)
	n, err := c.Conn.Write(p)
	c.hold.writing.Add(-1)
	c.hold.checkWritten()
	return n, err
}

// note appends an event to the log.
func (h *aiproxyHold) note(format string, args ...any) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.events = append(h.events, fmt.Sprintf("%8dus %s", time.Since(h.start).Microseconds(), fmt.Sprintf(format, args...)))
}

// captureStacks keeps the stacks of every goroutine, once: the first close that
// ran out of its bound is the one that shows where everything else was.
func (h *aiproxyHold) captureStacks() {
	h.stacksOnce.Do(func() {
		var b bytes.Buffer
		if err := pprof.Lookup("goroutine").WriteTo(&b, 2); err != nil {
			fmt.Fprintf(&b, "the goroutine dump failed: %v", err)
		}
		h.mu.Lock()
		h.stacks = b.String()
		h.mu.Unlock()
	})
}

// aiproxyErrKind names what a Read returned without printing the error, whose
// text holds the connection's addresses.
func aiproxyErrKind(err error) string {
	switch {
	case err == nil:
		return "nil"
	case errors.Is(err, io.EOF):
		return "EOF"
	case errors.Is(err, net.ErrClosed):
		return "closed"
	default:
		return fmt.Sprintf("%T", err)
	}
}

// aiproxyDumpDirEnv names the directory where a failed case writes the stacks
// of all goroutines, taken when its held close ran out of its bound. Unset:
// nothing is written; the log of the case still has the goroutines of
// net/http, crypto/tls and this package.
const aiproxyDumpDirEnv = "BBRAFT_TEST_AIPROXY_DUMP_DIR"

// aiproxyDumpSeq numbers the dump files of one test binary run (test code only).
var aiproxyDumpSeq atomic.Int64

// aiproxyLogHold logs, for a case that failed, every fact the hold gathered,
// so that one failure tells the cause: the state of each connection, the order
// of the events, the proxy's own log line and the goroutines.
func aiproxyLogHold(t *testing.T, hold *aiproxyHold, proxyLog string) {
	t.Helper()
	hold.mu.Lock()
	conns, events, stacks := append([]*aiproxyHeldConn(nil), hold.all...), append([]string(nil), hold.events...), hold.stacks
	hold.mu.Unlock()
	t.Logf("hold facts: dialed=%d armedWrites=%d providerWaitedOut=%v providerMajor=%d",
		len(conns), hold.armedWrites.Load(), hold.providerWaitedOut.Load(), hold.providerMajor.Load())
	for i, c := range conns {
		delivered := false
		select {
		case <-c.delivered:
			delivered = true
		default:
		}
		t.Logf("hold conn %d: missed=%v delivered=%v closeEnteredWithoutArmedWrite=%v", i, c.missed.Load(), delivered, c.closeWithoutWrite.Load())
	}
	t.Logf("hold events (microseconds from the start of the case):\n%s", strings.Join(events, "\n"))
	if proxyLog != "" {
		t.Logf("proxy log lines:\n%s", proxyLog)
	}
	if stacks == "" {
		return
	}
	var kept []string
	for block := range strings.SplitSeq(stacks, "\n\n") {
		if strings.Contains(block, "net/http") || strings.Contains(block, "crypto/tls") || strings.Contains(block, "aiproxy") {
			kept = append(kept, block)
		}
	}
	t.Logf("goroutines when the held close ran out of its bound (net/http, crypto/tls, aiproxy only):\n%s", strings.Join(kept, "\n\n"))
	dir := os.Getenv(aiproxyDumpDirEnv)
	if dir == "" {
		return
	}
	name := fmt.Sprintf("%s-%d.txt", strings.NewReplacer("/", "_", " ", "_").Replace(t.Name()), aiproxyDumpSeq.Add(1))
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(stacks), 0o600); err != nil {
		t.Logf("the full goroutine dump was not written: %v", err)
		return
	}
	t.Logf("the full goroutine dump: %s", path)
}

// arm is called by the provider's handler, with the request it has received.
// By then the harness's upstream handler has read the request's body from the
// connection to its end (proxy_test.go, newAIProxyHarness) before it calls the
// case's handler. That matters: every Write whose bytes the provider has read
// started before arm, because Write looks at armed before it writes, so a
// record of the head or of the body is never taken for the close notification.
// A handler that armed at the arrival of the head, with a body record still
// being written, would count that record as the first armed Write. A handler
// that arms from a place the body is not yet read must read it first.
func (h *aiproxyHold) arm(r *http.Request) {
	h.providerMajor.Store(int32(r.ProtoMajor))
	h.armed.Store(true)
	h.note("arm: the provider has the whole request")
	h.checkWritten()
}

// wrap makes c a held connection of the hold; its failsafe is bound.
func (h *aiproxyHold) wrap(c net.Conn, bound time.Duration) *aiproxyHeldConn {
	held := &aiproxyHeldConn{Conn: c, hold: h, bound: bound, closing: make(chan struct{}), delivered: make(chan struct{})}
	h.mu.Lock()
	h.all = append(h.all, held)
	h.mu.Unlock()
	return held
}

// aiproxyHeldConn is the proxy's TCP connection to the provider, under TLS.
// Once the hold is armed, its first Write is the close notification that
// crypto/tls sends when the transport closes the connection: it marks the close
// as started (closing) before those bytes are written. Its first Close, which
// crypto/tls calls after the notification, waits until a Read that came after
// the mark has delivered what the provider sent in answer: the provider's
// handler has seen its request cancelled, returned, and written the end of its
// chunked answer. So the proxy reads a whole answer from a request it has just
// cancelled, which without the hold takes an unlucky schedule. The wait is
// bounded only as a hang guard: when it runs out, missed is set and the test
// fails.
type aiproxyHeldConn struct {
	net.Conn
	hold  *aiproxyHold
	bound time.Duration
	// closing is closed when the close has started: before the close
	// notification is written, or on Close if none was.
	closing chan struct{}
	// delivered is closed by the first Read that returns bytes once closing is.
	delivered chan struct{}
	// missed is set when Close ran out of its bound.
	missed atomic.Bool
	// closeWithoutWrite is set when Close was entered with the hold armed and no
	// armed Write before it: crypto/tls skipped close_notify, so the provider
	// was never told.
	closeWithoutWrite atomic.Bool
	// reading counts the Reads in flight.
	reading atomic.Int32

	closingOnce, closeOnce, deliverOnce sync.Once
}

func (c *aiproxyHeldConn) markClosing() {
	c.closingOnce.Do(func() { close(c.closing) })
}

// SetWriteDeadline marks the close as started once the hold is armed: after
// arming, nothing but crypto/tls's close_notify sets a write deadline on the
// provider connection, and it sets it before that Write. So the mark comes even
// earlier than the Write's (the fix of v0.5.1, de6874e): a busy machine can
// deschedule the closing goroutine between the two.
func (c *aiproxyHeldConn) SetWriteDeadline(t time.Time) error {
	if !t.IsZero() && c.hold.armed.Load() {
		c.hold.note("write deadline set, closing marked")
		c.markClosing()
	}
	return c.Conn.SetWriteDeadline(t)
}

func (c *aiproxyHeldConn) Read(p []byte) (int, error) {
	c.reading.Add(1)
	n, err := c.Conn.Read(p)
	c.reading.Add(-1)
	closing := false
	select {
	case <-c.closing:
		closing = true
		if n > 0 {
			c.deliverOnce.Do(func() { close(c.delivered) })
		}
	default:
	}
	if c.hold.armed.Load() {
		c.hold.note("read returned n=%d err=%s closing=%v", n, aiproxyErrKind(err), closing)
	}
	return n, err
}

func (c *aiproxyHeldConn) Write(p []byte) (int, error) {
	if !c.hold.armed.Load() {
		return c.Conn.Write(p)
	}
	c.hold.armedWrites.Add(1)
	c.markClosing()
	c.hold.note("write of %d bytes starts, closing marked", len(p))
	n, err := c.Conn.Write(p)
	c.hold.note("write returned n=%d err=%s", n, aiproxyErrKind(err))
	if c.hold.late > 0 {
		time.Sleep(c.hold.late)
	}
	return n, err
}

func (c *aiproxyHeldConn) Close() error {
	c.closeOnce.Do(func() {
		writes := c.hold.armedWrites.Load()
		c.closeWithoutWrite.Store(c.hold.armed.Load() && writes == 0)
		c.hold.note("close entered: armedWrites=%d readsInFlight=%d", writes, c.reading.Load())
		c.markClosing()
		select {
		case <-c.delivered:
		case <-time.After(c.bound):
			c.missed.Store(true)
			c.hold.captureStacks()
		}
		c.hold.note("close left: missed=%v", c.missed.Load())
	})
	return c.Conn.Close()
}

// aiproxyHoldProviderClose makes the proxy's provider connections held ones of
// the hold, which collects them as they are dialed.
//
// The transport gets a TLS dialer of its own: it dials as before, wraps the TCP
// connection in the held one (below TLS, where the close notification is
// seen), runs the handshake the transport would have run (a copy of its TLS
// config, with ServerName set to the host of addr as the transport's own TLS
// step does: net/http/transport.go, addTLS), and returns the TLS connection under an
// aiproxyCountedConn. The transport takes it as it is: a connection that is not
// a *tls.Conn has no ConnectionState, so tlsState stays nil and the HTTP/1
// path is taken, which is the only one the provider offers anyway
// (transport.go, dialConn, the custom TLS dialer branch).
func aiproxyHoldProviderClose(t *testing.T, o *Options, hold *aiproxyHold) {
	transport := o.ProviderTransport.(*http.Transport).Clone()
	dial := transport.DialContext
	tlsConfig := transport.TLSClientConfig
	if dial == nil || tlsConfig == nil {
		t.Fatal("the provider transport has no dialer or TLS config to hold")
	}
	transport.DialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := dial(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		host, _, err := net.SplitHostPort(addr)
		if err != nil {
			c.Close()
			return nil, err
		}
		cfg := tlsConfig.Clone()
		if cfg.ServerName == "" {
			cfg.ServerName = host
		}
		held := hold.wrap(c, aiproxyHeldBound)
		hold.conns <- held
		tc := tls.Client(held, cfg)
		if err := tc.HandshakeContext(ctx); err != nil {
			c.Close() // not held: nothing is waiting for an answer
			return nil, err
		}
		return &aiproxyCountedConn{Conn: tc, hold: hold}, nil
	}
	t.Cleanup(transport.CloseIdleConnections)
	o.ProviderTransport = transport
}

// TestAIProxyHeldConnForcesTheOrder: the provider's answer to the close
// notification is read after the hold has seen the close start, even when the
// answer is back before the proxy has entered Close. Here the read has
// returned before Close is called, which is the schedule a loaded machine
// produces now and then.
func TestAIProxyHeldConnForcesTheOrder(t *testing.T) {
	ours, theirs := net.Pipe()
	t.Cleanup(func() {
		ours.Close()
		theirs.Close()
	})
	hold := newAIProxyHold(0)
	held := hold.wrap(ours, time.Second)
	hold.armed.Store(true)

	const notification, answer = "alert", "answer"
	read := make(chan int, 1)
	go func() {
		n, err := held.Read(make([]byte, 2*len(answer)))
		if err != nil {
			n = -1
		}
		read <- n
	}()
	go func() {
		if _, err := io.ReadFull(theirs, make([]byte, len(notification))); err == nil {
			_, _ = io.WriteString(theirs, answer)
		}
	}()
	if _, err := held.Write([]byte(notification)); err != nil {
		t.Fatal(err)
	}
	select {
	case n := <-read:
		if n != len(answer) {
			t.Fatalf("read %d bytes of the answer, want %d", n, len(answer))
		}
	case <-time.After(aiproxyHeldBound):
		t.Fatal("the answer to the notification never came")
	}
	// The read is over; only now does the proxy enter Close.
	if err := held.Close(); err != nil {
		t.Fatal(err)
	}
	if held.missed.Load() {
		t.Fatal("the held close ran out of its bound: the answer was read before the hold saw the close start")
	}
	select {
	case <-held.delivered:
	default:
		t.Fatal("the answer to the notification was not counted as delivered")
	}
	if n := hold.armedWrites.Load(); n != 1 {
		t.Fatalf("%d writes after arming, want the one notification", n)
	}
}

// TestProxyCutAfterCancelIsNotComplete: the provider finishes its answer while
// the proxy is closing the connection of a request it cancelled. The proxy's
// read ends plainly, and the client must still see a cut answer.
//
// Why a plain end after a cancel is always taken for a cut: copyResponse reads
// and only then samples ctx.Err() (proxy.go, the read, then the sample, then
// the EOF case). The cancel, whether the idle timer's or the stopping server's,
// is made before the transport's read loop sees it, which is before the
// transport closes the connection, which is before crypto/tls writes
// close_notify, which is before the provider can answer it. So an end of the
// body that the cancel caused is read after ctx.Err() is already set. Each
// case checks that through the client's error and the usage row.
//
// The order is forced by the hold, not by a schedule: see [aiproxyHold]. The
// late_close cases stall the proxy for [aiproxyLateClose] after it wrote its
// close notification, so that the provider's whole answer is back before the
// proxy has entered Close: the product must still show a cut, and the hold must
// still have delivered the answer after the close started. The stall widens
// that window and nothing more.
//
// The idle cases cannot meet a Write still in flight when the cancel comes: the
// idle timer cancels 2 s after the proxy's read of the first event, long after
// the request's Write has returned. The stopped cases cancel as soon as the
// client has the first event, so they wait first for the hold's written
// channel (the request's last Write has returned from crypto/tls), which is
// what forces that order there; a cancel in that window closed the connection
// with no close_notify, and the provider was never told.
//
// The upstream of every case is HTTP/1.1 (httptest's TLS server does not offer
// HTTP/2, and the case asserts it): a cancel there makes the transport close
// the connection, and no frame goes through the hold. The HTTP/2 cases are the
// client's connection to the proxy.
func TestProxyCutAfterCancelIsNotComplete(t *testing.T) {
	tests := []struct {
		name string
		// idle is the proxy's idle timeout; zero keeps the default, and the
		// request is cancelled through the server's base context instead, as a
		// stopping server does.
		idle  time.Duration
		http2 bool
		// late stalls the proxy after its close notification, see
		// [aiproxyLateClose].
		late bool
	}{
		{name: "idle_http1", idle: aiproxyIdleTimeout},
		// Over HTTP/2 the write deadline, as long as the idle timeout, resets
		// a quiet stream too, usually first: the client then sees an error
		// whatever the proxy decides, and the usage row is what tells.
		{name: "idle_http2", idle: aiproxyIdleTimeout, http2: true},
		{name: "stopped_http1"},
		{name: "stopped_http2", http2: true},
		{name: "idle_http1_late_close", idle: aiproxyIdleTimeout, late: true},
		{name: "idle_http2_late_close", idle: aiproxyIdleTimeout, http2: true, late: true},
		{name: "stopped_http1_late_close", late: true},
		{name: "stopped_http2_late_close", http2: true, late: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// The forced interleaving is the attempt's precondition, not the
			// property under test (v0.5.1, 7e97dcf): an attempt whose schedule
			// still beat the hold proves nothing and is made again, and every
			// attempt asserts the cut and the usage row.
			for n := range aiproxyCutAttempts {
				if aiproxyCutAttempt(t, tt.idle, tt.http2, tt.late) {
					return
				}
				t.Logf("attempt %d: the interleaving was not forced; again", n+1)
			}
			t.Fatalf("UNPROVEN: in %d attempts the interleaving was never forced", aiproxyCutAttempts)
		})
	}
}

// aiproxyCutAttempts is how often a case of TestProxyCutAfterCancelIsNotComplete
// is made before it fails as unproven.
const aiproxyCutAttempts = 5

// aiproxyCutAttempt is one attempt of a case of
// TestProxyCutAfterCancelIsNotComplete: it fails the test on any wrong answer
// and on a broken harness, and reports whether the hold forced the
// interleaving.
func aiproxyCutAttempt(t *testing.T, idle time.Duration, http2, lateClose bool) bool {
	t.Helper()
	const event = "data: {}\n\n"
	var late time.Duration
	if lateClose {
		late = aiproxyLateClose
	}
	// Made before the harness: the provider's handler reads it.
	hold := newAIProxyHold(late)
	respond := func(w http.ResponseWriter, r *http.Request) {
		// The harness has already read the request's body from the
		// connection to its end (proxy_test.go, newAIProxyHarness), which
		// is what makes arming here safe, see arm.
		hold.arm(r)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, event)
		_ = http.NewResponseController(w).Flush()
		hold.note("the provider flushed its event")
		select {
		case <-r.Context().Done():
			hold.note("the provider's handler leaves: its request was cancelled")
		case <-time.After(aiproxyHeldBound):
			hold.providerWaitedOut.Store(true)
			hold.note("the provider's handler leaves: its %s bound ran out", aiproxyHeldBound)
		}
	}
	h := newAIProxyHarness(t, respond, func(_ *aiproxyHarness, o *Options) {
		o.Limits = Limits{IdleTimeout: idle}
		aiproxyHoldProviderClose(t, o, hold)
	})
	// Registered before the front's cleanup, so it runs after it: the
	// proxy has left its handler, and every event is in the log.
	t.Cleanup(func() {
		if t.Failed() {
			aiproxyLogHold(t, hold, h.logs.String())
		}
	})
	ph := h.grant(aiproxySandbox, "openai-api-key")

	// The proxy's upstream request carries this trace through the server's base
	// context (v0.5.1, 6beae7d): WroteRequest fires once the request's last
	// Write has returned. The hold's written channel says the same from below
	// net/http; the stopped cases wait for both.
	wrote := make(chan struct{})
	var wroteOnce sync.Once
	trace := &httptrace.ClientTrace{WroteRequest: func(httptrace.WroteRequestInfo) {
		wroteOnce.Do(func() { close(wrote) })
	}}
	serverCtx, stopServer := context.WithCancel(httptrace.WithClientTrace(t.Context(), trace))
	defer stopServer()
	front := httptest.NewUnstartedServer(h.proxy)
	front.Config.BaseContext = func(net.Listener) context.Context { return serverCtx }
	var client *http.Client
	if http2 {
		front.EnableHTTP2 = true
		front.StartTLS()
		client = front.Client()
	} else {
		front.Start()
		client = h.client()
	}
	t.Cleanup(front.Close)

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, front.URL+"/openai/v1/chat/completions",
		strings.NewReader(`{"stream":true}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header = aiproxyBearer(ph)
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("proxy refused before the stream started: status %d", res.StatusCode)
	}
	if want := map[bool]int{false: 1, true: 2}[http2]; res.ProtoMajor != want {
		t.Fatalf("the client speaks %s, want HTTP/%d", res.Proto, want)
	}
	first := make([]byte, len(event))
	if _, err := io.ReadFull(res.Body, first); err != nil || string(first) != event {
		t.Fatalf("first event %q: %v", first, err)
	}
	if idle == 0 {
		// The cancel must not find the request's Write still in flight
		// inside crypto/tls, which would close without close_notify (see
		// aiproxyHold). No sleep decides it: the hold says when.
		select {
		case <-hold.written:
		case <-time.After(aiproxyHeldBound):
			t.Fatalf("the request's Write was still in flight above TLS %s after the provider answered", aiproxyHeldBound)
		}
		select {
		case <-wrote:
		case <-time.After(aiproxyHeldBound):
			t.Fatal("the proxy's request to the provider was never written")
		}
		hold.note("the test stops the server")
		stopServer()
	}
	rest, err := io.ReadAll(res.Body)
	switch {
	case err == nil:
		t.Fatal("the cut stream ended as if complete")
	case http2 && !strings.Contains(err.Error(), "INTERNAL_ERROR"):
		t.Fatalf("the cut stream: %v, want the HTTP/2 stream error", err)
	case !http2 && !errors.Is(err, io.ErrUnexpectedEOF):
		t.Fatalf("the cut stream: %v, want %v", err, io.ErrUnexpectedEOF)
	}
	if len(rest) != 0 {
		t.Fatalf("after the first event: %q", rest)
	}
	// The usage row comes after the proxy's last read, so what the held
	// close saw is settled by now.
	recs := h.waitRecords(1)
	if !recs[0].Error {
		t.Fatalf("usage %+v", recs)
	}
	var held *aiproxyHeldConn
	select {
	case held = <-hold.conns:
	default:
		t.Fatal("the proxy did not dial through the held transport")
	}
	// The interleaving's preconditions: an attempt that missed one proves
	// nothing and is made again (v0.5.1, 7e97dcf). The facts of the harness
	// itself fail at once.
	if n := hold.armedWrites.Load(); n != 1 {
		t.Fatalf("%d writes to the provider after it had the request, want only the close notification", n)
	}
	if m := hold.providerMajor.Load(); m != 1 {
		t.Fatalf("the provider saw HTTP/%d, want HTTP/1: a cancel would reset a stream and close no connection", m)
	}
	var problems []string
	if held.missed.Load() {
		problems = append(problems, fmt.Sprintf("the held close ran out of its %s bound before the provider's answer to the cancel was read", aiproxyHeldBound))
	}
	select {
	case <-held.delivered:
	default:
		problems = append(problems, "the held close saw nothing from the provider")
	}
	if held.closeWithoutWrite.Load() {
		problems = append(problems, "the connection was closed with no close notification written (a Write was in flight)")
	}
	if hold.providerWaitedOut.Load() {
		problems = append(problems, fmt.Sprintf("the provider's handler waited out its %s bound: it never saw its request cancelled", aiproxyHeldBound))
	}
	if len(problems) > 0 {
		t.Logf("the interleaving was not forced: %s", strings.Join(problems, "; "))
		aiproxyLogHold(t, hold, h.logs.String())
		return false
	}
	return true
}

// TestProxyRefusesHTTP10: a request whose protocol cannot show a cut answer is
// refused before anything reaches the provider.
func TestProxyRefusesHTTP10(t *testing.T) {
	h := newAIProxyHarness(t, nil, nil)
	ph := h.grant(aiproxySandbox, "openai-api-key")
	var d net.Dialer
	conn, err := d.DialContext(t.Context(), "tcp", h.front.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(aiproxyHeldBound)); err != nil {
		t.Fatal(err)
	}
	// Written by hand: Go's client always sends HTTP/1.1.
	const body = `{"stream":true}`
	if _, err := fmt.Fprintf(conn, "POST /openai/v1/chat/completions HTTP/1.0\r\nHost: proxy\r\nAuthorization: Bearer %s\r\nContent-Length: %d\r\n\r\n%s",
		ph, len(body), body); err != nil {
		t.Fatal(err)
	}
	res, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	answer, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != http.StatusHTTPVersionNotSupported {
		t.Fatalf("HTTP/1.0 request: status %d, want 505: %s", res.StatusCode, answer)
	}
	var e aiproxyErrorBody
	if err := json.Unmarshal(answer, &e); err != nil {
		t.Fatalf("body %s: %v", answer, err)
	}
	if e.Error.Code == nil || *e.Error.Code != "http_version_not_supported" || !strings.Contains(e.Error.Message, "HTTP/1.1") {
		t.Fatalf("body %s", answer)
	}
	if n := len(h.records()); n != 0 {
		t.Fatalf("the upstream received %d requests", n)
	}
}
