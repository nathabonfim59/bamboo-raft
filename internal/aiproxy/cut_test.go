package aiproxy

import (
	"bufio"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"strings"
	"sync"
	"testing"
	"time"
)

// aiproxyHeldBound is the failsafe of the held close and of the provider that
// waits for it; no test ordering depends on it running out.
const aiproxyHeldBound = 10 * time.Second

// aiproxyHeldConn is the proxy's TCP connection to the provider, under TLS. Its
// first Close, which crypto/tls calls after it has sent close_notify, waits
// until a Read has delivered what the provider sent in answer to that: the
// provider's handler has seen its request cancelled, returned, and written the
// end of its chunked answer. So the proxy reads a whole answer from a request
// it has just cancelled, which without the hold takes an unlucky schedule.
//
// The close counts as begun from the write deadline crypto/tls sets right
// before it sends close_notify, not from Close: on a busy machine the
// provider's answer can be read before the closing goroutine reaches Close,
// and that Read must count.
type aiproxyHeldConn struct {
	net.Conn
	closing, delivered               chan struct{}
	markOnce, closeOnce, deliverOnce sync.Once
}

// markClosing records that the close has begun.
func (c *aiproxyHeldConn) markClosing() { c.markOnce.Do(func() { close(c.closing) }) }

// SetWriteDeadline marks the close as begun: nothing but crypto/tls's
// close_notify sets a write deadline on the provider connection.
func (c *aiproxyHeldConn) SetWriteDeadline(t time.Time) error {
	if !t.IsZero() {
		c.markClosing()
	}
	return c.Conn.SetWriteDeadline(t)
}

func (c *aiproxyHeldConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	select {
	case <-c.closing:
		if n > 0 {
			c.deliverOnce.Do(func() { close(c.delivered) })
		}
	default:
	}
	return n, err
}

func (c *aiproxyHeldConn) Close() error {
	c.closeOnce.Do(func() {
		c.markClosing()
		select {
		case <-c.delivered:
		case <-time.After(aiproxyHeldBound):
		}
	})
	return c.Conn.Close()
}

// aiproxyHoldProviderClose makes the proxy's provider connections held ones and
// returns them as they are dialed.
func aiproxyHoldProviderClose(t *testing.T, o *Options) <-chan *aiproxyHeldConn {
	transport := o.ProviderTransport.(*http.Transport).Clone()
	dial := transport.DialContext
	conns := make(chan *aiproxyHeldConn, 4)
	transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := dial(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		held := &aiproxyHeldConn{Conn: c, closing: make(chan struct{}), delivered: make(chan struct{})}
		conns <- held
		return held, nil
	}
	t.Cleanup(transport.CloseIdleConnections)
	o.ProviderTransport = transport
	return conns
}

// TestProxyCutAfterCancelIsNotComplete: the provider finishes its answer while
// the proxy is closing the connection of a request it cancelled. The proxy's
// read ends plainly, and the client must still see a cut answer.
func TestProxyCutAfterCancelIsNotComplete(t *testing.T) {
	tests := []struct {
		name string
		// idle is the proxy's idle timeout; zero keeps the default, and the
		// request is cancelled through the server's base context instead, as a
		// stopping server does.
		idle  time.Duration
		http2 bool
	}{
		{name: "idle_http1", idle: aiproxyIdleTimeout},
		// Over HTTP/2 the write deadline, as long as the idle timeout, resets
		// a quiet stream too, usually first: the client then sees an error
		// whatever the proxy decides, and the usage row is what tells.
		{name: "idle_http2", idle: aiproxyIdleTimeout, http2: true},
		{name: "stopped_http1"},
		{name: "stopped_http2", http2: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// The forced interleaving is the attempt's precondition, not the
			// property under test: one whose schedule still beat the hold proves
			// nothing and is made again, and every attempt asserts the cut.
			for n := range aiproxyCutAttempts {
				if aiproxyCutAttempt(t, tt.idle, tt.http2) {
					return
				}
				t.Logf("attempt %d: the held close saw nothing from the provider: the interleaving was not forced; again", n+1)
			}
			t.Fatalf("UNPROVEN: in %d attempts the held close never saw the provider's answer: the interleaving was not forced", aiproxyCutAttempts)
		})
	}
}

// aiproxyCutAttempts is how often a case of TestProxyCutAfterCancelIsNotComplete
// is made before it fails as unproven.
const aiproxyCutAttempts = 5

// aiproxyCutAttempt is one attempt of a case of
// TestProxyCutAfterCancelIsNotComplete: it fails the test on any wrong answer
// and reports whether the held close forced the interleaving.
func aiproxyCutAttempt(t *testing.T, idle time.Duration, http2 bool) bool {
	t.Helper()
	const event = "data: {}\n\n"
	respond := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, event)
		_ = http.NewResponseController(w).Flush()
		select {
		case <-r.Context().Done():
		case <-time.After(aiproxyHeldBound):
		}
	}
	var conns <-chan *aiproxyHeldConn
	h := newAIProxyHarness(t, respond, func(_ *aiproxyHarness, o *Options) {
		o.Limits = Limits{IdleTimeout: idle}
		conns = aiproxyHoldProviderClose(t, o)
	})
	ph := h.grant(aiproxySandbox, "openai-api-key")

	// The proxy's upstream request carries this trace through the server's
	// base context. crypto/tls sends no close_notify when the connection
	// is closed while a Write is still in flight, so the stop waits until
	// the request's write has returned: on a busy machine the provider's
	// first event can reach the client before the writing goroutine is
	// back from its last Write.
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
		select {
		case <-wrote:
		case <-time.After(aiproxyHeldBound):
			t.Fatal("the proxy's request to the provider was never written")
		}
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
	if recs := h.waitRecords(1); !recs[0].Error {
		t.Fatalf("usage %+v", recs)
	}
	select {
	case held := <-conns:
		select {
		case <-held.delivered:
			return true
		default:
			return false
		}
	default:
		t.Fatal("the proxy did not dial through the held transport")
		return false
	}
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
