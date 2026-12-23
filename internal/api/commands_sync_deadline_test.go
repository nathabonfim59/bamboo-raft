//go:build unix

package api_test

// The write deadline of a synchronous answer, over a real HTTP server with
// socket buffers of a few KiB, so that a write blocks as soon as the client
// stops reading. The deadline is short, so the tests measure time against it
// and do not run in parallel with others.

import (
	"context"
	"encoding/json/v2"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
)

const syncDeadlineTimeout = 200 * time.Millisecond

// syncDeadlineListener gives every accepted connection a small send buffer.
type syncDeadlineListener struct{ net.Listener }

func (l syncDeadlineListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err == nil {
		if tcp, ok := conn.(*net.TCPConn); ok {
			_ = tcp.SetWriteBuffer(4096)
		}
	}
	return conn, err
}

// syncDeadlineDialer dials with a small receive buffer, set before connecting.
func syncDeadlineDialer() *net.Dialer {
	return &net.Dialer{Control: func(_, _ string, c syscall.RawConn) error {
		return c.Control(func(fd uintptr) {
			_ = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF, 4096)
		})
	}}
}

type syncDeadlineEnv struct {
	server   *httptest.Server
	budget   *api.CommandMemoryBudget
	finished atomic.Int32
	answer   []byte // the stdout every command writes
}

func newSyncDeadlineEnv(t *testing.T, stdoutBytes int, opts ...func(*api.CommandsOptions)) *syncDeadlineEnv {
	t.Helper()
	env := &syncDeadlineEnv{
		budget: api.NewCommandMemoryBudget(64*syncBudgetMiB, nil),
		answer: syncBudgetPattern(stdoutBytes),
	}
	events := syncBudgetEvents(env.answer, nil, commandTestExit(new(int32(0)), "", false, false))
	handler := syncBudgetHandler(t, env.budget, newCommandTestRecords(), syncBudgetClient(events, nil, nil),
		append([]func(*api.CommandsOptions){func(o *api.CommandsOptions) { o.AnswerWriteTimeout = syncDeadlineTimeout }}, opts...)...)
	mux := http.NewServeMux()
	mux.Handle("POST "+api.CommandsPath, handler)
	env.server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer env.finished.Add(1)
		r = r.WithContext(auth.WithIdentity(r.Context(), auth.Identity{Owner: commandTestOwner, KeyID: "key_test"}))
		mux.ServeHTTP(w, r)
	}))
	env.server.Listener = syncDeadlineListener{env.server.Listener}
	env.server.Start()
	t.Cleanup(env.server.Close)
	return env
}

func (e *syncDeadlineEnv) url() string {
	return e.server.URL + "/api/v1/sandboxes/" + commandTestSandboxID + "/commands"
}

func (e *syncDeadlineEnv) client(t *testing.T) *http.Client {
	t.Helper()
	transport := &http.Transport{
		DialContext:       syncDeadlineDialer().DialContext,
		DisableKeepAlives: false,
		MaxIdleConns:      1,
	}
	t.Cleanup(transport.CloseIdleConnections)
	return &http.Client{Transport: transport, Timeout: 30 * time.Second}
}

func (e *syncDeadlineEnv) post(ctx context.Context, client *http.Client, body string) (*http.Response, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, e.url(), strings.NewReader(body))
	if err != nil {
		return nil, err
	}
	request.Header.Set("Content-Type", "application/json")
	return client.Do(request)
}

// readPaced reads body in steps of step bytes with a pause after each.
func readPaced(body io.Reader, step int, pause time.Duration) ([]byte, error) {
	var out []byte
	buf := make([]byte, step)
	for {
		n, err := body.Read(buf)
		out = append(out, buf[:n]...)
		if err == io.EOF {
			return out, nil
		}
		if err != nil {
			return out, err
		}
		time.Sleep(pause)
	}
}

func TestCommandSyncDeadlineStalledClient(t *testing.T) {
	env := newSyncDeadlineEnv(t, 2*syncBudgetMiB)
	conn, err := syncDeadlineDialer().DialContext(t.Context(), "tcp", env.server.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	const request = "POST /api/v1/sandboxes/" + commandTestSandboxID + "/commands HTTP/1.1\r\nHost: x\r\n" +
		"Content-Type: application/json\r\nContent-Length: 15\r\n\r\n" + `{"command":"x"}`
	start := time.Now()
	if _, err := io.WriteString(conn, request); err != nil {
		t.Fatal(err)
	}
	// The client reads nothing. The answer is held in memory while it waits...
	syncBudgetWaitUntil(t, "the answer to hold memory", func() bool { return env.budget.InUse() > 0 })
	if env.finished.Load() != 0 {
		t.Fatal("the handler ended before the stalled client was waited for")
	}
	// ...and is let go after the deadline, not for ever.
	syncBudgetWaitUntil(t, "the handler to give up on the stalled client", func() bool { return env.finished.Load() == 1 })
	if took := time.Since(start); took < syncDeadlineTimeout {
		t.Errorf("the handler gave up after %v, before the %v deadline", took, syncDeadlineTimeout)
	}
	if got := env.budget.InUse(); got != 0 {
		t.Fatalf("budget in use after the stalled client was dropped = %d, want 0", got)
	}
	// The connection is gone: what the client can read ends short of the answer.
	if err := conn.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	read, _ := io.Copy(io.Discard, conn)
	if read >= int64(len(env.answer)) {
		t.Errorf("the client read %d bytes of an answer of more than %d: it was not cut", read, len(env.answer))
	}
}

func TestCommandSyncDeadlineSlowClient(t *testing.T) {
	env := newSyncDeadlineEnv(t, syncBudgetMiB)
	start := time.Now()
	response, err := env.post(t.Context(), env.client(t), `{"command":"x"}`)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := readPaced(response.Body, 4096, 4*time.Millisecond)
	if err != nil {
		t.Fatalf("a client that reads slowly was cut after %v: %v", time.Since(start), err)
	}
	took := time.Since(start)
	if took < 3*syncDeadlineTimeout {
		t.Fatalf("the slow read took %v, under three deadlines: the test does not show a deadline per piece", took)
	}
	var answer api.CommandResponse
	if err := json.Unmarshal(body, &answer); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if answer.Stdout != string(env.answer) || answer.StdoutTruncated != nil {
		t.Errorf("slow client got %d bytes of stdout (truncated %v), want all %d", len(answer.Stdout), answer.StdoutTruncated, len(env.answer))
	}
	if got := env.budget.InUse(); got != 0 {
		t.Errorf("budget in use = %d, want 0", got)
	}
}

// TestCommandSyncDeadlineKeepAlive: the deadline of an answer must not stay on
// a connection that is kept alive. Its next request is answered with an error,
// which is written without a deadline of its own, after the old one has passed.
func TestCommandSyncDeadlineKeepAlive(t *testing.T) {
	env := newSyncDeadlineEnv(t, syncBudgetMiB/2)
	client := env.client(t)
	var reused atomic.Bool
	send := func(label, body string, wantStatus int) []byte {
		t.Helper()
		trace := &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) { reused.Store(info.Reused) }}
		response, err := env.post(httptrace.WithClientTrace(t.Context(), trace), client, body)
		if err != nil {
			t.Fatalf("%s: %v", label, err)
		}
		defer response.Body.Close()
		data, err := readPaced(response.Body, 8192, time.Millisecond)
		if err != nil || response.StatusCode != wantStatus {
			t.Fatalf("%s: status %d (want %d), err %v", label, response.StatusCode, wantStatus, err)
		}
		return data
	}
	check := func(label string, data []byte) {
		t.Helper()
		var answer api.CommandResponse
		if err := json.Unmarshal(data, &answer); err != nil || answer.Stdout != string(env.answer) {
			t.Fatalf("%s: answer of %d bytes, err %v", label, len(answer.Stdout), err)
		}
	}
	check("first answer", send("first answer", `{"command":"x"}`, http.StatusOK))
	// The deadline of the first answer is long past.
	time.Sleep(3 * syncDeadlineTimeout)
	send("error answer", `{`, http.StatusBadRequest)
	if !reused.Load() {
		t.Fatal("the error request opened a new connection: the test does not test a kept-alive one")
	}
	time.Sleep(3 * syncDeadlineTimeout)
	check("last answer", send("last answer", `{"command":"x"}`, http.StatusOK))
}

// TestCommandSyncTotalDeadline: a client that reads just enough for each piece is
// still cut by the total deadline of the answer, and what the answer held is given
// back to the memory budget.
func TestCommandSyncTotalDeadline(t *testing.T) {
	env := newSyncDeadlineEnv(t, 2*syncBudgetMiB, func(o *api.CommandsOptions) {
		o.AnswerWriteTimeout = 10 * time.Second
		o.AnswerTotalTimeout = 3 * syncDeadlineTimeout
	})
	response, err := env.post(t.Context(), env.client(t), `{"command":"x"}`)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	// 4 KiB every 4 ms is about 1 MB/s: 2 MiB would take seconds.
	body, err := readPaced(response.Body, 4096, 4*time.Millisecond)
	if err == nil {
		t.Fatalf("the whole answer of %d bytes was read: the total deadline did not cut it", len(body))
	}
	syncBudgetWaitUntil(t, "the handler to end", func() bool { return env.finished.Load() == 1 })
	if got := env.budget.InUse(); got != 0 {
		t.Errorf("budget in use after the total deadline = %d, want 0", got)
	}
}

// TestCommandSyncTotalOverAtOnce: a total of 1 ns is over at the first write,
// before any deadline of the connection fires; the client must get an error, never
// a 200 that ends cleanly (see TestHistoryAnswerTotalOverAtOnce).
func TestCommandSyncTotalOverAtOnce(t *testing.T) {
	env := newSyncDeadlineEnv(t, 2*syncBudgetMiB, func(o *api.CommandsOptions) {
		o.AnswerWriteTimeout = time.Minute
		o.AnswerTotalTimeout = time.Nanosecond
	})
	response, err := env.post(t.Context(), env.client(t), `{"command":"x"}`)
	if err == nil {
		defer response.Body.Close()
		body, readErr := io.ReadAll(response.Body)
		if readErr == nil {
			t.Fatalf("status %d, a body of %d bytes read to its clean end: a cut answer looks complete", response.StatusCode, len(body))
		}
	}
	syncBudgetWaitUntil(t, "the handler to end", func() bool { return env.finished.Load() == 1 })
	if got := env.budget.InUse(); got != 0 {
		t.Errorf("budget in use after the total deadline = %d, want 0", got)
	}
}
