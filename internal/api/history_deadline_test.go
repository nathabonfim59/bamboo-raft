//go:build unix

package api_test

// Write deadlines and the cap on logs reads of the history answers, over real
// HTTP servers with socket buffers of a few KiB, so a write blocks as soon as the
// client stops reading. The deadlines are short, so these tests wait for states
// (the handler ended, a place was given back), never for a time, and do not run
// in parallel with other tests.

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/cmdlog/reader"
	"github.com/nathabonfim59/bamboo-raft/internal/compat"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

const (
	boundsSandbox = "bx_23456789"
	boundsCommand = "cmd_bounds00001"
	// boundsOwnerHeader names the account of a test request.
	boundsOwnerHeader = "X-Test-Owner"
)

// boundsStore is a history store that knows every account: the one record is
// everybody's. The reads of output are boundsOutput's.
type boundsStore struct {
	records []db.CommandRecord
}

func (s *boundsStore) SandboxMonitoring(context.Context, uuid.UUID, string) (bool, error) {
	return true, nil
}

func (s *boundsStore) CommandHistory(_ context.Context, _ uuid.UUID, _ db.CommandHistoryParams) ([]db.CommandRecord, *db.HistoryCursor, error) {
	return s.records, nil, nil
}

func (s *boundsStore) CommandByID(_ context.Context, _ uuid.UUID, _, _ string) (db.CommandRecord, error) {
	return s.records[0], nil
}

func (s *boundsStore) SegmentsFrom(context.Context, uuid.UUID, string, string, db.OutputStream, int64, int64, int) ([]db.OutputSegment, error) {
	return nil, nil
}

// boundsOutput is a HistoryOutput of one function.
type boundsOutput func(ctx context.Context, owner uuid.UUID) (reader.Result, error)

func (f boundsOutput) Read(ctx context.Context, owner uuid.UUID, _, _ string, _ db.OutputStream, _ int64, _ int) (reader.Result, error) {
	return f(ctx, owner)
}

// boundsRecord is a finished command whose text is n control characters.
func boundsRecord(id string, n int) db.CommandRecord {
	now := time.Now().UTC()
	return db.CommandRecord{
		CommandID: id, OwnerID: uuid.MustParse(commandTestOwner), SandboxID: boundsSandbox,
		Mode: db.CommandModeSync, Command: strings.Repeat("\x01", n), Status: db.CommandExited,
		StartedAt: now, CreatedAt: now, Captured: true,
	}
}

// boundsLogs is the output of a read: n bytes of control characters, which
// JSON writes as six bytes each.
func boundsLogs(n int) reader.Result {
	return reader.Result{Data: bytes.Repeat([]byte{1}, n), Size: int64(n), Done: true}
}

type boundsEnv struct {
	server *httptest.Server
	// started counts the requests that reached the handler, finished those whose
	// handler has returned: what the server did, as the tests wait for it.
	started  atomic.Int32
	finished atomic.Int32
}

type boundsConfig struct {
	records []db.CommandRecord
	output  boundsOutput
	mutate  func(*api.HistoryOptions)
}

func newBoundsEnv(t *testing.T, cfg boundsConfig) *boundsEnv {
	t.Helper()
	store := &boundsStore{records: cfg.records}
	if store.records == nil {
		store.records = []db.CommandRecord{boundsRecord(boundsCommand, 10)}
	}
	opts := api.HistoryOptions{Store: store, Output: cfg.output, Logger: commandTestLogger()}
	if cfg.mutate != nil {
		cfg.mutate(&opts)
	}
	handlers, err := api.NewHistoryHandlers(opts)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	api.RegisterHistory(mux, handlers)
	env := &boundsEnv{}
	env.server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		env.started.Add(1)
		defer env.finished.Add(1)
		owner := cmpOr(r.Header.Get(boundsOwnerHeader), commandTestOwner)
		mux.ServeHTTP(w, r.WithContext(auth.WithIdentity(r.Context(), auth.Identity{Owner: owner, KeyID: "key_test"})))
	}))
	env.server.Listener = syncDeadlineListener{env.server.Listener}
	// A handler that panics (a test does it on purpose) is logged by the server.
	env.server.Config.ErrorLog = log.New(io.Discard, "", 0)
	env.server.Start()
	t.Cleanup(env.server.Close)
	return env
}

func cmpOr(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

func (e *boundsEnv) path(kind string) string {
	switch kind {
	case "list":
		return "/api/v1/sandboxes/" + boundsSandbox + "/command-history"
	case "get":
		return "/api/v1/sandboxes/" + boundsSandbox + "/command-history/" + boundsCommand
	}
	return "/api/v1/sandboxes/" + boundsSandbox + "/command-history/" + boundsCommand + "/logs"
}

func (e *boundsEnv) client(t *testing.T) *http.Client {
	t.Helper()
	transport := &http.Transport{DialContext: syncDeadlineDialer().DialContext, MaxIdleConns: 1}
	t.Cleanup(transport.CloseIdleConnections)
	return &http.Client{Transport: transport, Timeout: 60 * time.Second}
}

func (e *boundsEnv) get(ctx context.Context, client *http.Client, path, owner string) (*http.Response, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, e.server.URL+path, nil)
	if err != nil {
		return nil, err
	}
	if owner != "" {
		request.Header.Set(boundsOwnerHeader, owner)
	}
	return client.Do(request)
}

// stalled sends a GET on a raw connection and never reads the answer.
func (e *boundsEnv) stalled(t *testing.T, path, owner string) net.Conn {
	t.Helper()
	conn, err := syncDeadlineDialer().DialContext(t.Context(), "tcp", e.server.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() }) // before the server's Close, which waits for its handlers
	header := ""
	if owner != "" {
		header = boundsOwnerHeader + ": " + owner + "\r\n"
	}
	if _, err := io.WriteString(conn, "GET "+path+" HTTP/1.1\r\nHost: x\r\n"+header+"\r\n"); err != nil {
		t.Fatal(err)
	}
	return conn
}

// waitStarted waits until n requests have reached the handler.
func (e *boundsEnv) waitStarted(t *testing.T, what string, n int32) {
	t.Helper()
	syncBudgetWaitUntil(t, what, func() bool { return e.started.Load() >= n })
}

// waitFinished waits until n handlers have returned.
func (e *boundsEnv) waitFinished(t *testing.T, what string, n int32) {
	t.Helper()
	syncBudgetWaitUntil(t, what, func() bool { return e.finished.Load() >= n })
}

// boundsBigRecords are rows whose answer is far over the socket buffers.
func boundsBigRecords(n int) []db.CommandRecord {
	var out []db.CommandRecord
	for i := range n {
		out = append(out, boundsRecord(boundsCommand+string(rune('a'+i)), 60<<10))
	}
	out[0].CommandID = boundsCommand
	return out
}

// TestHistoryWriteDeadlineStalledClient: a client that never reads an answer of
// the list, one record or the logs is let go after the piece deadline, and no
// error answer is written into the half-sent body.
func TestHistoryWriteDeadlineStalledClient(t *testing.T) {
	for _, kind := range []string{"list", "get", "logs"} {
		t.Run(kind, func(t *testing.T) {
			env := newBoundsEnv(t, boundsConfig{
				records: boundsBigRecords(4),
				output: func(context.Context, uuid.UUID) (reader.Result, error) {
					return boundsLogs(api.HistoryLogsMaxLimit), nil
				},
				mutate: func(o *api.HistoryOptions) { o.AnswerWriteTimeout = syncDeadlineTimeout },
			})
			conn := env.stalled(t, env.path(kind), "")
			env.waitFinished(t, "the handler to give up on the stalled client", 1)
			if err := conn.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
				t.Fatal(err)
			}
			read, _ := io.ReadAll(conn)
			if bytes.Contains(read, []byte("sandbox.error")) {
				t.Errorf("an error answer was written into the half-sent body")
			}
			if len(read) > 2<<20 {
				t.Errorf("the client was sent %d bytes of a stalled answer", len(read))
			}
		})
	}
}

// TestHistoryWriteDeadlineSlowClient: a client that reads slowly but enough gets
// the whole answer, over several piece deadlines.
func TestHistoryWriteDeadlineSlowClient(t *testing.T) {
	// One second per piece: a 16 KiB piece takes the paced client about 40 ms,
	// so a loaded machine has 25 times that before a piece is late. The whole
	// answer (over 1 MB at 4 KiB per 10 ms of sleep) takes at least 3 s, so it
	// always spans more than three deadlines, and load only lengthens it.
	const pieceDeadline = time.Second
	for _, kind := range []string{"list", "logs"} {
		t.Run(kind, func(t *testing.T) {
			env := newBoundsEnv(t, boundsConfig{
				records: boundsBigRecords(4),
				output:  func(context.Context, uuid.UUID) (reader.Result, error) { return boundsLogs(256 << 10), nil },
				mutate:  func(o *api.HistoryOptions) { o.AnswerWriteTimeout = pieceDeadline },
			})
			start := time.Now()
			response, err := env.get(t.Context(), env.client(t), env.path(kind), "")
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			body, err := readPaced(response.Body, 4096, 10*time.Millisecond)
			if err != nil {
				t.Fatalf("a client that reads slowly was cut after %v: %v", time.Since(start), err)
			}
			if time.Since(start) < 3*pieceDeadline {
				t.Fatalf("the read took %v, under three deadlines: it does not show a deadline per piece", time.Since(start))
			}
			var answer struct {
				OK   bool   `json:"ok"`
				Data string `json:"data"`
			}
			if err := json.Unmarshal(body, &answer); err != nil || !answer.OK {
				t.Fatalf("answer of %d bytes: ok %t, %v", len(body), answer.OK, err)
			}
			if kind == "logs" && len(answer.Data) != 256<<10 {
				t.Errorf("data has %d bytes, want %d", len(answer.Data), 256<<10)
			}
		})
	}
}

// TestHistoryWriteDeadlineKeepAlive: the deadline of an answer does not stay on a
// connection that is kept alive: the next request, long after it, is answered.
func TestHistoryWriteDeadlineKeepAlive(t *testing.T) {
	for _, kind := range []string{"list", "get", "logs"} {
		t.Run(kind, func(t *testing.T) {
			env := newBoundsEnv(t, boundsConfig{
				records: boundsBigRecords(2),
				output:  func(context.Context, uuid.UUID) (reader.Result, error) { return boundsLogs(128 << 10), nil },
				mutate:  func(o *api.HistoryOptions) { o.AnswerWriteTimeout = syncDeadlineTimeout },
			})
			client := env.client(t)
			var reused atomic.Bool
			send := func(label, path string, want int) {
				t.Helper()
				trace := &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) { reused.Store(info.Reused) }}
				response, err := env.get(httptrace.WithClientTrace(t.Context(), trace), client, path, "")
				if err != nil {
					t.Fatalf("%s: %v", label, err)
				}
				defer response.Body.Close()
				body, err := readPaced(response.Body, 8192, time.Millisecond)
				if err != nil || response.StatusCode != want {
					t.Fatalf("%s: status %d (want %d), err %v", label, response.StatusCode, want, err)
				}
				_ = body
			}
			send("first", env.path(kind), http.StatusOK)
			time.Sleep(3 * syncDeadlineTimeout) // the first answer's deadline is long past
			send("error answer", env.path(kind)+"?bogus=1", http.StatusBadRequest)
			if !reused.Load() {
				t.Fatal("the second request opened a new connection: the test does not test a kept-alive one")
			}
			time.Sleep(3 * syncDeadlineTimeout)
			send("last", env.path(kind), http.StatusOK)
		})
	}
}

// TestHistoryAnswerTotalDeadline: a client that reads just enough for each piece
// is still cut by the total deadline, for the list and the logs.
func TestHistoryAnswerTotalDeadline(t *testing.T) {
	for _, kind := range []string{"list", "logs"} {
		t.Run(kind, func(t *testing.T) {
			env := newBoundsEnv(t, boundsConfig{
				records: boundsBigRecords(3),
				output:  func(context.Context, uuid.UUID) (reader.Result, error) { return boundsLogs(512 << 10), nil },
				mutate: func(o *api.HistoryOptions) {
					o.AnswerWriteTimeout = 5 * time.Second
					// The list is encoded (under -race, slowly) before its first
					// byte, up to about 800 ms measured; the total started before
					// that, so it leaves room for it.
					o.AnswerTotalTimeout = 3 * time.Second
				},
			})
			response, err := env.get(t.Context(), env.client(t), env.path(kind), "")
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			// 4 KiB every 20 ms is about 200 KB/s: the list (over 1 MB) needs at
			// least 5.5 s and the logs 15 s to be read in full, so the 3 s total
			// must cut both.
			body, err := readPaced(response.Body, 4096, 20*time.Millisecond)
			if err == nil {
				t.Fatalf("the whole answer of %d bytes was read, the total deadline did not cut it", len(body))
			}
			if bytes.Contains(body, []byte("sandbox.error")) {
				t.Error("an error answer was written into the half-sent body")
			}
			env.waitFinished(t, "the handler to end", 1)
		})
	}
}

// boundsAsk is one logs read on its own goroutine.
type boundsAsk struct {
	done   chan struct{}
	status int
	code   string
	retry  string
	header http.Header
	body   []byte
	err    error
}

func (e *boundsEnv) askLogs(t *testing.T, ctx context.Context, owner string) *boundsAsk {
	t.Helper()
	a := &boundsAsk{done: make(chan struct{})}
	client := &http.Client{Transport: &http.Transport{}, Timeout: 60 * time.Second}
	t.Cleanup(client.CloseIdleConnections)
	go func() {
		defer close(a.done)
		response, err := e.get(ctx, client, e.path("logs"), owner)
		if err != nil {
			a.err = err
			return
		}
		defer response.Body.Close()
		body, _ := io.ReadAll(response.Body)
		a.status, a.retry = response.StatusCode, response.Header.Get("Retry-After")
		a.header, a.body = response.Header, body
		var envelope struct {
			Code string `json:"code"`
		}
		_ = json.Unmarshal(body, &envelope)
		a.code = envelope.Code
	}()
	return a
}

func (a *boundsAsk) wait(t *testing.T) {
	t.Helper()
	select {
	case <-a.done:
	case <-time.After(20 * time.Second):
		t.Fatal("a logs read did not end")
	}
}

// boundsGate is an output whose reads block until released and count the reads
// that are inside it.
type boundsGate struct {
	mu      sync.Mutex
	inside  int
	entered chan struct{}
	release chan struct{}
	// fail, when set, is the error a released read returns; panics, that it panics.
	fail   error
	panics bool
}

func newBoundsGate() *boundsGate {
	return &boundsGate{entered: make(chan struct{}, 64), release: make(chan struct{})}
}

func (g *boundsGate) read(ctx context.Context, _ uuid.UUID) (reader.Result, error) {
	g.mu.Lock()
	g.inside++
	g.mu.Unlock()
	g.entered <- struct{}{}
	defer func() { g.mu.Lock(); g.inside--; g.mu.Unlock() }()
	select {
	case <-g.release:
	case <-ctx.Done():
		return reader.Result{}, ctx.Err()
	}
	if g.panics {
		panic("reader broke")
	}
	if g.fail != nil {
		return reader.Result{}, g.fail
	}
	return boundsLogs(16), nil
}

func (g *boundsGate) waitEntered(t *testing.T, n int) {
	t.Helper()
	for range n {
		select {
		case <-g.entered:
		case <-time.After(20 * time.Second):
			t.Fatal("reads did not reach the reader")
		}
	}
}

func (g *boundsGate) insideNow() int { g.mu.Lock(); defer g.mu.Unlock(); return g.inside }

func boundsOwnerN(n int) string { return syncBudgetOwner(100 + n) }

// TestHistoryLogsCapPerAccount: four reads of one account hold its places, its
// fifth waits and is then refused as the other limits are (429 rate_limited,
// Retry-After: 1), and another account is served while it waits.
func TestHistoryLogsCapPerAccount(t *testing.T) {
	gate := newBoundsGate()
	env := newBoundsEnv(t, boundsConfig{
		output: gate.read,
		mutate: func(o *api.HistoryOptions) { o.LogsWait = 3 * time.Second },
	})
	a, b := boundsOwnerN(1), boundsOwnerN(2)
	var held []*boundsAsk
	for range 4 {
		held = append(held, env.askLogs(t, t.Context(), a))
	}
	gate.waitEntered(t, 4)

	fifth := env.askLogs(t, t.Context(), a)
	// While A's fifth waits, B is served at once (its read reaches the reader):
	// B is asked once the fifth has reached the handler, and the fifth must still
	// be waiting when B's read enters the reader.
	env.waitStarted(t, "the fifth request to reach the handler", 5)
	other := env.askLogs(t, t.Context(), b)
	gate.waitEntered(t, 1)
	select {
	case <-fifth.done:
		t.Fatal("the fifth read ended before the other account's read was served: the test proves nothing (raise LogsWait)")
	default:
	}
	fifth.wait(t)
	if fifth.status != http.StatusTooManyRequests || fifth.code != "rate_limited" || fifth.retry != "1" {
		t.Errorf("fifth read of one account: status %d code %q Retry-After %q; want 429 rate_limited 1", fifth.status, fifth.code, fifth.retry)
	}
	if err := compat.Load(t).Response("commandLogs", fifth.status, fifth.header, fifth.body); err != nil {
		t.Errorf("the 429 does not validate against api/bbraft-v1.yaml: %v\n%s", err, fifth.body)
	}
	if got := gate.insideNow(); got != 5 {
		t.Errorf("%d reads inside the reader, want the four of A and the one of B", got)
	}
	close(gate.release)
	for _, ask := range append(held, other) {
		ask.wait(t)
		if ask.status != http.StatusOK {
			t.Errorf("a read inside the cap answered %d (%v)", ask.status, ask.err)
		}
	}
}

// TestHistoryLogsCapTotal: eight reads of two accounts fill the process, the
// ninth of a third account is refused, and a place that is given back is used.
func TestHistoryLogsCapTotal(t *testing.T) {
	gate := newBoundsGate()
	env := newBoundsEnv(t, boundsConfig{
		output: gate.read,
		mutate: func(o *api.HistoryOptions) { o.LogsWait = 200 * time.Millisecond },
	})
	var held []*boundsAsk
	for i := range 8 {
		held = append(held, env.askLogs(t, t.Context(), boundsOwnerN(i%2)))
	}
	gate.waitEntered(t, 8)
	ninth := env.askLogs(t, t.Context(), boundsOwnerN(3))
	ninth.wait(t)
	if ninth.status != http.StatusTooManyRequests || ninth.code != "rate_limited" || ninth.retry != "1" {
		t.Errorf("ninth read: status %d code %q Retry-After %q; want 429 rate_limited 1", ninth.status, ninth.code, ninth.retry)
	}
	close(gate.release)
	for _, ask := range held {
		ask.wait(t)
	}
	// Everything was given back.
	again := env.askLogs(t, t.Context(), boundsOwnerN(3))
	again.wait(t)
	if again.status != http.StatusOK {
		t.Errorf("a read after the places were given back answered %d", again.status)
	}
}

// TestHistoryLogsCapGivenBack: a place is given back after an error, a panic and a
// client that goes away; four of one account then still run at once.
func TestHistoryLogsCapGivenBack(t *testing.T) {
	for _, tc := range []struct {
		name string
		make func(g *boundsGate)
	}{
		{"error", func(g *boundsGate) { g.fail = errors.New("store failed") }},
		{"panic", func(g *boundsGate) { g.panics = true }},
		{"client gone", func(g *boundsGate) {}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gate := newBoundsGate()
			tc.make(gate)
			env := newBoundsEnv(t, boundsConfig{
				output: gate.read,
				mutate: func(o *api.HistoryOptions) { o.LogsWait = 5 * time.Second },
			})
			owner := boundsOwnerN(1)
			// Four reads that all end the way the case says, one after the other,
			// twice over: a place that leaked would show on the fifth.
			for range 2 {
				var asks []*boundsAsk
				var cancels []context.CancelFunc
				for range 4 {
					ctx, cancel := context.WithCancel(t.Context())
					cancels = append(cancels, cancel)
					asks = append(asks, env.askLogs(t, ctx, owner))
				}
				gate.waitEntered(t, 4)
				if tc.name == "client gone" {
					for _, cancel := range cancels {
						cancel()
					}
				} else {
					gate.release <- struct{}{}
					gate.release <- struct{}{}
					gate.release <- struct{}{}
					gate.release <- struct{}{}
				}
				for _, ask := range asks {
					ask.wait(t)
				}
				syncBudgetWaitUntil(t, "the readers to end", func() bool { return gate.insideNow() == 0 })
			}
			// The cap still has all its places: four hold them and are released.
			final := env.askLogs(t, t.Context(), owner)
			select {
			case <-gate.entered:
			case <-time.After(10 * time.Second):
				t.Fatal("a read after the failed ones found no place: a place leaked")
			}
			if tc.name == "client gone" {
				return
			}
			gate.release <- struct{}{}
			final.wait(t)
		})
	}
}

// TestHistoryLogsCapWaiterLeaves: a waiter whose client goes away leaves the
// queue: the place that is freed next goes to a new read, not to it.
func TestHistoryLogsCapWaiterLeaves(t *testing.T) {
	gate := newBoundsGate()
	env := newBoundsEnv(t, boundsConfig{
		output: gate.read,
		mutate: func(o *api.HistoryOptions) { o.LogsWait = 60 * time.Second },
	})
	owner := boundsOwnerN(1)
	ctxs := make([]context.CancelFunc, 4)
	var held []*boundsAsk
	for i := range 4 {
		ctx, cancel := context.WithCancel(t.Context())
		ctxs[i] = cancel
		held = append(held, env.askLogs(t, ctx, owner))
	}
	gate.waitEntered(t, 4)

	waiterCtx, leave := context.WithCancel(t.Context())
	waiter := env.askLogs(t, waiterCtx, owner)
	// The waiter's request has reached the handler, and the four places are held:
	// it is in the queue (or about to be) and no read of it reached the reader.
	env.waitStarted(t, "the fifth request to reach the handler", 5)
	leave()
	waiter.wait(t)
	// What the client saw is not what the server did: wait until the waiter's
	// handler has returned on the server before a place is freed, or the waiter
	// could still be given it for a moment.
	env.waitFinished(t, "the waiter's handler to return", 1)
	// One of the four ends (its client goes away): its place is free.
	ctxs[0]()
	held[0].wait(t)
	env.waitFinished(t, "the ended read's handler to return", 2)
	fresh := env.askLogs(t, t.Context(), owner)
	gate.waitEntered(t, 1)
	if got := gate.insideNow(); got != 4 {
		t.Errorf("%d reads inside the reader, want 4 (three old and the new one)", got)
	}
	close(gate.release)
	fresh.wait(t)
	for _, cancel := range ctxs {
		cancel()
	}
}

// TestHistoryLogsCapSlowClientsKeepNoPlace: the place covers reading and decoding,
// not the writing: clients that never read an answer hold no place.
func TestHistoryLogsCapSlowClientsKeepNoPlace(t *testing.T) {
	var reads atomic.Int32
	env := newBoundsEnv(t, boundsConfig{
		output: func(context.Context, uuid.UUID) (reader.Result, error) {
			reads.Add(1)
			return boundsLogs(api.HistoryLogsMaxLimit), nil
		},
		mutate: func(o *api.HistoryOptions) {
			// Long: a read that finds no place waits, it is not refused on a slow
			// machine; places held by the stalled clients would show as reads
			// that never happen.
			o.LogsWait = 60 * time.Second
			o.AnswerWriteTimeout = 60 * time.Second
		},
	})
	owner := boundsOwnerN(1)
	const stalled = 6 // more than the 4 of the account and fewer than the 8 in all
	for range stalled {
		env.stalled(t, env.path("logs"), owner)
	}
	syncBudgetWaitUntil(t, "the stalled reads to be read", func() bool { return reads.Load() == stalled })
	// Their answers sit blocked in the write; a seventh and an eighth still run.
	asks := []*boundsAsk{env.askLogs(t, t.Context(), owner), env.askLogs(t, t.Context(), owner)}
	syncBudgetWaitUntil(t, "the seventh and eighth reads to be read (a stalled client holds a place)", func() bool { return reads.Load() == stalled+2 })
	for _, ask := range asks {
		ask.wait(t)
		if ask.status == http.StatusTooManyRequests {
			t.Fatal("stalled clients hold places: a new read was refused")
		}
	}
}

// TestHistoryAnswerTotalOverAtOnce: when the total time of an answer is over
// before the connection's own deadline fires (a total of 1 ns is over at the first
// write; on a busy machine the timer of a real deadline is just as late), the
// client gets an error, never an answer that ends cleanly: not a 200 whose body is
// cut or empty. No timing is involved.
func TestHistoryAnswerTotalOverAtOnce(t *testing.T) {
	for _, kind := range []string{"list", "get", "logs"} {
		t.Run(kind, func(t *testing.T) {
			env := newBoundsEnv(t, boundsConfig{
				records: boundsBigRecords(3),
				output:  func(context.Context, uuid.UUID) (reader.Result, error) { return boundsLogs(512 << 10), nil },
				mutate: func(o *api.HistoryOptions) {
					o.AnswerWriteTimeout = time.Minute
					o.AnswerTotalTimeout = time.Nanosecond
				},
			})
			response, err := env.get(t.Context(), env.client(t), env.path(kind), "")
			if err != nil {
				return // the connection ended before an answer: an error for the client
			}
			defer response.Body.Close()
			body, err := io.ReadAll(response.Body)
			if err == nil {
				t.Fatalf("status %d, a body of %d bytes read to its clean end: a cut answer looks complete", response.StatusCode, len(body))
			}
			env.waitFinished(t, "the handler to end", 1)
		})
	}
}
