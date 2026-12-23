//go:build unix

package api_test

// The write deadline of one frame of a streamed command, over a real HTTP server
// with socket buffers of a few KiB. The deadline is short, so these tests do not
// run in parallel with others.

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

type streamDeadlineEnv struct {
	server   *httptest.Server
	records  *commandTestRecords
	finished atomic.Int32
	// execCtx is the context the node call ran under.
	execCtx atomic.Pointer[context.Context]
}

// newStreamDeadlineEnv serves a streamed command whose node sends output in
// pieces of 64 KiB, chunks of them, then an exit; beforeExit runs before the exit.
func newStreamDeadlineEnv(t *testing.T, chunks int, beforeExit func()) *streamDeadlineEnv {
	t.Helper()
	env := &streamDeadlineEnv{records: newCommandTestRecords()}
	piece := []byte(strings.Repeat("0123456789abcdef", 4<<10))
	events := []*nodev1.ExecEvent{commandTestStarted()}
	for range chunks {
		events = append(events, commandTestStdoutBytes(piece))
	}
	events = append(events, commandTestExit(new(int32(0)), "", false, false))
	client := &commandTestClient{exec: func(ctx context.Context, _ *nodev1.ExecRequest) (grpc.ServerStreamingClient[nodev1.ExecEvent], error) {
		env.execCtx.Store(&ctx)
		return &commandTestStream{ctx: ctx, events: events, beforeExit: beforeExit}, nil
	}}
	handler := commandTestHandler(t, commandTestWithReadyLookup(commandTestNodeID), commandTestFactory(client),
		commandTestWithRecords(env.records),
		func(o *api.CommandsOptions) { o.FrameWriteTimeout = syncDeadlineTimeout })
	mux := http.NewServeMux()
	mux.Handle("POST "+api.CommandsPath, handler)
	env.server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer env.finished.Add(1)
		mux.ServeHTTP(w, r.WithContext(auth.WithIdentity(r.Context(), auth.Identity{Owner: commandTestOwner, KeyID: "key_test"})))
	}))
	env.server.Listener = syncDeadlineListener{env.server.Listener}
	env.server.Start()
	t.Cleanup(env.server.Close)
	return env
}

const streamDeadlineRequest = `{"command":"x","stream":true}`

// TestCommandStreamFrameDeadlineStalledClient: a client that stops reading a stream
// is let go after the deadline of one frame: the handler returns, the node call
// ends and the record gets its end.
func TestCommandStreamFrameDeadlineStalledClient(t *testing.T) {
	env := newStreamDeadlineEnv(t, 200, nil)
	conn, err := syncDeadlineDialer().DialContext(t.Context(), "tcp", env.server.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() }) // before the server's Close, which waits for its handlers
	request := "POST /api/v1/sandboxes/" + commandTestSandboxID + "/commands HTTP/1.1\r\nHost: x\r\n" +
		"Content-Type: application/json\r\nContent-Length: " + strconv.Itoa(len(streamDeadlineRequest)) + "\r\n\r\n" + streamDeadlineRequest
	if _, err := io.WriteString(conn, request); err != nil {
		t.Fatal(err)
	}
	// The client reads nothing; the handler gives up on it.
	syncBudgetWaitUntil(t, "the handler to give up on the stalled client", func() bool { return env.finished.Load() == 1 })
	ctx := env.execCtx.Load()
	if ctx == nil || (*ctx).Err() == nil {
		t.Error("the node call is still running after the handler returned")
	}
	row := env.records.only(t)
	if row.Status == db.CommandStarting || row.Status == db.CommandRunning || row.FinishedAt == nil {
		t.Errorf("the record has no end: status %s, finished %v", row.Status, row.FinishedAt)
	}
}

// TestCommandStreamFrameDeadlineSlowAndQuiet: a client that reads slowly but enough
// gets every frame, and the deadline of a frame is taken back, so a stream that is
// quiet for longer than it is not cut.
func TestCommandStreamFrameDeadlineSlowAndQuiet(t *testing.T) {
	env := newStreamDeadlineEnv(t, 12, func() { time.Sleep(3 * syncDeadlineTimeout) })
	transport := &http.Transport{DialContext: syncDeadlineDialer().DialContext}
	t.Cleanup(transport.CloseIdleConnections)
	client := &http.Client{Transport: transport, Timeout: 60 * time.Second}
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost,
		env.server.URL+"/api/v1/sandboxes/"+commandTestSandboxID+"/commands", strings.NewReader(streamDeadlineRequest))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := readPaced(response.Body, 8192, time.Millisecond)
	if err != nil {
		t.Fatalf("a client that reads slowly was cut: %v", err)
	}
	if !strings.Contains(string(body), `"type":"exit"`) {
		t.Fatalf("the stream of %d bytes has no exit frame", len(body))
	}
	if row := env.records.only(t); row.Status != db.CommandExited {
		t.Errorf("record status %s, want exited", row.Status)
	}
}
