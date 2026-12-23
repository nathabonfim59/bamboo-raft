package api_test

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const syncBudgetMiB = 1 << 20

// syncBudgetPattern is n bytes of ASCII in which every offset has its own value
// over 251 bytes, so a kept prefix can be checked against it.
func syncBudgetPattern(n int) []byte {
	out := make([]byte, n)
	for i := range out {
		out[i] = 'a' + byte(i%26)
		if i%251 == 250 {
			out[i] = '\n'
		}
	}
	return out
}

// syncBudgetEvents is started, the two streams in pieces of 64 KiB, and an exit.
func syncBudgetEvents(stdout, stderr []byte, exit *nodev1.ExecEvent) []*nodev1.ExecEvent {
	events := []*nodev1.ExecEvent{commandTestStarted()}
	const piece = 64 << 10
	for len(stdout) > 0 || len(stderr) > 0 {
		if len(stdout) > 0 {
			n := min(piece, len(stdout))
			events = append(events, commandTestStdoutBytes(stdout[:n]))
			stdout = stdout[n:]
		}
		if len(stderr) > 0 {
			n := min(piece, len(stderr))
			events = append(events, commandTestStderrBytes(stderr[:n]))
			stderr = stderr[n:]
		}
	}
	if exit != nil {
		events = append(events, exit)
	}
	return events
}

// syncBudgetClient serves events; atExit runs before the exit event.
func syncBudgetClient(events []*nodev1.ExecEvent, finalErr error, atExit func()) *commandTestClient {
	return &commandTestClient{exec: func(ctx context.Context, _ *nodev1.ExecRequest) (grpc.ServerStreamingClient[nodev1.ExecEvent], error) {
		return &commandTestStream{ctx: ctx, events: events, finalErr: finalErr, beforeExit: atExit}, nil
	}}
}

func syncBudgetOwner(n int) string {
	return uuid.UUID{0: 0x6d, 6: 0x40, 8: 0x80, 14: byte(n >> 8), 15: byte(n)}.String()
}

func syncBudgetHandler(t *testing.T, budget *api.CommandMemoryBudget, records api.CommandRecords, client nodev1.NodeClient, opts ...func(*api.CommandsOptions)) http.Handler {
	t.Helper()
	opts = append([]func(*api.CommandsOptions){func(o *api.CommandsOptions) { o.SyncMemory = budget }}, opts...)
	return commandRecordsHandler(t, records, client, opts...)
}

// syncBudgetServe serves one sync command for owner on ctx.
func syncBudgetServe(ctx context.Context, handler http.Handler, owner string) *httptest.ResponseRecorder {
	mux := http.NewServeMux()
	mux.Handle("POST "+api.CommandsPath, handler)
	request := httptest.NewRequestWithContext(ctx, http.MethodPost,
		"/api/v1/sandboxes/"+commandTestSandboxID+"/commands", strings.NewReader(`{"command":"x"}`))
	request.Header.Set("Content-Type", "application/json")
	request = request.WithContext(auth.WithIdentity(request.Context(), auth.Identity{Owner: owner, KeyID: "key_test"}))
	recorder := httptest.NewRecorder()
	mux.ServeHTTP(recorder, request)
	return recorder
}

func syncBudgetWaitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// syncBudgetPanicStream delivers its events and then panics instead of the next
// one, after noting how much of the budget its command holds.
type syncBudgetPanicStream struct {
	*commandTestStream
	budget *api.CommandMemoryBudget
	held   *atomic.Int64
}

func (s *syncBudgetPanicStream) Recv() (*nodev1.ExecEvent, error) {
	if s.index >= len(s.events) {
		s.held.Store(s.budget.InUse())
		panic("node stream broke")
	}
	return s.commandTestStream.Recv()
}

// syncBudgetBlockStream delivers its events, tells when it has delivered them
// all, and then blocks until its context ends.
type syncBudgetBlockStream struct {
	*commandTestStream
	delivered chan struct{}
	once      sync.Once
}

func (s *syncBudgetBlockStream) Recv() (*nodev1.ExecEvent, error) {
	if s.index >= len(s.events) {
		s.once.Do(func() { close(s.delivered) })
	}
	return s.commandTestStream.Recv()
}

func TestCommandSyncBudgetReleasedOnPanic(t *testing.T) {
	budget := api.NewCommandMemoryBudget(64*syncBudgetMiB, nil)
	var heldBeforePanic atomic.Int64
	events := syncBudgetEvents(syncBudgetPattern(512<<10), nil, nil)
	client := &commandTestClient{exec: func(ctx context.Context, _ *nodev1.ExecRequest) (grpc.ServerStreamingClient[nodev1.ExecEvent], error) {
		return &syncBudgetPanicStream{
			commandTestStream: &commandTestStream{ctx: ctx, events: events},
			budget:            budget, held: &heldBeforePanic,
		}, nil
	}}
	handler := syncBudgetHandler(t, budget, newCommandTestRecords(), client)
	func() {
		defer func() {
			if recover() == nil {
				t.Error("the handler did not panic: the test does not test the panic")
			}
		}()
		syncBudgetServe(t.Context(), handler, commandTestOwner)
	}()
	if heldBeforePanic.Load() <= 0 {
		t.Fatalf("budget in use just before the panic = %d: the command held nothing, so the test proves nothing", heldBeforePanic.Load())
	}
	if got := budget.InUse(); got != 0 {
		t.Fatalf("budget in use after a panic = %d, want 0", got)
	}
}

func TestCommandSyncBudgetReturnsToZero(t *testing.T) {
	const commands = 64
	budget := api.NewCommandMemoryBudget(256*syncBudgetMiB, nil)
	// A budget with no room at all: every command on it is cut above its floors.
	tight := api.NewCommandMemoryBudget(0, nil)
	big := syncBudgetPattern(400 << 10) // above the floor: it reserves
	exit0 := commandTestExit(new(int32(0)), "", false, false)
	timeout := commandTestExit(nil, "", true, false)

	type kind struct {
		name string
		// client returns the node client; delivered, when not nil, is closed
		// once the whole output was received.
		client    func(delivered chan struct{}) nodev1.NodeClient
		tight     bool
		goneAfter bool
		// check examines the answer.
		check func(t *testing.T, rec *httptest.ResponseRecorder)
	}
	wantStatus := func(codes ...int) func(*testing.T, *httptest.ResponseRecorder) {
		return func(t *testing.T, rec *httptest.ResponseRecorder) {
			t.Helper()
			if !slices.Contains(codes, rec.Code) {
				t.Errorf("status %d, want one of %v", rec.Code, codes)
			}
		}
	}
	kinds := []kind{
		{name: "answer written", check: wantStatus(http.StatusOK), client: func(chan struct{}) nodev1.NodeClient {
			return syncBudgetClient(syncBudgetEvents(big, big, exit0), nil, nil)
		}},
		{name: "timeout", check: wantStatus(http.StatusOK), client: func(chan struct{}) nodev1.NodeClient {
			return syncBudgetClient(syncBudgetEvents(big, nil, timeout), nil, nil)
		}},
		{name: "node error after output", check: wantStatus(http.StatusBadGateway, http.StatusServiceUnavailable), client: func(chan struct{}) nodev1.NodeClient {
			return syncBudgetClient(syncBudgetEvents(big, big, nil), status.Error(codes.Unavailable, "link lost"), nil)
		}},
		{name: "protocol error", check: wantStatus(http.StatusBadGateway), client: func(chan struct{}) nodev1.NodeClient {
			events := syncBudgetEvents(big, nil, nil)
			events = append(events, commandTestStarted())
			return syncBudgetClient(events, nil, nil)
		}},
		{name: "client gone", goneAfter: true, client: func(delivered chan struct{}) nodev1.NodeClient {
			return &commandTestClient{exec: func(ctx context.Context, _ *nodev1.ExecRequest) (grpc.ServerStreamingClient[nodev1.ExecEvent], error) {
				return &syncBudgetBlockStream{
					commandTestStream: &commandTestStream{ctx: ctx, events: syncBudgetEvents(big, big, nil), blockAfter: true},
					delivered:         delivered,
				}, nil
			}}
		}, check: func(t *testing.T, rec *httptest.ResponseRecorder) {
			t.Helper()
			if rec.Body.Len() != 0 {
				t.Errorf("an answer of %d bytes was written to a client that left", rec.Body.Len())
			}
		}},
		{name: "exec fails", check: wantStatus(http.StatusBadGateway, http.StatusServiceUnavailable), client: func(chan struct{}) nodev1.NodeClient {
			return &commandTestClient{exec: func(context.Context, *nodev1.ExecRequest) (grpc.ServerStreamingClient[nodev1.ExecEvent], error) {
				return nil, status.Error(codes.Unavailable, "no link")
			}}
		}},
		{name: "empty answer", check: wantStatus(http.StatusOK), client: func(chan struct{}) nodev1.NodeClient {
			return syncBudgetClient(syncBudgetEvents(nil, nil, exit0), nil, nil)
		}},
		{name: "answer written, refused room", tight: true, client: func(chan struct{}) nodev1.NodeClient {
			return syncBudgetClient(syncBudgetEvents(big, big, exit0), nil, nil)
		}, check: func(t *testing.T, rec *httptest.ResponseRecorder) {
			t.Helper()
			response := commandTestDecodeResponse(t, rec)
			syncBudgetPrefix(t, "stdout", response.Stdout, response.StdoutTruncated, big)
			syncBudgetPrefix(t, "stderr", response.Stderr, response.StderrTruncated, big)
			if len(response.Stdout) != 64<<10 {
				t.Errorf("a refused answer kept %d bytes of stdout, want its 64 KiB floor", len(response.Stdout))
			}
		}},
	}

	var wg sync.WaitGroup
	answers := make([]*httptest.ResponseRecorder, commands)
	for i := range commands {
		k := kinds[i%len(kinds)]
		wg.Go(func() {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			delivered := make(chan struct{})
			b := budget
			if k.tight {
				b = tight
			}
			handler := syncBudgetHandler(t, b, newCommandTestRecords(), k.client(delivered))
			if k.goneAfter {
				// The client leaves once the command holds all its output.
				go func() {
					select {
					case <-delivered:
					case <-ctx.Done():
					}
					cancel()
				}()
			}
			answers[i] = syncBudgetServe(ctx, handler, syncBudgetOwner(i%5))
		})
	}
	wg.Wait()
	for _, b := range []*api.CommandMemoryBudget{budget, tight} {
		if got := b.InUse(); got != 0 {
			t.Fatalf("budget in use after %d commands that ended in %d ways = %d, want 0", commands, len(kinds), got)
		}
	}
	for i, rec := range answers {
		k := kinds[i%len(kinds)]
		t.Run(fmt.Sprintf("%s/%d", k.name, i), func(t *testing.T) { k.check(t, rec) })
	}
}

func syncBudgetFull(t *testing.T, label string, response api.CommandResponse, stdout, stderr []byte) {
	t.Helper()
	if response.Stdout != string(stdout) || response.Stderr != string(stderr) {
		t.Errorf("%s: answer holds %d/%d bytes, want %d/%d", label, len(response.Stdout), len(response.Stderr), len(stdout), len(stderr))
	}
	if response.StdoutTruncated != nil || response.StderrTruncated != nil {
		t.Errorf("%s: a full answer is flagged truncated", label)
	}
}

func syncBudgetPrefix(t *testing.T, label string, got string, truncated *bool, want []byte) {
	t.Helper()
	if truncated == nil || !*truncated {
		t.Errorf("%s: a cut answer (%d of %d bytes) is not flagged", label, len(got), len(want))
	}
	if len(got) >= len(want) || !bytes.HasPrefix(want, []byte(got)) {
		t.Errorf("%s: answer of %d bytes is not a proper prefix of the %d bytes written", label, len(got), len(want))
	}
}

func TestCommandSyncBudgetTwoAccounts(t *testing.T) {
	budget := api.NewCommandMemoryBudget(64*syncBudgetMiB, nil)
	stdout, stderr := syncBudgetPattern(8*syncBudgetMiB), syncBudgetPattern(8 * syncBudgetMiB)[7:]
	stderr = append([]byte(nil), stderr...)
	exit := commandTestExit(new(int32(0)), "", false, false)
	events := syncBudgetEvents(stdout, stderr, exit)

	gate := make(chan struct{})
	var reached atomic.Int32
	held := syncBudgetClient(events, nil, func() { reached.Add(1); <-gate })
	free := syncBudgetClient(events, nil, nil)
	owner := func(n int) string { return syncBudgetOwner(n) }

	// Account A starts four commands that hold their memory until the gate opens.
	const a = 4
	answers := make([]*httptest.ResponseRecorder, a)
	var wg sync.WaitGroup
	for i := range a {
		wg.Go(func() {
			answers[i] = syncBudgetServe(t.Context(), syncBudgetHandler(t, budget, newCommandTestRecords(), held), owner(1))
		})
	}
	syncBudgetWaitUntil(t, "four commands of account A at their exit", func() bool { return reached.Load() == a })
	if got := budget.InUse(); got < 30*syncBudgetMiB || got > 32*syncBudgetMiB {
		t.Errorf("account A holds %d MiB, want the half of the budget, 32 MiB or just under", got/syncBudgetMiB)
	}

	// Account B still gets a full answer.
	fromB := syncBudgetServe(t.Context(), syncBudgetHandler(t, budget, newCommandTestRecords(), free), owner(2))
	syncBudgetFull(t, "account B", commandTestDecodeResponse(t, fromB), stdout, stderr)

	close(gate)
	wg.Wait()
	// The four grow side by side, so they share the half: none is promised a
	// full answer, but every answer is a correct prefix and says so.
	for i, rec := range answers {
		response := commandTestDecodeResponse(t, rec)
		if response.ExitCode == nil || *response.ExitCode != 0 {
			t.Errorf("A command %d: exit code %v, want its own, 0", i, response.ExitCode)
		}
		syncBudgetPrefix(t, fmt.Sprintf("A command %d stdout", i), response.Stdout, response.StdoutTruncated, stdout)
		if !bytes.HasPrefix(stderr, []byte(response.Stderr)) {
			t.Errorf("A command %d: stderr is not a prefix", i)
		}
	}
	if got := budget.InUse(); got != 0 {
		t.Fatalf("in use after every answer = %d, want 0", got)
	}

	// A's next command finds the room again.
	again := syncBudgetServe(t.Context(), syncBudgetHandler(t, budget, newCommandTestRecords(), free), owner(1))
	syncBudgetFull(t, "account A again", commandTestDecodeResponse(t, again), stdout, stderr)
}

func TestCommandSyncBudgetNoRoom(t *testing.T) {
	const floor = 64 << 10
	exit7 := commandTestExit(new(int32(7)), "", false, false)
	tests := []struct {
		name           string
		stdout, stderr int
		wantStdout     int  // bytes kept; -1: all
		cutStdout      bool // flag expected
	}{
		{"small commands are complete", 100, 0, -1, false},
		{"exactly the floor", floor, floor, -1, false},
		{"one byte over the floor", floor + 1, 3, floor, true},
		{"large", 3 * syncBudgetMiB, 10, floor, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			budget := api.NewCommandMemoryBudget(0, nil)
			stdout, stderr := syncBudgetPattern(tt.stdout), syncBudgetPattern(tt.stderr)
			client, _, _ := commandTestStaticClient(syncBudgetEvents(stdout, stderr, exit7), nil)
			rec := syncBudgetServe(t.Context(), syncBudgetHandler(t, budget, newCommandTestRecords(), client), commandTestOwner)
			response := commandTestDecodeResponse(t, rec)
			if response.ExitCode == nil || *response.ExitCode != 7 {
				t.Errorf("exit code = %v, want the command's own, 7", response.ExitCode)
			}
			if tt.cutStdout {
				syncBudgetPrefix(t, "stdout", response.Stdout, response.StdoutTruncated, stdout)
				if len(response.Stdout) != tt.wantStdout {
					t.Errorf("stdout kept %d bytes, want the floor, %d", len(response.Stdout), tt.wantStdout)
				}
			} else {
				syncBudgetFull(t, "answer", response, stdout, stderr)
			}
			if response.StderrTruncated != nil && tt.stderr <= floor {
				t.Error("a stderr within its floor is flagged")
			}
			if budget.InUse() != 0 {
				t.Errorf("in use = %d", budget.InUse())
			}
		})
	}
}

func TestCommandSyncBudgetRecord(t *testing.T) {
	exit := commandTestExit(new(int32(0)), "", false, false)
	tests := []struct {
		name         string
		budgetBytes  int64
		captured     bool
		stdout       int
		wantFlag     bool // stdoutTruncated of the answer
		wantTruncRec bool // outputTruncated of the record
	}{
		{"captured, cut by the budget alone", 0, true, 1 * syncBudgetMiB, true, false},
		{"captured, over 8 MiB, room enough", 64 * syncBudgetMiB, true, 9 * syncBudgetMiB, true, true},
		{"captured, over 8 MiB, and cut by the budget", 0, true, 9 * syncBudgetMiB, true, true},
		{"captured, whole answer", 64 * syncBudgetMiB, true, 1 * syncBudgetMiB, false, false},
		{"not captured, whole answer", 64 * syncBudgetMiB, false, 100, false, true},
		{"not captured, cut by the budget", 0, false, 1 * syncBudgetMiB, true, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			records := newCommandTestRecords()
			if tt.captured {
				records.withOutputNode(commandTestNodeID)
			}
			client, _, _ := commandTestStaticClient(syncBudgetEvents(syncBudgetPattern(tt.stdout), nil, exit), nil)
			budget := api.NewCommandMemoryBudget(tt.budgetBytes, nil)
			rec := syncBudgetServe(t.Context(), syncBudgetHandler(t, budget, records, client), commandTestOwner)
			response := commandTestDecodeResponse(t, rec)
			if flagged := response.StdoutTruncated != nil && *response.StdoutTruncated; flagged != tt.wantFlag {
				t.Errorf("stdoutTruncated = %v, want %v", flagged, tt.wantFlag)
			}
			row := records.only(t)
			if row.OutputTruncated != tt.wantTruncRec {
				t.Errorf("record outputTruncated = %v, want %v", row.OutputTruncated, tt.wantTruncRec)
			}
			if row.StdoutBytes != int64(tt.stdout) {
				t.Errorf("record stdout bytes = %d, want every byte, %d", row.StdoutBytes, tt.stdout)
			}
		})
	}
}
