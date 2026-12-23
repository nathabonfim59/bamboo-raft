package agents_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agents"
	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// agentsFakeStore is a store that records what it was asked and answers with
// what the test set.
type agentsFakeStore struct {
	hello   db.AgentHelloResult
	events  db.AgentEventsResult
	err     error
	calls   int
	gotNow  time.Time
	gotHell *agentwire.HelloRequest
}

func (f *agentsFakeStore) ApplyAgentHello(_ context.Context, _ uuid.UUID, _ string, req *agentwire.HelloRequest, now time.Time) (db.AgentHelloResult, error) {
	f.calls++
	f.gotNow, f.gotHell = now, req
	return f.hello, f.err
}

func (f *agentsFakeStore) ApplyAgentEvents(_ context.Context, _ uuid.UUID, _ string, _ *agentwire.EventsRequest, now time.Time) (db.AgentEventsResult, error) {
	f.calls++
	f.gotNow = now
	return f.events, f.err
}

const agentsTestToken = "secret-token-0123456789abcdefghijklmnopqrstuvwxyz"

func agentsTestHello() *agentwire.HelloRequest {
	return &agentwire.HelloRequest{BootID: "boot-a", Version: "1.0.0", Port: agentwire.RunnerPort, Token: agentsTestToken}
}

func agentsTestService(t *testing.T, f *agentsFakeStore, logs *bytes.Buffer) *agents.Service {
	t.Helper()
	opts := agents.Options{Store: f, Now: func() time.Time { return time.UnixMilli(1_700_000_000_000) }}
	if logs != nil {
		opts.Logger = slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	s, err := agents.New(opts)
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	return s
}

func TestNewNeedsAStore(t *testing.T) {
	if _, err := agents.New(agents.Options{}); err == nil {
		t.Fatal("a service without a store")
	}
}

func TestMaxParallelFor(t *testing.T) {
	for _, c := range []struct {
		memoryMiB int64
		override  int
		want      int
	}{
		{0, 0, 2},
		{512, 0, 2},
		{1024, 0, 3},
		{2048, 0, 6},
		{8192, 0, 24},
		{8192, 5, 5},
		{512, 40, 40},
		{8192, -1, 24},
	} {
		t.Run(fmt.Sprintf("%dMiB override %d", c.memoryMiB, c.override), func(t *testing.T) {
			if got := agents.MaxParallelFor(c.memoryMiB, c.override); got != c.want {
				t.Fatalf("got %d, want %d", got, c.want)
			}
		})
	}
}

func TestApplyHello(t *testing.T) {
	owner, sandbox := uuid.NewV7(), "bx_abcdefgh"
	t.Run("answer", func(t *testing.T) {
		f := &agentsFakeStore{hello: db.AgentHelloResult{AckedSeq: 41}}
		out, err := agentsTestService(t, f, nil).ApplyHello(t.Context(), owner, sandbox, agentsTestHello(), 6)
		if err != nil {
			t.Fatal(err)
		}
		want := agentwire.HelloResponse{OK: true, Type: agentwire.TypeAgentHello, SandboxID: sandbox, AckedSeq: 41, MaxParallel: 6}
		if out.Response != want || out.Changes.AckedSeq != 41 {
			t.Fatalf("response %+v, want %+v", out.Response, want)
		}
		if err := out.Response.Validate(); err != nil {
			t.Fatalf("the answer does not validate: %v", err)
		}
		if !f.gotNow.Equal(time.UnixMilli(1_700_000_000_000)) {
			t.Fatalf("the store was given the time %v", f.gotNow)
		}
	})
	t.Run("a cap below one is one", func(t *testing.T) {
		out, err := agentsTestService(t, &agentsFakeStore{}, nil).ApplyHello(t.Context(), owner, sandbox, agentsTestHello(), 0)
		if err != nil || out.Response.MaxParallel != 1 {
			t.Fatalf("cap %d %v", out.Response.MaxParallel, err)
		}
	})
	t.Run("invalid", func(t *testing.T) {
		f := &agentsFakeStore{}
		req := agentsTestHello()
		req.Token = "short"
		_, err := agentsTestService(t, f, nil).ApplyHello(t.Context(), owner, sandbox, req, 2)
		if !agents.IsInvalid(err) || f.calls != 0 {
			t.Fatalf("invalid hello: %v (%d store calls)", err, f.calls)
		}
		if strings.Contains(err.Error(), "short") {
			t.Fatal("the error names the token")
		}
	})
	t.Run("store errors pass through", func(t *testing.T) {
		for _, want := range []error{db.ErrNotFound, errors.New("disk on fire")} {
			f := &agentsFakeStore{err: want}
			_, err := agentsTestService(t, f, nil).ApplyHello(t.Context(), owner, sandbox, agentsTestHello(), 2)
			if !errors.Is(err, want) || agents.IsInvalid(err) || agents.IsBootConflict(err) {
				t.Fatalf("store error %v became %v", want, err)
			}
		}
	})
	t.Run("the token is not logged", func(t *testing.T) {
		var logs bytes.Buffer
		f := &agentsFakeStore{hello: db.AgentHelloResult{NewBoot: true, FailedCommands: []string{"c1"}}}
		if _, err := agentsTestService(t, f, &logs).ApplyHello(t.Context(), owner, sandbox, agentsTestHello(), 2); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(logs.String(), agentsTestToken) || !strings.Contains(logs.String(), "failed_commands=1") {
			t.Fatalf("log: %q", logs.String())
		}
	})
}

func TestApplyEvents(t *testing.T) {
	owner, sandbox := uuid.NewV7(), "bx_abcdefgh"
	valid := &agentwire.EventsRequest{BootID: "boot-a", Items: []agentwire.Item{
		{Seq: 1, Kind: agentwire.ItemRun, Run: &agentwire.RunUpdate{PromptID: "p1", Status: agentwire.PromptRunning}},
	}}
	t.Run("answer", func(t *testing.T) {
		f := &agentsFakeStore{events: db.AgentEventsResult{AckedSeq: 7, Skipped: 2}}
		out, err := agentsTestService(t, f, nil).ApplyEvents(t.Context(), owner, sandbox, valid)
		if err != nil {
			t.Fatal(err)
		}
		want := agentwire.EventsResponse{OK: true, Type: agentwire.TypeAgentEvents, AckedSeq: 7}
		if out.Response != want || out.Changes.Skipped != 2 {
			t.Fatalf("response %+v, want %+v", out.Response, want)
		}
		if err := out.Response.Validate(); err != nil {
			t.Fatalf("the answer does not validate: %v", err)
		}
	})
	t.Run("invalid", func(t *testing.T) {
		f := &agentsFakeStore{}
		bad := &agentwire.EventsRequest{BootID: "boot-a", Items: []agentwire.Item{
			{Seq: 2, Kind: agentwire.ItemRun, Run: &agentwire.RunUpdate{PromptID: "p1", Status: agentwire.PromptRunning}},
			{Seq: 2, Kind: agentwire.ItemRun, Run: &agentwire.RunUpdate{PromptID: "p1", Status: agentwire.PromptFinished}},
		}}
		if _, err := agentsTestService(t, f, nil).ApplyEvents(t.Context(), owner, sandbox, bad); !agents.IsInvalid(err) || f.calls != 0 {
			t.Fatalf("invalid batch: %v (%d store calls)", err, f.calls)
		}
	})
	t.Run("a field error of the store is invalid", func(t *testing.T) {
		f := &agentsFakeStore{err: &agentwire.FieldError{Field: "items[0].seq", Reason: "too big"}}
		_, err := agentsTestService(t, f, nil).ApplyEvents(t.Context(), owner, sandbox, valid)
		if !agents.IsInvalid(err) || agents.IsBootConflict(err) {
			t.Fatalf("got %v", err)
		}
	})
	t.Run("boot conflicts", func(t *testing.T) {
		for _, want := range []error{agents.ErrStaleBoot, agents.ErrNoRunner, fmt.Errorf("wrapped: %w", db.ErrAgentStaleBoot)} {
			f := &agentsFakeStore{err: want}
			_, err := agentsTestService(t, f, nil).ApplyEvents(t.Context(), owner, sandbox, valid)
			if !agents.IsBootConflict(err) || agents.IsInvalid(err) {
				t.Fatalf("%v became %v", want, err)
			}
		}
		if agents.IsBootConflict(db.ErrNotFound) || agents.IsBootConflict(nil) {
			t.Fatal("not a boot conflict")
		}
	})
	t.Run("ignored items are logged by reason only", func(t *testing.T) {
		var logs bytes.Buffer
		f := &agentsFakeStore{events: db.AgentEventsResult{AckedSeq: 1, Ignored: []db.AgentIgnoredItem{
			{Seq: 1, Kind: agentwire.ItemRun, Reason: db.AgentIgnoredUnknownRun},
		}}}
		if _, err := agentsTestService(t, f, &logs).ApplyEvents(t.Context(), owner, sandbox, valid); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(logs.String(), db.AgentIgnoredUnknownRun) || strings.Contains(logs.String(), "p1") {
			t.Fatalf("log: %q", logs.String())
		}
	})
}
