package api_test

// Open command streams and process attaches read their API key again and end
// once it is revoked or expires. The re-check interval comes from the
// KeyWatch the bearer middleware puts in the request context; here it is a
// millisecond, so "within 15 seconds" is proven with a short tick.

import (
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// keyWatchTestChecker answers nil until end is set, then end.
type keyWatchTestChecker struct {
	end   atomic.Pointer[error]
	calls atomic.Int32
}

func (c *keyWatchTestChecker) CheckKey(context.Context, string, string) error {
	c.calls.Add(1)
	if end := c.end.Load(); end != nil {
		return *end
	}
	return nil
}

// keyWatchTestContext is a request context whose key is checked every
// millisecond by checker.
func keyWatchTestContext(t *testing.T, checker auth.KeyChecker) context.Context {
	t.Helper()
	return auth.WithKeyWatch(t.Context(), &auth.KeyWatch{
		Checker: checker,
		Every:   time.Millisecond,
		Log:     slog.New(slog.DiscardHandler),
	})
}

// keyWatchTestServeCommand runs one command request in ctx with the test
// owner's key identity.
func keyWatchTestServeCommand(t *testing.T, ctx context.Context, handler http.Handler, body string) *httptest.ResponseRecorder {
	t.Helper()
	mux := http.NewServeMux()
	mux.Handle("POST "+api.CommandsPath, handler)
	request := httptest.NewRequestWithContext(ctx, http.MethodPost,
		"/api/v1/sandboxes/"+commandTestSandboxID+"/commands", strings.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	request = request.WithContext(auth.WithIdentity(request.Context(), auth.Identity{Owner: commandTestOwner, KeyID: "key_test"}))
	recorder := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		defer close(done)
		mux.ServeHTTP(recorder, request)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the stream did not end after its key did")
	}
	return recorder
}

// TestCommandStreamEndsWhenKeyEnds: a stream whose node never finishes ends
// with one error frame carrying api_key_revoked or api_key_expired, after
// the output it already had, and the Exec RPC is canceled.
func TestCommandStreamEndsWhenKeyEnds(t *testing.T) {
	tests := []struct {
		name string
		end  error
		code string
	}{
		{"revoked", auth.ErrKeyRevoked, apierr.CodeAPIKeyRevoked},
		{"expired", auth.ErrKeyExpired, apierr.CodeAPIKeyExpired},
		{"access ended", auth.ErrAccessEnded, apierr.CodeSandboxPrivate},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			checker := &keyWatchTestChecker{}
			var execCtx atomic.Pointer[context.Context]
			client := &commandTestClient{exec: func(ctx context.Context, _ *nodev1.ExecRequest) (grpc.ServerStreamingClient[nodev1.ExecEvent], error) {
				execCtx.Store(&ctx)
				// The key ends once the command has started.
				checker.end.Store(&tc.end)
				return &commandTestStream{ctx: ctx, events: []*nodev1.ExecEvent{
					commandTestStarted(), commandTestStdout("before"),
				}, blockAfter: true}, nil
			}}
			handler := commandTestHandler(t, commandTestWithReadyLookup(commandTestNodeID), commandTestFactory(client))
			start := time.Now()
			recorder := keyWatchTestServeCommand(t, keyWatchTestContext(t, checker), handler, commandTestStreamBody)
			if elapsed := time.Since(start); elapsed > 5*time.Second {
				t.Fatalf("the stream took %v to end", elapsed)
			}
			frames := commandTestFrames(t, recorder)
			if len(frames) != 3 || frames[0].Type != api.CommandFrameStarted ||
				frames[1].Type != api.CommandFrameStdout || frames[1].Data != "before" {
				t.Fatalf("frames = %+v", frames)
			}
			last := frames[2]
			if last.Type != api.CommandFrameError || last.Error != tc.code {
				t.Fatalf("last frame = %+v, want an error %s", last, tc.code)
			}
			if !last.Retryable.Present || last.Retryable.Value == nil || *last.Retryable.Value {
				t.Fatalf("retryable = %+v, want false", last.Retryable)
			}
			if ctx := execCtx.Load(); ctx == nil || (*ctx).Err() == nil {
				t.Fatal("the Exec RPC was not canceled")
			}
			commandTestValidateNDJSON(t, recorder)
		})
	}
}

// TestCommandStreamKeyEndsBeforeStarted: a key that ends before the node's
// first event gets the answer a new request with it would: 401 unauthorized
// when revoked, 403 api_key_expired when expired.
func TestCommandStreamKeyEndsBeforeStarted(t *testing.T) {
	tests := []struct {
		name   string
		end    error
		status int
		code   string
	}{
		{"revoked", auth.ErrKeyRevoked, http.StatusUnauthorized, apierr.CodeUnauthorized},
		{"expired", auth.ErrKeyExpired, http.StatusForbidden, apierr.CodeAPIKeyExpired},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			checker := &keyWatchTestChecker{}
			checker.end.Store(&tc.end)
			client := commandTestBlockingClient()
			handler := commandTestHandler(t, commandTestWithReadyLookup(commandTestNodeID), commandTestFactory(client))
			recorder := keyWatchTestServeCommand(t, keyWatchTestContext(t, checker), handler, commandTestStreamBody)
			if recorder.Code != tc.status {
				t.Fatalf("status = %d, want %d: %s", recorder.Code, tc.status, recorder.Body.String())
			}
			var envelope struct {
				Code string `json:"code"`
			}
			if err := json.Unmarshal(recorder.Body.Bytes(), &envelope); err != nil || envelope.Code != tc.code {
				t.Fatalf("code = %q (%v), want %q", envelope.Code, err, tc.code)
			}
		})
	}
}

// TestCommandStreamWithoutWatchIsUnchanged: a stream whose context has no
// watch (a guest call) runs to its exit as before.
func TestCommandStreamWithoutWatchIsUnchanged(t *testing.T) {
	client, _, _ := commandTestStaticClient([]*nodev1.ExecEvent{
		commandTestStarted(), commandTestStdout("a"), commandTestExit(new(int32(0)), "", false, false),
	}, nil)
	handler := commandTestHandler(t, commandTestWithReadyLookup(commandTestNodeID), commandTestFactory(client))
	recorder := keyWatchTestServeCommand(t, t.Context(), handler, commandTestStreamBody)
	frames := commandTestFrames(t, recorder)
	if len(frames) != 3 || frames[2].Type != api.CommandFrameExit {
		t.Fatalf("frames = %+v", frames)
	}
}

// TestAttachEndsWhenKeyEnds: an open attach ends with one error frame
// carrying api_key_revoked or api_key_expired at the emitted offsets, and
// its pump is joined.
func TestAttachEndsWhenKeyEnds(t *testing.T) {
	tests := []struct {
		name string
		end  error
		code string
	}{
		{"revoked", auth.ErrKeyRevoked, apierr.CodeAPIKeyRevoked},
		{"expired", auth.ErrKeyExpired, apierr.CodeAPIKeyExpired},
		{"access ended", auth.ErrAccessEnded, apierr.CodeSandboxPrivate},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			store := newProcessTestStore()
			store.seed(processTestRecord(processAttachTestProcessID, db.CommandRunning))
			stream := newProcessAttachTestStream(t.Context(), nil, nil, true)
			client := &processAttachTestClient{}
			client.attach = func(ctx context.Context, _ *nodev1.AttachProcessRequest) (grpc.ServerStreamingClient[nodev1.ProcessEvent], error) {
				stream.ctx = ctx
				stream.events = []*nodev1.ProcessEvent{
					processAttachTestAttached(processAttachTestProcessID, 0),
					processAttachTestChunk(api.CommandAttachStdout, []byte("out"), 3),
				}
				return stream, nil
			}
			handler := processAttachTestHandler(t, store, client, func(opts *api.CommandAttachOptions) {
				opts.Heartbeat = time.Hour
				opts.ReconnectAfter = time.Hour
			})
			checker := &keyWatchTestChecker{}
			writer, done := processAttachTestBegin(t, handler, keyWatchTestContext(t, checker),
				processTestOwner, processTestSandboxID, "7", "")
			writer.waitType(t, api.CommandAttachStdout, 1)
			checker.end.Store(&tc.end)
			frame := writer.waitType(t, api.CommandAttachError, 1)
			if frame.Error != tc.code {
				t.Fatalf("error frame = %+v, want %s", frame, tc.code)
			}
			if frame.StdoutOffset == nil || *frame.StdoutOffset != 3 || frame.StderrOffset == nil || *frame.StderrOffset != 0 {
				t.Fatalf("error frame offsets = %v/%v, want 3/0", frame.StdoutOffset, frame.StderrOffset)
			}
			processAttachTestWaitDone(t, done)
			processAttachTestWaitClosed(t, "receiver join", stream.done)
			processAttachTestValidateWriter(t, writer)
			if _, kills := client.counts(); kills != 0 {
				t.Fatalf("the attach signaled the process (%d kills): a key ending only detaches", kills)
			}
		})
	}
}

// TestAttachKeyCheckFailureKeepsStream: a check that fails without an answer
// does not end the attach.
func TestAttachKeyCheckFailureKeepsStream(t *testing.T) {
	store := newProcessTestStore()
	store.seed(processTestRecord(processAttachTestProcessID, db.CommandRunning))
	stream := newProcessAttachTestStream(t.Context(), nil, nil, true)
	client := &processAttachTestClient{}
	client.attach = func(ctx context.Context, _ *nodev1.AttachProcessRequest) (grpc.ServerStreamingClient[nodev1.ProcessEvent], error) {
		stream.ctx = ctx
		stream.events = []*nodev1.ProcessEvent{processAttachTestAttached(processAttachTestProcessID, 0)}
		return stream, nil
	}
	handler := processAttachTestHandler(t, store, client, func(opts *api.CommandAttachOptions) {
		opts.Heartbeat = time.Hour
		opts.ReconnectAfter = time.Hour
	})
	checker := &keyWatchTestChecker{}
	failed := errors.New("database unavailable")
	checker.end.Store(&failed)
	ctx, cancel := context.WithCancel(keyWatchTestContext(t, checker))
	defer cancel()
	writer, done := processAttachTestBegin(t, handler, ctx, processTestOwner, processTestSandboxID, "7", "")
	writer.waitType(t, api.CommandAttachAttached, 1)
	deadline := time.Now().Add(5 * time.Second)
	for checker.calls.Load() < 5 {
		if time.Now().After(deadline) {
			t.Fatal("the key was not checked")
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case <-done:
		t.Fatalf("the attach ended on a failed check: %s", writer.rawBody())
	default:
	}
	cancel()
	processAttachTestWaitDone(t, done)
}
