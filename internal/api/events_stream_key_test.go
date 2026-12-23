package api_test

// An open event stream reads its API key again and ends once the key is
// revoked or expires, as the command stream and process attach do (see
// keywatch_stream_test.go). The re-check interval is a millisecond here; the
// stream's own clock is the test's, so no heartbeat or reconnect can end a
// stream: only the key (or the test) does. Every wait is bounded well under
// the stream's lifetime and its heartbeat.

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// eventStreamKeyBound is how long a test waits for the stream to react to its
// key: far under the 10 minute lifetime and the 15 s heartbeat.
const eventStreamKeyBound = 5 * time.Second

// eventStreamKeyStore is the test store, whose read of changes can be made to
// wait until its context ends, as a read of a database does when its request
// is canceled.
type eventStreamKeyStore struct {
	*streamTestStore
	block   atomic.Bool
	entered chan struct{}
}

// AgentStreamChanges reads as the embedded store does, unless block is set:
// then it reports it was entered and returns the context's error once the
// context ends.
func (s *eventStreamKeyStore) AgentStreamChanges(ctx context.Context, owner uuid.UUID, sandboxID string, afterRev int64, sc db.AgentStreamScope, held []string, limit int) ([]db.AgentStreamKey, int64, bool, error) {
	if s.block.Load() {
		select {
		case s.entered <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return nil, 0, false, ctx.Err()
	}
	return s.streamTestStore.AgentStreamChanges(ctx, owner, sandboxID, afterRev, sc, held, limit)
}

// eventStreamKeyEnv is a stream environment that admits one stream per
// account, over a store that can block its reads.
func eventStreamKeyEnv(t *testing.T) (*streamTestEnv, *eventStreamKeyStore) {
	t.Helper()
	store := &eventStreamKeyStore{streamTestStore: newStreamTestStore(), entered: make(chan struct{}, 1)}
	env := newStreamTestEnv(t, func(o *api.EventStreamOptions) {
		o.Store = store
		o.PerAccount = 1
	})
	env.store = store.streamTestStore
	return env, store
}

// eventStreamKeyOpen opens a stream of the test owner whose key, key_test, is
// checked every millisecond by checker.
func eventStreamKeyOpen(t *testing.T, env *streamTestEnv, checker auth.KeyChecker) *streamTestRun {
	t.Helper()
	request := coreCompatRequest(http.MethodGet, streamTestTarget(streamTestSandbox, ""), "", coreCompatOwner)
	ctx := auth.WithKeyWatch(request.Context(), &auth.KeyWatch{
		Checker: checker,
		Every:   time.Millisecond,
		Log:     slog.New(slog.DiscardHandler),
	})
	ctx = auth.WithIdentity(ctx, auth.Identity{Owner: coreCompatOwner, KeyID: "key_test"})
	ctx, cancel := context.WithCancel(ctx)
	request = request.WithContext(ctx)
	run := &streamTestRun{
		w:      &streamTestWriter{header: http.Header{}, lines: make(chan string, 4096)},
		cancel: cancel, done: make(chan struct{}), v: env.v,
	}
	go func() {
		defer close(run.done)
		env.mux.ServeHTTP(run.w, request)
	}()
	t.Cleanup(func() {
		cancel()
		<-run.done
	})
	return run
}

// eventStreamKeyNext reads one frame, failing the test when none comes within
// the bound.
func eventStreamKeyNext(t *testing.T, run *streamTestRun) api.EventStreamFrame {
	t.Helper()
	select {
	case line := <-run.lines():
		return run.decode(t, line)
	case <-time.After(eventStreamKeyBound):
		t.Fatalf("no frame came within %v", eventStreamKeyBound)
	}
	return api.EventStreamFrame{}
}

// eventStreamKeyEndedWithin waits for the handler to return, within the bound.
func eventStreamKeyEndedWithin(t *testing.T, run *streamTestRun) {
	t.Helper()
	select {
	case <-run.done:
	case <-time.After(eventStreamKeyBound):
		t.Fatalf("the handler did not return within %v", eventStreamKeyBound)
	}
}

// eventStreamKeyWaits is the number of waits the stream's clock handed out.
func eventStreamKeyWaits(c *streamTestClock) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.regs
}

// eventStreamKeyStatus is the status the stream's writer got.
func eventStreamKeyStatus(run *streamTestRun) int {
	run.w.mu.Lock()
	defer run.w.mu.Unlock()
	return run.w.code
}

// TestEventStreamEndsWhenKeyEnds: once the key is revoked or expired the
// stream ends with one error frame, api_key_revoked or api_key_expired with the
// message of auth.KeyEndedError, after the events it already sent; no frame
// follows, the handler returns and the account's place is free again. The key
// ends while the stream waits, or while it is in the middle of a read (which
// then fails with the canceled context and must give the key's frame, not the
// internal error frame).
func TestEventStreamEndsWhenKeyEnds(t *testing.T) {
	tests := []struct {
		name   string
		end    error
		code   string
		inRead bool
	}{
		{"revoked", auth.ErrKeyRevoked, apierr.CodeAPIKeyRevoked, false},
		{"expired", auth.ErrKeyExpired, apierr.CodeAPIKeyExpired, false},
		{"revoked in a read", auth.ErrKeyRevoked, apierr.CodeAPIKeyRevoked, true},
		{"expired in a read", auth.ErrKeyExpired, apierr.CodeAPIKeyExpired, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			env, store := eventStreamKeyEnv(t)
			checker := &keyWatchTestChecker{}
			s := eventStreamKeyOpen(t, env, checker)
			env.clock.awaitWaits(t, 1)
			env.store.put(streamTestSteer("e1"))
			env.hub.notify()
			streamTestExpectEvent(t, eventStreamKeyNext(t, s), "e1", "")
			// The stream is waiting again.
			env.clock.awaitWaits(t, 2)
			if tc.inRead {
				store.block.Store(true)
				env.hub.notify()
				select {
				case <-store.entered:
				case <-time.After(eventStreamKeyBound):
					t.Fatal("the stream did not start its read")
				}
			}
			checker.end.Store(&tc.end)

			last := eventStreamKeyNext(t, s)
			want := auth.KeyEndedError(tc.end, true)
			if last.Type != api.EventFrameError || last.Error != tc.code || last.Message != want.Message {
				t.Fatalf("last frame = %+v, want an error %s %q", last, tc.code, want.Message)
			}
			eventStreamKeyEndedWithin(t, s)
			if rest := s.rest(t); len(rest) != 0 {
				t.Fatalf("frames after the error frame: %+v", rest)
			}

			// The account's one place is free: a new stream is admitted.
			waits := eventStreamKeyWaits(env.clock)
			store.block.Store(false)
			again := env.open(t, coreCompatOwner, streamTestSandbox, "", nil)
			env.clock.awaitWaits(t, waits+1)
			select {
			case <-again.done:
				t.Fatalf("the new stream ended at once (status %d): its place was not released", eventStreamKeyStatus(again))
			default:
			}
			if status := eventStreamKeyStatus(again); status != http.StatusOK {
				t.Fatalf("new stream status = %d, want 200", status)
			}
		})
	}
}

// TestEventStreamKeyStaysValid: a key that passes several re-checks does not
// end the stream: events still come, and no error frame does.
func TestEventStreamKeyStaysValid(t *testing.T) {
	env, _ := eventStreamKeyEnv(t)
	checker := &keyWatchTestChecker{}
	s := eventStreamKeyOpen(t, env, checker)
	env.clock.awaitWaits(t, 1)
	deadline := time.Now().Add(eventStreamKeyBound)
	for checker.calls.Load() < 10 {
		if time.Now().After(deadline) {
			t.Fatal("the key was not checked")
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case <-s.done:
		t.Fatal("the stream ended while its key was valid")
	default:
	}
	env.store.put(streamTestSteer("e1"))
	env.hub.notify()
	streamTestExpectEvent(t, eventStreamKeyNext(t, s), "e1", "")
	s.quiet(t)
}

// TestEventStreamKeyCheckFailureKeepsStream: a re-check that fails without an
// answer (the database is away) does not end the stream.
func TestEventStreamKeyCheckFailureKeepsStream(t *testing.T) {
	env, _ := eventStreamKeyEnv(t)
	checker := &keyWatchTestChecker{}
	failed := errors.New("database unavailable")
	checker.end.Store(&failed)
	s := eventStreamKeyOpen(t, env, checker)
	env.clock.awaitWaits(t, 1)
	deadline := time.Now().Add(eventStreamKeyBound)
	for checker.calls.Load() < 5 {
		if time.Now().After(deadline) {
			t.Fatal("the key was not checked")
		}
		time.Sleep(time.Millisecond)
	}
	env.store.put(streamTestSteer("e1"))
	env.hub.notify()
	streamTestExpectEvent(t, eventStreamKeyNext(t, s), "e1", "")
	select {
	case <-s.done:
		t.Fatal("the stream ended on a failed check")
	default:
	}
}

// TestEventStreamClientGoneGetsNoKeyFrame: a request that ended with its key
// still valid writes no frame at all when the stream returns.
func TestEventStreamClientGoneGetsNoKeyFrame(t *testing.T) {
	env, _ := eventStreamKeyEnv(t)
	s := eventStreamKeyOpen(t, env, &keyWatchTestChecker{})
	env.clock.awaitWaits(t, 1)
	s.cancel()
	eventStreamKeyEndedWithin(t, s)
	if rest := s.rest(t); len(rest) != 0 {
		t.Fatalf("frames after the client left: %+v", rest)
	}
}
