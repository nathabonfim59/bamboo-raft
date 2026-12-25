package auth

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
)

// keyWatchChecker answers CheckKey from a script, one answer per call; past
// the script it repeats the last answer. It records the key ids it saw.
type keyWatchChecker struct {
	mu      sync.Mutex
	answers []error
	calls   atomic.Int32
	keys    []string
}

func (c *keyWatchChecker) CheckKey(_ context.Context, keyID, _ string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := int(c.calls.Add(1))
	c.keys = append(c.keys, keyID)
	if len(c.answers) == 0 {
		return nil
	}
	return c.answers[min(n, len(c.answers))-1]
}

// keyWatchLog is a slog logger whose output the test reads.
type keyWatchLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *keyWatchLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *keyWatchLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// keyWatchContext is a request context with a key identity and a watch
// that checks every millisecond.
func keyWatchContext(t *testing.T, checker KeyChecker, log *keyWatchLog) context.Context {
	t.Helper()
	ctx := WithIdentity(t.Context(), Identity{Owner: "owner", KeyID: "key-1", KeyPublicID: "sak_public"})
	return WithKeyWatch(ctx, &KeyWatch{
		Checker: checker,
		Every:   time.Millisecond,
		Log:     slog.New(slog.NewTextHandler(log, nil)),
	})
}

// TestWatchKeyEndsWithTheKey proves a revoke or an expiry cancels the watched
// context with its own cause, after failed checks that did not end it.
func TestWatchKeyEndsWithTheKey(t *testing.T) {
	tests := []struct {
		name    string
		end     error
		wantErr error
		code    string
		status  int
	}{
		{"revoked", ErrKeyRevoked, ErrKeyRevoked, apierr.CodeAPIKeyRevoked, http.StatusUnauthorized},
		{"expired", ErrKeyExpired, ErrKeyExpired, apierr.CodeAPIKeyExpired, http.StatusForbidden},
		{"wrapped revoke", errors.Join(errors.New("row gone"), ErrKeyRevoked), ErrKeyRevoked, apierr.CodeAPIKeyRevoked, http.StatusUnauthorized},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			secret := "connection string with a password"
			checker := &keyWatchChecker{answers: []error{nil, errors.New(secret), tc.end}}
			log := &keyWatchLog{}
			ctx, stop := WatchKey(keyWatchContext(t, checker, log))
			defer stop()
			select {
			case <-ctx.Done():
			case <-time.After(5 * time.Second):
				t.Fatal("the watched context did not end with the key")
			}
			if got := KeyEnded(ctx); !errors.Is(got, tc.wantErr) {
				t.Fatalf("KeyEnded = %v, want %v", got, tc.wantErr)
			}
			// A context made from the watched one sees the same cause.
			child, cancel := context.WithCancel(ctx)
			defer cancel()
			if got := KeyEnded(child); !errors.Is(got, tc.wantErr) {
				t.Fatalf("KeyEnded(child) = %v, want %v", got, tc.wantErr)
			}
			if n := checker.calls.Load(); n != 3 {
				t.Fatalf("checks = %d, want 3 (the failed one did not end the watch)", n)
			}
			for _, key := range checker.keys {
				if key != "key-1" {
					t.Fatalf("checked key %q, want the identity's key", key)
				}
			}
			if bytes.Contains([]byte(log.String()), []byte(secret)) {
				t.Fatal("a failed check logged the error text")
			}
			if !bytes.Contains([]byte(log.String()), []byte("sak_public")) {
				t.Fatalf("a failed check did not name the key by public id: %s", log.String())
			}
			stream := KeyEndedError(KeyEnded(ctx), true)
			if stream.Code != tc.code || stream.Status != tc.status {
				t.Fatalf("stream error = %d %s, want %d %s", stream.Status, stream.Code, tc.status, tc.code)
			}
		})
	}
}

// TestKeyEndedErrorBeforeHeaders pins the answers a key gets before any
// response byte: a revoked key is the same 401 as an unknown one.
func TestKeyEndedErrorBeforeHeaders(t *testing.T) {
	revoked, unknown := KeyEndedError(ErrKeyRevoked, false), unauthorizedError()
	if revoked.Status != unknown.Status || revoked.Code != unknown.Code || revoked.Message != unknown.Message {
		t.Fatalf("revoked before headers = %+v, want the unknown-key 401 %+v", revoked, unknown)
	}
	expired := KeyEndedError(ErrKeyExpired, false)
	if expired.Status != http.StatusForbidden || expired.Code != apierr.CodeAPIKeyExpired {
		t.Fatalf("expired before headers = %d %s", expired.Status, expired.Code)
	}
}

// TestWatchKeyWithoutKeyOrWatch proves a context without a watch (a guest
// call, a handler test) or without a key never checks anything, and ends
// only with its parent or stop.
func TestWatchKeyWithoutKeyOrWatch(t *testing.T) {
	checker := &keyWatchChecker{answers: []error{ErrKeyRevoked}}
	watch := &KeyWatch{Checker: checker, Every: time.Millisecond, Log: slog.New(slog.DiscardHandler)}
	tests := []struct {
		name string
		ctx  func(context.Context) context.Context
	}{
		{"no watch, guest-call identity", func(ctx context.Context) context.Context {
			return WithIdentity(ctx, Identity{Owner: "owner", KeyID: "guest-call"})
		}},
		{"watch without identity", func(ctx context.Context) context.Context {
			return WithKeyWatch(ctx, watch)
		}},
		{"watch with an identity without key", func(ctx context.Context) context.Context {
			return WithKeyWatch(WithIdentity(ctx, Identity{Owner: "owner"}), watch)
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx, stop := WatchKey(tc.ctx(t.Context()))
			time.Sleep(20 * time.Millisecond) // twenty would-be ticks
			if ctx.Err() != nil {
				t.Fatal("the context ended without its key ending")
			}
			stop()
			if ctx.Err() == nil {
				t.Fatal("stop did not end the context")
			}
			if KeyEnded(ctx) != nil {
				t.Fatalf("KeyEnded after stop = %v, want nil", KeyEnded(ctx))
			}
		})
	}
	if n := checker.calls.Load(); n != 0 {
		t.Fatalf("checks = %d, want none", n)
	}
}

// TestWatchKeyStopJoins proves stop ends the checks: no check runs after it
// returns.
func TestWatchKeyStopJoins(t *testing.T) {
	checker := &keyWatchChecker{}
	ctx, stop := WatchKey(keyWatchContext(t, checker, &keyWatchLog{}))
	deadline := time.Now().Add(5 * time.Second)
	for checker.calls.Load() < 2 {
		if time.Now().After(deadline) {
			stop()
			t.Fatal("the watch never checked the key")
		}
		time.Sleep(time.Millisecond)
	}
	stop()
	after := checker.calls.Load()
	time.Sleep(10 * time.Millisecond)
	if n := checker.calls.Load(); n != after {
		t.Fatalf("checks went on after stop: %d then %d", after, n)
	}
	if KeyEnded(ctx) != nil {
		t.Fatal("stop reads as an ended key")
	}
}
