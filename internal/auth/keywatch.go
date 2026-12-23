package auth

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
)

// Reasons a key stops being usable while a long-lived request runs. They are
// the cancellation causes of the context [WatchKey] returns.
var (
	// ErrKeyRevoked: the key was revoked (or its row is gone).
	ErrKeyRevoked = errors.New("auth: api key revoked")
	// ErrKeyExpired: the key's expiry passed.
	ErrKeyExpired = errors.New("auth: api key expired")
)

// KeyChecker reads one key again.
type KeyChecker interface {
	// CheckKey returns nil while the key keyID may still be used,
	// ErrKeyRevoked or ErrKeyExpired once it may not, and any other error
	// when it could not tell.
	CheckKey(ctx context.Context, keyID string) error
}

// KeyWatch is how a long-lived response (a command stream, a process
// attach) checks its key again while it runs. The request path puts one in
// the request context with [WithKeyWatch]; handlers start it with
// [WatchKey].
type KeyWatch struct {
	// Checker reads the key. Required.
	Checker KeyChecker
	// Every is the time between two checks. Required, positive.
	Every time.Duration
	// Timeout bounds one check. Zero is Every.
	Timeout time.Duration
	// Log receives failed checks, by error class only. Required.
	Log *slog.Logger
}

type keyWatchKey struct{}

// WithKeyWatch returns a context carrying watch for [WatchKey].
func WithKeyWatch(ctx context.Context, watch *KeyWatch) context.Context {
	return context.WithValue(ctx, keyWatchKey{}, watch)
}

// WatchKey returns a child of ctx that is canceled with cause ErrKeyRevoked
// or ErrKeyExpired once the key of ctx's identity may no longer be used, and
// the function that stops the watch (and cancels the child). One goroutine
// checks the key every watch.Every; stop joins it. A failed check is logged
// and the next tick tries again: only a definite answer ends the request.
//
// Without a watch or a key in ctx (a guest call, whose identity is no key,
// or a handler test) the child is only canceled by its parent or stop.
func WatchKey(ctx context.Context) (context.Context, context.CancelFunc) {
	child, cancel := context.WithCancelCause(ctx)
	watch, _ := ctx.Value(keyWatchKey{}).(*KeyWatch)
	identity, ok := IdentityFrom(ctx)
	if watch == nil || !ok || identity.KeyID == "" {
		return child, func() { cancel(nil) }
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		watch.run(child, cancel, identity)
	}()
	return child, func() {
		cancel(nil)
		<-done
	}
}

// run checks the key every watch.Every until ctx ends or the key does.
func (w *KeyWatch) run(ctx context.Context, cancel context.CancelCauseFunc, identity Identity) {
	ticker := time.NewTicker(w.Every)
	defer ticker.Stop()
	timeout := w.Timeout
	if timeout <= 0 {
		timeout = w.Every
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		checkCtx, stop := context.WithTimeout(ctx, timeout)
		err := w.Checker.CheckKey(checkCtx, identity.KeyID)
		stop()
		switch {
		case err == nil:
		case errors.Is(err, ErrKeyRevoked):
			cancel(ErrKeyRevoked)
			return
		case errors.Is(err, ErrKeyExpired):
			cancel(ErrKeyExpired)
			return
		case ctx.Err() != nil:
			return
		default:
			w.Log.WarnContext(ctx, "api: api key re-check failed; trying again",
				"key", identity.KeyPublicID, "error", errorClass(err))
		}
	}
}

// KeyEnded returns ErrKeyRevoked or ErrKeyExpired when ctx, or the context
// [WatchKey] derived it from, ended because its key did; nil otherwise.
func KeyEnded(ctx context.Context) error {
	cause := context.Cause(ctx)
	switch {
	case errors.Is(cause, ErrKeyRevoked):
		return ErrKeyRevoked
	case errors.Is(cause, ErrKeyExpired):
		return ErrKeyExpired
	}
	return nil
}

// KeyEndedError is the API error for a key that may no longer be used
// (err is ErrKeyRevoked or ErrKeyExpired). Before any response byte
// (inStream false) it is what a new request with the key gets: 401
// unauthorized for a revoked key, the same as an unknown one, and 403
// api_key_expired for an expired one. As the terminal error frame of an open
// stream (inStream true) a revoked key says api_key_revoked, since the
// stream already proved the key once.
func KeyEndedError(err error, inStream bool) *apierr.Error {
	switch {
	case errors.Is(err, ErrKeyExpired):
		return apierr.New(http.StatusForbidden, apierr.CodeAPIKeyExpired, "this API key has expired")
	case inStream:
		return apierr.New(http.StatusUnauthorized, apierr.CodeAPIKeyRevoked, "this API key was revoked")
	default:
		return unauthorizedError()
	}
}

// errorClass names an error for a log line without its text, which may
// carry driver or request material.
func errorClass(err error) string {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline_exceeded"
	case errors.Is(err, context.Canceled):
		return "canceled"
	default:
		return "check_failed"
	}
}
