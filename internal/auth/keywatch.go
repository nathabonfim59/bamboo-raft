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
	// ErrMembershipEnded: the key's person left the org whose wallet the
	// request acts for.
	ErrMembershipEnded = errors.New("auth: no longer a member of the organization")
	// ErrSuspended: the key's account, or the org the request acts for, was
	// suspended.
	ErrSuspended = errors.New("auth: account suspended")
	// ErrAccessEnded: the person may no longer do to the sandbox what the
	// request does. A check of [WithAccessCheck] answers it.
	ErrAccessEnded = errors.New("auth: access to the sandbox ended")
)

// keyEndings are every answer that ends a watched request.
var keyEndings = []error{ErrKeyRevoked, ErrKeyExpired, ErrMembershipEnded, ErrSuspended, ErrAccessEnded}

// KeyChecker reads one key again.
type KeyChecker interface {
	// CheckKey returns nil while the key keyID may still be used for wallet,
	// the tenant the request acts for; ErrKeyRevoked, ErrKeyExpired,
	// ErrMembershipEnded or ErrSuspended once it may not; and any other error
	// when it could not tell.
	CheckKey(ctx context.Context, keyID, wallet string) error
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

type accessCheckKey struct{}

// WithAccessCheck returns a context whose [WatchKey] also runs check after each
// check of the key, and after the checks that ctx already carries. check returns
// nil while the request may go on, [ErrAccessEnded] once it may not, and any
// other error when it could not tell.
func WithAccessCheck(ctx context.Context, check func(context.Context) error) context.Context {
	if before, ok := ctx.Value(accessCheckKey{}).(func(context.Context) error); ok {
		last := check
		check = func(ctx context.Context) error {
			if err := before(ctx); err != nil {
				return err
			}
			return last(ctx)
		}
	}
	return context.WithValue(ctx, accessCheckKey{}, check)
}

// WatchKey returns a child of ctx that is canceled with cause ErrKeyRevoked,
// ErrKeyExpired, ErrMembershipEnded or ErrSuspended once the key of ctx's
// identity may no longer be used for the identity's owner, or ErrAccessEnded once
// a check of [WithAccessCheck] says so, and the function
// that stops the watch (and cancels the child). One goroutine
// checks both every watch.Every, within one watch.Timeout; stop joins it. So a
// request ends at most Every plus Timeout after what ends it: 12 seconds with the
// server's intervals, inside the 15 seconds that the API promises. A failed check
// is logged and the next tick tries again, which adds one Every: only a definite
// answer ends the request.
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

// run checks the key and the access every watch.Every until ctx or one of them
// ends.
func (w *KeyWatch) run(ctx context.Context, cancel context.CancelCauseFunc, identity Identity) {
	access, _ := ctx.Value(accessCheckKey{}).(func(context.Context) error)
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
		err := w.Checker.CheckKey(checkCtx, identity.KeyID, identity.Owner)
		if err == nil && access != nil {
			err = access(checkCtx)
		}
		stop()
		if end := keyEnding(err); end != nil {
			cancel(end)
			return
		}
		switch {
		case err == nil:
		case ctx.Err() != nil:
			return
		default:
			w.Log.WarnContext(ctx, "api: api key re-check failed; trying again",
				"key", identity.KeyPublicID, "error", errorClass(err))
		}
	}
}

// KeyEnded returns why the key may no longer be used when ctx, or the context
// [WatchKey] derived it from, ended because of it; nil otherwise.
func KeyEnded(ctx context.Context) error {
	return keyEnding(context.Cause(ctx))
}

// keyEnding returns the one of keyEndings that err is, or nil.
func keyEnding(err error) error {
	for _, end := range keyEndings {
		if errors.Is(err, end) {
			return end
		}
	}
	return nil
}

// KeyEndedError is the API error for a key that may no longer be used
// (err is what [KeyEnded] returned). A membership that ended and a suspension
// are 403 not_org_member and 403 org_suspended either way, and access that ended is
// 403 sandbox_private. Before any response byte
// (inStream false) it is what a new request with the key gets: 401
// unauthorized for a revoked key, the same as an unknown one, and 403
// api_key_expired for an expired one. As the terminal error frame of an open
// stream (inStream true) a revoked key says api_key_revoked, since the
// stream already proved the key once.
func KeyEndedError(err error, inStream bool) *apierr.Error {
	switch {
	case errors.Is(err, ErrKeyExpired):
		return apierr.New(http.StatusForbidden, apierr.CodeAPIKeyExpired, "this API key has expired")
	case errors.Is(err, ErrMembershipEnded):
		return apierr.New(http.StatusForbidden, apierr.CodeNotOrgMember,
			"you are no longer a member of this organization")
	case errors.Is(err, ErrSuspended):
		return apierr.New(http.StatusForbidden, apierr.CodeOrgSuspended, "the account is suspended")
	case errors.Is(err, ErrAccessEnded):
		return apierr.New(http.StatusForbidden, apierr.CodeSandboxPrivate, "you may not use this sandbox any more")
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
