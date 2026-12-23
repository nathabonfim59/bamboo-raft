package cli

import (
	"context"
	"errors"
	"net/http"
	"time"
)

// codeSandboxBusy is the 503 code of a stop, resume or delete that found
// other work holding the sandbox. Nothing was changed, so the same request
// may be sent again after the answer's retryAfterSeconds.
const codeSandboxBusy = "sandbox_busy"

// busyRetryDefaultSeconds stands in for a sandbox_busy answer that carries no
// usable retryAfterSeconds.
const busyRetryDefaultSeconds = 2

// sandboxBusyError returns err as the API's sandbox_busy answer, or false for
// anything else: no other error is ever repeated.
func sandboxBusyError(err error) (*APIError, bool) {
	apiErr, ok := errors.AsType[*APIError](err)
	if !ok || apiErr.Status != http.StatusServiceUnavailable || apiErr.Code != codeSandboxBusy {
		return nil, false
	}
	return apiErr, true
}

// busyLimitReached reports whether ctx ended because a command limit ran out
// (the wait timeout or the run cleanup timeout), as opposed to being
// interrupted by the caller.
func busyLimitReached(ctx context.Context) bool {
	cause := context.Cause(ctx)
	return errors.Is(cause, errWaitTimeout) || errors.Is(cause, errRunCleanupTimeout)
}

// retryWhenBusy runs call and repeats it only while the server answers 503
// sandbox_busy, after the answer's retryAfterSeconds, for as long as ctx lasts.
// ctx is the command's wait context (or the run cleanup context), so the
// repeats are inside the limit the command already has. When that limit ends
// the last sandbox_busy answer is returned, not a timeout; when the caller
// interrupts ctx the wait stops at once and the context's error comes back.
// Every other error, no_ready_machine included, is returned at the first try.
// unit is how long one second of retryAfterSeconds lasts ([Options].BusyRetryUnit).
func retryWhenBusy[T any](ctx context.Context, unit time.Duration, call func(context.Context) (T, error)) (T, error) {
	var last *APIError
	for {
		out, err := call(ctx)
		busy, isBusy := sandboxBusyError(err)
		if !isBusy {
			if err != nil && last != nil && busyLimitReached(ctx) {
				// The limit ended while the repeated request was in flight.
				return out, last
			}
			return out, err
		}
		last = busy
		seconds := busy.RetryAfterSeconds
		if seconds <= 0 {
			seconds = busyRetryDefaultSeconds
		}
		if err := sleepCtx(ctx, time.Duration(seconds)*unit); err != nil {
			if busyLimitReached(ctx) {
				return out, last
			}
			return out, err
		}
	}
}
