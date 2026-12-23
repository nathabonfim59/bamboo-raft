package githubapi

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// A secondary rate limit is a 403 that sometimes carries none of the two headers
// the client looks at. Its body says so, and only the kind is taken from it.
func TestSecondaryRateLimitWithoutHeaders(t *testing.T) {
	// secret stands for anything an answer could quote: it must not come out.
	const secret = "PLANTED-body-text-7731"
	pad := func(n int) string { return strings.Repeat("x", n) }
	for _, tc := range []struct {
		name string
		body string
		kind Kind
	}{
		{"GitHub's text", `{"message":"You have exceeded a secondary rate limit. Please wait a few minutes. ` + secret + `"}`, KindRateLimited},
		{"upper case", `{"message":"SECONDARY RATE LIMIT ` + secret + `"}`, KindRateLimited},
		{"mixed case", `{"message":"Rate Limit exceeded ` + secret + `"}`, KindRateLimited},
		{"inside the bound", pad(4096-len("rate limit")) + "rate limit", KindRateLimited},
		{"cut in the middle by the bound", pad(4096-len("rate ")) + "rate limit", KindRejected},
		{"past the bound", pad(4096) + "rate limit", KindRejected},
		{"bad credentials", `{"message":"Bad credentials ` + secret + `"}`, KindRejected},
		{"an empty body", ``, KindRejected},
		{"rate without limit", `{"message":"rate ` + secret + ` limit"}`, KindRejected},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusForbidden)
				fmt.Fprint(w, tc.body)
			}))
			_, _, err := c.ListRepositories(t.Context(), plantedToken)
			e := asError(t, err)
			if e.Kind != tc.kind || e.Status != http.StatusForbidden {
				t.Fatalf("error = %+v, want kind %d", e, tc.kind)
			}
			if tc.kind == KindRateLimited && e.RetryAfter != DefaultRetryAfter {
				t.Fatalf("RetryAfter = %s, want the default %s", e.RetryAfter, DefaultRetryAfter)
			}
			if strings.Contains(err.Error(), secret) {
				t.Fatalf("the error quotes the answer: %v", err)
			}
		})
	}
}

// The headers still win: a 403 with them is a rate limit with GitHub's wait, and
// the body is not needed.
func TestSecondaryRateLimitHeadersStillWin(t *testing.T) {
	c := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "7")
		w.WriteHeader(http.StatusForbidden)
		fmt.Fprint(w, `{"message":"Bad credentials"}`)
	}))
	_, _, err := c.ListRepositories(t.Context(), plantedToken)
	if e := asError(t, err); e.Kind != KindRateLimited || e.RetryAfter != 7*time.Second {
		t.Fatalf("error = %+v", e)
	}
}

// A 403 body that never ends is read up to 4 KiB and no further, and a 401 or a
// 429 body is not read at all.
func TestForbiddenBodyIsBounded(t *testing.T) {
	var sent atomic.Int64
	c := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		chunk := []byte(strings.Repeat("x", 4<<10))
		for sent.Load() < 64<<20 {
			if _, err := w.Write(chunk); err != nil {
				return
			}
			sent.Add(int64(len(chunk)))
			select {
			case <-r.Context().Done():
				return
			default:
			}
		}
	}))
	c.requestTimeout = 5 * time.Second
	start := time.Now()
	_, _, err := c.ListRepositories(t.Context(), plantedToken)
	if e := asError(t, err); e.Kind != KindRejected {
		t.Fatalf("error = %+v", e)
	}
	if time.Since(start) > 4*time.Second {
		t.Fatalf("took %s: the body was read to its end", time.Since(start))
	}
}

// A body that stalls after a few bytes ends with the request's time limit, as an
// unusable answer, and never as advice about the token.
func TestForbiddenBodyThatStalls(t *testing.T) {
	done := make(chan struct{})
	t.Cleanup(func() { close(done) })
	c := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		w.Write([]byte(`{"message":"secondary`))
		w.(http.Flusher).Flush()
		select {
		case <-r.Context().Done():
		case <-done:
		}
	}))
	// Long enough for the headers to arrive on a loaded machine (the status
	// shows the body was reached), short against the bound below.
	c.requestTimeout = time.Second
	start := time.Now()
	_, _, err := c.ListRepositories(t.Context(), plantedToken)
	if e := asError(t, err); e.Kind != KindUnavailable || e.Status != http.StatusForbidden {
		t.Fatalf("error = %+v", e)
	}
	if time.Since(start) > 4*time.Second {
		t.Fatalf("took %s", time.Since(start))
	}
}

// githubStallThenEOF is a 403 body that gives its first bytes, then blocks until
// the request's context ends and then reports a clean end. A real transport
// does that when the server's last chunk arrives in the window between the
// request's deadline and the close of the connection (with TLS the client
// sends close_notify before it closes, the server's handler ends at once and
// writes the terminating chunk, and a read still in progress takes it).
type githubStallThenEOF struct {
	ctx  context.Context
	sent bool
}

func (b *githubStallThenEOF) Read(p []byte) (int, error) {
	if !b.sent {
		b.sent = true
		return copy(p, `{"message":"secondary`), nil
	}
	<-b.ctx.Done()
	return 0, io.EOF
}

func (b *githubStallThenEOF) Close() error { return nil }

type githubRoundTripFunc func(*http.Request) (*http.Response, error)

func (f githubRoundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// A stalled 403 body that ends cleanly only because the request's time limit
// passed is still an unusable answer, never advice about the token: what was
// read is cut, not the body GitHub meant.
func TestForbiddenBodyEndingAfterTheDeadline(t *testing.T) {
	hc := &http.Client{Transport: githubRoundTripFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusForbidden,
			Header:     http.Header{},
			Body:       &githubStallThenEOF{ctx: r.Context()},
			Request:    r,
		}, nil
	})}
	c := NewForTest(t, "https://github.invalid", hc)
	c.requestTimeout = 100 * time.Millisecond
	_, _, err := c.ListRepositories(t.Context(), plantedToken)
	if e := asError(t, err); e.Kind != KindUnavailable || e.Status != http.StatusForbidden {
		t.Fatalf("error = %+v", e)
	}
}
