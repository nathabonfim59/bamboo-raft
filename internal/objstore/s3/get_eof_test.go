package s3

import (
	"context"
	"errors"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/objstore"
)

// s3EOFBody gives its first bytes, then (when stall is set) blocks until the
// request's context ends, and then reports a clean end. A real transport does
// that when the server's last chunk arrives in the window between the
// request's deadline and the close of the connection (with TLS the client
// sends close_notify before it closes, the server's handler ends at once and
// writes the terminating chunk, and a read still in progress takes it).
type s3EOFBody struct {
	ctx   context.Context
	data  string
	stall bool
}

func (b *s3EOFBody) Read(p []byte) (int, error) {
	if b.data != "" {
		n := copy(p, b.data)
		b.data = b.data[n:]
		return n, nil
	}
	if b.stall {
		<-b.ctx.Done()
	}
	return 0, io.EOF
}

func (b *s3EOFBody) Close() error { return nil }

type s3EOFRoundTripFunc func(*http.Request) (*http.Response, error)

func (f s3EOFRoundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// A service that ignores Range answers a 200 whose body Get skips up to the
// offset. A body that ends before the offset means "offset past the end"
// (ErrInvalidRange) only when it really ended: one that ends cleanly because
// the request's context passed was cut, a failed read and not an answer about
// the object.
func TestGetSkipEndingAfterTheDeadline(t *testing.T) {
	tests := []struct {
		name        string
		stall       bool // the body waits for the request's context before it ends
		wantInvalid bool
	}{
		{"the body ends by itself before the offset", false, true},
		{"the body ends after the request's deadline", true, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store, _ := newFakeStore(t)
			store.client = &http.Client{Transport: s3EOFRoundTripFunc(func(r *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode:    http.StatusOK,
					Header:        http.Header{},
					Body:          &s3EOFBody{ctx: r.Context(), data: "01234", stall: tt.stall},
					ContentLength: -1,
					Request:       r,
				}, nil
			})}
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			defer cancel()
			rc, err := store.Get(ctx, "k", 8, -1)
			if err == nil {
				rc.Close()
			}
			if err == nil || errors.Is(err, objstore.ErrInvalidRange) != tt.wantInvalid {
				t.Fatalf("Get = %v, want an error that is ErrInvalidRange: %v", err, tt.wantInvalid)
			}
		})
	}
}
