package lifecycle

import (
	"context"
	"errors"
	"strings"
	"testing"
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestFailureDetail: the node message is kept as is when short, control
// characters become spaces, invalid UTF-8 is replaced, and a long message is
// cut to at most maxFailureDetail bytes on a rune boundary.
func TestFailureDetail(t *testing.T) {
	long := strings.Repeat("é", 400) // 800 bytes, two per rune
	tests := []struct {
		name string
		err  error
		want string
	}{
		{name: "nil", err: nil, want: ""},
		{
			name: "status message only",
			err:  status.Error(codes.DeadlineExceeded, "boot timed out after 2m0s (waiting for the guest)"),
			want: "boot timed out after 2m0s (waiting for the guest)",
		},
		{
			name: "control characters",
			err:  status.Error(codes.Internal, "boot failed: copy\nno space\x1b[31m left\x00"),
			want: "boot failed: copy no space [31m left",
		},
		{
			name: "invalid utf-8",
			err:  status.Error(codes.Internal, "bad \xff byte"),
			want: "bad � byte",
		},
		{name: "plain error", err: errors.New("dial: refused"), want: "dial: refused"},
		{name: "context error", err: context.DeadlineExceeded, want: "context deadline exceeded"},
		{
			name: "long message cut on a rune boundary",
			err:  status.Error(codes.Internal, "x"+long),
			want: "x" + strings.Repeat("é", 255), // 511 bytes: the 512th is mid-rune
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := failureDetail(tc.err)
			if got != tc.want {
				t.Fatalf("failureDetail = %q, want %q", got, tc.want)
			}
			if len(got) > maxFailureDetail || !utf8.ValidString(got) {
				t.Fatalf("detail of %d bytes, valid UTF-8 %t", len(got), utf8.ValidString(got))
			}
		})
	}
}

// TestFailureEvent: the detail is the event data's only member, and an empty
// detail leaves the data empty.
func TestFailureEvent(t *testing.T) {
	if e := failureEvent(""); e.Data != "" || e.Type != "" {
		t.Fatalf("failureEvent(\"\") = %+v, want zero", e)
	}
	e := failureEvent(`a "quoted" detail`)
	if e.Type != "" || e.Data != `{"detail":"a \"quoted\" detail"}` {
		t.Fatalf("failureEvent = %+v", e)
	}
}
