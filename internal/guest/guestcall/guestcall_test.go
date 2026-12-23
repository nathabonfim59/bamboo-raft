package guestcall

import (
	"context"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"testing"

	"google.golang.org/grpc/codes"
)

func TestCodeNames(t *testing.T) {
	for _, c := range []codes.Code{codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted, codes.InvalidArgument, codes.Internal} {
		got, ok := ParseCode(CodeName(c))
		if !ok || got != c {
			t.Errorf("ParseCode(CodeName(%v)) = %v, %v", c, got, ok)
		}
	}
	// The local routes' codes are not guest-call codes: a node answering a
	// call with one of them is INTERNAL.
	for _, c := range []codes.Code{codes.NotFound, codes.PermissionDenied, codes.Unimplemented, codes.Aborted} {
		if CodeName(c) != "INTERNAL" {
			t.Errorf("CodeName(%v) = %q, want INTERNAL", c, CodeName(c))
		}
	}
	for _, n := range []string{"NOT_FOUND", "PERMISSION_DENIED", "UNIMPLEMENTED"} {
		if _, ok := ParseCode(n); ok {
			t.Errorf("ParseCode accepted the local-only name %s", n)
		}
	}
	if _, ok := ParseCode("NOPE"); ok {
		t.Error("ParseCode accepted an unknown name")
	}
}

func TestStatusFor(t *testing.T) {
	tests := []struct {
		code codes.Code
		want int
	}{
		{codes.Unavailable, 503},
		{codes.DeadlineExceeded, 504},
		{codes.ResourceExhausted, 429},
		{codes.InvalidArgument, 400},
		{codes.Internal, 502},
		{codes.PermissionDenied, 502},
		{codes.NotFound, 502},
		{codes.Unimplemented, 502},
		{codes.Unknown, 502},
	}
	for _, tt := range tests {
		if got := StatusFor(tt.code); got != tt.want {
			t.Errorf("StatusFor(%v) = %d, want %d", tt.code, got, tt.want)
		}
	}
}

func TestNewClientDialsSocket(t *testing.T) {
	sock := filepath.Join(t.TempDir(), "g.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, r.Method+" "+r.URL.RequestURI())
	})}
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Shutdown(context.Background()) })

	req, err := http.NewRequestWithContext(t.Context(), "GET", BaseURL+"/api/v1/sandboxes/self?x=1", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := NewClient(sock).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if string(body) != "GET /api/v1/sandboxes/self?x=1" {
		t.Errorf("body = %q", body)
	}
}

func TestLocalCodes(t *testing.T) {
	tests := []struct {
		code   codes.Code
		name   string
		status int
	}{
		{codes.PermissionDenied, "PERMISSION_DENIED", 403},
		{codes.NotFound, "NOT_FOUND", 404},
		{codes.Unimplemented, "UNIMPLEMENTED", 501},
		{codes.Unavailable, "UNAVAILABLE", 503},
		{codes.InvalidArgument, "INVALID_ARGUMENT", 400},
		{codes.Aborted, "INTERNAL", 502},
	}
	for _, tt := range tests {
		if got := LocalCodeName(tt.code); got != tt.name {
			t.Errorf("LocalCodeName(%v) = %q, want %q", tt.code, got, tt.name)
		}
		if got := LocalStatusFor(tt.code); got != tt.status {
			t.Errorf("LocalStatusFor(%v) = %d, want %d", tt.code, got, tt.status)
		}
	}
}
