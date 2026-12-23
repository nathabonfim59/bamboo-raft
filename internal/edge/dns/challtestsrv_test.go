package dns

import (
	"encoding/json/v2"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
)

// challCanonicalJSON re-encodes a JSON object of strings with sorted members.
func challCanonicalJSON(b []byte) string {
	var m map[string]string
	if err := json.Unmarshal(b, &m); err != nil {
		return "invalid JSON: " + err.Error()
	}
	out, err := json.Marshal(m, json.Deterministic(true))
	if err != nil {
		return "invalid JSON: " + err.Error()
	}
	return string(out)
}

// challFake records the management requests and can fail them.
type challFake struct {
	mu       sync.Mutex
	requests []string // "METHOD path body"
	status   int      // 0 means 200
}

func newChallFake(t *testing.T) (*challFake, *ChallTestSrv) {
	t.Helper()
	f := &challFake{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		f.mu.Lock()
		defer f.mu.Unlock()
		// Member order in the JSON object is not part of the API.
		f.requests = append(f.requests, r.Method+" "+r.URL.Path+" "+challCanonicalJSON(body))
		if f.status != 0 {
			w.WriteHeader(f.status)
		}
	}))
	t.Cleanup(srv.Close)
	return f, NewChallTestSrv(srv.URL+"/", nil)
}

func (f *challFake) take() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := f.requests
	f.requests = nil
	return out
}

func (f *challFake) setStatus(status int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.status = status
}

func TestChallTestSrv(t *testing.T) {
	f, p := newChallFake(t)
	cleanup, err := p.Present(t.Context(), "_acme-challenge.on.example.test", "v1")
	if err != nil {
		t.Fatalf("Present: %v", err)
	}
	want := []string{`POST /set-txt {"host":"_acme-challenge.on.example.test.","value":"v1"}`}
	if got := f.take(); !slices.Equal(got, want) {
		t.Fatalf("requests = %q, want %q", got, want)
	}
	if err := cleanup(t.Context()); err != nil {
		t.Fatalf("cleanup: %v", err)
	}
	want = []string{`POST /clear-txt {"host":"_acme-challenge.on.example.test."}`}
	if got := f.take(); !slices.Equal(got, want) {
		t.Fatalf("requests = %q, want %q", got, want)
	}
}

// The management API clears every value of a name, so one cleanup must not
// remove the other value of a wildcard-plus-apex order.
func TestChallTestSrvTwoValuesOneName(t *testing.T) {
	f, p := newChallFake(t)
	const name = "_acme-challenge.on.example.test."
	first, err := p.Present(t.Context(), name, "v1")
	if err != nil {
		t.Fatalf("Present: %v", err)
	}
	second, err := p.Present(t.Context(), name, "v2")
	if err != nil {
		t.Fatalf("Present: %v", err)
	}
	f.take()

	for range 2 { // a repeated cleanup must not count twice
		if err := first(t.Context()); err != nil {
			t.Fatalf("cleanup: %v", err)
		}
	}
	if got := f.take(); len(got) != 0 {
		t.Fatalf("cleared while a value was still in use: %q", got)
	}
	if err := second(t.Context()); err != nil {
		t.Fatalf("cleanup: %v", err)
	}
	if got := f.take(); len(got) != 1 || !strings.HasPrefix(got[0], "POST /clear-txt ") {
		t.Fatalf("requests = %q, want one clear-txt", got)
	}
}

func TestChallTestSrvErrors(t *testing.T) {
	f, p := newChallFake(t)
	f.setStatus(http.StatusInternalServerError)
	if _, err := p.Present(t.Context(), "a.example.test.", "v"); err == nil || !strings.Contains(err.Error(), "500") {
		t.Fatalf("Present err = %v, want status 500", err)
	}
	f.setStatus(0)
	cleanup, err := p.Present(t.Context(), "a.example.test.", "v")
	if err != nil {
		t.Fatalf("Present: %v", err)
	}
	f.setStatus(http.StatusInternalServerError)
	if err := cleanup(t.Context()); err == nil {
		t.Fatal("cleanup succeeded although clear-txt failed")
	}
	f.setStatus(0)
	f.take()
	if err := cleanup(t.Context()); err != nil {
		t.Fatalf("retried cleanup: %v", err)
	}
	if got := f.take(); len(got) != 1 {
		t.Fatalf("retried cleanup sent %q, want one clear-txt", got)
	}
	if _, err := p.Present(t.Context(), "", "v"); err == nil {
		t.Fatal("empty name accepted")
	}
}
