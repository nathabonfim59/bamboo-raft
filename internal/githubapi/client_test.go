package githubapi

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// plantedToken is a fake token; no error text may show it.
const plantedToken = "ghp_PLANTEDtokenFORtests0123456789"

// entry builds one repository object as GitHub sends it.
func entry(id int64, full string) map[string]any {
	owner, name, _ := strings.Cut(full, "/")
	return map[string]any{
		"id": id, "name": name, "full_name": full, "private": id%2 == 0,
		"description": "d" + strconv.FormatInt(id, 10), "pushed_at": "2026-12-01T10:00:00Z",
		"permissions": map[string]any{"admin": false, "push": true, "pull": true},
		"owner":       map[string]any{"login": owner, "type": "Organization", "avatar_url": "https://avatars.example.test/" + owner},
	}
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	b, _ := json.Marshal(v)
	w.Write(b)
}

// newTestClient starts a local TLS server with h and returns a client for it,
// with short limits.
func newTestClient(t *testing.T, h http.Handler) *Client {
	t.Helper()
	srv := httptest.NewTLSServer(h)
	t.Cleanup(srv.Close)
	c := NewForTest(t, srv.URL, srv.Client())
	c.requestTimeout = 500 * time.Millisecond
	c.listTimeout = 5 * time.Second
	return c
}

func TestProductionLimits(t *testing.T) {
	c := New()
	if c.base != "https://api.github.com" || c.requestTimeout != 15*time.Second || c.listTimeout != 60*time.Second {
		t.Fatalf("New() = %q %s %s", c.base, c.requestTimeout, c.listTimeout)
	}
	if MaxRepositories != 5000 || MaxPages != 50 || MaxBodyBytes != 4<<20 {
		t.Fatalf("limits changed: %d %d %d", MaxRepositories, MaxPages, MaxBodyBytes)
	}
}

func TestListPagesAndDuplicates(t *testing.T) {
	var reqs []string
	var mu sync.Mutex
	c := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		reqs = append(reqs, r.URL.RawQuery)
		mu.Unlock()
		if r.URL.Path != "/user/repos" || r.Method != http.MethodGet {
			t.Errorf("request %s %s", r.Method, r.URL.Path)
		}
		if got := r.Header.Get("Authorization"); got != "Bearer "+plantedToken {
			t.Errorf("Authorization header is wrong")
		}
		if r.Header.Get("Accept") != "application/vnd.github+json" || r.Header.Get("User-Agent") == "" || r.Header.Get("X-GitHub-Api-Version") == "" {
			t.Errorf("headers: %v", r.Header)
		}
		q := r.URL.Query()
		if q.Get("sort") != "pushed" || q.Get("direction") != "desc" || q.Get("per_page") != "100" {
			t.Errorf("query = %s", r.URL.RawQuery)
		}
		var page []map[string]any
		switch q.Get("page") {
		case "1":
			for i := range int64(100) {
				page = append(page, entry(i+1, fmt.Sprintf("acme/r%03d", i+1)))
			}
		case "2":
			// Page 1 shifted by one: id 100 comes again; ids 0 and a nameless entry are skipped.
			page = append(page, entry(100, "acme/r100"), entry(101, "acme/r101"), entry(0, "acme/zero"), map[string]any{"id": 7})
		default:
			t.Errorf("page %q asked for", q.Get("page"))
		}
		writeJSON(w, page)
	}))
	repos, truncated, err := c.ListRepositories(t.Context(), plantedToken)
	if err != nil || truncated {
		t.Fatalf("err = %v, truncated = %v", err, truncated)
	}
	if len(repos) != 101 || repos[0].ID != 1 || repos[100].ID != 101 {
		t.Fatalf("got %d repositories", len(repos))
	}
	if len(reqs) != 2 {
		t.Fatalf("%d requests: %v", len(reqs), reqs)
	}
	r := repos[0]
	if r.FullName != "acme/r001" || r.Name != "r001" || r.URL != "https://github.com/acme/r001" || r.Permissions != "push" ||
		r.AccountLogin != "acme" || r.AccountType != "Organization" || r.Private || r.Description == nil || *r.Description != "d1" ||
		r.PushedAt == nil || !r.PushedAt.Equal(time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)) {
		t.Fatalf("repository = %+v", r)
	}
	// An avatar that is not https is dropped.
	if r.AccountAvatarURL != "https://avatars.example.test/acme" || avatar("http://x.example.test/a") != "" || avatar("https://u:p@x.example.test/a") != "" {
		t.Fatalf("avatar %q", r.AccountAvatarURL)
	}
}

func TestListStopsAtThePageLimit(t *testing.T) {
	var asked atomic.Int64
	c := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		page, _ := strconv.Atoi(r.URL.Query().Get("page"))
		asked.Add(1)
		var entries []map[string]any
		for i := range PageSize {
			id := int64((page-1)*PageSize + i + 1)
			entries = append(entries, entry(id, fmt.Sprintf("acme/r%d", id)))
		}
		writeJSON(w, entries)
	}))
	repos, truncated, err := c.ListRepositories(t.Context(), plantedToken)
	if err != nil || !truncated || len(repos) != MaxRepositories || asked.Load() != MaxPages {
		t.Fatalf("repos = %d, truncated = %v, err = %v, requests = %d", len(repos), truncated, err, asked.Load())
	}
}

func TestListEmptyAndPermissions(t *testing.T) {
	for _, tc := range []struct {
		perms map[string]any
		want  string
	}{
		{map[string]any{"admin": true, "push": true}, "admin"},
		{map[string]any{"maintain": true, "push": true}, "maintain"},
		{map[string]any{"triage": true, "pull": true}, "triage"},
		{map[string]any{"pull": true}, "pull"},
		{map[string]any{}, ""},
		{nil, ""},
	} {
		e := entry(1, "acme/web")
		e["permissions"] = tc.perms
		c := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { writeJSON(w, []any{e}) }))
		repos, _, err := c.ListRepositories(t.Context(), plantedToken)
		if err != nil || len(repos) != 1 || repos[0].Permissions != tc.want {
			t.Fatalf("%v: %+v %v", tc.perms, repos, err)
		}
	}
	c := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { writeJSON(w, []any{}) }))
	if repos, truncated, err := c.ListRepositories(t.Context(), plantedToken); err != nil || truncated || len(repos) != 0 {
		t.Fatalf("empty: %v %v %v", repos, truncated, err)
	}
}

func TestDescriptionIsBounded(t *testing.T) {
	e := entry(1, "acme/web")
	e["description"] = strings.Repeat("é", 2000) + "\x00x"
	c := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { writeJSON(w, []any{e}) }))
	repos, _, err := c.ListRepositories(t.Context(), plantedToken)
	if err != nil || len(repos) != 1 {
		t.Fatal(err)
	}
	d := *repos[0].Description
	if len(d) > maxDescriptionBytes || strings.ContainsRune(d, 0) || strings.ContainsRune(d, '�') {
		t.Fatalf("description: %d bytes", len(d))
	}
}

// A redirect is never followed: the second server, which the first one
// redirects to, receives no request at all.
func TestRedirectIsNeverFollowed(t *testing.T) {
	var second atomic.Int64
	var secondHeaders atomic.Value
	other := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		second.Add(1)
		secondHeaders.Store(fmt.Sprint(r.Header))
		writeJSON(w, []any{})
	}))
	t.Cleanup(other.Close)
	for _, status := range []int{http.StatusMovedPermanently, http.StatusFound, http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		c := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, other.URL+"/user/repos", status)
		}))
		_, _, err := c.ListRepositories(t.Context(), plantedToken)
		e := asError(t, err)
		if e.Kind != KindUnavailable || e.Status != status {
			t.Fatalf("status %d: %+v", status, e)
		}
	}
	if second.Load() != 0 {
		t.Fatalf("the redirect target got %d requests, headers %v", second.Load(), secondHeaders.Load())
	}
}

func asError(t *testing.T, err error) *Error {
	t.Helper()
	e, ok := errors.AsType[*Error](err)
	if !ok {
		t.Fatalf("error %T %v, want *Error", err, err)
	}
	if strings.Contains(err.Error(), plantedToken) || strings.Contains(err.Error(), "Bearer") {
		t.Fatalf("the error shows the credential: %v", err)
	}
	return e
}

func TestStatuses(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		name   string
		status int
		header map[string]string
		kind   Kind
		wait   time.Duration // 0: not checked
	}{
		{"refused token", 401, nil, KindRejected, 0},
		{"forbidden without rate limit headers", 403, nil, KindRejected, 0},
		{"rate limit 429", 429, map[string]string{"Retry-After": "17"}, KindRateLimited, 17 * time.Second},
		{"rate limit 429 without a header", 429, nil, KindRateLimited, DefaultRetryAfter},
		{"403 with remaining 0 and a reset", 403, map[string]string{"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": strconv.FormatInt(now.Add(90*time.Second).Unix(), 10)}, KindRateLimited, 0},
		{"403 with Retry-After", 403, map[string]string{"Retry-After": "5"}, KindRateLimited, 5 * time.Second},
		{"retry after too long", 429, map[string]string{"Retry-After": "999999"}, KindRateLimited, MaxRetryAfter},
		{"retry after zero", 429, map[string]string{"Retry-After": "0"}, KindRateLimited, time.Second},
		{"retry after junk", 429, map[string]string{"Retry-After": "soon"}, KindRateLimited, DefaultRetryAfter},
		{"reset in the past", 403, map[string]string{"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": "1000"}, KindRateLimited, time.Second},
		{"server error", 500, nil, KindUnavailable, 0},
		{"bad gateway", 502, nil, KindUnavailable, 0},
		{"not found", 404, nil, KindUnavailable, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				for k, v := range tc.header {
					w.Header().Set(k, v)
				}
				w.WriteHeader(tc.status)
				// A body that quotes the credential must not reach the error.
				fmt.Fprintf(w, `{"message":"bad credentials %s"}`, plantedToken)
			}))
			_, _, err := c.ListRepositories(t.Context(), plantedToken)
			e := asError(t, err)
			if e.Kind != tc.kind || e.Status != tc.status {
				t.Fatalf("error = %+v", e)
			}
			if tc.wait != 0 && e.RetryAfter != tc.wait {
				t.Fatalf("RetryAfter = %s, want %s", e.RetryAfter, tc.wait)
			}
			if tc.kind == KindRateLimited && (e.RetryAfter < time.Second || e.RetryAfter > MaxRetryAfter) {
				t.Fatalf("RetryAfter = %s", e.RetryAfter)
			}
			if tc.name == "403 with remaining 0 and a reset" && (e.RetryAfter < 80*time.Second || e.RetryAfter > 91*time.Second) {
				t.Fatalf("RetryAfter from the reset = %s", e.RetryAfter)
			}
		})
	}
}

func TestMalformedAnswers(t *testing.T) {
	for name, body := range map[string]string{
		"not json":       "<html>",
		"object":         `{"a":1}`,
		"invalid utf-8":  "[{\"id\":1,\"name\":\"a\xff\",\"full_name\":\"a/b\"}]",
		"truncated json": `[{"id":1,`,
	} {
		t.Run(name, func(t *testing.T) {
			c := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, body) }))
			_, _, err := c.ListRepositories(t.Context(), plantedToken)
			if e := asError(t, err); e.Kind != KindUnavailable || e.Status != 200 {
				t.Fatalf("error = %+v", e)
			}
		})
	}
}

// A body that never ends stops at the size limit, an answer that never comes
// at the time limit; neither waits for the other limit.
func TestEndlessAndSilentServers(t *testing.T) {
	done := make(chan struct{})
	t.Cleanup(func() { close(done) })
	t.Run("endless body", func(t *testing.T) {
		var sent atomic.Int64
		c := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Write([]byte("["))
			chunk := []byte(strings.Repeat(" ", 64<<10))
			for sent.Load() < 256<<20 {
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
		if e := asError(t, err); e.Kind != KindUnavailable {
			t.Fatalf("error = %+v", e)
		}
		if time.Since(start) > 4*time.Second {
			t.Fatalf("took %s, the size limit did not stop it", time.Since(start))
		}
	})
	t.Run("a server that never answers", func(t *testing.T) {
		c := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-r.Context().Done():
			case <-done:
			}
		}))
		c.requestTimeout = 100 * time.Millisecond
		start := time.Now()
		_, _, err := c.ListRepositories(t.Context(), plantedToken)
		if e := asError(t, err); e.Kind != KindUnavailable || e.Status != 0 {
			t.Fatalf("error = %+v", e)
		}
		if time.Since(start) > 3*time.Second {
			t.Fatalf("took %s", time.Since(start))
		}
	})
	t.Run("a body that stalls", func(t *testing.T) {
		c := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Write([]byte("["))
			w.(http.Flusher).Flush()
			select {
			case <-r.Context().Done():
			case <-done:
			}
		}))
		c.requestTimeout = 100 * time.Millisecond
		_, _, err := c.ListRepositories(t.Context(), plantedToken)
		if e := asError(t, err); e.Kind != KindUnavailable {
			t.Fatalf("error = %+v", e)
		}
	})
	t.Run("the whole listing has its own limit", func(t *testing.T) {
		c := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(60 * time.Millisecond)
			page, _ := strconv.Atoi(r.URL.Query().Get("page"))
			var entries []map[string]any
			for i := range PageSize {
				id := int64((page-1)*PageSize + i + 1)
				entries = append(entries, entry(id, fmt.Sprintf("acme/r%d", id)))
			}
			writeJSON(w, entries)
		}))
		c.listTimeout = 200 * time.Millisecond
		_, _, err := c.ListRepositories(t.Context(), plantedToken)
		if e := asError(t, err); e.Kind != KindUnavailable {
			t.Fatalf("error = %+v", e)
		}
	})
}

func TestCallerCancellationIsNotAGitHubError(t *testing.T) {
	c := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	c.requestTimeout = 5 * time.Second
	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(50*time.Millisecond, cancel)
	_, _, err := c.ListRepositories(ctx, plantedToken)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want the caller's cancellation", err)
	}
}

func TestUnreachableServer(t *testing.T) {
	srv := httptest.NewTLSServer(http.NotFoundHandler())
	c := NewForTest(t, srv.URL, srv.Client())
	srv.Close() // nothing listens any more
	_, _, err := c.ListRepositories(t.Context(), plantedToken)
	if e := asError(t, err); e.Kind != KindUnavailable || e.Status != 0 {
		t.Fatalf("error = %+v", e)
	}
}

func TestErrorTextIsFixed(t *testing.T) {
	for _, e := range []*Error{
		{Kind: KindRejected, Status: 401}, {Kind: KindRateLimited, Status: 429, RetryAfter: time.Second}, {Kind: KindUnavailable},
	} {
		if strings.Contains(e.Error(), "token") && e.Kind != KindRejected {
			t.Fatalf("%v", e)
		}
		if e.Error() == "" {
			t.Fatal("empty error text")
		}
	}
}

func TestRetryAfterIgnoresTheClockOnlyWhenGiven(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	h := http.Header{}
	h.Set("X-RateLimit-Reset", strconv.FormatInt(now.Add(30*time.Second).Unix(), 10))
	if got := retryAfter(h, now); got != 30*time.Second {
		t.Fatalf("reset: %s", got)
	}
	if got := retryAfter(http.Header{}, now); got != DefaultRetryAfter {
		t.Fatalf("none: %s", got)
	}
}
