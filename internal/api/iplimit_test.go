package api_test

import (
	"bytes"
	"encoding/json/v2"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/quota"
)

// ipLimitFakeClock is an injectable clock for the limiter.
type ipLimitFakeClock struct{ now time.Time }

func (c *ipLimitFakeClock) Now() time.Time          { return c.now }
func (c *ipLimitFakeClock) Advance(d time.Duration) { c.now = c.now.Add(d) }

func ipLimitNew(t *testing.T, limit, tracked int, clock *ipLimitFakeClock, logs *bytes.Buffer, trusted []netip.Prefix) *api.IPLimiter {
	t.Helper()
	opts := api.IPLimiterOptions{Limit: limit, Tracked: tracked, TrustedProxies: trusted}
	if clock != nil {
		opts.Now = clock.Now
	}
	if logs != nil {
		opts.Logger = slog.New(slog.NewTextHandler(logs, nil))
	}
	l, err := api.NewIPLimiter(opts)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

// ipLimitRequest builds one request to a limited path from remote.
func ipLimitRequest(remote string) *http.Request {
	r := httptest.NewRequest(http.MethodGet, "/api/v1/me", nil)
	r.RemoteAddr = remote
	return r
}

// ipLimitServe pushes one request through the limiter to a stub 200 handler.
func ipLimitServe(l *api.IPLimiter, next http.HandlerFunc, r *http.Request) *httptest.ResponseRecorder {
	if next == nil {
		next = func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }
	}
	recorder := httptest.NewRecorder()
	l.Wrap(next).ServeHTTP(recorder, r)
	return recorder
}

func TestIPLimitWindow(t *testing.T) {
	clock := &ipLimitFakeClock{now: time.Unix(1765500000, 0)}
	l := ipLimitNew(t, 3, 100, clock, nil, nil)
	for i := range 3 {
		rec := ipLimitServe(l, nil, ipLimitRequest("203.0.113.5:1"))
		if rec.Code != http.StatusOK {
			t.Fatalf("request %d: status %d", i+1, rec.Code)
		}
		want := fmt.Sprintf(`"ip";r=%d;t=`, 2-i)
		if got := rec.Header().Get(quota.HeaderLimit); !strings.HasPrefix(got, want) {
			t.Errorf("request %d: %s = %q, want prefix %q", i+1, quota.HeaderLimit, got, want)
		}
		if got := rec.Header().Get(quota.HeaderPolicy); got != `"ip";q=3;w=60` {
			t.Errorf("request %d: %s = %q", i+1, quota.HeaderPolicy, got)
		}
	}
	// 4th request over the limit: 429 IP_RATE_LIMIT_EXCEEDED + Retry-After.
	blocked := ipLimitServe(l, nil, ipLimitRequest("203.0.113.5:1"))
	if blocked.Code != http.StatusTooManyRequests {
		t.Fatalf("4th request: status %d, want 429", blocked.Code)
	}
	var body struct {
		Code  string `json:"code"`
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(blocked.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Code != apierr.CodeIPRateLimitExceeded || body.Error.Code != apierr.CodeIPRateLimitExceeded {
		t.Errorf("code = %q/%q, want %s", body.Code, body.Error.Code, apierr.CodeIPRateLimitExceeded)
	}
	if got := blocked.Header().Get("Retry-After"); got == "" || got == "0" {
		t.Errorf("Retry-After = %q, want a positive value", got)
	}
	if got := blocked.Header().Get(quota.HeaderPolicy); got != `"ip";q=3;w=60` {
		t.Errorf("429 %s = %q", quota.HeaderPolicy, got)
	}
	if got := blocked.Header().Get(quota.HeaderLimit); !strings.HasPrefix(got, `"ip";r=0;t=`) {
		t.Errorf("429 %s = %q", quota.HeaderLimit, got)
	}
	// A refused request is not counted; the window frees after it slides —
	// at 1-second granularity: still full at t+59, free at t+60.
	clock.Advance(59 * time.Second)
	if got := ipLimitServe(l, nil, ipLimitRequest("203.0.113.5:1")); got.Code != http.StatusTooManyRequests {
		t.Errorf("at window-1s: status %d, want 429", got.Code)
	}
	clock.Advance(time.Second)
	if got := ipLimitServe(l, nil, ipLimitRequest("203.0.113.5:1")); got.Code != http.StatusOK {
		t.Errorf("after window slide: status %d, want 200", got.Code)
	}
}

func TestIPLimitPathGate(t *testing.T) {
	l := ipLimitNew(t, 2, 100, nil, nil, nil)
	for _, tc := range []struct {
		path    string
		limited bool
	}{
		{"/api/v1/me", true},
		{"/api/v1/sandboxes", true},
		{"/api/bbraft/info", true},
		{"/api/bbraft/sandboxes/x/ports", true},
		{"/healthz", false},
		{"/", false},
		{"/api/other", false},
	} {
		var rec *httptest.ResponseRecorder
		for range 3 {
			r := httptest.NewRequest(http.MethodGet, tc.path, nil)
			r.RemoteAddr = "203.0.113.6:1"
			rec = ipLimitServe(l, nil, r)
		}
		if tc.limited {
			if rec.Code != http.StatusTooManyRequests {
				t.Errorf("%s: 3rd request status %d, want 429", tc.path, rec.Code)
			}
		} else {
			if rec.Code != http.StatusOK {
				t.Errorf("%s: 3rd request status %d, want 200 (unlimited)", tc.path, rec.Code)
			}
			if rec.Header().Get(quota.HeaderPolicy) != "" {
				t.Errorf("%s: unlimited path must not carry %s", tc.path, quota.HeaderPolicy)
			}
		}
	}
}

func TestIPLimitDisabled(t *testing.T) {
	l := ipLimitNew(t, 0, 100, nil, nil, nil)
	for i := range 10 {
		rec := ipLimitServe(l, nil, ipLimitRequest("203.0.113.5:1"))
		if rec.Code != http.StatusOK {
			t.Fatalf("disabled limiter request %d: status %d", i+1, rec.Code)
		}
		if rec.Header().Get(quota.HeaderPolicy) != "" || rec.Header().Get(quota.HeaderLimit) != "" {
			t.Fatalf("disabled limiter emitted rate limit headers")
		}
	}
}

func TestIPLimitUnauthenticatedCounts(t *testing.T) {
	// The limiter runs before authentication: a flood of bad tokens still
	// consumes the address's window.
	l := ipLimitNew(t, 3, 100, nil, nil, nil)
	unauth := func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}
	var last *httptest.ResponseRecorder
	for range 3 {
		last = ipLimitServe(l, unauth, ipLimitRequest("203.0.113.5:1"))
	}
	if last.Code != http.StatusUnauthorized {
		t.Fatalf("3rd request: status %d, want 401", last.Code)
	}
	last = ipLimitServe(l, unauth, ipLimitRequest("203.0.113.5:1"))
	if last.Code != http.StatusTooManyRequests {
		t.Errorf("4th unauthenticated request: status %d, want 429", last.Code)
	}
}

func TestIPLimitEvictionAndCap(t *testing.T) {
	clock := &ipLimitFakeClock{now: time.Unix(1765500000, 0)}
	logs := &bytes.Buffer{}
	l := ipLimitNew(t, 5, 2, clock, logs, nil)

	// Fill the table with two active addresses.
	for _, remote := range []string{"203.0.113.1:1", "203.0.113.2:1"} {
		ipLimitServe(l, nil, ipLimitRequest(remote))
	}

	// Both go idle past the window: a new address evicts the oldest idle
	// entry and is tracked — its second request shows r=3, not a repeat r=4.
	clock.Advance(61 * time.Second)
	for i, want := range []string{`"ip";r=4`, `"ip";r=3`} {
		rec := ipLimitServe(l, nil, ipLimitRequest("203.0.113.3:1"))
		if got := rec.Header().Get(quota.HeaderLimit); !strings.HasPrefix(got, want) {
			t.Fatalf("after idle eviction, request %d: %s = %q, want prefix %q", i+1, quota.HeaderLimit, got, want)
		}
	}

	// Fill the table with two busy addresses (113.3 now at 4 hits; 113.4's
	// admission evicts the still-empty 113.2 entry). A third new address
	// finds no idle entry at the cap and shares the overflow entry: its
	// requests count against one budget (r=4, then r=3), not a fresh one each.
	ipLimitServe(l, nil, ipLimitRequest("203.0.113.3:1"))
	ipLimitServe(l, nil, ipLimitRequest("203.0.113.3:1"))
	ipLimitServe(l, nil, ipLimitRequest("203.0.113.4:1"))
	for i, want := range []string{`"ip";r=4`, `"ip";r=3`} {
		rec := ipLimitServe(l, nil, ipLimitRequest("203.0.113.9:1"))
		if got := rec.Header().Get(quota.HeaderLimit); !strings.HasPrefix(got, want) {
			t.Fatalf("overflow admit %d: %s = %q, want prefix %q", i+1, quota.HeaderLimit, got, want)
		}
		if rec.Code != http.StatusOK {
			t.Fatalf("overflow admit %d: status %d, want 200", i+1, rec.Code)
		}
	}
	// The overflow is logged at most once a minute.
	if n := strings.Count(logs.String(), "sharing the overflow limit"); n != 1 {
		t.Errorf("overflow log lines = %d, want 1", n)
	}
}

// TestIPLimitOverflowShared: addresses that find the table full and busy
// share one overflow budget, so a spray of addresses is limited as a group,
// while the tracked addresses keep their own budgets.
func TestIPLimitOverflowShared(t *testing.T) {
	clock := &ipLimitFakeClock{now: time.Unix(1765500000, 0)}
	logs := &bytes.Buffer{}
	l := ipLimitNew(t, 3, 2, clock, logs, nil)
	status := func(remote string) *httptest.ResponseRecorder {
		return ipLimitServe(l, nil, ipLimitRequest(remote))
	}

	// Two busy tracked addresses fill the table.
	status("203.0.113.1:1")
	status("203.0.113.2:1")

	// Three other addresses draw on one overflow budget of three.
	for i, remote := range []string{"203.0.113.3:1", "203.0.113.4:1", "203.0.113.5:1"} {
		rec := status(remote)
		if rec.Code != http.StatusOK {
			t.Fatalf("overflow request %d: status %d, want 200", i+1, rec.Code)
		}
		want := fmt.Sprintf(`"ip";r=%d;t=`, 2-i)
		if got := rec.Header().Get(quota.HeaderLimit); !strings.HasPrefix(got, want) {
			t.Fatalf("overflow request %d: %s = %q, want prefix %q", i+1, quota.HeaderLimit, got, want)
		}
	}
	for _, remote := range []string{"203.0.113.6:1", "203.0.113.3:1"} {
		rec := status(remote)
		if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("4th overflow request from %s: status %d, want 429", remote, rec.Code)
		}
		if got := rec.Header().Get(quota.HeaderLimit); !strings.HasPrefix(got, `"ip";r=0;t=`) {
			t.Errorf("429 %s = %q", quota.HeaderLimit, got)
		}
		if got := rec.Header().Get("Retry-After"); got == "" || got == "0" {
			t.Errorf("429 Retry-After = %q, want a positive value", got)
		}
		if !strings.Contains(rec.Body.String(), apierr.CodeIPRateLimitExceeded) {
			t.Errorf("429 body = %s, want %s", rec.Body.String(), apierr.CodeIPRateLimitExceeded)
		}
	}
	if n := strings.Count(logs.String(), "sharing the overflow limit"); n != 1 {
		t.Errorf("overflow log lines = %d, want 1", n)
	}

	// The tracked addresses are untouched: each has two left of its three.
	for _, remote := range []string{"203.0.113.1:1", "203.0.113.2:1"} {
		for i, want := range []string{`"ip";r=1`, `"ip";r=0`} {
			rec := status(remote)
			if rec.Code != http.StatusOK {
				t.Fatalf("%s request %d: status %d, want 200", remote, i+2, rec.Code)
			}
			if got := rec.Header().Get(quota.HeaderLimit); !strings.HasPrefix(got, want) {
				t.Fatalf("%s request %d: %s = %q, want prefix %q", remote, i+2, quota.HeaderLimit, got, want)
			}
		}
		if rec := status(remote); rec.Code != http.StatusTooManyRequests {
			t.Fatalf("%s 4th request: status %d, want 429", remote, rec.Code)
		}
	}

	// The overflow window slides like any other: still full at +59 s, free at
	// +60 s.
	clock.Advance(59 * time.Second)
	if rec := status("203.0.113.7:1"); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("overflow at window-1s: status %d, want 429", rec.Code)
	}
	clock.Advance(time.Second)
	// The tracked entries are idle now, so a new address would evict one
	// rather than overflow; fill the table again with two busy addresses.
	status("203.0.113.1:1")
	status("203.0.113.2:1")
	if rec := status("203.0.113.8:1"); rec.Code != http.StatusOK {
		t.Fatalf("overflow after the window: status %d, want 200", rec.Code)
	}
}

func TestIPLimitRace(t *testing.T) {
	l := ipLimitNew(t, 50, 100, nil, nil, nil)
	var wg sync.WaitGroup
	var mu sync.Mutex
	ok, limited := 0, 0
	for range 200 {
		wg.Go(func() {
			rec := ipLimitServe(l, nil, ipLimitRequest("203.0.113.5:1"))
			mu.Lock()
			defer mu.Unlock()
			if rec.Code == http.StatusOK {
				ok++
			} else if rec.Code == http.StatusTooManyRequests {
				limited++
			}
		})
	}
	wg.Wait()
	if ok != 50 {
		t.Errorf("admitted = %d, want exactly 50", ok)
	}
	if ok+limited != 200 {
		t.Errorf("ok %d + limited %d = %d, want 200", ok, limited, ok+limited)
	}
}

func TestIPLimitMergedHeadersCompat(t *testing.T) {
	// The ip policy and the start policies must share one header value on
	// create: "ip" first, then the account's start windows.
	validators := coreCompatValidators(t)
	l := ipLimitNew(t, 3, 100, nil, nil, nil)
	handlers := coreCompatHandlers(t, &coreCompatStore{},
		coreCompatAdmission{result: api.AdmissionResult{Sandbox: coreCompatSandbox()}})
	handlers = quotaCompatLimits(t, quotaCompatReader{usage: quotaCompatLimited()}).StartLimitHeaders(handlers)
	recorder := coreCompatServe(l.Wrap(handlers.CreateSandbox).ServeHTTP,
		coreCompatRequest(http.MethodPost, api.PathSandboxes, `{}`, coreCompatOwner))
	coreCompatAssert(t, validators, "create", http.StatusAccepted, recorder)
	wantPolicy := `"ip";q=3;w=60, "starts-minute";q=3;w=60, "starts-day";q=40;w=86400`
	wantLimit := `"ip";r=2;t=60, "starts-minute";r=1;t=60`
	if got := recorder.Header().Get(quota.HeaderPolicy); got != wantPolicy {
		t.Errorf("%s = %q, want %q", quota.HeaderPolicy, got, wantPolicy)
	}
	if got := recorder.Header().Get(quota.HeaderLimit); got != wantLimit {
		t.Errorf("%s = %q, want %q", quota.HeaderLimit, got, wantLimit)
	}
}

func TestIPLimit429Compat(t *testing.T) {
	// The middleware's 429 lands on every /api/v1 operation, including ones
	// whose response table never documents 429: the every-operation
	// exception table must validate it.
	validators := coreCompatValidators(t)
	if !validators[0].HasOperation(http.MethodGet, api.PathSandboxes) {
		t.Fatalf("api/bbraft-v1.yaml missing GET %s", api.PathSandboxes)
	}
	l := ipLimitNew(t, 2, 100, nil, nil, nil)
	var rec *httptest.ResponseRecorder
	for range 3 {
		r := httptest.NewRequest(http.MethodGet, api.PathSandboxes, nil)
		r.RemoteAddr = "203.0.113.5:1"
		rec = ipLimitServe(l, nil, r)
	}
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("3rd request: status %d, want 429", rec.Code)
	}
	coreCompatAssert(t, validators, "sandboxes", http.StatusTooManyRequests, rec)
}

func TestIPLimitTrustedProxySharedBucket(t *testing.T) {
	trusted := []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")}
	l := ipLimitNew(t, 2, 100, nil, nil, trusted)
	// Different real peers, but each is trusted and forwards the same client:
	// they share one window.
	for i, remote := range []string{"10.0.0.1:1", "10.0.0.2:1", "10.0.0.3:1"} {
		r := ipLimitRequest(remote)
		r.Header.Set("X-Forwarded-For", "203.0.113.9")
		rec := ipLimitServe(l, nil, r)
		if i < 2 && rec.Code != http.StatusOK {
			t.Fatalf("request %d: status %d", i+1, rec.Code)
		}
		if i == 2 && rec.Code != http.StatusTooManyRequests {
			t.Errorf("3rd proxied request: status %d, want 429", rec.Code)
		}
	}
}
