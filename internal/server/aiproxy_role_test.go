package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/aiproxy"
	"github.com/nathabonfim59/bamboo-raft/internal/aiusage"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// aiproxyRoleUsageStore records what the usage buffer writes.
type aiproxyRoleUsageStore struct {
	mu   sync.Mutex
	adds []db.AIUsageAdd
}

func (s *aiproxyRoleUsageStore) AddAIUsage(_ context.Context, adds []db.AIUsageAdd) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.adds = append(s.adds, adds...)
	return nil
}

func (s *aiproxyRoleUsageStore) DeleteAIUsageBefore(context.Context, time.Time) (int64, error) {
	return 0, nil
}

// TestAIProxyUsageSink: every field the proxy reports reaches the usage row,
// a count the provider did not report adds nothing, and an error counts.
func TestAIProxyUsageSink(t *testing.T) {
	store := &aiproxyRoleUsageStore{}
	buffer, err := aiusage.New(aiusage.Options{Store: store})
	if err != nil {
		t.Fatal(err)
	}
	owner, payer, profile := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	sink := aiUsageSink{buffer: buffer}
	sink.Record(aiproxy.Usage{
		SandboxID: "bx_aaaaaaaa", Owner: owner, Profile: profile, ProfileOwner: payer,
		Credential: "anthropic-api-key", Model: "m",
		Input: new(int64(3)), Output: new(int64(5)), CacheRead: new(int64(7)), CacheWrite: new(int64(11)),
	})
	sink.Record(aiproxy.Usage{
		SandboxID: "bx_aaaaaaaa", Owner: owner, Profile: profile, ProfileOwner: payer,
		Credential: "anthropic-api-key", Model: "m", Error: true,
	})
	if err := buffer.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(store.adds) != 1 {
		t.Fatalf("%d rows written, want 1: %+v", len(store.adds), store.adds)
	}
	got := store.adds[0]
	wantKey := db.AIUsageKey{
		Day: got.Day, SandboxID: "bx_aaaaaaaa", Owner: owner, WalletOwner: payer,
		Profile: profile, Credential: "anthropic-api-key", Model: "m",
	}
	if got.AIUsageKey != wantKey {
		t.Errorf("key = %+v, want %+v", got.AIUsageKey, wantKey)
	}
	want := db.AIUsageCounters{Requests: 2, Errors: 1, InputTokens: 3, OutputTokens: 5, CacheReadTokens: 7, CacheWriteTokens: 11}
	if got.AIUsageCounters != want {
		t.Errorf("counts = %+v, want %+v", got.AIUsageCounters, want)
	}
}

// TestAIProxyHealth: GET /healthz answers "ok" alone without test origins; with
// them it adds the warning line naming the prefixes (not the URLs) for as long
// as they are set; every other path reaches the proxy.
func TestAIProxyHealth(t *testing.T) {
	var reached []string
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reached = append(reached, r.URL.Path)
		w.WriteHeader(http.StatusTeapot)
	})
	get := func(h http.Handler, method, path string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), method, path, nil))
		return rec
	}

	plain := aiProxyHandler(next, nil)
	if rec := get(plain, http.MethodGet, HealthPath); rec.Code != http.StatusOK || rec.Body.String() != "ok\n" {
		t.Fatalf("without the flag: %d %q", rec.Code, rec.Body)
	}
	tests := aiProxyHandler(next, map[string]string{"openai": "http://127.0.0.1:18090", "deepseek": "http://127.0.0.1:18090"})
	rec := get(tests, http.MethodGet, HealthPath)
	want := "ok\nwarning: -aiproxy.test-origins is set (tests only): deepseek,openai\n"
	if rec.Code != http.StatusOK || rec.Body.String() != want {
		t.Fatalf("with the flag: %d %q, want %q", rec.Code, rec.Body, want)
	}
	if strings.Contains(rec.Body.String(), "127.0.0.1") {
		t.Fatal("the health answer names an address")
	}
	if rec := get(tests, http.MethodHead, HealthPath); rec.Code != http.StatusOK || rec.Body.Len() != 0 {
		t.Fatalf("HEAD: %d %q", rec.Code, rec.Body)
	}
	if len(reached) != 0 {
		t.Fatalf("health reached the proxy: %v", reached)
	}
	for _, path := range []string{"/openai/v1/models", "/healthz/x", "/custom/X/healthz"} {
		if rec := get(tests, http.MethodGet, path); rec.Code != http.StatusTeapot {
			t.Errorf("%s: %d, want the proxy's answer", path, rec.Code)
		}
	}
	if rec := get(tests, http.MethodPost, HealthPath); rec.Code != http.StatusTeapot {
		t.Errorf("POST %s: %d, want the proxy's answer", HealthPath, rec.Code)
	}
}

// TestAIProxyTestOriginList: the log line names prefix and host:port only.
func TestAIProxyTestOriginList(t *testing.T) {
	got := strings.Join(aiProxyTestOriginList(map[string]string{"openai": "http://127.0.0.1:18090", "anthropic": "https://[::1]:2"}), " ")
	if got != "anthropic=[::1]:2 openai=127.0.0.1:18090" {
		t.Fatalf("list = %q", got)
	}
}
