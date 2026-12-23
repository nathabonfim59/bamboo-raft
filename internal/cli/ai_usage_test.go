package cli

// bbraft ai proxy, usage, block and unblock against a fake of the routes. The
// fake records every request. Helpers carry the aiUse prefix.

import (
	"encoding/json/v2"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// aiUseFake serves the five routes.
type aiUseFake struct {
	mu      sync.Mutex
	reqs    []aiCLIRequest
	query   []string
	enabled bool
	url     string
	// empty makes the usage answers hold no usage.
	empty bool
}

func (f *aiUseFake) write(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	raw, _ := json.Marshal(v)
	_, _ = w.Write(raw)
}

func (f *aiUseFake) proxy(typ string) api.AIProxyResponse {
	r := api.AIProxyResponse{SuccessBase: api.SuccessBase{OK: true, Type: typ}, Success: true, AccountID: "acct_1", Enabled: f.enabled, ProxyURL: f.url}
	if f.enabled {
		r.EnabledAt = new(cliTestTime)
	}
	return r
}

func (f *aiUseFake) serve(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reqs = append(f.reqs, aiCLIRequest{Method: r.Method, Path: r.URL.EscapedPath(), Body: string(body)})
	f.query = append(f.query, r.URL.RawQuery)
	totals := api.AIUsageTotals{Requests: 5, Errors: 1, InputTokens: 100, OutputTokens: 200, CacheReadTokens: 300, CacheWriteTokens: 400}
	rows := []api.AIUsageRowWire{{Day: "2026-12-18", Credential: "anthropic-api-key", Model: "claude-x", AIUsageTotals: totals}}
	if f.empty {
		rows, totals = []api.AIUsageRowWire{}, api.AIUsageTotals{}
	}
	switch {
	case r.URL.Path == api.PathAIProxy && r.Method == http.MethodGet:
		f.write(w, 200, f.proxy(api.TypeAIProxyInfo))
	case r.URL.Path == api.PathAIProxy && r.Method == http.MethodPut:
		var req struct{ Enabled bool }
		_ = json.Unmarshal(body, &req, json.MatchCaseInsensitiveNames(true))
		f.enabled = req.Enabled
		f.write(w, 200, f.proxy(api.TypeAIProxyUpdated))
	case r.URL.Path == api.PathAIUsage:
		if r.URL.Query().Get("profile") == "nope" {
			f.write(w, 404, cliTestErrorEnvelope(404, "credential_profile_not_found", "credential profile not found"))
			return
		}
		sandboxes := []api.SandboxAIUsageWire{}
		if !f.empty {
			sandboxes = []api.SandboxAIUsageWire{
				{SandboxID: new("bx_23456789"), Name: new("work"), Blocked: true, Usage: rows, Totals: totals},
				{Usage: rows, Totals: totals},
			}
		}
		resp := api.AccountAIUsageResponse{
			SuccessBase: api.SuccessBase{OK: true, Type: api.TypeAIUsage},
			AccountID:   new("acct_1"), Since: "2026-11-19", Sandboxes: sandboxes, Usage: rows, Totals: totals,
		}
		f.write(w, 200, resp)
	case strings.HasSuffix(r.URL.Path, "/ai-usage"):
		if !strings.Contains(r.URL.Path, "bx_23456789") {
			f.write(w, 404, cliTestErrorEnvelope(404, "not_found", "not found"))
			return
		}
		f.write(w, 200, api.SandboxAIUsageResponse{
			SuccessBase: api.SuccessBase{OK: true, Type: api.TypeSandboxAIUsage},
			SandboxID:   "bx_23456789", Blocked: true, Proxied: true, Since: "2026-12-12", Usage: rows, Totals: totals,
		})
	case strings.HasSuffix(r.URL.Path, "/ai-access"):
		if !strings.Contains(r.URL.Path, "bx_23456789") {
			f.write(w, 404, cliTestErrorEnvelope(404, "not_found", "not found"))
			return
		}
		var req struct{ Blocked bool }
		_ = json.Unmarshal(body, &req, json.MatchCaseInsensitiveNames(true))
		f.write(w, 200, api.SandboxAIAccessResponse{
			SuccessBase: api.SuccessBase{OK: true, Type: api.TypeSandboxAIAccessDone},
			Success:     true, SandboxID: "bx_23456789", Blocked: req.Blocked,
		})
	default:
		f.write(w, 404, cliTestErrorEnvelope(404, "not_found", "no such route"))
	}
}

func aiUseEnv(t *testing.T, f *aiUseFake, tty bool) *cliTestEnv {
	t.Helper()
	return cliTestNew(t, f.serve, func(o *Options) {
		o.IsTTY = func(io.Writer) bool { return tty }
	})
}

func (f *aiUseFake) last(t *testing.T) (aiCLIRequest, string) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.reqs) == 0 {
		t.Fatal("the fake saw no request")
	}
	return f.reqs[len(f.reqs)-1], f.query[len(f.query)-1]
}

func (f *aiUseFake) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.reqs)
}

func TestAIProxyCommand(t *testing.T) {
	t.Run("show", func(t *testing.T) {
		f := &aiUseFake{url: "http://192.0.2.1:7710"}
		e := aiUseEnv(t, f, true)
		aiWantStatus(t, e, aiRun(t, e, "ai", "proxy"), 0)
		aiWantOut(t, e, "AI credentials proxy: off", "$0 per day", "http://192.0.2.1:7710")
		if r, _ := f.last(t); r.Method != http.MethodGet || r.Path != api.PathAIProxy {
			t.Fatalf("request %+v", r)
		}
	})
	t.Run("on and off", func(t *testing.T) {
		f := &aiUseFake{}
		e := aiUseEnv(t, f, true)
		aiWantStatus(t, e, aiRun(t, e, "ai", "proxy", "on"), 0)
		aiWantOut(t, e, "AI credentials proxy: on since 2026-11-08 12:00:00 UTC", "proxy mode is off", "next start")
		if r, _ := f.last(t); r.Method != http.MethodPut || aiBody(t, r)["enabled"] != true {
			t.Fatalf("request %+v", r)
		}
		e = aiUseEnv(t, f, true)
		aiWantStatus(t, e, aiRun(t, e, "ai", "proxy", "off"), 0)
		aiWantOut(t, e, "AI credentials proxy: off")
		if r, _ := f.last(t); aiBody(t, r)["enabled"] != false {
			t.Fatalf("request %+v", r)
		}
	})
	t.Run("json", func(t *testing.T) {
		f := &aiUseFake{enabled: true, url: "http://192.0.2.1:7710"}
		e := aiUseEnv(t, f, false)
		aiWantStatus(t, e, aiRun(t, e, "ai", "proxy"), 0)
		var got api.AIProxyResponse
		if err := json.Unmarshal(e.stdout.Bytes(), &got); err != nil || got.Type != api.TypeAIProxyInfo || !got.Enabled || got.ProxyURL == "" {
			t.Fatalf("stdout %q: %v", e.stdout.String(), err)
		}
	})
	t.Run("not on or off", func(t *testing.T) {
		f := &aiUseFake{}
		e := aiUseEnv(t, f, true)
		aiWantStatus(t, e, aiRun(t, e, "ai", "proxy", "maybe"), 2)
		aiWantOut(t, e, "not on or off")
		if f.count() != 0 {
			t.Fatal("a request was made")
		}
	})
}

func TestAIUsageCommand(t *testing.T) {
	t.Run("account table", func(t *testing.T) {
		f := &aiUseFake{}
		e := aiUseEnv(t, f, true)
		aiWantStatus(t, e, aiRun(t, e, "ai", "usage"), 0)
		aiWantOut(t, e, "SANDBOX", "CACHE READ", "bx_23456789", "work", "(deleted)", "TOTAL", "yes", "since 2026-11-19")
		if r, q := f.last(t); r.Method != http.MethodGet || r.Path != api.PathAIUsage || q != "days=30" {
			t.Fatalf("request %+v ? %s", r, q)
		}
	})
	t.Run("days and profile", func(t *testing.T) {
		f := &aiUseFake{}
		e := aiUseEnv(t, f, true)
		aiWantStatus(t, e, aiRun(t, e, "ai", "usage", "--days", "7", "--profile", "work"), 0)
		if _, q := f.last(t); q != "days=7&profile=work" {
			t.Fatalf("query %q", q)
		}
	})
	t.Run("account json", func(t *testing.T) {
		f := &aiUseFake{}
		e := aiUseEnv(t, f, false)
		aiWantStatus(t, e, aiRun(t, e, "ai", "usage"), 0)
		var got api.AccountAIUsageResponse
		if err := json.Unmarshal(e.stdout.Bytes(), &got); err != nil || got.Type != api.TypeAIUsage || len(got.Sandboxes) != 2 || got.Sandboxes[1].SandboxID != nil {
			t.Fatalf("stdout %q: %v", e.stdout.String(), err)
		}
	})
	t.Run("one sandbox", func(t *testing.T) {
		f := &aiUseFake{}
		e := aiUseEnv(t, f, true)
		aiWantStatus(t, e, aiRun(t, e, "ai", "usage", "bx_23456789", "--days", "7"), 0)
		aiWantOut(t, e, "bx_23456789", "placeholders (proxied)", "blocked", "DAY", "claude-x", "2026-12-18", "TOTAL")
		if r, q := f.last(t); r.Path != "/api/v1/sandboxes/bx_23456789/ai-usage" || q != "days=7" {
			t.Fatalf("request %+v ? %s", r, q)
		}
	})
	t.Run("nothing to show", func(t *testing.T) {
		f := &aiUseFake{empty: true}
		e := aiUseEnv(t, f, true)
		aiWantStatus(t, e, aiRun(t, e, "ai", "usage"), 0)
		aiWantOut(t, e, "no proxied AI usage since 2026-11-19 (30 days)")
		e = aiUseEnv(t, f, true)
		aiWantStatus(t, e, aiRun(t, e, "ai", "usage", "bx_23456789"), 0)
		aiWantOut(t, e, "no proxied AI usage since 2026-12-12")
	})
	t.Run("an unknown profile and an unknown sandbox", func(t *testing.T) {
		f := &aiUseFake{}
		e := aiUseEnv(t, f, true)
		aiWantStatus(t, e, aiRun(t, e, "ai", "usage", "--profile", "nope"), 1)
		aiWantOut(t, e, "no such credential profile")
		e = aiUseEnv(t, f, true)
		aiWantStatus(t, e, aiRun(t, e, "ai", "usage", "bx_99999999"), 1)
		aiWantOut(t, e, "no such sandbox")
	})
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"days zero", []string{"ai", "usage", "--days", "0"}, "--days must be from 1 to 365"},
		{"days too long", []string{"ai", "usage", "--days", "366"}, "--days must be from 1 to 365"},
		{"a bad id", []string{"ai", "usage", "nope"}, "invalid sandbox id"},
		{"profile with an id", []string{"ai", "usage", "bx_23456789", "--profile", "work"}, "leave out the sandbox ID"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &aiUseFake{}
			e := aiUseEnv(t, f, true)
			aiWantStatus(t, e, aiRun(t, e, tc.args...), 2)
			aiWantOut(t, e, tc.want)
			if f.count() != 0 {
				t.Fatal("a request was made")
			}
		})
	}
}

func TestAIBlockCommands(t *testing.T) {
	for _, tc := range []struct {
		verb    string
		blocked bool
		want    string
	}{{"block", true, "blocked AI access of bx_23456789"}, {"unblock", false, "unblocked AI access of bx_23456789"}} {
		t.Run(tc.verb, func(t *testing.T) {
			f := &aiUseFake{}
			e := aiUseEnv(t, f, true)
			aiWantStatus(t, e, aiRun(t, e, "ai", tc.verb, "bx_23456789"), 0)
			aiWantOut(t, e, tc.want)
			r, _ := f.last(t)
			if r.Method != http.MethodPut || r.Path != "/api/v1/sandboxes/bx_23456789/ai-access" || aiBody(t, r)["blocked"] != tc.blocked {
				t.Fatalf("request %+v", r)
			}
			// JSON prints the API's answer.
			e = aiUseEnv(t, f, false)
			aiWantStatus(t, e, aiRun(t, e, "ai", tc.verb, "bx_23456789"), 0)
			var got api.SandboxAIAccessResponse
			if err := json.Unmarshal(e.stdout.Bytes(), &got); err != nil || got.Blocked != tc.blocked || got.Type != api.TypeSandboxAIAccessDone {
				t.Fatalf("stdout %q: %v", e.stdout.String(), err)
			}
			// An unknown sandbox, and an argument that is no id.
			e = aiUseEnv(t, f, true)
			aiWantStatus(t, e, aiRun(t, e, "ai", tc.verb, "bx_99999999"), 1)
			aiWantOut(t, e, "no such sandbox")
			before := f.count()
			e = aiUseEnv(t, f, true)
			aiWantStatus(t, e, aiRun(t, e, "ai", tc.verb, "work"), 2)
			aiWantStatus(t, e, aiRun(t, e, "ai", tc.verb), 2)
			if f.count() != before {
				t.Fatal("a bad id made a request")
			}
		})
	}
}
