package cli

import (
	"encoding/json/v2"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
)

const agentModelsCLIAnswer = `{"ok":true,"type":"provider.models","providers":[
 {"provider":"claude","aliases":["claude-code"],"defaultModel":"","models":[
   {"id":"claude-opus-5-5","name":"Claude Opus 5.5","reasoningEfforts":[],"fastMode":true,"ultrafastMode":false}]},
 {"provider":"codex","aliases":[],"defaultModel":"gpt-6.1-sol","models":[
   {"id":"gpt-6.1-sol","name":"GPT-6.1 Sol","reasoningEfforts":["low","high"],"fastMode":true,"ultrafastMode":true}]},
 {"provider":"kimi","aliases":["kimi-code"],"defaultModel":"","models":[]}]}`

func TestModelsCommand(t *testing.T) {
	handler := func(t *testing.T) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet || r.URL.Path != "/api/v1/provider-models" {
				t.Errorf("request = %s %s", r.Method, r.URL.Path)
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, agentModelsCLIAnswer)
		}
	}
	t.Run("table", func(t *testing.T) {
		env := cliTestNew(t, handler(t), eventsTestTTY)
		if status := env.run(t, "models"); status != 0 {
			t.Fatalf("status = %d, stderr = %s", status, env.stderr)
		}
		out := env.stdout.String()
		for _, want := range []string{"HARNESS", "claude-opus-5-5", "gpt-6.1-sol *", "low,high", "kimi"} {
			if !strings.Contains(out, want) {
				t.Errorf("output lacks %q:\n%s", want, out)
			}
		}
	})
	t.Run("provider alias", func(t *testing.T) {
		env := cliTestNew(t, handler(t), eventsTestTTY)
		if status := env.run(t, "models", "--provider", "claude-code"); status != 0 {
			t.Fatalf("status = %d, stderr = %s", status, env.stderr)
		}
		if out := env.stdout.String(); !strings.Contains(out, "claude-opus-5-5") || strings.Contains(out, "gpt-6.1-sol") {
			t.Errorf("output = %s", out)
		}
	})
	t.Run("unknown provider", func(t *testing.T) {
		env := cliTestNew(t, handler(t), eventsTestTTY)
		if status := env.run(t, "models", "--provider", "nobody"); status == 0 {
			t.Fatal("status 0 for an unknown harness")
		}
	})
	t.Run("json", func(t *testing.T) {
		env := cliTestNew(t, handler(t), eventsTestTTY)
		if status := env.run(t, "models", "--json"); status != 0 {
			t.Fatalf("status = %d, stderr = %s", status, env.stderr)
		}
		if lines := strings.Count(strings.TrimSpace(env.stdout.String()), "\n") + 1; lines != 3 {
			t.Errorf("json lines = %d, want one per harness", lines)
		}
	})
}

// TestAgentSettingsCommands: get, set on top of the stored setting, --reset and
// the usage errors. Each invocation gets its own App: cobra keeps the flag
// values of a command between two runs of the same one, which a real process
// never does.
func TestAgentSettingsCommands(t *testing.T) {
	stored := `{"ok":true,"type":"agent.settings","defaultProvider":"codex","defaultModel":"gpt-6.1-sol","fast":{"gpt-6.1-sol":true}}`
	var (
		mu   sync.Mutex
		puts []map[string]any
		gets int
	)
	// snapshot reads what the server saw so far.
	snapshot := func() ([]map[string]any, int) {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(puts), gets
	}
	handler := func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.URL.Path != "/api/bbraft/agent-settings" {
			t.Errorf("path = %s", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.Method {
		case http.MethodGet:
			gets++
			_, _ = io.WriteString(w, stored)
		case http.MethodPut:
			var body map[string]any
			raw, _ := io.ReadAll(r.Body)
			if err := json.Unmarshal(raw, &body); err != nil {
				t.Errorf("put body: %v", err)
			}
			puts = append(puts, body)
			_, _ = io.WriteString(w, `{"ok":true,"type":"agent.settings","defaultProvider":"pi","defaultModel":null,"fast":{}}`)
		default:
			t.Errorf("method = %s", r.Method)
		}
	}
	run := func(args ...string) (*cliTestEnv, int) {
		env := cliTestNew(t, handler, eventsTestTTY)
		return env, env.run(t, args...)
	}

	env, status := run("agents", "settings", "get")
	if status != 0 {
		t.Fatalf("get status = %d, stderr = %s", status, env.stderr)
	}
	if out := env.stdout.String(); !strings.Contains(out, "provider: codex") || !strings.Contains(out, "gpt-6.1-sol: fast") {
		t.Errorf("get output = %s", out)
	}
	env, status = run("agents", "settings", "get", "--json")
	if status != 0 || !strings.Contains(env.stdout.String(), `"defaultProvider":"codex"`) {
		t.Errorf("get --json = %d %s", status, env.stdout.String())
	}

	// set changes only what is named, on top of what is stored.
	if env, status = run("agents", "settings", "set", "--provider", "pi", "--no-fast", "other"); status != 0 {
		t.Fatalf("set status = %d, stderr = %s", status, env.stderr)
	}
	ps, _ := snapshot()
	if len(ps) != 1 || ps[0]["defaultProvider"] != "pi" || ps[0]["defaultModel"] != "gpt-6.1-sol" {
		t.Fatalf("put = %v", ps)
	}
	fast, _ := ps[0]["fast"].(map[string]any)
	if fast["gpt-6.1-sol"] != true || fast["other"] != false {
		t.Errorf("put fast = %v", fast)
	}

	// --reset starts from nothing: no read, and what it does not name is unset.
	_, before := snapshot()
	if env, status = run("agents", "settings", "set", "--reset", "--model", "m"); status != 0 {
		t.Fatalf("reset status = %d, stderr = %s", status, env.stderr)
	}
	ps, gs := snapshot()
	if gs != before {
		t.Error("--reset read the stored settings")
	}
	got := ps[len(ps)-1]
	if gotFast, _ := got["fast"].(map[string]any); got["defaultProvider"] != nil || got["defaultModel"] != "m" || len(gotFast) != 0 {
		t.Errorf("reset put = %v", got)
	}

	// An unset value is sent as an empty string, which the server reads as unset.
	if env, status = run("agents", "settings", "set", "--provider", ""); status != 0 {
		t.Fatalf("unset status = %d, stderr = %s", status, env.stderr)
	}
	ps, _ = snapshot()
	if got := ps[len(ps)-1]; got["defaultProvider"] != "" {
		t.Errorf("unset put = %v", got)
	}

	// Usage errors fail before any request.
	ps, gs = snapshot()
	requests := gs + len(ps)
	for _, args := range [][]string{
		{"agents", "settings", "set"},
		{"agents", "settings", "set", "--fast", "a", "--no-fast", "a"},
	} {
		if _, status = run(args...); status == 0 {
			t.Errorf("%v succeeded", args)
		}
	}
	ps, gs = snapshot()
	if gs+len(ps) != requests {
		t.Errorf("a usage error sent a request")
	}
}
