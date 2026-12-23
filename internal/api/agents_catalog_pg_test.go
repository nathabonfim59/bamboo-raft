package api

// Tests of the catalog side of the agent routes (agents_catalog.go): the speed
// rules of a prompt, GET /provider-models, GET and PUT /api/bbraft/agent-settings
// and GET /agents/activity, through the real handlers on a real store, every
// answer validated against its API document. They need a Postgres database
// (dbtest.Open skips without BBRAFT_TEST_DATABASE_URL).

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/agentcatalog"
	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// TestAgentAPISpeedRules: every outcome of fast and speed on a prompt.
func TestAgentAPISpeedRules(t *testing.T) {
	h := agentAPISetup(t, AgentOptions{})
	tests := []struct {
		name      string
		body      string
		status    int
		code      string
		wantSpeed string // of an accepted prompt; empty: null
		wantFast  bool
		inMessage string // a substring of the error message
	}{
		{"neither", `{"prompt":"p","provider":"codex","model":"gpt-6.1-sol"}`, 202, "", "", false, ""},
		{"null both", `{"prompt":"p","provider":"codex","model":"gpt-6.1-sol","fast":null,"speed":null}`, 202, "", "", false, ""},
		{"fast true", `{"prompt":"p","provider":"codex","model":"gpt-6.1-sol","fast":true}`, 202, "", "fast", true, ""},
		{"fast false", `{"prompt":"p","provider":"codex","model":"gpt-6.1-sol","fast":false}`, 202, "", "standard", false, ""},
		{"speed fast", `{"prompt":"p","provider":"codex","model":"gpt-6.1-sol","speed":"fast"}`, 202, "", "fast", true, ""},
		{"speed ultrafast", `{"prompt":"p","provider":"codex","model":"gpt-6.1-sol","speed":"ultrafast"}`, 202, "", "ultrafast", true, ""},
		{"fast true with ultrafast agree", `{"prompt":"p","provider":"codex","model":"gpt-6.1-sol","fast":true,"speed":"ultrafast"}`, 202, "", "ultrafast", true, ""},
		{"fast true with fast agree", `{"prompt":"p","provider":"codex","model":"gpt-6.1-sol","fast":true,"speed":"fast"}`, 202, "", "fast", true, ""},
		{"fast false with standard agree", `{"prompt":"p","provider":"codex","model":"gpt-6.1-sol","fast":false,"speed":"standard"}`, 202, "", "standard", false, ""},
		{"fast true with standard disagree", `{"prompt":"p","provider":"codex","model":"gpt-6.1-sol","fast":true,"speed":"standard"}`, 400, "invalid_speed", "", false, ""},
		{"fast false with fast disagree", `{"prompt":"p","provider":"codex","model":"gpt-6.1-sol","fast":false,"speed":"fast"}`, 400, "invalid_speed", "", false, ""},
		{"fast false with ultrafast disagree", `{"prompt":"p","provider":"codex","model":"gpt-6.1-sol","fast":false,"speed":"ultrafast"}`, 400, "invalid_speed", "", false, ""},
		{"unknown speed", `{"prompt":"p","provider":"codex","model":"gpt-6.1-sol","speed":"turbo"}`, 400, "invalid_speed", "", false, ""},
		{"fast on a model without it", `{"prompt":"p","provider":"codex","model":"gpt-5.6-terra","fast":true}`, 400, "fast_mode_not_supported", "", false, "gpt-6.1-sol"},
		{"speed fast on a model without it", `{"prompt":"p","provider":"codex","model":"gpt-5.6-terra","speed":"fast"}`, 400, "fast_mode_not_supported", "", false, ""},
		{"ultrafast on a model that has it", `{"prompt":"p","provider":"codex","model":"gpt-6.1-sol","speed":"ultrafast"}`, 202, "", "ultrafast", true, ""},
		{"ultrafast on a model without it", `{"prompt":"p","provider":"claude","model":"claude-opus-5-5","speed":"ultrafast"}`, 400, "ultrafast_not_supported", "", false, "no model of this harness"},
		{"ultrafast lists the models that have it", `{"prompt":"p","provider":"codex","model":"gpt-5.6-terra","speed":"ultrafast"}`, 400, "ultrafast_not_supported", "", false, "gpt-6.2-sol"},
		{"fast on an unknown model", `{"prompt":"p","provider":"codex","model":"no-such-model","fast":true}`, 400, "fast_mode_not_supported", "", false, ""},
		{"ultrafast on an unknown model", `{"prompt":"p","provider":"codex","model":"no-such-model","speed":"ultrafast"}`, 400, "ultrafast_not_supported", "", false, ""},
		{"fast on a model of another harness", `{"prompt":"p","provider":"claude","model":"gpt-6.1-sol","fast":true}`, 400, "fast_mode_not_supported", "", false, ""},
		{"fast with no model", `{"prompt":"p","provider":"codex","fast":true}`, 400, "fast_mode_not_supported", "", false, "name a model"},
		{"ultrafast with no model", `{"prompt":"p","provider":"codex","speed":"ultrafast"}`, 400, "ultrafast_not_supported", "", false, "defaultModel"},
		{"standard with no model", `{"prompt":"p","provider":"codex","speed":"standard"}`, 202, "", "standard", false, ""},
		{"unknown model, standard speed", `{"prompt":"p","provider":"codex","model":"no-such-model","fast":false}`, 202, "", "standard", false, ""},
		{"unknown model, nothing asked", `{"prompt":"p","provider":"codex","model":"no-such-model"}`, 202, "", "", false, ""},
		{"effort outside the list is forwarded", `{"prompt":"p","provider":"codex","model":"gpt-6.1-sol","reasoningEffort":"turbo"}`, 202, "", "", false, ""},
		{"claude opus fast", `{"prompt":"p","provider":"claude-code","model":"claude-opus-5-5","fast":true}`, 202, "", "fast", true, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := h.user(t, "prompt", http.MethodPost, h.path(PathSandboxPrompt), tt.body)
			if tt.status != http.StatusAccepted {
				body := coreAssertError(t, rec, tt.status, tt.code)
				if !strings.Contains(body.Message, tt.inMessage) {
					t.Fatalf("message %q does not contain %q", body.Message, tt.inMessage)
				}
				return
			}
			if rec.Code != http.StatusAccepted {
				t.Fatalf("prompt = %d %s", rec.Code, rec.Body.String())
			}
			res := corePGReadResponse[PromptResponse](t, rec.Body.Bytes())
			got := ""
			if res.Speed != nil {
				got = *res.Speed
			}
			if got != tt.wantSpeed || res.Fast != tt.wantFast {
				t.Fatalf("speed = %q fast = %v, want %q %v", got, res.Fast, tt.wantSpeed, tt.wantFast)
			}
			// The run shows the same speed, on the response and when read.
			runSpeed := func(run PromptRun) string {
				if run.Speed == nil {
					return ""
				}
				return *run.Speed
			}
			if runSpeed(res.PromptRun) != tt.wantSpeed {
				t.Fatalf("promptRun.speed = %q, want %q", runSpeed(res.PromptRun), tt.wantSpeed)
			}
			read := h.user(t, "promptRunStatus", http.MethodGet, strings.ReplaceAll(h.path(PathSandboxPromptRun), "{promptId}", res.PromptID), "")
			if r := corePGReadResponse[PromptRunResponse](t, read.Body.Bytes()); runSpeed(r.PromptRun) != tt.wantSpeed {
				t.Fatalf("read promptRun.speed = %q, want %q", runSpeed(r.PromptRun), tt.wantSpeed)
			}
		})
	}
}

// TestAgentAPISavedFast: the saved choice applies only when the request sends
// neither field, and only while the catalog gives the model a fast mode.
func TestAgentAPISavedFast(t *testing.T) {
	h := agentAPISetup(t, AgentOptions{})
	err := h.store.PutAgentSettings(t.Context(), db.AgentSettings{
		Owner: h.owner, Fast: map[string]bool{"gpt-6.1-sol": true, "gpt-5.6-terra": true, "claude-opus-5-5": false},
	})
	if err != nil {
		t.Fatal(err)
	}
	speed := func(body string) string {
		t.Helper()
		res := h.prompt(t, body)
		if res.Speed == nil {
			return ""
		}
		return *res.Speed
	}
	if got := speed(`{"prompt":"p","provider":"codex","model":"gpt-6.1-sol"}`); got != "fast" {
		t.Errorf("saved fast on a fast model = %q, want fast", got)
	}
	if got := speed(`{"prompt":"p","provider":"codex","model":"gpt-6.1-sol","fast":false}`); got != "standard" {
		t.Errorf("fast false over a saved true = %q, want standard", got)
	}
	if got := speed(`{"prompt":"p","provider":"codex","model":"gpt-6.1-sol","speed":"standard"}`); got != "standard" {
		t.Errorf("speed standard over a saved true = %q, want standard", got)
	}
	if got := speed(`{"prompt":"p","provider":"codex","model":"gpt-5.6-terra"}`); got != "" {
		t.Errorf("saved fast on a model without the tier = %q, want none (not refused)", got)
	}
	if got := speed(`{"prompt":"p","provider":"claude","model":"claude-opus-5-5"}`); got != "standard" {
		t.Errorf("saved false = %q, want standard", got)
	}
	if got := speed(`{"prompt":"p","provider":"codex","model":"gpt-6.2-sol"}`); got != "" {
		t.Errorf("a model with no saved choice = %q, want none", got)
	}
}

func TestAgentAPIProviderModels(t *testing.T) {
	h := agentAPISetup(t, AgentOptions{})
	rec := h.user(t, "providerModels", http.MethodGet, PathProviderModels, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("provider-models = %d %s", rec.Code, rec.Body.String())
	}
	res := corePGReadResponse[ProviderModelsResponse](t, rec.Body.Bytes())
	if res.Type != TypeProviderModels {
		t.Fatalf("type = %q", res.Type)
	}
	byName := map[string]ProviderEntry{}
	for _, p := range res.Providers {
		byName[p.Provider] = p
	}
	if got := byName["claude"].Aliases; len(got) != 1 || got[0] != "claude-code" {
		t.Errorf("claude aliases = %v", got)
	}
	if got := byName["codex"].Aliases; got == nil || len(got) != 0 {
		t.Errorf("codex aliases = %#v, want an empty list", got)
	}
	var sol *ProviderModel
	for i, m := range byName["codex"].Models {
		if m.ID == "gpt-6.2-sol" {
			sol = &byName["codex"].Models[i]
		}
	}
	if sol == nil || !sol.UltrafastMode || sol.ReasoningEfforts == nil {
		t.Errorf("gpt-6.2-sol = %+v", sol)
	}
	if _, ok := byName["antigravity"]; ok {
		t.Error("antigravity is listed")
	}

	// An operator catalog replaces the embedded one.
	custom, err := agentcatalog.Parse([]byte(`{"providers":[{"provider":"pi","defaultModel":"m1","models":[
		{"id":"m1","name":"M one","reasoningEfforts":["low","high"],"fastMode":true,"ultrafastMode":false}]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	h2 := agentAPISetup(t, AgentOptions{Catalog: custom})
	rec = h2.user(t, "providerModels", http.MethodGet, PathProviderModels, "")
	res = corePGReadResponse[ProviderModelsResponse](t, rec.Body.Bytes())
	if len(res.Providers) != 1 || res.Providers[0].DefaultModel != "m1" || len(res.Providers[0].Models[0].ReasoningEfforts) != 2 {
		t.Fatalf("custom catalog answer = %+v", res.Providers)
	}
	// The custom catalog drives the speed rules too.
	rec = h2.user(t, "prompt", http.MethodPost, h2.path(PathSandboxPrompt), `{"prompt":"p","provider":"pi","model":"m1","fast":true}`)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("fast on the custom catalog's fast model = %d %s", rec.Code, rec.Body.String())
	}
	// No model named: the catalog's defaultModel for the harness is checked.
	rec = h2.user(t, "prompt", http.MethodPost, h2.path(PathSandboxPrompt), `{"prompt":"p","provider":"pi","fast":true}`)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("fast with the catalog's default model = %d %s", rec.Code, rec.Body.String())
	}
	rec = h2.user(t, "prompt", http.MethodPost, h2.path(PathSandboxPrompt), `{"prompt":"p","provider":"codex","model":"gpt-6.1-sol","fast":true}`)
	coreAssertError(t, rec, http.StatusBadRequest, "fast_mode_not_supported")
}

func TestAgentAPISettings(t *testing.T) {
	h := agentAPISetup(t, AgentOptions{})
	get := func() AgentSettingsResponse {
		t.Helper()
		rec := h.user(t, "bbraftGetAgentSettings", http.MethodGet, PathAgentSettings, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("get settings = %d %s", rec.Code, rec.Body.String())
		}
		return corePGReadResponse[AgentSettingsResponse](t, rec.Body.Bytes())
	}
	put := func(body string) *httptest.ResponseRecorder {
		t.Helper()
		return h.user(t, "bbraftPutAgentSettings", http.MethodPut, PathAgentSettings, body)
	}
	if s := get(); s.DefaultProvider != nil || s.DefaultModel != nil || s.Fast == nil || len(s.Fast) != 0 {
		t.Fatalf("empty settings = %+v", s)
	}

	// An alias is stored canonical.
	rec := put(`{"defaultProvider":"claude-code","defaultModel":"claude-opus-5-5","fast":{"claude-opus-5-5":true,"anything":false}}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("put = %d %s", rec.Code, rec.Body.String())
	}
	s := get()
	if s.DefaultProvider == nil || *s.DefaultProvider != "claude" || *s.DefaultModel != "claude-opus-5-5" ||
		!s.Fast["claude-opus-5-5"] || s.Fast["anything"] {
		t.Fatalf("settings after put = %+v", s)
	}
	stored, err := h.store.AgentSettingsOf(t.Context(), h.owner)
	if err != nil || stored.DefaultProvider != agentwire.ProviderClaude {
		t.Fatalf("stored = %+v, %v", stored, err)
	}
	// The default provider and model apply to a prompt that names none.
	if res := h.prompt(t, `{"prompt":"p"}`); res.Provider != "claude" || res.Model == nil || *res.Model != "claude-opus-5-5" || res.Speed == nil || *res.Speed != "fast" {
		t.Fatalf("prompt with the defaults = %+v", res)
	}

	// PUT replaces the whole setting: what is left out is unset.
	if rec := put(`{"defaultModel":"x"}`); rec.Code != http.StatusOK {
		t.Fatalf("put = %d %s", rec.Code, rec.Body.String())
	}
	if s := get(); s.DefaultProvider != nil || *s.DefaultModel != "x" || len(s.Fast) != 0 {
		t.Fatalf("settings after a partial put = %+v", s)
	}
	// An empty provider is unset, and so is an empty body.
	if rec := put(`{"defaultProvider":""}`); rec.Code != http.StatusOK {
		t.Fatalf("put = %d %s", rec.Code, rec.Body.String())
	}
	if s := get(); s.DefaultProvider != nil || s.DefaultModel != nil {
		t.Fatalf("settings after an empty provider = %+v", s)
	}
	if rec := h.user(t, "bbraftPutAgentSettings", http.MethodPut, PathAgentSettings, ""); rec.Code != http.StatusOK {
		t.Fatalf("put without a body = %d %s", rec.Code, rec.Body.String())
	}

	// Refusals leave the stored setting as it was.
	if rec := put(`{"defaultProvider":"codex","defaultModel":"gpt-6.1-sol"}`); rec.Code != http.StatusOK {
		t.Fatal(rec.Body.String())
	}
	// The account's default model is the one whose tier a prompt without a
	// model is checked against.
	if res := h.prompt(t, `{"prompt":"p","fast":true}`); res.Provider != "codex" || res.Speed == nil || *res.Speed != "fast" {
		t.Fatalf("fast with the account's default model = %+v", res)
	}
	for _, tc := range []struct {
		name, body string
		status     int
		code       string
	}{
		{"unknown provider", `{"defaultProvider":"nobody"}`, 400, "invalid_request"},
		{"fast on a model without it", `{"fast":{"gpt-5.6-terra":true}}`, 400, "fast_mode_not_supported"},
		{"fast on an unknown model", `{"fast":{"no-such-model":true}}`, 400, "fast_mode_not_supported"},
		{"empty model id in fast", `{"fast":{"":false}}`, 400, "invalid_request"},
		{"model id too long", `{"defaultModel":"` + strings.Repeat("m", 300) + `"}`, 400, "invalid_request"},
		{"unknown member", `{"colour":"red"}`, 400, "invalid_json"},
		{"not json", `{"fast":`, 400, "invalid_json"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			coreAssertError(t, put(tc.body), tc.status, tc.code)
			if s := get(); s.DefaultProvider == nil || *s.DefaultProvider != "codex" {
				t.Fatalf("a refused put changed the settings: %+v", s)
			}
		})
	}

	// Another account sees its own.
	other := corePGAccount(t, h.store)
	rec = h.call(t, "bbraftGetAgentSettings", http.MethodGet, PathAgentSettings, "", &auth.Identity{Owner: other.String(), KeyID: "key-2"})
	if o := corePGReadResponse[AgentSettingsResponse](t, rec.Body.Bytes()); o.DefaultProvider != nil {
		t.Fatalf("another account's settings = %+v", o)
	}
}

// agentAPIActivityPrompt prompts in sandbox as identity and returns the id.
func (h *agentAPIHarness) activityPrompt(t *testing.T, sandbox string, identity *auth.Identity, body string) string {
	t.Helper()
	rec := h.call(t, "prompt", http.MethodPost, strings.ReplaceAll(PathSandboxPrompt, "{sandboxId}", sandbox), body, identity)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("prompt = %d %s", rec.Code, rec.Body.String())
	}
	return corePGReadResponse[PromptResponse](t, rec.Body.Bytes()).PromptID
}

func (h *agentAPIHarness) exec(t *testing.T, sql string, args ...any) {
	t.Helper()
	if _, err := h.store.Pool().Exec(t.Context(), sql, args...); err != nil {
		t.Fatalf("exec %q: %v", sql, err)
	}
}

func TestAgentAPIActivity(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	h := agentAPISetup(t, AgentOptions{Now: func() time.Time { return now }})
	user := &auth.Identity{Owner: h.owner.String(), KeyID: "key-1"}
	second := h.newSandbox(t, h.owner, db.StateReady)
	third := h.newSandbox(t, h.owner, db.StateReady)
	deleted := h.newSandbox(t, h.owner, db.StateReady)
	h.exec(t, `UPDATE sandboxes SET name = 'checkout-fix' WHERE id = $1`, h.sandbox)

	activity := func(identity *auth.Identity) ActivityResponse {
		t.Helper()
		rec := h.call(t, "agentActivity", http.MethodGet, PathAgentsActivity, "", identity)
		if rec.Code != http.StatusOK {
			t.Fatalf("activity = %d %s", rec.Code, rec.Body.String())
		}
		return corePGReadResponse[ActivityResponse](t, rec.Body.Bytes())
	}
	if a := activity(user); a.Type != TypeAgentActivity || len(a.Harnesses) != 0 || a.Working == nil || len(a.Working) != 0 {
		t.Fatalf("empty activity = %+v", a)
	}

	// claude: 3 prompts in 2 sandboxes, one running in the first (an 100 character prompt of two-byte characters).
	long := strings.Repeat("é", 100)
	running := h.activityPrompt(t, h.sandbox, user, `{"prompt":"`+long+`","provider":"claude","new":true}`)
	h.activityPrompt(t, h.sandbox, user, `{"prompt":"queued only","provider":"claude"}`)
	h.activityPrompt(t, second, user, `{"prompt":"other sandbox","provider":"claude-code"}`)
	// codex: 1 prompt, running, newer than the claude one.
	codex := h.activityPrompt(t, third, user, `{"prompt":"codex work","provider":"codex"}`)
	h.exec(t, `UPDATE prompt_runs SET status = 'running', started_at = now(), created_at = $2 WHERE id = $1`, running, now.Add(-2*time.Hour))
	h.exec(t, `UPDATE prompt_runs SET status = 'running', started_at = now(), created_at = $2 WHERE id = $1`, codex, now.Add(-time.Hour))
	// Finished and failed prompts count but are not working.
	finished := h.activityPrompt(t, second, user, `{"prompt":"done","provider":"claude"}`)
	h.exec(t, `UPDATE prompt_runs SET status = 'finished', ended_at = now() WHERE id = $1`, finished)
	// Steers and interrupts are commands: they add no prompt.
	conv, found, err := h.store.LatestAgentConversation(t.Context(), h.owner, h.sandbox)
	if err != nil || !found {
		t.Fatalf("latest conversation = %v, %v", found, err)
	}
	if _, err := h.store.EnqueueAgentSteer(t.Context(), h.owner, h.sandbox, conv.ID, "steer text"); err != nil {
		t.Fatalf("steer enqueue: %v", err)
	}
	if _, err := h.store.EnqueueAgentInterrupt(t.Context(), h.owner, h.sandbox, ""); err != nil {
		t.Fatalf("interrupt enqueue: %v", err)
	}
	// A deleted sandbox's and another account's prompts are not counted.
	h.activityPrompt(t, deleted, user, `{"prompt":"gone","provider":"claude"}`)
	h.exec(t, `UPDATE sandboxes SET deleted_at = now() WHERE id = $1`, deleted)
	other := corePGAccount(t, h.store)
	otherIdentity := &auth.Identity{Owner: other.String(), KeyID: "key-2"}
	otherSandbox := h.newSandbox(t, other, db.StateReady)
	h.activityPrompt(t, otherSandbox, otherIdentity, `{"prompt":"theirs","provider":"pi"}`)

	a := activity(user)
	if len(a.Harnesses) != 2 {
		t.Fatalf("harnesses = %+v, want claude-code and codex", a.Harnesses)
	}
	// Most recently used first: the codex prompt (an hour ago) is newer than claude's newest in this window? claude has fresher ones (queued now).
	byName := map[string]ActivityHarness{}
	for _, hr := range a.Harnesses {
		byName[hr.Harness] = hr
	}
	if c := byName["claude-code"]; c.Prompts != 4 || c.Sandboxes != 2 || c.Working != 1 {
		t.Errorf("claude-code = %+v, want 4 prompts in 2 sandboxes, 1 working", c)
	}
	if c := byName["codex"]; c.Prompts != 1 || c.Sandboxes != 1 || c.Working != 1 {
		t.Errorf("codex = %+v", c)
	}
	if _, ok := byName["claude"]; ok {
		t.Error("the harness is shown as claude, want claude-code")
	}
	if _, ok := byName["pi"]; ok {
		t.Error("another account's prompt is counted")
	}
	if a.Harnesses[0].Harness != "claude-code" {
		t.Errorf("order = %v, want the most recently used first", a.Harnesses)
	}
	if len(a.Working) != 2 || a.Working[0].PromptID != codex || a.Working[1].PromptID != running {
		t.Fatalf("working = %+v, want codex (newer) then claude", a.Working)
	}
	if w := a.Working[1]; w.SandboxID != h.sandbox || w.SandboxName != "checkout-fix" || w.Harness != "claude-code" ||
		w.Prompt != strings.Repeat("é", 80) {
		t.Errorf("working prompt = %+v, want 80 characters of the prompt", w)
	}
	if a.Working[0].Harness != "codex" || a.Working[0].Prompt != "codex work" {
		t.Errorf("working codex = %+v", a.Working[0])
	}
	if want := now.AddDate(0, 0, -30).Format("2006-01-02T15:04:05.000Z07:00"); a.Since != want {
		t.Errorf("since = %q, want %q", a.Since, want)
	}

	// The other account sees only its own.
	o := activity(otherIdentity)
	if len(o.Harnesses) != 1 || o.Harnesses[0].Harness != "pi" || o.Harnesses[0].Prompts != 1 || len(o.Working) != 0 {
		t.Fatalf("other account's activity = %+v", o)
	}
}

// TestAgentAPIActivityWindow: a prompt sent exactly 30 days before now counts,
// one a second earlier does not.
func TestAgentAPIActivityWindow(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	h := agentAPISetup(t, AgentOptions{Now: func() time.Time { return now }})
	user := &auth.Identity{Owner: h.owner.String(), KeyID: "key-1"}
	edge := h.activityPrompt(t, h.sandbox, user, `{"prompt":"edge","provider":"codex","new":true}`)
	old := h.activityPrompt(t, h.sandbox, user, `{"prompt":"old","provider":"opencode"}`)
	since := now.AddDate(0, 0, -30)
	h.exec(t, `UPDATE prompt_runs SET created_at = $2 WHERE id = $1`, edge, since)
	h.exec(t, `UPDATE prompt_runs SET created_at = $2 WHERE id = $1`, old, since.Add(-time.Second))
	rec := h.call(t, "agentActivity", http.MethodGet, PathAgentsActivity, "", user)
	a := corePGReadResponse[ActivityResponse](t, rec.Body.Bytes())
	if len(a.Harnesses) != 1 || a.Harnesses[0].Harness != "codex" || a.Harnesses[0].Prompts != 1 {
		t.Fatalf("activity = %+v, want only the prompt at the window start", a.Harnesses)
	}
	rec = h.call(t, "agentActivity", http.MethodGet, PathAgentsActivity+"?x=1", "", user)
	coreAssertError(t, rec, http.StatusBadRequest, "invalid_query")
}
