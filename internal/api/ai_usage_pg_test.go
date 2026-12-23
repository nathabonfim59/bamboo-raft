package api_test

// The AI proxy routes (ai_usage.go) against PostgreSQL, through the real mux,
// every answer validated against api/bbraft-v1.yaml and the error-code matrix
// of internal/compat. They skip without BBRAFT_TEST_DATABASE_URL. Helpers carry
// the aiUseAPI prefix.

import (
	"bytes"
	"encoding/json/v2"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/credprofiles"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/db/dbtest"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

// aiUseAPINow is the clock of the handlers: 2026-12-18 10:00 UTC.
var aiUseAPINow = time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)

func aiUseAPINew(t *testing.T, proxyMode bool) *credAPIHarness {
	t.Helper()
	store := dbtest.Open(t)
	logs := &bytes.Buffer{}
	logger := slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	if proxyMode {
		store.SetAIProxy("http://192.0.2.1:7710", bytes.Repeat([]byte{7}, credprofiles.PlaceholderKeySize))
	}
	usage, err := api.NewAIUsageHandlers(api.AIUsageOptions{Store: store, Logger: logger, Now: func() time.Time { return aiUseAPINow }})
	if err != nil {
		t.Fatal(err)
	}
	environments, err := api.NewEnvironmentHandlers(api.EnvironmentOptions{
		Store: store, Usage: store, Profiles: store, Logger: logger, ProxyMode: store.AIProxyMode,
	})
	if err != nil {
		t.Fatal(err)
	}
	profiles, err := api.NewCredentialProfileHandlers(api.CredentialProfileOptions{Store: store, Logger: logger})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	api.RegisterAIUsage(mux, usage)
	api.RegisterEnvironments(mux, environments)
	api.RegisterCredentialProfiles(mux, profiles)
	return &credAPIHarness{t: t, mux: mux, logs: logs, store: store}
}

// aiUseAPISandbox inserts an archived sandbox of owner named name.
func aiUseAPISandbox(t *testing.T, h *credAPIHarness, owner, name string) string {
	t.Helper()
	id := ids.Sandbox()
	_, err := h.store.Pool().Exec(t.Context(), `
		INSERT INTO sandboxes (id, owner_id, state, machine_type, name, labels, node_id,
			reserved_vcpus, reserved_memory_mib, reserved_disk_gib,
			desired_vcpus, desired_memory_mib, desired_disk_gib, created_at, updated_at)
		VALUES ($1, $2, 'archived', 'default', $3, '{}'::jsonb, NULL, 0, 0, 10, 1, 1024, 10, now(), now())`, id, owner, name)
	if err != nil {
		t.Fatalf("insert sandbox: %v", err)
	}
	return id
}

func aiUseAPIAdd(t *testing.T, h *credAPIHarness, owner, sandbox string, profile uuid.UUID, day time.Time, credential, model string, c db.AIUsageCounters) {
	t.Helper()
	o := uuid.MustParse(owner)
	err := h.store.AddAIUsage(t.Context(), []db.AIUsageAdd{{
		AIUsageKey:      db.AIUsageKey{Day: day, SandboxID: sandbox, Owner: o, WalletOwner: o, Profile: profile, Credential: credential, Model: model},
		AIUsageCounters: c,
	}})
	if err != nil {
		t.Fatal(err)
	}
}

type aiUseAPIUsage struct {
	Type      string  `json:"type"`
	AccountID *string `json:"accountId"`
	ProfileID *string `json:"profileId"`
	Since     string  `json:"since"`
	Sandboxes []struct {
		SandboxID *string              `json:"sandboxId"`
		Name      *string              `json:"name"`
		Blocked   bool                 `json:"blocked"`
		Usage     []api.AIUsageRowWire `json:"usage"`
		Totals    api.AIUsageTotals    `json:"totals"`
		Dollars   float64              `json:"dollars"`
	} `json:"sandboxes"`
	Usage   []api.AIUsageRowWire `json:"usage"`
	Totals  api.AIUsageTotals    `json:"totals"`
	Dollars float64              `json:"dollars"`
}

func aiUseAPIDecode[T any](t *testing.T, body []byte) T {
	t.Helper()
	var out T
	if err := json.Unmarshal(body, &out); err != nil {
		t.Fatalf("decode: %v: %s", err, body)
	}
	return out
}

func TestAIProxyRoutes(t *testing.T) {
	h := aiUseAPINew(t, false)
	a := h.owner("ai-proxy-a")
	b := h.owner("ai-proxy-b")
	type answer struct {
		Type      string             `json:"type"`
		Success   bool               `json:"success"`
		AccountID string             `json:"accountId"`
		Org       bool               `json:"org"`
		Enabled   bool               `json:"enabled"`
		EnabledAt *time.Time         `json:"enabledAt"`
		Pricing   map[string]float64 `json:"pricing"`
		ProxyURL  string             `json:"proxyUrl"`
	}
	get := func(owner string) answer {
		return aiUseAPIDecode[answer](t, h.do(owner, "getAiProxy", http.MethodGet, api.PathAIProxy, "", http.StatusOK).Body.Bytes())
	}
	got := get(a)
	if got.Type != "ai_proxy.info" || !got.Success || got.AccountID != a || got.Org || got.Enabled || got.EnabledAt != nil || got.ProxyURL != "" {
		t.Fatalf("a new account: %+v", got)
	}
	if got.Pricing["dailyDollars"] != 0 || got.Pricing["dollarsPer1000Requests"] != 0 || len(got.Pricing) != 2 {
		t.Fatalf("pricing: %+v", got.Pricing)
	}

	put := aiUseAPIDecode[answer](t, h.do(a, "updateAiProxy", http.MethodPut, api.PathAIProxy, `{"enabled":true}`, http.StatusOK).Body.Bytes())
	if put.Type != "ai_proxy.updated" || !put.Enabled || put.EnabledAt == nil {
		t.Fatalf("on: %+v", put)
	}
	if got := get(a); !got.Enabled || got.EnabledAt == nil || !got.EnabledAt.Equal(*put.EnabledAt) {
		t.Fatalf("read after on: %+v", got)
	}
	// Another account's switch is its own.
	if got := get(b); got.Enabled {
		t.Fatal("a switch leaked to another account")
	}
	h.refuse(a, "updateAiProxy", http.MethodPut, api.PathAIProxy, `{}`, http.StatusBadRequest, "invalid_json")
	h.refuse(a, "updateAiProxy", http.MethodPut, api.PathAIProxy, `{"enabled":"yes"}`, http.StatusBadRequest, "invalid_json")
	h.refuse(a, "updateAiProxy", http.MethodPut, api.PathAIProxy, `{"enabled":true,"x":1}`, http.StatusBadRequest, "invalid_json")
	if off := aiUseAPIDecode[answer](t, h.do(a, "updateAiProxy", http.MethodPut, api.PathAIProxy, `{"enabled":false}`, http.StatusOK).Body.Bytes()); off.Enabled || off.EnabledAt != nil {
		t.Fatalf("off: %+v", off)
	}
	// The switch is stored with proxy mode off, and the URL stays empty.
	if got := get(a); got.ProxyURL != "" {
		t.Fatalf("url with proxy mode off: %q", got.ProxyURL)
	}
	// Without an account there is no answer.
	h.refuse("", "", http.MethodGet, api.PathAIProxy, "", http.StatusUnauthorized, "unauthorized")
}

func TestAIProxyURLWithProxyMode(t *testing.T) {
	h := aiUseAPINew(t, true)
	a := h.owner("ai-proxy-url")
	var got struct {
		ProxyURL string `json:"proxyUrl"`
	}
	if err := json.Unmarshal(h.do(a, "getAiProxy", http.MethodGet, api.PathAIProxy, "", http.StatusOK).Body.Bytes(), &got); err != nil || got.ProxyURL != "http://192.0.2.1:7710" {
		t.Fatalf("proxyUrl = %q, %v", got.ProxyURL, err)
	}
}

func TestAIUsageRoutes(t *testing.T) {
	h := aiUseAPINew(t, false)
	a := h.owner("ai-usage-a")
	b := h.owner("ai-usage-b")
	prof := credAPIDefaultID(t, h, a)
	profID := uuid.MustParse(prof)
	s1 := aiUseAPISandbox(t, h, a, "one")
	s2 := aiUseAPISandbox(t, h, a, "two")
	gone := aiUseAPISandbox(t, h, a, "gone")
	foreign := aiUseAPISandbox(t, h, b, "theirs")
	today := aiUseAPINow
	yesterday := today.AddDate(0, 0, -1)
	old := today.AddDate(0, 0, -40)

	aiUseAPIAdd(t, h, a, s1, profID, today, "anthropic-api-key", "claude-x", db.AIUsageCounters{Requests: 3, Errors: 1, InputTokens: 10, OutputTokens: 20, CacheReadTokens: 30, CacheWriteTokens: 40})
	aiUseAPIAdd(t, h, a, s1, profID, yesterday, "anthropic-api-key", "claude-x", db.AIUsageCounters{Requests: 1})
	aiUseAPIAdd(t, h, a, s2, profID, today, "anthropic-api-key", "claude-x", db.AIUsageCounters{Requests: 2, InputTokens: 5})
	aiUseAPIAdd(t, h, a, s2, profID, today, "custom:ACME", "", db.AIUsageCounters{Requests: 1})
	aiUseAPIAdd(t, h, a, gone, profID, today, "anthropic-api-key", "claude-x", db.AIUsageCounters{Requests: 4})
	aiUseAPIAdd(t, h, a, s1, profID, old, "anthropic-api-key", "claude-x", db.AIUsageCounters{Requests: 100})
	aiUseAPIAdd(t, h, b, foreign, uuid.MustParse(credAPIDefaultID(t, h, b)), today, "openai-api-key", "gpt", db.AIUsageCounters{Requests: 999})
	if _, err := h.store.Pool().Exec(t.Context(), `UPDATE sandboxes SET deleted_at = now() WHERE id = $1`, gone); err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.Pool().Exec(t.Context(), `UPDATE sandboxes SET ai_blocked = true WHERE id = $1`, s2); err != nil {
		t.Fatal(err)
	}

	read := h.do(a, "getAiUsage", http.MethodGet, api.PathAIUsage, "", http.StatusOK)
	got := aiUseAPIDecode[aiUseAPIUsage](t, read.Body.Bytes())
	if got.Type != "ai_usage.info" || got.AccountID == nil || *got.AccountID != a || got.ProfileID != nil || got.Since != "2026-11-19" {
		t.Fatalf("envelope: %+v", got)
	}
	// 3+1+2+1+4 requests in 30 days; the usage 40 days ago and the other
	// account's are not here.
	if got.Totals.Requests != 11 || got.Totals.Errors != 1 || got.Totals.InputTokens != 15 || got.Dollars != 0 {
		t.Fatalf("totals: %+v", got.Totals)
	}
	if len(got.Sandboxes) != 3 {
		t.Fatalf("%d sandboxes, want two live and one for the deleted: %s", len(got.Sandboxes), read.Body)
	}
	byName := map[string]int{}
	var deleted int
	for i, sb := range got.Sandboxes {
		if sb.SandboxID == nil {
			deleted++
			if sb.Name != nil || sb.Totals.Requests != 4 {
				t.Fatalf("deleted entry: %+v", sb)
			}
			continue
		}
		byName[*sb.Name] = i
		if *sb.SandboxID == foreign {
			t.Fatal("another account's sandbox in the answer")
		}
	}
	if deleted != 1 || got.Sandboxes[byName["two"]].Blocked != true || got.Sandboxes[byName["one"]].Blocked {
		t.Fatalf("entries: %s", read.Body)
	}
	if one := got.Sandboxes[byName["one"]]; one.Totals.Requests != 4 || len(one.Usage) != 2 || one.Usage[0].Day != "2026-12-17" || one.Usage[1].Day != "2026-12-18" {
		t.Fatalf("sandbox one: %+v", one)
	}
	// The account's lines sum the sandboxes by day, credential and model.
	var sum int64
	for _, l := range got.Usage {
		sum += l.Requests
		if l.Day == "2026-12-18" && l.Credential == "anthropic-api-key" && l.Model == "claude-x" && l.Requests != 9 {
			t.Fatalf("summed line: %+v", l)
		}
	}
	if sum != 11 || len(got.Usage) != 3 {
		t.Fatalf("usage lines: %+v", got.Usage)
	}

	// days: today is day 1; 40 days reach the old row.
	one := aiUseAPIDecode[aiUseAPIUsage](t, h.do(a, "getAiUsage", http.MethodGet, api.PathAIUsage+"?days=1", "", http.StatusOK).Body.Bytes())
	if one.Since != "2026-12-18" || one.Totals.Requests != 10 {
		t.Fatalf("days=1: %+v", one.Totals)
	}
	wide := aiUseAPIDecode[aiUseAPIUsage](t, h.do(a, "getAiUsage", http.MethodGet, api.PathAIUsage+"?days=365", "", http.StatusOK).Body.Bytes())
	if wide.Since != "2025-12-19" || wide.Totals.Requests != 111 {
		t.Fatalf("days=365: %s %+v", wide.Since, wide.Totals)
	}
	for _, q := range []string{"?days=0", "?days=366", "?days=abc", "?days=1&days=2", "?days=", "?days=-1", "?other=1", "?days=%zz"} {
		h.refuse(a, "getAiUsage", http.MethodGet, api.PathAIUsage+q, "", http.StatusBadRequest, "invalid_query")
	}

	// By profile: the requests made with its credentials.
	byProfile := aiUseAPIDecode[aiUseAPIUsage](t, h.do(a, "getAiUsage", http.MethodGet, api.PathAIUsage+"?profile=default", "", http.StatusOK).Body.Bytes())
	if byProfile.AccountID != nil || byProfile.ProfileID == nil || *byProfile.ProfileID != prof || byProfile.Totals.Requests != 11 {
		t.Fatalf("by profile: %+v", byProfile)
	}
	byID := aiUseAPIDecode[aiUseAPIUsage](t, h.do(a, "getAiUsage", http.MethodGet, api.PathAIUsage+"?profile="+url.QueryEscape(prof), "", http.StatusOK).Body.Bytes())
	if byID.Totals.Requests != 11 {
		t.Fatalf("by profile id: %+v", byID.Totals)
	}
	h.refuse(a, "getAiUsage", http.MethodGet, api.PathAIUsage+"?profile=nope", "", http.StatusNotFound, "credential_profile_not_found")
	// Another account's profile is a profile that does not exist, by id too.
	bProfile := credAPIDefaultID(t, h, b)
	h.refuse(a, "getAiUsage", http.MethodGet, api.PathAIUsage+"?profile="+bProfile, "", http.StatusNotFound, "credential_profile_not_found")

	// Another account sees its own only.
	theirs := aiUseAPIDecode[aiUseAPIUsage](t, h.do(b, "getAiUsage", http.MethodGet, api.PathAIUsage, "", http.StatusOK).Body.Bytes())
	if theirs.Totals.Requests != 999 || len(theirs.Sandboxes) != 1 || *theirs.Sandboxes[0].SandboxID != foreign {
		t.Fatalf("the other account: %+v", theirs)
	}
	// An account without usage has empty lists, not nulls.
	c := h.owner("ai-usage-c")
	empty := h.do(c, "getAiUsage", http.MethodGet, api.PathAIUsage, "", http.StatusOK)
	if !strings.Contains(empty.Body.String(), `"sandboxes":[]`) || !strings.Contains(empty.Body.String(), `"usage":[]`) {
		t.Fatalf("empty answer: %s", empty.Body)
	}
}

func TestSandboxAIUsageRoute(t *testing.T) {
	h := aiUseAPINew(t, false)
	a := h.owner("sbx-usage-a")
	b := h.owner("sbx-usage-b")
	prof := uuid.MustParse(credAPIDefaultID(t, h, a))
	s1 := aiUseAPISandbox(t, h, a, "one")
	s2 := aiUseAPISandbox(t, h, a, "two")
	foreign := aiUseAPISandbox(t, h, b, "theirs")
	aiUseAPIAdd(t, h, a, s1, prof, aiUseAPINow, "openai-api-key", "gpt-x", db.AIUsageCounters{Requests: 2, InputTokens: 7})
	aiUseAPIAdd(t, h, a, s2, prof, aiUseAPINow, "openai-api-key", "gpt-x", db.AIUsageCounters{Requests: 50})

	type answer struct {
		Type                string               `json:"type"`
		SandboxID           string               `json:"sandboxId"`
		Blocked             bool                 `json:"blocked"`
		Proxied             bool                 `json:"proxied"`
		CredentialProfileID *string              `json:"credentialProfileId"`
		Since               string               `json:"since"`
		Usage               []api.AIUsageRowWire `json:"usage"`
		Totals              api.AIUsageTotals    `json:"totals"`
		Dollars             float64              `json:"dollars"`
	}
	path := func(id string) string { return "/api/v1/sandboxes/" + id + "/ai-usage" }
	got := aiUseAPIDecode[answer](t, h.do(a, "getSandboxAiUsage", http.MethodGet, path(s1), "", http.StatusOK).Body.Bytes())
	if got.Type != "sandbox.ai_usage" || got.SandboxID != s1 || got.Blocked || got.Proxied || got.CredentialProfileID != nil || got.Since != "2026-11-19" {
		t.Fatalf("answer: %+v", got)
	}
	if got.Totals.Requests != 2 || got.Totals.InputTokens != 7 || len(got.Usage) != 1 || got.Usage[0].Model != "gpt-x" || got.Dollars != 0 {
		t.Fatalf("usage: %+v", got)
	}
	// A sandbox without usage answers empty lists.
	s3 := aiUseAPISandbox(t, h, a, "three")
	nothing := h.do(a, "getSandboxAiUsage", http.MethodGet, path(s3), "", http.StatusOK)
	if !strings.Contains(nothing.Body.String(), `"usage":[]`) {
		t.Fatalf("empty: %s", nothing.Body)
	}
	// Another account's sandbox, and an unknown one, are not found.
	h.refuse(a, "getSandboxAiUsage", http.MethodGet, path(foreign), "", http.StatusNotFound, "not_found")
	h.refuse(a, "getSandboxAiUsage", http.MethodGet, path("bx_nonexist0"), "", http.StatusNotFound, "not_found")
	h.refuse(a, "getSandboxAiUsage", http.MethodGet, path(s1)+"?days=0", "", http.StatusBadRequest, "invalid_query")
	h.refuse(a, "getSandboxAiUsage", http.MethodGet, path(s1)+"?profile=default", "", http.StatusBadRequest, "invalid_query")
	h.refuse(a, "getSandboxAiUsage", http.MethodGet, path(s1)+"?days=366", "", http.StatusBadRequest, "invalid_query")
	// The window is the caller's days, and another sandbox's usage is not in it.
	days1 := aiUseAPIDecode[answer](t, h.do(a, "getSandboxAiUsage", http.MethodGet, path(s1)+"?days=1", "", http.StatusOK).Body.Bytes())
	if days1.Since != "2026-12-18" || days1.Totals.Requests != 2 {
		t.Fatalf("days=1: %+v", days1)
	}

	// The profile its environment names, and whether it holds placeholders.
	named, err := h.store.CreateCredentialProfile(t.Context(), uuid.MustParse(a), "named", "")
	if err != nil {
		t.Fatal(err)
	}
	var env struct{ ID string }
	envs := envDecodeList(t, h.do(a, "environments", http.MethodGet, api.PathEnvironments, "", http.StatusOK))
	env.ID = envs[0].ID
	h.do(a, "updateEnvironment", http.MethodPut, api.PathEnvironments+"/"+env.ID, `{"credentialProfileId":"named"}`, http.StatusOK)
	if _, err := h.store.Pool().Exec(t.Context(), `
		UPDATE sandboxes SET environment_version_id = (SELECT id FROM environment_versions WHERE environment_id = $2::uuid ORDER BY number DESC LIMIT 1) WHERE id = $1`, s1, env.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.Pool().Exec(t.Context(), `
		INSERT INTO ai_placeholders (hash, owner_id, sandbox_id, profile_id, credential, boot, nonce)
		VALUES (decode(repeat('ab', 32), 'hex'), $1, $2, $3, 'openai-api-key', 0, decode(repeat('cd', 16), 'hex'))`, a, s1, named.ID); err != nil {
		t.Fatal(err)
	}
	withProfile := aiUseAPIDecode[answer](t, h.do(a, "getSandboxAiUsage", http.MethodGet, path(s1), "", http.StatusOK).Body.Bytes())
	if withProfile.CredentialProfileID == nil || *withProfile.CredentialProfileID != named.ID.String() || !withProfile.Proxied {
		t.Fatalf("profile and placeholders: %+v", withProfile)
	}
}

func TestSandboxAIAccessRoute(t *testing.T) {
	h := aiUseAPINew(t, false)
	a := h.owner("sbx-access-a")
	b := h.owner("sbx-access-b")
	s1 := aiUseAPISandbox(t, h, a, "one")
	foreign := aiUseAPISandbox(t, h, b, "theirs")
	path := func(id string) string { return "/api/v1/sandboxes/" + id + "/ai-access" }
	type answer struct {
		Type      string `json:"type"`
		Success   bool   `json:"success"`
		SandboxID string `json:"sandboxId"`
		Blocked   bool   `json:"blocked"`
	}
	blocked := func(owner, id string) bool {
		t.Helper()
		st, err := h.store.SandboxAIState(t.Context(), uuid.MustParse(owner), id)
		if err != nil {
			t.Fatal(err)
		}
		return st.Blocked
	}
	got := aiUseAPIDecode[answer](t, h.do(a, "setSandboxAiAccess", http.MethodPut, path(s1), `{"blocked":true}`, http.StatusOK).Body.Bytes())
	if got.Type != "sandbox.ai_access_updated" || !got.Success || got.SandboxID != s1 || !got.Blocked || !blocked(a, s1) {
		t.Fatalf("block: %+v", got)
	}
	usage := h.do(a, "getSandboxAiUsage", http.MethodGet, "/api/v1/sandboxes/"+s1+"/ai-usage", "", http.StatusOK)
	if !strings.Contains(usage.Body.String(), `"blocked":true`) {
		t.Fatalf("usage does not say blocked: %s", usage.Body)
	}
	got = aiUseAPIDecode[answer](t, h.do(a, "setSandboxAiAccess", http.MethodPut, path(s1), `{"blocked":false}`, http.StatusOK).Body.Bytes())
	if got.Blocked || blocked(a, s1) {
		t.Fatalf("unblock: %+v", got)
	}
	// Another account's sandbox: not found, and not changed.
	h.refuse(a, "setSandboxAiAccess", http.MethodPut, path(foreign), `{"blocked":true}`, http.StatusNotFound, "not_found")
	if blocked(b, foreign) {
		t.Fatal("another account's sandbox was blocked")
	}
	h.refuse(a, "setSandboxAiAccess", http.MethodPut, path("bx_nonexist0"), `{"blocked":true}`, http.StatusNotFound, "not_found")
	for _, body := range []string{`{}`, `{"blocked":"yes"}`, `{"blocked":true,"x":1}`, `[]`} {
		h.refuse(a, "setSandboxAiAccess", http.MethodPut, path(s1), body, http.StatusBadRequest, "invalid_json")
	}
	if blocked(a, s1) {
		t.Fatal("a refused request blocked the sandbox")
	}
}

// TestProxyAICredentialsEnvironment: proxyAiCredentials is stored and shown;
// true is a 400 ai_proxy_off only while the server's proxy mode is off.
func TestProxyAICredentialsEnvironment(t *testing.T) {
	for _, mode := range []bool{false, true} {
		name := "proxy mode off"
		if mode {
			name = "proxy mode on"
		}
		t.Run(name, func(t *testing.T) {
			h := aiUseAPINew(t, mode)
			a := h.owner("env-proxy-" + strings.ReplaceAll(name, " ", "-"))
			list := envDecodeList(t, h.do(a, "environments", http.MethodGet, api.PathEnvironments, "", http.StatusOK))
			put := api.PathEnvironments + "/" + list[0].ID
			if list[0].ProxyAICredentials {
				t.Fatal("a new environment has proxyAiCredentials")
			}
			// false is always accepted.
			h.do(a, "updateEnvironment", http.MethodPut, put, `{"proxyAiCredentials":false}`, http.StatusOK)
			if !mode {
				h.refuse(a, "updateEnvironment", http.MethodPut, put, `{"safeForThirdParties":true,"proxyAiCredentials":true}`, http.StatusBadRequest, "ai_proxy_off")
				got := envDecodeOne(t, h.do(a, "updateEnvironment", http.MethodPut, put, `{"passSecrets":false}`, http.StatusOK))
				if got.ProxyAICredentials || got.SafeForThirdParties {
					t.Fatalf("a refused update stored something: %+v", got)
				}
				return
			}
			got := envDecodeOne(t, h.do(a, "updateEnvironment", http.MethodPut, put, `{"safeForThirdParties":true,"proxyAiCredentials":true}`, http.StatusOK))
			if !got.ProxyAICredentials || !got.SafeForThirdParties {
				t.Fatalf("stored: %+v", got)
			}
			list = envDecodeList(t, h.do(a, "environments", http.MethodGet, api.PathEnvironments, "", http.StatusOK))
			if !list[0].ProxyAICredentials {
				t.Fatal("the list does not show proxyAiCredentials")
			}
			// An update that leaves it out keeps it; false turns it off.
			got = envDecodeOne(t, h.do(a, "updateEnvironment", http.MethodPut, put, `{"passSecrets":true}`, http.StatusOK))
			if !got.ProxyAICredentials {
				t.Fatal("an unrelated update dropped proxyAiCredentials")
			}
			got = envDecodeOne(t, h.do(a, "updateEnvironment", http.MethodPut, put, `{"proxyAiCredentials":false}`, http.StatusOK))
			if got.ProxyAICredentials {
				t.Fatal("false did not turn it off")
			}
			h.refuse(a, "updateEnvironment", http.MethodPut, put, `{"proxyAiCredentials":"yes"}`, http.StatusBadRequest, "invalid_json")
		})
	}
}

// TestAIUsageRouteTable: every route has its rule: reads need account.read or
// sandbox.read, the switch and the block account.admin.
func TestAIUsageRouteTable(t *testing.T) {
	table := api.AuthzRoutes()
	want := map[string]struct {
		action authz.Action
		level  authz.Level
	}{
		"GET " + api.PathAIProxy:         {authz.AccountRead, authz.Account},
		"PUT " + api.PathAIProxy:         {authz.AccountAdmin, authz.Account},
		"GET " + api.PathAIUsage:         {authz.AccountRead, authz.Account},
		"GET " + api.PathSandboxAIUsage:  {authz.SandboxRead, authz.SandboxView},
		"PUT " + api.PathSandboxAIAccess: {authz.AccountAdmin, authz.SandboxOwner},
	}
	patterns := api.AIUsageRoutePatterns()
	if len(patterns) != len(want) {
		t.Fatalf("%d routes, want %d", len(patterns), len(want))
	}
	for _, p := range patterns {
		w, ok := want[p]
		if !ok {
			t.Errorf("%s is not in the expected table", p)
			continue
		}
		rule, ok := table[p]
		if !ok || rule.Action != w.action || rule.Level != w.level {
			t.Errorf("%s: rule %+v, want %v at %v", p, rule, w.action, w.level)
		}
	}
}
