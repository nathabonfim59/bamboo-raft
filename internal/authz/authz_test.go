package authz_test

import (
	"encoding/json/v2"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
)

// The api.Register* functions take a Mux: existing callers pass a
// *http.ServeMux, the server a *Recorder.
var (
	_ authz.Mux = (*http.ServeMux)(nil)
	_ authz.Mux = (*authz.Recorder)(nil)
)

func TestCheck(t *testing.T) {
	read := authz.Rule{Action: authz.SandboxRead, Level: authz.SandboxView}
	tests := []struct {
		name     string
		table    authz.Table
		patterns []string
		want     []string // nil: Check passes
	}{
		{
			name:     "clean",
			table:    authz.Table{"GET /a": read, "GET /healthz": {Level: authz.Public}},
			patterns: []string{"GET /a", "GET /healthz"},
		},
		{
			name:     "a pattern recorded twice is one route",
			table:    authz.Table{"GET /a": read},
			patterns: []string{"GET /a", "GET /a"},
		},
		{
			name:     "missing rule",
			table:    authz.Table{"GET /a": read},
			patterns: []string{"GET /a", "POST /b", "DELETE /a"},
			want: []string{
				`no rule for registered route "DELETE /a"`,
				`no rule for registered route "POST /b"`,
			},
		},
		{
			name:     "stale rule",
			table:    authz.Table{"GET /a": read, "GET /gone": read},
			patterns: []string{"GET /a"},
			want:     []string{`rule for unregistered route "GET /gone"`},
		},
		{
			name:     "both",
			table:    authz.Table{"GET /gone": read},
			patterns: []string{"GET /new"},
			want: []string{
				`no rule for registered route "GET /new"`,
				`rule for unregistered route "GET /gone"`,
			},
		},
		{
			name: "malformed rules",
			table: authz.Table{
				"GET /no-action":     {Level: authz.Account},
				"GET /unknown":       {Action: "sandbox.teleport", Level: authz.SandboxUse},
				"GET /public-action": {Action: authz.AccountRead, Level: authz.Public},
				"GET /no-level":      {Action: authz.AccountRead},
				"GET /org-sandbox":   {Action: authz.SandboxRead, Level: authz.SandboxView, OrgKey: true},
			},
			patterns: []string{"GET /no-action", "GET /unknown", "GET /public-action", "GET /no-level", "GET /org-sandbox"},
			want: []string{
				`rule for "GET /no-action": unknown action ""`,
				`rule for "GET /no-level": unknown level ""`,
				`rule for "GET /org-sandbox": only an account-level route opts in to org keys, not level "sandbox-view"`,
				`rule for "GET /public-action": a public route needs no action`,
				`rule for "GET /unknown": unknown action "sandbox.teleport"`,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := authz.Check(tt.table, tt.patterns)
			if tt.want == nil {
				if err != nil {
					t.Fatalf("Check = %v, want nil", err)
				}
				return
			}
			mismatch, ok := errors.AsType[*authz.MismatchError](err)
			if !ok {
				t.Fatalf("Check = %v, want a *MismatchError", err)
			}
			if !slices.Equal(mismatch.Problems, tt.want) {
				t.Fatalf("problems = %q, want %q", mismatch.Problems, tt.want)
			}
			// Deterministic: a second call gives the same text.
			if again := authz.Check(tt.table, tt.patterns); again.Error() != err.Error() {
				t.Fatalf("second Check = %q, want %q", again, err)
			}
		})
	}
}

// authzEnforceEnvelope is the part of the v1 error envelope the tests read.
type authzEnforceEnvelope struct {
	OK     bool                     `json:"ok"`
	Type   string                   `json:"type"`
	Status int                      `json:"status"`
	Code   string                   `json:"code"`
	Error  authzEnforceErrorMembers `json:"error"`
}

// authzEnforceErrorMembers is the envelope's nested error object.
type authzEnforceErrorMembers struct {
	Code   string `json:"code"`
	Status int    `json:"status"`
}

func TestEnforce(t *testing.T) {
	table := authz.Table{
		"GET /files":   {Action: authz.FileRead, Level: authz.SandboxUse},
		"GET /healthz": {Level: authz.Public},
	}
	mux := http.NewServeMux()
	for _, pattern := range []string{"GET /files", "POST /unruled", "GET /healthz"} {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNoContent)
		})
	}
	handler := authz.Enforce(mux, table, mux)

	all := []string{auth.ActionAll}
	tests := []struct {
		name     string
		method   string
		path     string
		actions  []string
		noIdent  bool
		want     int
		wantCode string
	}{
		{name: "all passes", method: http.MethodGet, path: "/files", actions: all, want: http.StatusNoContent},
		{name: "matching action passes", method: http.MethodGet, path: "/files", actions: []string{"exec", "file.read"}, want: http.StatusNoContent},
		{name: "HEAD matches the GET rule", method: http.MethodHead, path: "/files", actions: []string{"file.read"}, want: http.StatusNoContent},
		{name: "other action refused", method: http.MethodGet, path: "/files", actions: []string{"file.write"}, want: http.StatusForbidden, wantCode: apierr.CodeAPIKeyActionForbidden},
		// Only an explicit * grants everything: nil and empty grant nothing.
		{name: "nil actions refused", method: http.MethodGet, path: "/files", actions: nil, want: http.StatusForbidden, wantCode: apierr.CodeAPIKeyActionForbidden},
		{name: "empty actions refused", method: http.MethodGet, path: "/files", actions: []string{}, want: http.StatusForbidden, wantCode: apierr.CodeAPIKeyActionForbidden},
		{name: "nil actions refused on a route without a rule", method: http.MethodPost, path: "/unruled", actions: nil, want: http.StatusForbidden, wantCode: apierr.CodeAPIKeyActionForbidden},
		{name: "an empty action name grants nothing", method: http.MethodGet, path: "/healthz", actions: []string{""}, want: http.StatusForbidden, wantCode: apierr.CodeAPIKeyActionForbidden},
		{name: "a near-star action grants nothing", method: http.MethodGet, path: "/files", actions: []string{"**", " *", "file.*"}, want: http.StatusForbidden, wantCode: apierr.CodeAPIKeyActionForbidden},
		{name: "no rule refused for a scoped key", method: http.MethodPost, path: "/unruled", actions: []string{"file.read", "exec"}, want: http.StatusForbidden, wantCode: apierr.CodeAPIKeyActionForbidden},
		{name: "no rule passes for all", method: http.MethodPost, path: "/unruled", actions: all, want: http.StatusNoContent},
		{name: "public rule refused for a scoped key", method: http.MethodGet, path: "/healthz", actions: []string{"account.read"}, want: http.StatusForbidden, wantCode: apierr.CodeAPIKeyActionForbidden},
		{name: "no identity is 401", method: http.MethodGet, path: "/files", noIdent: true, want: http.StatusUnauthorized, wantCode: apierr.CodeUnauthorized},
		{name: "unmatched path reaches the mux 404", method: http.MethodGet, path: "/nowhere", actions: []string{"file.read"}, want: http.StatusNotFound},
		{name: "wrong method reaches the mux 405", method: http.MethodDelete, path: "/files", actions: []string{"file.read"}, want: http.StatusMethodNotAllowed},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			request := httptest.NewRequestWithContext(t.Context(), tt.method, tt.path, nil)
			if !tt.noIdent {
				request = request.WithContext(auth.WithIdentity(request.Context(),
					auth.Identity{Owner: "authz-owner", KeyID: "authz-key", Actions: tt.actions}))
			}
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, request)
			if recorder.Code != tt.want {
				t.Fatalf("status = %d, want %d (body %s)", recorder.Code, tt.want, recorder.Body)
			}
			if tt.wantCode == "" {
				// The mux's own answer: nothing of the action check leaks.
				if strings.Contains(recorder.Body.String(), "api_key") {
					t.Fatalf("body %q mentions the action check", recorder.Body)
				}
				return
			}
			var envelope authzEnforceEnvelope
			if err := json.Unmarshal(recorder.Body.Bytes(), &envelope); err != nil {
				t.Fatalf("body is not an envelope: %v", err)
			}
			if envelope.OK || envelope.Type != "sandbox.error" || envelope.Status != tt.want ||
				envelope.Code != tt.wantCode || envelope.Error.Code != tt.wantCode || envelope.Error.Status != tt.want {
				t.Fatalf("envelope = %+v, want a %d %s error envelope", envelope, tt.want, tt.wantCode)
			}
		})
	}
}

// TestEnforceOrgKey: an org key is refused, with api_key_org_forbidden, on every
// account-level route whose rule does not opt in (OrgKey), whatever its action,
// and only there; the action check still comes first.
func TestEnforceOrgKey(t *testing.T) {
	table := authz.Table{
		"POST /hooks":      {Action: authz.AccountAdmin, Level: authz.Account},
		"GET /me":          {Action: authz.AccountRead, Level: authz.Account, OrgKey: true},
		"GET /profiles":    {Action: authz.AccountRead, Level: authz.Account},
		"GET /files":       {Action: authz.FileRead, Level: authz.SandboxUse},
		"POST /guest":      {Action: authz.AccountAdmin, Level: authz.GuestOnly},
		"POST /newsbox":    {Action: authz.SandboxCreate, Level: authz.Account},
		"POST /optinsbox":  {Action: authz.SandboxCreate, Level: authz.Account, OrgKey: true},
		"POST /optinadmin": {Action: authz.AccountAdmin, Level: authz.Account, OrgKey: true},
	}
	mux := http.NewServeMux()
	for pattern := range table {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNoContent)
		})
	}
	handler := authz.Enforce(mux, table, mux)

	const org = "0199a000-0000-7000-8000-0000000000c1"
	tests := []struct {
		name     string
		method   string
		path     string
		orgID    string
		actions  []string
		want     int
		wantCode string
	}{
		{name: "org key on an account.admin account route", method: http.MethodPost, path: "/hooks", orgID: org, actions: []string{"*"}, want: http.StatusForbidden, wantCode: apierr.CodeAPIKeyOrgForbidden},
		{name: "org key with the action only", method: http.MethodPost, path: "/hooks", orgID: org, actions: []string{"account.admin"}, want: http.StatusForbidden, wantCode: apierr.CodeAPIKeyOrgForbidden},
		{name: "org key without the action is an action refusal", method: http.MethodPost, path: "/hooks", orgID: org, actions: []string{"file.read"}, want: http.StatusForbidden, wantCode: apierr.CodeAPIKeyActionForbidden},
		{name: "org key on an account.read route that opts in", method: http.MethodGet, path: "/me", orgID: org, actions: []string{"account.read"}, want: http.StatusNoContent},
		// Before deny-by-default only account.admin routes were refused, so an
		// org key read the person's own settings here.
		{name: "org key on an account.read route that does not opt in", method: http.MethodGet, path: "/profiles", orgID: org, actions: []string{"account.read"}, want: http.StatusForbidden, wantCode: apierr.CodeAPIKeyOrgForbidden},
		{name: "org key with every action on a route that does not opt in", method: http.MethodGet, path: "/profiles", orgID: org, actions: []string{"*"}, want: http.StatusForbidden, wantCode: apierr.CodeAPIKeyOrgForbidden},
		{name: "personal key on an account.read route that does not opt in", method: http.MethodGet, path: "/profiles", actions: []string{"account.read"}, want: http.StatusNoContent},
		{name: "org key on a sandbox route", method: http.MethodGet, path: "/files", orgID: org, actions: []string{"*"}, want: http.StatusNoContent},
		{name: "org key creating a sandbox before the route opts in", method: http.MethodPost, path: "/newsbox", orgID: org, actions: []string{"sandbox.create"}, want: http.StatusForbidden, wantCode: apierr.CodeAPIKeyOrgForbidden},
		{name: "org key creating a sandbox where the route opts in", method: http.MethodPost, path: "/optinsbox", orgID: org, actions: []string{"sandbox.create"}, want: http.StatusNoContent},
		{name: "org key on an opted-in account.admin route", method: http.MethodPost, path: "/optinadmin", orgID: org, actions: []string{"account.admin"}, want: http.StatusNoContent},
		{name: "org key on a guest-only route is not an account route", method: http.MethodPost, path: "/guest", orgID: org, actions: []string{"*"}, want: http.StatusNoContent},
		{name: "personal key on the same account.admin route", method: http.MethodPost, path: "/hooks", actions: []string{"*"}, want: http.StatusNoContent},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			request := httptest.NewRequestWithContext(t.Context(), tt.method, tt.path, nil)
			request = request.WithContext(auth.WithIdentity(request.Context(),
				auth.Identity{Owner: "authz-owner", KeyID: "authz-key", OrgID: tt.orgID, Actions: tt.actions}))
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, request)
			if recorder.Code != tt.want {
				t.Fatalf("status = %d, want %d (body %s)", recorder.Code, tt.want, recorder.Body)
			}
			if tt.wantCode == "" {
				return
			}
			var envelope authzEnforceEnvelope
			if err := json.Unmarshal(recorder.Body.Bytes(), &envelope); err != nil {
				t.Fatalf("body is not an envelope: %v", err)
			}
			if envelope.Code != tt.wantCode || envelope.Error.Code != tt.wantCode || envelope.Status != tt.want {
				t.Fatalf("envelope = %+v, want a %d %s error envelope", envelope, tt.want, tt.wantCode)
			}
		})
	}
}

func TestRecorder(t *testing.T) {
	mux := http.NewServeMux()
	recorder := authz.NewRecorder(mux)
	ok := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }
	recorder.HandleFunc("GET /a", ok)
	recorder.Handle("POST /b", http.HandlerFunc(ok))
	recorder.Mount("/mounted/", http.HandlerFunc(ok))

	if got, want := recorder.Patterns(), []string{"GET /a", "POST /b"}; !slices.Equal(got, want) {
		t.Fatalf("patterns = %q, want %q (a mount is not a route)", got, want)
	}
	// Patterns is a copy.
	recorder.Patterns()[0] = "changed"
	if recorder.Patterns()[0] != "GET /a" {
		t.Fatal("Patterns exposes the recorder's own slice")
	}
	for _, request := range []*http.Request{
		httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/a", nil),
		httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/b", nil),
		httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/mounted/x", nil),
	} {
		response := httptest.NewRecorder()
		mux.ServeHTTP(response, request)
		if response.Code != http.StatusNoContent {
			t.Fatalf("%s %s = %d, want the registered handler", request.Method, request.URL.Path, response.Code)
		}
	}
}

// TestRecorderWraps: both ways to register a route put its handler behind the
// wrapper, with the route's own rule, and Unwrapped names exactly the recorded
// routes that are not. HandleFunc used to register past the wrapper.
func TestRecorderWraps(t *testing.T) {
	read := authz.Rule{Action: authz.SandboxRead, Level: authz.SandboxView}
	write := authz.Rule{Action: authz.SandboxDelete, Level: authz.SandboxOwner}
	table := authz.Table{"GET /func/{id}": read, "DELETE /handle/{id}": write}
	mux := http.NewServeMux()
	recorder := authz.NewRecorder(mux)
	ok := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }
	recorder.HandleFunc("GET /early", ok)
	seen := map[string]authz.Rule{}
	recorder.Wrap(table, func(pattern string, rule authz.Rule, next http.Handler) http.Handler {
		seen[pattern] = rule
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Wrapped-Id", r.PathValue("id"))
			next.ServeHTTP(w, r)
		})
	})
	recorder.HandleFunc("GET /func/{id}", ok)
	recorder.Handle("DELETE /handle/{id}", http.HandlerFunc(ok))
	recorder.Mount("/mounted/", http.HandlerFunc(ok))

	if got, want := recorder.Unwrapped(), []string{"GET /early"}; !slices.Equal(got, want) {
		t.Errorf("unwrapped = %q, want %q", got, want)
	}
	if len(seen) != len(table) {
		t.Errorf("the wrapper saw %v, want the two routes registered after Wrap", seen)
	}
	for pattern, rule := range table {
		if seen[pattern] != rule {
			t.Errorf("the wrapper saw rule %+v for %q, want %+v", seen[pattern], pattern, rule)
		}
	}
	for _, request := range []*http.Request{
		httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/func/one", nil),
		httptest.NewRequestWithContext(t.Context(), http.MethodDelete, "/handle/one", nil),
	} {
		response := httptest.NewRecorder()
		mux.ServeHTTP(response, request)
		if response.Code != http.StatusNoContent || response.Header().Get("Wrapped-Id") != "one" {
			t.Errorf("%s %s = %d with wrapped id %q, want the handler behind the wrapper with its path value",
				request.Method, request.URL.Path, response.Code, response.Header().Get("Wrapped-Id"))
		}
	}
}

// TestCheckRecordedMuxes builds the api role's shape: routes on a protected
// mux, a root mux with mounts of it and routes of its own. A mount needs no
// rule; a route registered on root does.
func TestCheckRecordedMuxes(t *testing.T) {
	ok := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }
	table := authz.Table{
		"GET /api/v1/things":     {Action: authz.SandboxRead, Level: authz.SandboxView},
		"GET /api/bbraft/things": {Action: authz.SandboxRead, Level: authz.SandboxView},
		"GET /healthz":           {Level: authz.Public},
	}
	build := func(extra func(root *authz.Recorder)) error {
		protectedMux := http.NewServeMux()
		protected := authz.NewRecorder(protectedMux)
		protected.HandleFunc("GET /api/v1/things", ok)
		protected.HandleFunc("GET /api/bbraft/things", ok)
		root := authz.NewRecorder(http.NewServeMux())
		root.HandleFunc("GET /healthz", ok)
		root.Mount("/api/v1/", protectedMux)
		root.Mount("/api/bbraft/things", protectedMux)
		extra(root)
		return authz.Check(table, slices.Concat(protected.Patterns(), root.Patterns()))
	}

	t.Run("mounts are not routes", func(t *testing.T) {
		if err := build(func(*authz.Recorder) {}); err != nil {
			t.Fatalf("Check = %v, want nil", err)
		}
	})
	t.Run("a root route without a rule is caught", func(t *testing.T) {
		err := build(func(root *authz.Recorder) { root.HandleFunc("POST /api/bbraft/unruled", ok) })
		mismatch, isMismatch := errors.AsType[*authz.MismatchError](err)
		want := []string{`no rule for registered route "POST /api/bbraft/unruled"`}
		if !isMismatch || !slices.Equal(mismatch.Problems, want) {
			t.Fatalf("Check = %v, want exactly %q", err, want)
		}
	})
}

func TestCatalog(t *testing.T) {
	actions := authz.Actions()
	if len(actions) != 24 {
		t.Fatalf("catalog has %d actions, want 24", len(actions))
	}
	seen := map[authz.Action]bool{}
	for _, action := range actions {
		if action == "" || seen[action] {
			t.Fatalf("catalog action %q is empty or repeated", action)
		}
		seen[action] = true
	}
	if !seen[authz.All] || string(authz.All) != auth.ActionAll {
		t.Fatal("the catalog's * is not the one file keys hold")
	}
}
