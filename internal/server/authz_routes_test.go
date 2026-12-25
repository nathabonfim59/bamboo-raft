package server

import (
	"context"
	"encoding/json/v2"
	"maps"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
)

// authzRouteActionsHeader carries a test principal's actions into the fake
// bearer of TestAuthzStacks.
const authzRouteActionsHeader = "X-Test-Actions"

// TestAuthzStacks proves the action check sits inside the bearer stack, for
// the root mounts of the protected mux and for routes registered on root
// itself, with the real route table. The fake bearer stamps a principal whose
// actions the request names; were the check outside it, every request would
// be 401.
func TestAuthzStacks(t *testing.T) {
	ok := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }
	bearer := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var actions []string
			if header := r.Header.Get(authzRouteActionsHeader); header != "" {
				actions = strings.Split(header, ",")
			}
			identity := auth.Identity{Owner: "authz-owner", KeyID: "authz-key", Actions: actions}
			next.ServeHTTP(w, r.WithContext(auth.WithIdentity(r.Context(), identity)))
		})
	}
	protectedMux := http.NewServeMux()
	protectedMux.HandleFunc("GET "+api.PathSandbox, ok)
	rootMux := http.NewServeMux()
	// The access step needs the identity the bearer stack sets: a stand-in that
	// refuses a request without one proves it runs inside the stack.
	access := func(_ string, _ authz.Rule, next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if _, ok := auth.IdentityFrom(r.Context()); !ok {
				apierr.WriteError(w, r, apierr.New(http.StatusUnauthorized, apierr.CodeUnauthorized, "unauthorized"))
				return
			}
			next.ServeHTTP(w, r)
		})
	}
	routes := api.AuthzRoutes()
	protectedStack, guardRoot := authzStacks(bearer, routes, access, protectedMux, rootMux)
	root := authz.NewRecorder(rootMux)
	root.Wrap(routes, guardRoot)
	root.Mount("/api/v1/", protectedStack)
	root.HandleFunc("GET "+api.PathInfo, ok)
	root.HandleFunc("PUT "+api.UploadReceiverPath, ok)
	handler := safeDefaults(rootMux)

	sandbox := "/api/v1/sandboxes/" + ids.Sandbox()
	tests := []struct {
		name     string
		method   string
		path     string
		actions  string
		want     int
		wantCode string
	}{
		{"protected route, its action", http.MethodGet, sandbox, "sandbox.read", http.StatusNoContent, ""},
		{"protected route, all", http.MethodGet, sandbox, "*", http.StatusNoContent, ""},
		{"protected route, another action", http.MethodGet, sandbox, "exec,file.read", http.StatusForbidden, apierr.CodeAPIKeyActionForbidden},
		{"protected route, no actions", http.MethodGet, sandbox, "", http.StatusForbidden, apierr.CodeAPIKeyActionForbidden},
		{"root route, its action", http.MethodGet, api.PathInfo, "account.read", http.StatusNoContent, ""},
		{"root route, another action", http.MethodGet, api.PathInfo, "sandbox.read", http.StatusForbidden, apierr.CodeAPIKeyActionForbidden},
		{"root route, public", http.MethodPut, strings.ReplaceAll(api.UploadReceiverPath, "{token}", "sample"), "", http.StatusNoContent, ""},
		{"unknown path, scoped key", http.MethodGet, "/api/v1/nowhere", "exec", http.StatusNotFound, apierr.CodeNotFound},
		{"wrong method, scoped key", http.MethodDelete, sandbox, "exec", http.StatusMethodNotAllowed, "method_not_allowed"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			request := httptest.NewRequestWithContext(t.Context(), tt.method, tt.path, nil)
			request.Header.Set(authzRouteActionsHeader, tt.actions)
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, request)
			if recorder.Code != tt.want {
				t.Fatalf("status = %d, want %d (body %s)", recorder.Code, tt.want, recorder.Body)
			}
			if tt.wantCode == "" {
				return
			}
			var envelope struct {
				Code string `json:"code"`
			}
			if err := json.Unmarshal(recorder.Body.Bytes(), &envelope); err != nil {
				t.Fatalf("body is not an envelope: %v", err)
			}
			if envelope.Code != tt.wantCode {
				t.Fatalf("code = %q, want %q", envelope.Code, tt.wantCode)
			}
		})
	}
}

// TestRunAuthzRouteTable starts the real api role: it starts only when every
// registered route has a rule and every rule a route. A file key (full
// access) then reaches a sample of routes exactly as before the table
// existed. It skips unless BBRAFT_TEST_DATABASE_URL is set.
func TestRunAuthzRouteTable(t *testing.T) {
	env := newRunEnv(t)
	env.start(config.Roles{config.RoleAPI: true})
	env.waitAPI()

	missing := "/api/v1/sandboxes/" + ids.Sandbox()
	tests := []struct {
		name   string
		method string
		path   string
		body   string
		want   int
	}{
		{"me", http.MethodGet, api.PathMe, "", http.StatusOK},
		{"limits", http.MethodGet, api.PathLimits, "", http.StatusOK},
		{"info (root route)", http.MethodGet, api.PathInfo, "", http.StatusOK},
		{"get sandbox", http.MethodGet, missing, "", http.StatusNotFound},
		{"post commands", http.MethodPost, missing + "/commands", `{"command":"true"}`, http.StatusNotFound},
		{"put files", http.MethodPut, missing + "/files", `{"path":"/home/user/authz.txt","content":"authz"}`, http.StatusNotFound},
		{"unknown path", http.MethodGet, "/api/v1/nowhere", "", http.StatusNotFound},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			response := env.do(tt.method, tt.path, env.key, tt.body, nil)
			if response.status != tt.want {
				t.Fatalf("status = %d, want %d (body %s)", response.status, tt.want, response.body)
			}
			if strings.Contains(string(response.body), apierr.CodeAPIKeyActionForbidden) {
				t.Fatalf("a full-access key met the action check: %s", response.body)
			}
		})
	}
}

// TestRunAuthzRefusesRouteWithoutRule registers one route without a rule
// through the api role's only route hook: the role refuses to start, and its
// log names exactly that pattern. Without authz.Check the role would serve.
// It skips unless BBRAFT_TEST_DATABASE_URL is set.
func TestRunAuthzRefusesRouteWithoutRule(t *testing.T) {
	env := newRunEnv(t)
	options := env.options()
	options.APIHooks.RegisterUploads = func(mux authz.Mux, _ UploadDeps) error {
		// The two upload routes the hook replaces have rules; the third has none.
		mux.Handle("POST "+api.UploadsPath, http.NotFoundHandler())
		mux.Handle("PUT "+api.UploadReceiverPath, http.NotFoundHandler())
		mux.Handle("GET /api/bbraft/unruled", http.NotFoundHandler())
		return nil
	}
	cfg := *env.cfg
	cfg.Roles = config.Roles{config.RoleAPI: true}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, &cfg, options) }()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "*authz.MismatchError") {
			t.Fatalf("Run = %v, want the api role to fail on the route table", err)
		}
	case <-time.After(10 * time.Second):
		cancel()
		<-done
		t.Fatal("the api role started with a route that has no rule")
	}
	if want := `routes: no rule for registered route \"GET /api/bbraft/unruled\""`; !strings.Contains(env.logs.String(), want) {
		t.Fatalf("logs do not name exactly the unruled route (want %s):\n%s", want, env.logs)
	}
}

// samplePathParam matches one path parameter of a route pattern.
var samplePathParam = regexp.MustCompile(`\{[^}]*\}`)

// TestRunEveryRouteIsMounted starts the real api role and sends every route of
// api.AuthzRoutes, without a bearer, to the role's root. A route the root does
// not reach answers 404 from the root mux; a mounted one answers 401 (or what
// its level gives) whatever its handler would do. Public routes carry their own
// token and guest-only routes are reached through guest calls, so no bearer
// mount serves them: both are excluded by level. It skips unless
// BBRAFT_TEST_DATABASE_URL is set.
func TestRunEveryRouteIsMounted(t *testing.T) {
	env := newRunEnv(t)
	env.start(config.Roles{config.RoleAPI: true})
	env.waitAPI()

	sandbox := ids.Sandbox()
	routes := api.AuthzRoutes()
	for _, pattern := range slices.Sorted(maps.Keys(routes)) {
		switch routes[pattern].Level {
		case authz.Public, authz.GuestOnly:
			continue
		}
		method, path, ok := strings.Cut(pattern, " ")
		if !ok {
			t.Fatalf("route %q has no method", pattern)
		}
		path = strings.ReplaceAll(path, "{sandboxId}", sandbox)
		path = samplePathParam.ReplaceAllString(path, "sample")
		t.Run(pattern, func(t *testing.T) {
			response := env.do(method, path, "", "", nil)
			if response.status == http.StatusNotFound {
				t.Fatalf("route %q is not mounted on the api role's root: %s %s answered 404 (body %s)", pattern, method, path, response.body)
			}
		})
	}
}
