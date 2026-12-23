package server

import (
	"encoding/json/v2"
	"net/http"
	"path/filepath"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/compat"
)

// TestRunHostingRoutes runs the server and drives port hosting over HTTP: the
// v1 host route and both extensions are mounted behind the bearer key, rows
// land in PostgreSQL and no token reaches the logs. It needs
// BBRAFT_TEST_DATABASE_URL and skips without it.
func TestRunHostingRoutes(t *testing.T) {
	env := newRunEnv(t)
	env.cfg.Edge.Domain = "on.example.test"
	env.cfg.Edge.URLPort = 443
	env.start(env.cfg.Roles)
	env.startNode(0)
	env.waitAPI()
	env.waitNodeFresh()
	v1 := compat.Load(t)
	ext := compat.LoadFile(t, filepath.Join(compat.Root(t), "api", "bbraft-ext.yaml"))

	id := env.createSandbox(`{}`)
	// The sandbox needs a name for its URLs.
	subdomain := "hosting-" + strings.TrimPrefix(id, "bx_") + "-x"
	patched := env.do(http.MethodPatch, "/api/v1/sandboxes/"+id, env.key, `{"subdomain":"`+subdomain+`"}`, nil)
	if patched.status != http.StatusOK {
		t.Fatalf("set subdomain: status = %d, want 200", patched.status)
	}

	check := func(validator *compat.Validator, operation string, response runResponse, status int) {
		t.Helper()
		if response.status != status {
			t.Fatalf("%s status = %d, want %d", operation, response.status, status)
		}
		runTestCheck(t, validator, operation, response)
	}
	hostPath := "/api/v1/sandboxes/" + id + "/host"
	listPath := "/api/bbraft/sandboxes/" + id + "/hosts"

	hosted := env.do(http.MethodPost, hostPath, env.key, `{"port":3000}`, nil)
	check(v1, "hostPort", hosted, http.StatusOK)
	var body struct {
		URL string `json:"url"`
	}
	if err := json.Unmarshal(hosted.body, &body); err != nil {
		t.Fatal("host response does not decode")
	}
	prefix := "https://" + subdomain + "-3000.on.example.test/?_token="
	token, ok := strings.CutPrefix(body.URL, prefix)
	if !ok || token == "" {
		t.Fatal("hosted URL has the wrong shape")
	}

	listed := env.do(http.MethodGet, listPath, env.key, "", nil)
	check(ext, "bbraftListHostedPorts", listed, http.StatusOK)
	if strings.Contains(string(listed.body), token) {
		t.Error("the listing carries the token")
	}
	check(ext, "bbraftHideHostedPort", env.do(http.MethodDelete, listPath+"/3000", env.key, "", nil), http.StatusOK)

	for _, request := range []struct{ method, path string }{
		{http.MethodPost, hostPath},
		{http.MethodGet, listPath},
		{http.MethodDelete, listPath + "/3000"},
	} {
		if got := env.do(request.method, request.path, "", "", nil); got.status != http.StatusUnauthorized {
			t.Errorf("%s %s without a key: status = %d, want 401", request.method, request.path, got.status)
		}
		if got := env.do(request.method, request.path, env.otherKey, `{"port":3000}`, nil); got.status != http.StatusNotFound {
			t.Errorf("%s %s with another account: status = %d, want 404", request.method, request.path, got.status)
		}
	}

	if strings.Contains(env.logs.String(), token) {
		t.Error("the server log carries the port token")
	}
}
