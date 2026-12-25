package server

// Reading a file of a running sandbox as raw bytes through the public API: the
// server's roles, PostgreSQL and a fake node behind nodelink. They skip unless
// BBRAFT_TEST_DATABASE_URL is set.

import (
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/memstore"
)

// artifact reads a file of the sandbox and checks the answer against the v1
// document.
func (e *m4aEnv) artifact(t *testing.T, key, path string) runResponse {
	t.Helper()
	response := e.do(http.MethodGet, "/api/v1/sandboxes/"+e.sandbox+"/artifacts?path="+url.QueryEscape(path), key, "", nil)
	runTestCheck(t, e.v1, "artifact", response)
	return response
}

func TestM4aArtifact(t *testing.T) {
	const limit = 50 << 20
	e := m4aServer(t, memstore.New())
	e.sandbox = e.createSandbox(`{"type":"small"}`)
	e.waitReady(e.sandbox)
	e.m4aPlant(e.sandbox)
	disk := filepath.Join(e.nodeRoot, "vms", e.sandbox)
	if err := os.MkdirAll(filepath.Join(disk, "tmp"), 0o755); err != nil {
		t.Fatal(err)
	}
	for name, size := range map[string]int64{"tmp/empty": 0, "tmp/full": limit, "tmp/over": limit + 1} {
		file := filepath.Join(disk, name)
		if err := os.WriteFile(file, nil, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Truncate(file, size); err != nil { // zeros that take no room
			t.Fatal(err)
		}
	}
	for path, want := range map[string]string{
		"src/main.ts":            "let x = 1\n",
		"/home/user/src/main.ts": "let x = 1\n",
		"src/link":               "let x = 1\n",
		"/tmp/empty":             "",
	} {
		if response := e.artifact(t, e.key, path); response.status != http.StatusOK || string(response.body) != want {
			t.Errorf("%s: status = %d, want 200 with %q: %.200q", path, response.status, want, response.body)
		}
	}
	if response := e.artifact(t, e.key, "/tmp/full"); response.status != http.StatusOK || len(response.body) != limit {
		t.Errorf("a file of exactly 50 MiB: status = %d, want 200 (%d bytes)", response.status, len(response.body))
	}
	for path, status := range map[string]int{
		"/tmp/over":  http.StatusRequestEntityTooLarge,
		"missing":    http.StatusNotFound,
		"src":        http.StatusBadRequest,
		"/etc/hosts": http.StatusBadRequest,
	} {
		if response := e.artifact(t, e.key, path); response.status != status {
			t.Errorf("%s: status = %d, want %d: %.200s", path, response.status, status, response.body)
		}
	}
	e.p2snapStop(e.v1, e.sandbox)
	if response := e.artifact(t, e.key, "src/main.ts"); response.status != http.StatusConflict {
		t.Errorf("a stopped sandbox: status = %d, want 409: %.200s", response.status, response.body)
	}
}

// TestM4aArtifactAccess: who may read a running sandbox's file, each after the
// creator could.
func TestM4aArtifactAccess(t *testing.T) {
	e := m4aServer(t, memstore.New())
	e.sandbox = e.createSandbox(`{"type":"small"}`)
	e.waitReady(e.sandbox)
	e.m4aPlant(e.sandbox)
	person, err := e.store.EnsureAccount(t.Context(), e.owner)
	if err != nil {
		t.Fatal(err)
	}
	scoped := func(actions ...string) string {
		_, secret, err := e.store.CreateAPIKey(t.Context(), person.ID, db.NewAPIKey{Name: "m4a", Prefix: "bmb_", Actions: actions})
		if err != nil {
			t.Fatal(err)
		}
		return secret
	}
	for _, tc := range []struct {
		name, key string
		want      int
	}{
		{"key with file.read", scoped(string(authz.FileRead)), http.StatusOK},
		{"key without file.read", scoped(string(authz.SandboxRead)), http.StatusForbidden},
		{"stranger", e.otherKey, http.StatusNotFound},
		{"no key", "", http.StatusUnauthorized},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if response := e.artifact(t, e.key, "src/main.ts"); response.status != http.StatusOK {
				t.Fatalf("the creator: status = %d, want 200: %.200s", response.status, response.body)
			}
			if response := e.artifact(t, tc.key, "src/main.ts"); response.status != tc.want {
				t.Errorf("status = %d, want %d: %.200s", response.status, tc.want, response.body)
			}
		})
	}
}
