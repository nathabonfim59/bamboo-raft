package api_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
)

// fileSearchTestTree writes a small project under /home/user/proj of the fake
// VM: two Python files, a text file, and a symlink named like a Python file
// that points at a directory.
func fileSearchTestTree(t *testing.T, env *fileTestEnv) {
	t.Helper()
	env.writeDisk("/home/user/proj/a.py", []byte("alpha\n"))
	env.writeDisk("/home/user/proj/sub/b.py", []byte("x = 1\n"))
	env.writeDisk("/home/user/proj/sub/c.txt", []byte("beta line\nother\nbeta again\n"))
	if err := os.Symlink("sub", env.disk("/home/user/proj/link.py")); err != nil {
		t.Fatal(err)
	}
}

// TestFilesSearch: the success body, the default path, symlinks that are
// names and never directories, and the node's refusals.
func TestFilesSearch(t *testing.T) {
	env := newFileTestEnv(t)
	base := "/api/v1/sandboxes/" + fileTestSandboxID
	fileSearchTestTree(t, env)

	recorder := env.call(t, "searchFiles", base+"/files/search?path=proj&pattern=%2A.py", "")
	fileTestAssertSuccess(t, recorder, api.TypeFileSearch)
	res := fileTestDecode[api.FileSearchResponse](t, recorder)
	want := []string{"/home/user/proj/a.py", "/home/user/proj/link.py", "/home/user/proj/sub/b.py"}
	if !res.Success || !slices.Equal(res.Files, want) || res.Truncated || len(res.Errors) != 0 {
		t.Errorf("search = %+v, want %v", res, want)
	}
	if strings.Contains(recorder.Body.String(), `"errors"`) {
		t.Errorf("an empty errors list is on the wire: %s", recorder.Body.String())
	}

	// No path: /home/user.
	recorder = env.call(t, "searchFiles", base+"/files/search?pattern=c.%2A", "")
	fileTestAssertSuccess(t, recorder, api.TypeFileSearch)
	if res := fileTestDecode[api.FileSearchResponse](t, recorder); !slices.Equal(res.Files, []string{"/home/user/proj/sub/c.txt"}) {
		t.Errorf("search of the home directory = %v", res.Files)
	}

	// No match: an empty array, never null.
	recorder = env.call(t, "searchFiles", base+"/files/search?pattern=nothing", "")
	fileTestAssertSuccess(t, recorder, api.TypeFileSearch)
	if !strings.Contains(recorder.Body.String(), `"files":[]`) {
		t.Errorf("no match is not an empty array: %s", recorder.Body.String())
	}

	for _, tc := range []struct {
		name, query string
		status      int
		code        string
	}{
		{"symlink at the path", "path=proj/link.py&pattern=%2A", http.StatusBadRequest, "invalid_path"},
		{"symlink on the way", "path=proj/link.py/b.py&pattern=%2A", http.StatusBadRequest, "invalid_path"},
		{"a file", "path=proj/a.py&pattern=%2A", http.StatusBadRequest, "invalid_path"},
		{"missing", "path=nope&pattern=%2A", http.StatusNotFound, "not_found"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recorder := env.call(t, "searchFiles", base+"/files/search?"+tc.query, "")
			fileTestAssertError(t, recorder, tc.status, tc.code)
		})
	}
}

// TestFilesSearchTruncation: 10,000 paths, then truncated.
func TestFilesSearchTruncation(t *testing.T) {
	env := newFileTestEnv(t)
	base := "/api/v1/sandboxes/" + fileTestSandboxID
	dir := env.disk("/home/user/big")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	for i := range api.FileSearchMaxPaths + 1 {
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("f%05d.log", i)), nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	recorder := env.call(t, "searchFiles", base+"/files/search?path=big&pattern=%2A.log", "")
	fileTestAssertSuccess(t, recorder, api.TypeFileSearch)
	res := fileTestDecode[api.FileSearchResponse](t, recorder)
	if len(res.Files) != api.FileSearchMaxPaths || !res.Truncated {
		t.Errorf("%d paths, truncated=%v; want %d and truncated", len(res.Files), res.Truncated, api.FileSearchMaxPaths)
	}
}

// TestFilesFind: lines with a plain text or an RE2 expression, in a directory
// or in one file.
func TestFilesFind(t *testing.T) {
	env := newFileTestEnv(t)
	base := "/api/v1/sandboxes/" + fileTestSandboxID
	fileSearchTestTree(t, env)

	for _, tc := range []struct {
		name, query string
		want        []api.FileFindMatch
	}{
		{"plain", "path=proj&pattern=beta", []api.FileFindMatch{
			{File: "/home/user/proj/sub/c.txt", Line: 1, Content: "beta line"},
			{File: "/home/user/proj/sub/c.txt", Line: 3, Content: "beta again"},
		}},
		{"regex", "path=proj&pattern=%5Eb.t%2B&regex=true", []api.FileFindMatch{
			{File: "/home/user/proj/sub/c.txt", Line: 1, Content: "beta line"},
			{File: "/home/user/proj/sub/c.txt", Line: 3, Content: "beta again"},
		}},
		{"plain is not a regex", "path=proj&pattern=b.t&regex=false", nil},
		{"one file", "path=proj/sub/c.txt&pattern=other", []api.FileFindMatch{
			{File: "/home/user/proj/sub/c.txt", Line: 2, Content: "other"},
		}},
		{"home directory", "pattern=alpha", []api.FileFindMatch{{File: "/home/user/proj/a.py", Line: 1, Content: "alpha"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recorder := env.call(t, "findInFiles", base+"/files/find?"+tc.query, "")
			fileTestAssertSuccess(t, recorder, api.TypeFileFind)
			res := fileTestDecode[api.FileFindResponse](t, recorder)
			if !slices.Equal(res.Matches, tc.want) || res.Truncated {
				t.Errorf("find = %+v, want %v", res, tc.want)
			}
			if len(tc.want) == 0 && !strings.Contains(recorder.Body.String(), `"matches":[]`) {
				t.Errorf("no match is not an empty array: %s", recorder.Body.String())
			}
		})
	}

	for _, tc := range []struct {
		name, query string
		status      int
		code        string
	}{
		{"symlink at the path", "path=proj/link.py&pattern=a", http.StatusBadRequest, "invalid_path"},
		{"symlink on the way", "path=proj/link.py/b.py&pattern=a", http.StatusBadRequest, "invalid_path"},
		{"missing", "path=nope&pattern=a", http.StatusNotFound, "not_found"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recorder := env.call(t, "findInFiles", base+"/files/find?"+tc.query, "")
			fileTestAssertError(t, recorder, tc.status, tc.code)
		})
	}
}

// TestFilesSearchRoutes: RegisterFiles mounts the three routes, each with the
// rule the route table gives it, and every file route has a rule.
func TestFilesSearchRoutes(t *testing.T) {
	handlers := newFileTestLight(t, fileTestReadyLookup(nil), fileTestCountingFactory(new(atomic.Int32)))
	mux := http.NewServeMux()
	recorder := authz.NewRecorder(mux)
	api.RegisterFiles(recorder, handlers)

	table := api.AuthzRoutes()
	for _, pattern := range recorder.Patterns() {
		if _, ok := table[pattern]; !ok {
			t.Errorf("the file route %q has no rule", pattern)
		}
	}
	for pattern, want := range map[string]authz.Rule{
		"GET " + api.FilesSearchPath:   {Action: authz.FileRead, Level: authz.SandboxUse},
		"GET " + api.FilesFindPath:     {Action: authz.FileRead, Level: authz.SandboxUse},
		"POST " + api.FilesReplacePath: {Action: authz.FileWrite, Level: authz.SandboxUse},
	} {
		if got, ok := table[pattern]; !ok || got != want {
			t.Errorf("rule of %q = %+v (present %v), want %+v", pattern, got, ok, want)
		}
		if !slices.Contains(recorder.Patterns(), pattern) {
			t.Errorf("RegisterFiles does not register %q", pattern)
		}
	}

	// Mounted: a request without an identity reaches the handler (401), not
	// the mux's 404 or 405.
	for _, tc := range []struct{ method, target string }{
		{http.MethodGet, "/api/v1/sandboxes/" + fileTestSandboxID + "/files/search?pattern=a"},
		{http.MethodGet, "/api/v1/sandboxes/" + fileTestSandboxID + "/files/find?pattern=a"},
		{http.MethodPost, "/api/v1/sandboxes/" + fileTestSandboxID + "/files/replace"},
	} {
		response := httptest.NewRecorder()
		mux.ServeHTTP(response, httptest.NewRequest(tc.method, tc.target, nil))
		if response.Code != http.StatusUnauthorized {
			t.Errorf("%s %s = %d, want 401 from the handler", tc.method, tc.target, response.Code)
		}
	}
}

// TestFilesReplace: one result per path in request order, a failing path
// leaves the others to succeed, and a file with an occurrence is written.
func TestFilesReplace(t *testing.T) {
	env := newFileTestEnv(t)
	base := "/api/v1/sandboxes/" + fileTestSandboxID
	fileSearchTestTree(t, env)

	body := `{"paths":["proj/sub/c.txt","proj/link.py","proj/nope","proj/sub","proj/a.py","/etc/passwd"],"pattern":"beta","newValue":"gamma"}`
	recorder := env.call(t, "replaceInFiles", base+"/files/replace", body)
	fileTestAssertSuccess(t, recorder, api.TypeFileReplaced)
	res := fileTestDecode[api.FileReplaceResponse](t, recorder)
	want := []api.FileReplaceResult{
		{File: "proj/sub/c.txt", Success: true, Replacements: 2},
		{File: "proj/link.py", Error: "is_symlink"},
		{File: "proj/nope", Error: "not_found"},
		{File: "proj/sub", Error: "not_a_file"},
		{File: "proj/a.py", Success: true},
		{File: "/etc/passwd", Error: "invalid_path"},
	}
	if !res.Success || !slices.Equal(res.Results, want) {
		t.Errorf("results\n%+v\nwant\n%+v", res.Results, want)
	}
	if !strings.Contains(recorder.Body.String(), `"replacements":0`) {
		t.Errorf("replacements is left out when it is zero: %s", recorder.Body.String())
	}
	if got := env.readDisk("/home/user/proj/sub/c.txt"); string(got) != "gamma line\nother\ngamma again\n" {
		t.Errorf("c.txt holds %q", got)
	}
	if got := env.readDisk("/home/user/proj/a.py"); string(got) != "alpha\n" {
		t.Errorf("a.py without an occurrence holds %q", got)
	}

	// An empty newValue deletes the occurrences.
	recorder = env.call(t, "replaceInFiles", base+"/files/replace", `{"paths":["proj/sub/c.txt"],"pattern":"gamma ","newValue":""}`)
	fileTestAssertSuccess(t, recorder, api.TypeFileReplaced)
	if got := env.readDisk("/home/user/proj/sub/c.txt"); string(got) != "line\nother\nagain\n" {
		t.Errorf("c.txt after deleting holds %q", got)
	}
}
