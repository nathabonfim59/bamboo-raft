package server

// Reading a snapshot through the public API: the server's roles, PostgreSQL, a
// memory object store and a fake node behind nodelink, whose inspector reads the
// snapshot a stop took. The sandbox stays stopped. They skip unless
// BBRAFT_TEST_DATABASE_URL is set.

import (
	"archive/tar"
	"bytes"
	"encoding/json/v2"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/compat"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/memstore"
)

// m4aEnv is a server with one node and the snapshot of a stopped sandbox.
type m4aEnv struct {
	*runEnv
	v1       *compat.Validator
	sandbox  string
	snapshot string
}

// m4aServer runs the roles over objects with one node.
func m4aServer(t *testing.T, objects objstore.Store) *m4aEnv {
	t.Helper()
	env := newRunEnv(t)
	v1, _ := runTestValidators(t)
	env.p2snapStart(objects)
	env.startNode(0)
	env.node.Store = objects
	env.waitNodeFresh()
	env.waitAPI()
	return &m4aEnv{runEnv: env, v1: v1}
}

// m4aStart is m4aServer with a stopped sandbox whose disk held m4aPlant.
func m4aStart(t *testing.T, objects objstore.Store) *m4aEnv {
	t.Helper()
	e := m4aServer(t, objects)
	e.sandbox = e.createSandbox(`{"type":"small"}`)
	e.waitReady(e.sandbox)
	e.m4aPlant(e.sandbox)
	e.p2snapStop(e.v1, e.sandbox)
	latest := e.p2snapLatest(e.v1, e.sandbox)
	if latest == nil {
		t.Fatal("the stop left no snapshot")
	}
	e.snapshot = latest.ID
	return e
}

// m4aPlant writes on the sandbox's disk: files in home and elsewhere, an empty
// folder and a symlink. The image's own /usr/bin/bash is there already.
func (e *m4aEnv) m4aPlant(sandbox string) {
	e.t.Helper()
	disk := filepath.Join(e.nodeRoot, "vms", sandbox)
	for name, content := range map[string]string{
		"home/user/src/main.ts":     "let x = 1\n",
		"home/user/src/lib/util.ts": "util",
		"opt/app/app.conf":          "on",
	} {
		file := filepath.Join(disk, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
			e.t.Fatal(err)
		}
		if err := os.WriteFile(file, []byte(content), 0o644); err != nil {
			e.t.Fatal(err)
		}
	}
	if err := os.Mkdir(filepath.Join(disk, "home/user/empty"), 0o755); err != nil {
		e.t.Fatal(err)
	}
	if err := os.Symlink("main.ts", filepath.Join(disk, "home/user/src/link")); err != nil {
		e.t.Fatal(err)
	}
}

// read sends a GET of a route of the snapshot as the owner of key.
func (e *m4aEnv) read(key, route string, headers map[string]string) runResponse {
	e.t.Helper()
	return e.do(http.MethodGet, "/api/v1/snapshots/"+e.snapshot+route, key, "", headers)
}

// m4aTreeEntry is an entry of a tree answer; Size is nil for a folder.
type m4aTreeEntry struct {
	Path string `json:"path"`
	Kind string `json:"kind"`
	Size *int64 `json:"size"`
}

// tree reads the tree and returns its entries by path.
func (e *m4aEnv) tree() map[string]m4aTreeEntry {
	e.t.Helper()
	response := e.read(e.key, "/tree", nil)
	if response.status != http.StatusOK {
		e.t.Fatalf("tree: status = %d, want 200: %s", response.status, response.body)
	}
	runTestCheck(e.t, e.v1, "getSnapshotTree", response)
	var body struct {
		SnapshotID    string         `json:"snapshotId"`
		SandboxID     string         `json:"sandboxId"`
		TreeAvailable bool           `json:"treeAvailable"`
		Truncated     bool           `json:"truncated"`
		FileCount     int            `json:"fileCount"`
		Entries       []m4aTreeEntry `json:"entries"`
	}
	if err := json.Unmarshal(response.body, &body); err != nil {
		e.t.Fatal(err)
	}
	if body.SnapshotID != e.snapshot || body.SandboxID != e.sandbox || !body.TreeAvailable || body.Truncated {
		e.t.Fatalf("tree of %s = snapshot %s of %s, available %v, truncated %v", e.snapshot, body.SnapshotID, body.SandboxID, body.TreeAvailable, body.Truncated)
	}
	entries, files := map[string]m4aTreeEntry{}, 0
	for _, entry := range body.Entries {
		if _, twice := entries[entry.Path]; twice {
			e.t.Errorf("entry %q is listed twice", entry.Path)
		}
		entries[entry.Path] = entry
		if entry.Kind != "dir" {
			files++
		}
	}
	if files != body.FileCount {
		e.t.Errorf("fileCount = %d, the list has %d files and symlinks", body.FileCount, files)
	}
	return entries
}

// TestM4aSnapshotTree reads the tree of a stopped sandbox's snapshot.
func TestM4aSnapshotTree(t *testing.T) {
	e := m4aStart(t, memstore.New())
	entries := e.tree()

	t.Run("files", func(t *testing.T) {
		for path, want := range map[string]struct {
			kind string
			size int64
		}{
			"src/main.ts": {"file", 10}, "src/lib/util.ts": {"file", 4}, "/opt/app/app.conf": {"file", 2}, "src/link": {"symlink", 7},
		} {
			got, ok := entries[path]
			if !ok || got.Kind != want.kind || got.Size == nil || *got.Size != want.size {
				t.Errorf("entry %q = %+v (listed: %v), want a %s of %d bytes", path, got, ok, want.kind, want.size)
			}
		}
		// Unchanged from the image, and an empty folder.
		for _, path := range []string{"/usr/bin/bash", "/usr/bin", "empty", "/home/user/src/main.ts"} {
			if _, ok := entries[path]; ok {
				t.Errorf("entry %q is listed", path)
			}
		}
	})
	t.Run("folders", func(t *testing.T) {
		for _, path := range []string{"src", "src/lib", "/opt", "/opt/app"} {
			if got, ok := entries[path]; !ok {
				t.Errorf("entry %q (dir) is missing", path)
			} else if got.Kind != "dir" || got.Size != nil {
				t.Errorf("entry %q = %+v, want a dir without a size", path, got)
			}
		}
	})
	t.Run("round trip", func(t *testing.T) {
		// Every path of the tree is one the files route takes as it is.
		for _, path := range slices.Sorted(maps.Keys(entries)) {
			want := http.StatusOK
			if entries[path].Kind == "symlink" {
				want = http.StatusConflict
			}
			if response := e.read(e.key, "/files?path="+url.QueryEscape(path), nil); response.status != want {
				t.Errorf("files?path=%s: status = %d, want %d", path, response.status, want)
			}
		}
	})
	if state := e.lifecycleRunWaitState(e.sandbox, "archived", p2snapWait); state.Sandbox.State != "archived" {
		t.Errorf("the sandbox is %s after its snapshot was read, want archived", state.Sandbox.State)
	}
}

// TestM4aSnapshotFileBytes reads files, a part of one, and what is refused.
func TestM4aSnapshotFileBytes(t *testing.T) {
	e := m4aStart(t, memstore.New())
	for _, tt := range []struct {
		name, path, span string
		status           int
		body             string // of a 200 or 206, else the error's code
	}{
		{"relative to home", "src/main.ts", "", http.StatusOK, "let x = 1\n"},
		{"absolute", "/opt/app/app.conf", "", http.StatusOK, "on"},
		{"absolute in home", "/home/user/src/lib/util.ts", "", http.StatusOK, "util"},
		{"a part", "src/main.ts", "bytes=4-6", http.StatusPartialContent, "x ="},
		{"past the end", "src/main.ts", "bytes=10-", http.StatusRequestedRangeNotSatisfiable, "range_not_satisfiable"},
		{"base image file", "/usr/bin/bash", "", http.StatusConflict, "base_image_file"},
		{"symlink", "src/link", "", http.StatusConflict, "is_symlink"},
		{"missing", "src/none", "", http.StatusNotFound, "not_found"},
		{"out of home", "../../etc", "", http.StatusBadRequest, "invalid_path"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			headers := map[string]string{}
			if tt.span != "" {
				headers["Range"] = tt.span
			}
			response := e.read(e.key, "/files?path="+url.QueryEscape(tt.path), headers)
			if response.status != tt.status {
				t.Fatalf("status = %d, want %d: %.200s", response.status, tt.status, response.body)
			}
			runTestCheck(t, e.v1, "getSnapshotFile", response)
			got := string(response.body)
			if tt.status >= http.StatusBadRequest {
				got = m2exitErrorCode(t, response)
			}
			if got != tt.body {
				t.Errorf("body = %q, want %q", got, tt.body)
			}
		})
	}
}

// m4aTar reads an archive: a file's bytes, a symlink's target after "-> ", ""
// for a folder.
func m4aTar(t *testing.T, raw []byte) map[string]string {
	t.Helper()
	out := map[string]string{}
	for r := tar.NewReader(bytes.NewReader(raw)); ; {
		header, err := r.Next()
		if errors.Is(err, io.EOF) {
			return out
		}
		if err != nil {
			t.Fatalf("archive: %v", err)
		}
		content, err := io.ReadAll(r)
		if err != nil {
			t.Fatalf("archive: %s: %v", header.Name, err)
		}
		out[header.Name] = string(content)
		if header.Typeflag == tar.TypeSymlink {
			out[header.Name] = "-> " + header.Linkname
		}
	}
}

// TestM4aSnapshotFolderTar reads a folder and the whole snapshot as archives.
func TestM4aSnapshotFolderTar(t *testing.T) {
	e := m4aStart(t, memstore.New())

	response := e.read(e.key, "/files?path=src", nil)
	if response.status != http.StatusOK {
		t.Fatalf("status = %d, want 200: %.200s", response.status, response.body)
	}
	runTestCheck(t, e.v1, "getSnapshotFile", response)
	want := map[string]string{"main.ts": "let x = 1\n", "lib/": "", "lib/util.ts": "util", "link": "-> main.ts"}
	if got := m4aTar(t, response.body); !maps.Equal(got, want) {
		t.Errorf("archive of src = %q, want %q", got, want)
	}
	for name, want := range map[string]string{
		"Content-Type": "application/x-tar", "X-Snapshot-Entry-Kind": "dir",
		"X-Snapshot-File-Count": "3", "X-Snapshot-Total-Size-Bytes": "14", "X-Snapshot-Skipped-Base-Image-Files": "0",
	} {
		if got := response.header.Get(name); got != want {
			t.Errorf("%s = %q, want %q", name, got, want)
		}
	}

	whole := e.read(e.key, "/files", nil)
	if whole.status != http.StatusOK {
		t.Fatalf("whole snapshot: status = %d, want 200", whole.status)
	}
	files := m4aTar(t, whole.body)
	if files["home/user/src/main.ts"] != "let x = 1\n" || files["opt/app/app.conf"] != "on" {
		t.Errorf("the archive of the snapshot lacks its files: %q", slices.Sorted(maps.Keys(files)))
	}
	if _, ok := files["usr/bin/bash"]; ok || whole.header.Get("X-Snapshot-Skipped-Base-Image-Files") != "1" {
		t.Errorf("the image's file is in the archive (%v) or not counted as skipped (%q)", ok, whole.header.Get("X-Snapshot-Skipped-Base-Image-Files"))
	}
}

// TestM4aSnapshotDownload: a server as it is by default hands out no signed URLs.
// m4a_snapshot_download_test.go has the switch turned on.
func TestM4aSnapshotDownload(t *testing.T) {
	e := m4aStart(t, memstore.New())
	response := e.read(e.key, "/download", nil)
	if response.status != http.StatusConflict {
		t.Fatalf("status = %d, want 409: %.200s", response.status, response.body)
	}
	runTestCheck(t, e.v1, "getSnapshotDownload", response)
	if code := m2exitErrorCode(t, response); code != "download_unavailable" {
		t.Errorf("code = %q, want download_unavailable", code)
	}
}

// TestM4aSnapshotAccess: who may read a snapshot, each after its creator could.
func TestM4aSnapshotAccess(t *testing.T) {
	e := m4aServer(t, memstore.New())
	r := accessRun{runEnv: e.runEnv}
	var err error
	if r.person, err = e.store.EnsureAccount(t.Context(), e.owner); err != nil {
		t.Fatal(err)
	}
	if r.mate, err = e.store.EnsureAccount(t.Context(), "m4a-mate"); err != nil {
		t.Fatal(err)
	}
	if r.org, err = e.store.CreateOrg(t.Context(), r.person.ID, "m4a-org"); err != nil {
		t.Fatal(err)
	}
	if err := e.store.AddMember(t.Context(), r.org.ID, r.mate.ID, db.OrgMember); err != nil {
		t.Fatal(err)
	}
	mate := r.newKey(r.mate.ID, db.NewAPIKey{})

	e.sandbox = r.create(e.key, r.orgBody(), nil)
	e.procidWaitReady(e.key, e.sandbox)
	e.m4aPlant(e.sandbox)
	e.p2snapStop(e.v1, e.sandbox)
	latest := e.p2snapLatest(e.v1, e.sandbox)
	if latest == nil {
		t.Fatal("the stop left no snapshot")
	}
	e.snapshot = latest.ID

	routes := map[string]string{"/tree": "getSnapshotTree", "/files?path=src/main.ts": "getSnapshotFile"}
	creator := func(t *testing.T) {
		t.Helper()
		for route := range routes {
			if response := e.read(e.key, route, nil); response.status != http.StatusOK {
				t.Fatalf("the creator reads %s: status = %d, want 200: %.200s", route, response.status, response.body)
			}
		}
	}
	refused := func(t *testing.T, who, key string, status int) {
		t.Helper()
		for route, operation := range routes {
			response := e.read(key, route, nil)
			if response.status != status {
				t.Errorf("%s read the creator's snapshot (%s): status = %d, want %d", who, route, response.status, status)
				continue
			}
			runTestCheck(t, e.v1, operation, response)
		}
	}

	t.Run("member", func(t *testing.T) {
		creator(t)
		// The member may see the sandbox itself, so only the snapshot is refused.
		if response := e.do(http.MethodGet, "/api/v1/sandboxes/"+e.sandbox, mate, "", nil); response.status != http.StatusOK {
			t.Fatalf("the member sees the sandbox: status = %d, want 200", response.status)
		}
		refused(t, "member", mate, http.StatusNotFound)
	})
	t.Run("stranger", func(t *testing.T) {
		creator(t)
		refused(t, "stranger", e.otherKey, http.StatusNotFound)
	})
	t.Run("no key", func(t *testing.T) {
		creator(t)
		refused(t, "nobody", "", http.StatusUnauthorized)
	})
	t.Run("deleted", func(t *testing.T) {
		creator(t)
		response := e.do(http.MethodDelete, "/api/v1/snapshots/"+e.snapshot, e.key, "", map[string]string{"X-Ascii-Confirm-Delete": e.snapshot})
		if response.status != http.StatusAccepted {
			t.Fatalf("delete the snapshot: status = %d: %s", response.status, response.body)
		}
		for route := range routes {
			if response := e.read(e.key, route, nil); response.status != http.StatusNotFound {
				t.Errorf("deleted snapshot: status = %d, want 404 (%s)", response.status, route)
			}
		}
	})
}
