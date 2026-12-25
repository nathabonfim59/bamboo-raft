package node

// The API's snapshot routes over the real inspector: TestKVMJailInspector's
// jailed node, planted snapshot and Garage, with the handlers of internal/api in
// front of the node's client. Only the rows a database would hold are made up.

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/compat"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/scheduler"
)

// m4aKVMRows is the store of one snapshot, and the placer of one node.
type m4aKVMRows struct{ gen db.Generation }

func (r m4aKVMRows) ForkGeneration(_ context.Context, owner, id uuid.UUID) (db.Generation, error) {
	if owner != r.gen.OwnerID || id != r.gen.ID {
		return db.Generation{}, db.ErrNotFound
	}
	return r.gen, nil
}

func (r m4aKVMRows) Sandbox(_ context.Context, owner uuid.UUID, id string) (db.Sandbox, error) {
	return db.Sandbox{ID: id, OwnerID: owner}, nil
}

func (r m4aKVMRows) InspectorNodes(context.Context, scheduler.InspectorRequest) ([]scheduler.Candidate, error) {
	return []scheduler.Candidate{{Node: db.Node{ID: "kvm-node"}}}, nil
}

// m4aKVMClient is the node's client. It notes the inspectors opened through it,
// which the handlers leave to their idle time.
type m4aKVMClient struct {
	nodev1.NodeClient
	mu     sync.Mutex
	opened map[string]bool
}

func (c *m4aKVMClient) OpenInspector(ctx context.Context, req *nodev1.OpenInspectorRequest, opts ...grpc.CallOption) (*nodev1.Inspector, error) {
	c.mu.Lock()
	c.opened[req.GetInspectorId()] = true
	c.mu.Unlock()
	return c.NodeClient.OpenInspector(ctx, req, opts...)
}

// jailKVMSnapshotAPI reads generation g through the API's routes and compares it
// with tree, the node's own list. changed is what /etc/lsb-release holds.
func jailKVMSnapshotAPI(t *testing.T, client nodev1.NodeClient, g *nodev1.Generation, tree []*nodev1.InspectEntry, changed string) {
	t.Helper()
	owner := uuid.NewV7()
	rows := m4aKVMRows{gen: db.Generation{
		ID: uuid.NewV7(), OwnerID: owner, SandboxID: jailKVMInspectorSandbox, ChainID: uuid.MustParse(g.GetChainId()),
		Number: g.GetGeneration(), Status: db.GenerationCompleted, ManifestKey: g.GetManifestKey(), Image: g.GetImage(),
	}}
	node := &m4aKVMClient{NodeClient: client, opened: map[string]bool{}}
	handlers, err := api.NewSnapshotReadHandlers(api.SnapshotReadOptions{
		Store: rows, Nodes: rows,
		Clients: func(string) (nodev1.NodeClient, func() error, error) { return node, func() error { return nil }, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	api.RegisterSnapshotReads(mux, handlers)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mux.ServeHTTP(w, r.WithContext(auth.WithIdentity(r.Context(), auth.Identity{Owner: owner.String()})))
	}))
	defer server.Close()
	// The next subtests look for exactly one inspector.
	defer func() {
		node.mu.Lock()
		defer node.mu.Unlock()
		for id := range node.opened {
			jailKVMCloseInspector(t, client, id)
		}
	}()

	v1 := compat.Load(t)
	get := func(t *testing.T, operation, route, span string, want int) []byte {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
		defer cancel()
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/api/v1/snapshots/"+rows.gen.ID.String()+route, nil)
		if err != nil {
			t.Fatal(err)
		}
		if span != "" {
			request.Header.Set("Range", span)
		}
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatalf("GET %s: %v", route, err)
		}
		defer response.Body.Close()
		body, err := io.ReadAll(response.Body)
		if err != nil {
			t.Fatalf("GET %s: the answer is cut after %d bytes: %v", route, len(body), err)
		}
		if response.StatusCode != want {
			t.Fatalf("GET %s: status = %d, want %d: %.300s", route, response.StatusCode, want, body)
		}
		if err := v1.Response(operation, response.StatusCode, response.Header, body); err != nil {
			t.Errorf("GET %s: %v", route, err)
		}
		return body
	}

	t.Run("Tree", func(t *testing.T) {
		start := time.Now()
		var got api.SnapshotTreeResponse
		if err := json.Unmarshal(get(t, "getSnapshotTree", "/tree", "", http.StatusOK), &got); err != nil {
			t.Fatal(err)
		}
		t.Logf("the tree took %v with the inspector's boot", time.Since(start))
		if !got.TreeAvailable || got.Truncated || got.FileCount != len(tree) {
			t.Errorf("tree: available %v, truncated %v, %d files; want the node's %d", got.TreeAvailable, got.Truncated, got.FileCount, len(tree))
		}
		kinds := map[string]api.SnapshotEntryKind{}
		for _, entry := range got.Entries {
			kinds[entry.Path] = entry.Kind
		}
		for path, want := range map[string]api.SnapshotEntryKind{
			"insp": "dir", "insp/sub": "dir", "insp/new1.txt": "file", "insp/sub/new2.txt": "file", "insp/link": "symlink",
			"/etc": "dir", "/etc/issue": "file", "/etc/lsb-release": "file",
		} {
			if kinds[path] != want {
				t.Errorf("entry %q is %q, want %q", path, kinds[path], want)
			}
		}
	})
	t.Run("File", func(t *testing.T) {
		if got := get(t, "getSnapshotFile", "/files?path=insp/sub/new2.txt", "", http.StatusOK); string(got) != "new two" {
			t.Errorf("insp/sub/new2.txt = %q, want %q", got, "new two")
		}
		if got := get(t, "getSnapshotFile", "/files?path=insp/sub/new2.txt", "bytes=4-", http.StatusPartialContent); string(got) != "two" {
			t.Errorf("its bytes from 4 = %q, want %q", got, "two")
		}
		if got := get(t, "getSnapshotFile", "/files?path=/etc/lsb-release", "", http.StatusOK); strings.TrimSpace(string(got)) != strings.TrimSpace(changed) {
			t.Errorf("/etc/lsb-release = %q, the sandbox read %q", got, changed)
		}
	})
	t.Run("Folder", func(t *testing.T) {
		archive := get(t, "getSnapshotFile", "/files?path=insp", "", http.StatusOK)
		got := map[string]string{}
		for r := tar.NewReader(bytes.NewReader(archive)); ; {
			header, err := r.Next()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatalf("archive: %v", err)
			}
			content, err := io.ReadAll(r)
			if err != nil {
				t.Fatalf("archive: %s: %v", header.Name, err)
			}
			got[header.Name] = string(content) + header.Linkname
		}
		for name, want := range map[string]string{"new1.txt": "new1", "sub/new2.txt": "new two", "link": "new1.txt"} {
			if got[name] != want {
				t.Errorf("archive entry %s = %q, want %q", name, got[name], want)
			}
		}
	})
	t.Run("Refusals", func(t *testing.T) {
		for path, want := range map[string]struct {
			status int
			code   string
		}{
			"/usr/bin/bash": {http.StatusConflict, "base_image_file"},
			"insp/link":     {http.StatusConflict, "is_symlink"},
			"insp/none":     {http.StatusNotFound, "not_found"},
			"insp/fifo":     {http.StatusBadRequest, "invalid_path"},
		} {
			body := get(t, "getSnapshotFile", "/files?path="+url.QueryEscape(path), "", want.status)
			var envelope struct {
				Code string `json:"code"`
			}
			if err := json.Unmarshal(body, &envelope); err != nil || envelope.Code != want.code {
				t.Errorf("%s: code %q, want %q", path, envelope.Code, want.code)
			}
		}
	})
}
