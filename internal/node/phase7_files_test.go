package node

import (
	"context"
	"sync"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// phase7FilesGuest is a guest that answers the three Phase 7 file calls with
// canned results (or err) and keeps the requests it got.
type phase7FilesGuest struct {
	guestv1.UnimplementedGuestServer
	err error

	mu      sync.Mutex
	search  []*guestv1.SearchFilesRequest
	find    []*guestv1.FindInFilesRequest
	replace []*guestv1.ReplaceInFilesRequest
}

func (g *phase7FilesGuest) Ping(context.Context, *guestv1.PingRequest) (*guestv1.PingResponse, error) {
	return &guestv1.PingResponse{Version: "phase7-files"}, nil
}

// phase7SearchResult, phase7FindResult and phase7ReplaceResult are what the
// guest answers: every field set, so a proxy that drops one is seen.
var (
	phase7SearchResult = &nodev1.SearchFilesResponse{
		Paths: []string{"/home/user/a.py", "/tmp/b.py"}, Truncated: true, Errors: []string{"/home/user/x: permission denied"},
	}
	phase7FindResult = &nodev1.FindInFilesResponse{
		Matches:   []*nodev1.FindMatch{{Path: "/home/user/a.py", Line: 7, Content: "beta"}},
		Truncated: true, Errors: []string{"/home/user/x: permission denied"},
	}
	phase7ReplaceResult = &nodev1.ReplaceInFilesResponse{Results: []*nodev1.ReplaceResult{
		{Path: "a.py", Ok: true, Replacements: 3}, {Path: "b.py", Error: "is_symlink"},
	}}
)

func (g *phase7FilesGuest) SearchFiles(_ context.Context, req *guestv1.SearchFilesRequest) (*nodev1.SearchFilesResponse, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.search = append(g.search, req)
	if g.err != nil {
		return nil, g.err
	}
	return phase7SearchResult, nil
}

func (g *phase7FilesGuest) FindInFiles(_ context.Context, req *guestv1.FindInFilesRequest) (*nodev1.FindInFilesResponse, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.find = append(g.find, req)
	if g.err != nil {
		return nil, g.err
	}
	return phase7FindResult, nil
}

func (g *phase7FilesGuest) ReplaceInFiles(_ context.Context, req *guestv1.ReplaceInFilesRequest) (*nodev1.ReplaceInFilesResponse, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.replace = append(g.replace, req)
	if g.err != nil {
		return nil, g.err
	}
	return phase7ReplaceResult, nil
}

// phase7FileCalls is one call of each Phase 7 file RPC on sandbox id.
func phase7FileCalls(id string) []struct {
	name string
	run  func(context.Context, nodev1.NodeClient) error
} {
	return []struct {
		name string
		run  func(context.Context, nodev1.NodeClient) error
	}{
		{"SearchFiles", func(ctx context.Context, c nodev1.NodeClient) error {
			_, err := c.SearchFiles(ctx, &nodev1.SearchFilesRequest{SandboxId: id, Path: "/home/user", Pattern: "*.py"})
			return err
		}},
		{"FindInFiles", func(ctx context.Context, c nodev1.NodeClient) error {
			_, err := c.FindInFiles(ctx, &nodev1.FindInFilesRequest{SandboxId: id, Path: "/home/user", Pattern: "beta"})
			return err
		}},
		{"ReplaceInFiles", func(ctx context.Context, c nodev1.NodeClient) error {
			_, err := c.ReplaceInFiles(ctx, &nodev1.ReplaceInFilesRequest{SandboxId: id, Paths: []string{"a.py"}, Pattern: "a", NewValue: "b"})
			return err
		}},
	}
}

// TestPhase7FilesForwarding: each call reaches the guest with every field and
// its answer comes back whole.
func TestPhase7FilesForwarding(t *testing.T) {
	g := &phase7FilesGuest{}
	h, id := phase1Harness(t, g, nil)
	client := startNodeClient(t, h)

	search, err := client.SearchFiles(t.Context(), &nodev1.SearchFilesRequest{SandboxId: id, Path: "/home/user/p", Pattern: "*.py"})
	if err != nil || !proto.Equal(search, phase7SearchResult) {
		t.Errorf("SearchFiles = %v, %v, want %v", search, err, phase7SearchResult)
	}
	find, err := client.FindInFiles(t.Context(), &nodev1.FindInFilesRequest{SandboxId: id, Path: "/tmp", Pattern: "b.t", Regex: true})
	if err != nil || !proto.Equal(find, phase7FindResult) {
		t.Errorf("FindInFiles = %v, %v, want %v", find, err, phase7FindResult)
	}
	replace, err := client.ReplaceInFiles(t.Context(), &nodev1.ReplaceInFilesRequest{
		SandboxId: id, Paths: []string{"a.py", "b.py"}, Pattern: "old", NewValue: "new",
	})
	if err != nil || !proto.Equal(replace, phase7ReplaceResult) {
		t.Errorf("ReplaceInFiles = %v, %v, want %v", replace, err, phase7ReplaceResult)
	}

	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.search) != 1 || !proto.Equal(g.search[0], &guestv1.SearchFilesRequest{Path: "/home/user/p", Pattern: "*.py"}) {
		t.Errorf("the guest got SearchFiles %v", g.search)
	}
	if len(g.find) != 1 || !proto.Equal(g.find[0], &guestv1.FindInFilesRequest{Path: "/tmp", Pattern: "b.t", Regex: true}) {
		t.Errorf("the guest got FindInFiles %v", g.find)
	}
	if len(g.replace) != 1 || !proto.Equal(g.replace[0], &guestv1.ReplaceInFilesRequest{
		Paths: []string{"a.py", "b.py"}, Pattern: "old", NewValue: "new",
	}) {
		t.Errorf("the guest got ReplaceInFiles %v", g.replace)
	}
}

// TestPhase7FilesGuestErrors: the guest's status passes through unchanged,
// and a guest that predates the calls is UNIMPLEMENTED.
func TestPhase7FilesGuestErrors(t *testing.T) {
	for _, tc := range []struct {
		name  string
		guest guestv1.GuestServer
		want  codes.Code
	}{
		{"InvalidArgument", &phase7FilesGuest{err: status.Error(codes.InvalidArgument, "a symlink is on the way")}, codes.InvalidArgument},
		{"NotFound", &phase7FilesGuest{err: status.Error(codes.NotFound, "no such directory")}, codes.NotFound},
		{"Internal", &phase7FilesGuest{err: status.Error(codes.Internal, "file helper protocol")}, codes.Internal},
		{"OldGuest", &phase1Guest{}, codes.Unimplemented},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, id := phase1Harness(t, tc.guest, nil)
			client := startNodeClient(t, h)
			for _, call := range phase7FileCalls(id) {
				if err := call.run(t.Context(), client); status.Code(err) != tc.want {
					t.Errorf("%s = %v, want code %v", call.name, err, tc.want)
				}
			}
		})
	}
}

// TestPhase7FilesGates: an unknown sandbox is NOT_FOUND, one that is not
// ready FAILED_PRECONDITION, and a deleting one NOT_FOUND, with the guest
// never called.
func TestPhase7FilesGates(t *testing.T) {
	t.Run("unknown", func(t *testing.T) {
		client := startNodeClient(t, newHarness(t, harnessOptions{}))
		for _, call := range phase7FileCalls(ids.Sandbox()) {
			if err := call.run(t.Context(), client); status.Code(err) != codes.NotFound {
				t.Errorf("%s = %v, want NotFound", call.name, err)
			}
		}
	})
	t.Run("stopped", func(t *testing.T) {
		g := &phase7FilesGuest{}
		h, id := phase1Harness(t, g, nil)
		if _, err := h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: id, GraceSeconds: 1}); err != nil {
			t.Fatalf("StopVM: %v", err)
		}
		client := startNodeClient(t, h)
		for _, call := range phase7FileCalls(id) {
			if err := call.run(t.Context(), client); status.Code(err) != codes.FailedPrecondition {
				t.Errorf("%s = %v, want FailedPrecondition", call.name, err)
			}
		}
		g.mu.Lock()
		defer g.mu.Unlock()
		if len(g.search)+len(g.find)+len(g.replace) != 0 {
			t.Errorf("the guest of a stopped sandbox was called: %d search, %d find, %d replace", len(g.search), len(g.find), len(g.replace))
		}
	})
	t.Run("deleting", func(t *testing.T) {
		h, id := phase1Harness(t, &phase7FilesGuest{}, nil)
		v, err := h.mg.lookup(id)
		if err != nil {
			t.Fatal(err)
		}
		v.mu.Lock()
		v.deleting = true
		v.mu.Unlock()
		client := startNodeClient(t, h)
		for _, call := range phase7FileCalls(id) {
			if err := call.run(t.Context(), client); status.Code(err) != codes.NotFound {
				t.Errorf("%s = %v, want NotFound", call.name, err)
			}
		}
	})
}

// TestInfoReportsFileSearch: the node says it has the three calls, so the
// suite's FileSearch group runs against it.
func TestInfoReportsFileSearch(t *testing.T) {
	client := startNodeClient(t, newHarness(t, harnessOptions{}))
	info, err := client.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if !info.GetFileSearch() {
		t.Error("Info.file_search is false")
	}
}
