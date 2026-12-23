package lifecycle

// A node with memory snapshots off (B13): the server records its own reason,
// node_disabled, and never waits for one from the node, which hides
// VM.memory_refused. The store and the node are doubles; the same paths
// through PostgreSQL and nodefake are TestMemSR* in
// memory_suspend_integration_test.go. Helpers carry the nodeoff prefix. No
// test prints a key.

import (
	"context"
	"io"
	"log/slog"
	"slices"
	"sync"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/memkey"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// nodeoffNode answers Info with info and GetVM with vms (NOT_FOUND for an
// id not in it).
type nodeoffNode struct {
	nodev1.NodeClient // every other call would panic

	info *nodev1.InfoResponse
	vms  map[string]*nodev1.VM
}

func (n *nodeoffNode) Info(context.Context, *nodev1.InfoRequest, ...grpc.CallOption) (*nodev1.InfoResponse, error) {
	return n.info, nil
}

func (n *nodeoffNode) GetVM(_ context.Context, req *nodev1.GetVMRequest, _ ...grpc.CallOption) (*nodev1.VM, error) {
	if vm, ok := n.vms[req.GetSandboxId()]; ok {
		return vm, nil
	}
	return nil, status.Error(codes.NotFound, "no such VM")
}

// nodeoffStore records the reasons of the erases (the selector's fields are
// private to internal/db: the tests keep one row).
type nodeoffStore struct {
	Store // every other call would panic

	mu      sync.Mutex
	reasons []string
}

func (s *nodeoffStore) EraseMemory(_ context.Context, _ db.MemorySelector, reason string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reasons = append(s.reasons, reason)
	return 1, nil
}

// TestNodeoffMemoryNodeKey: a node that reports the feature off is
// node_disabled whatever its key says; a key that is not the row's is the
// caller's reason; the row's key is usable.
func TestNodeoffMemoryNodeKey(t *testing.T) {
	_, public, err := memkey.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	keyID := memkey.KeyID(public)
	for _, tc := range []struct {
		name    string
		info    *nodev1.InfoResponse
		keyID   string
		refusal string
		usable  bool
	}{
		{"feature off, key matches", &nodev1.InfoResponse{MemoryKeyPublic: public, MemoryKeyId: keyID}, keyID, db.MemoryRefusedNodeDisabled, false},
		{"feature off, no key", &nodev1.InfoResponse{}, keyID, db.MemoryRefusedNodeDisabled, false},
		{"feature off, key differs", &nodev1.InfoResponse{MemoryKeyPublic: public, MemoryKeyId: keyID}, "other", db.MemoryRefusedNodeDisabled, false},
		{"feature on, key differs", &nodev1.InfoResponse{MemorySnapshots: true, MemoryKeyPublic: public, MemoryKeyId: keyID}, "other", "caller", false},
		{"feature on, no key", &nodev1.InfoResponse{MemorySnapshots: true}, keyID, "caller", false},
		{"feature on, row has no key", &nodev1.InfoResponse{MemorySnapshots: true, MemoryKeyPublic: public, MemoryKeyId: keyID}, "", "caller", false},
		{"feature on, key matches", &nodev1.InfoResponse{MemorySnapshots: true, MemoryKeyPublic: public, MemoryKeyId: keyID}, keyID, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, refusal, err := memoryNodeKey(t.Context(), &nodeoffNode{info: tc.info}, tc.keyID, "caller")
			if err != nil {
				t.Fatal(err)
			}
			if refusal != tc.refusal || (len(got) > 0) != tc.usable {
				t.Fatalf("refusal %q, key returned %v; want %q and %v", refusal, len(got) > 0, tc.refusal, tc.usable)
			}
		})
	}
}

// TestNodeoffReconcileReason: a kept row whose VM shows no memory is erased
// with the VM's own reason when it has one, node_disabled when the node
// reports the feature off, interrupted otherwise; a VM that still shows the
// row's memory id is left alone, feature or not.
func TestNodeoffReconcileReason(t *testing.T) {
	const mid = "0193a000-0000-7000-8000-000000000001"
	for _, tc := range []struct {
		name string
		off  bool
		vm   *nodev1.VM
		want string // "" = no erase
	}{
		{"off, no reason", true, &nodev1.VM{SandboxId: "bx_a"}, db.MemoryRefusedNodeDisabled},
		{"off, VM reason wins", true, &nodev1.VM{SandboxId: "bx_a", MemoryRefused: "version"}, "version"},
		{"off, VM missing", true, nil, db.MemoryRefusedNodeDisabled},
		{"on, no reason", false, &nodev1.VM{SandboxId: "bx_a"}, db.MemoryRefusedInterrupted},
		{"on, VM reason", false, &nodev1.VM{SandboxId: "bx_a", MemoryRefused: "version"}, "version"},
		{"off, VM still has the memory", true, &nodev1.VM{SandboxId: "bx_a", Memory: &nodev1.MemorySnapshot{MemoryId: mid}}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := &nodeoffNode{vms: map[string]*nodev1.VM{}}
			var vms []*nodev1.VM
			if tc.vm != nil {
				node.vms["bx_a"] = tc.vm
				vms = append(vms, tc.vm)
			}
			st := &nodeoffStore{}
			w := &Worker{
				store: st, log: slog.New(slog.DiscardHandler),
				dial: func(string) (NodeClient, io.Closer, error) { return node, io.NopCloser(nil), nil },
			}
			kept := []db.MemorySnapshot{{MemoryID: mid, SandboxID: "bx_a", NodeID: "node-a", State: db.MemoryKept}}
			w.reconcileMemory(t.Context(), "node-a", kept, vms, tc.off)
			var want []string
			if tc.want != "" {
				want = []string{tc.want}
			}
			if !slices.Equal(st.reasons, want) {
				t.Fatalf("erased with %q, want %q", st.reasons, want)
			}
		})
	}
}
