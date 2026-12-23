package lifecycle

// Fixes from the M2 review (B6F) that need no database: the drop of a file a
// node kept after its row was erased, the drop job on a node that lost the
// feature, and which resumes count as restored from memory. The store and the
// node are doubles; the same paths through PostgreSQL are in
// memory_suspend_integration_test.go and memory_drop_integration_test.go.
// Helpers carry the m2fix prefix. No test prints a key.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/memkey"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// m2fixStore is the memory part of the store for one sandbox: memoryOf
// answers MemoryOf in turn (the last answer repeats), and the drop jobs and
// refusals are recorded.
type m2fixStore struct {
	Store // every other call would panic

	mu       sync.Mutex
	memoryOf []m2fixRow
	calls    int
	keptErr  error
	drops    []db.MemoryDropPayload
	refusals []string
	node     db.Node
	nodeErr  error
	openErr  error
}

// m2fixRow is one answer of MemoryOf.
type m2fixRow struct {
	m  db.MemorySnapshot
	ok bool
}

func (s *m2fixStore) MemoryOf(context.Context, uuid.UUID, string) (db.MemorySnapshot, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.memoryOf[min(s.calls, len(s.memoryOf)-1)]
	s.calls++
	return r.m, r.ok, nil
}

func (s *m2fixStore) OpenMemoryKey(context.Context, uuid.UUID, string, string) ([]byte, error) {
	if s.openErr != nil {
		return nil, s.openErr
	}
	return make([]byte, 32), nil
}

func (s *m2fixStore) MarkMemoryKept(context.Context, string, int64, time.Time) error {
	return s.keptErr
}

// MarkMemorySent: the rows of these tests were never sent before (B12).
func (s *m2fixStore) MarkMemorySent(context.Context, string) error { return nil }

func (s *m2fixStore) EnqueueMemoryDrop(_ context.Context, _ uuid.UUID, _, nodeID, memoryID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.drops = append(s.drops, db.MemoryDropPayload{NodeID: nodeID, MemoryID: memoryID})
	return nil
}

func (s *m2fixStore) RecordMemoryRefusal(_ context.Context, _ uuid.UUID, _, _, reason, _ string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.refusals = append(s.refusals, reason)
	return nil
}

func (s *m2fixStore) Node(context.Context, string) (db.Node, error) {
	return s.node, s.nodeErr
}

// m2fixNode reports a memory key and keeps every suspend's memory.
type m2fixNode struct {
	nodev1.NodeClient // every other call would panic

	public []byte
}

func (n *m2fixNode) Info(context.Context, *nodev1.InfoRequest, ...grpc.CallOption) (*nodev1.InfoResponse, error) {
	return &nodev1.InfoResponse{
		MemorySnapshots: true, MemoryKeyPublic: n.public, MemoryKeyId: memkey.KeyID(n.public),
	}, nil
}

func (n *m2fixNode) SuspendVM(_ context.Context, req *nodev1.SuspendVMRequest, _ ...grpc.CallOption) (*nodev1.VM, error) {
	return &nodev1.VM{
		SandboxId: req.GetSandboxId(), State: nodev1.VMState_VM_STATE_STOPPED,
		Memory: &nodev1.MemorySnapshot{MemoryId: req.GetMemory().GetMemoryId(), SizeBytes: 4096},
	}, nil
}

// m2fixWorker is a worker over st and node with memory snapshots on.
func m2fixWorker(st Store, node NodeClient) *Worker {
	return &Worker{
		store: st, log: slog.New(slog.DiscardHandler), memorySnapshots: true,
		retryBase: DefaultRetryBase, maxBackoff: DefaultMaxBackoff,
		dial: func(string) (NodeClient, io.Closer, error) { return node, io.NopCloser(nil), nil },
	}
}

// TestM2fixKeptAfterErase (review finding 2): SuspendVM keeps the file, and
// MarkMemoryKept finds no pending row. When the row is gone (the owner
// erased the snapshot while the suspend waited for a booting VM, and the
// erase's drop job ran before the file existed) one drop job is queued for
// that file on that node; a row with that id (a repeat, or a resume that took
// it since) queues none. The stop goes on either way.
func TestM2fixKeptAfterErase(t *testing.T) {
	_, public, err := memkey.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	pending := db.MemorySnapshot{
		MemoryID: "0193a000-0000-7000-8000-000000000001", NodeID: "node-a",
		NodeKeyID: memkey.KeyID(public), State: db.MemoryPending,
	}
	kept, resuming := pending, pending
	kept.State, resuming.State = db.MemoryKept, db.MemoryResuming
	other := pending
	other.MemoryID, other.State = "0193a000-0000-7000-8000-000000000002", db.MemoryPending
	for _, tc := range []struct {
		name  string
		after m2fixRow
		drops int
	}{
		{"row erased", m2fixRow{}, 1},
		{"row erased, a new suspend's row", m2fixRow{other, true}, 1},
		{"repeat: kept", m2fixRow{kept, true}, 0},
		{"taken by a resume", m2fixRow{resuming, true}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := &m2fixStore{memoryOf: []m2fixRow{{pending, true}, tc.after}, keptErr: db.ErrConflict}
			w := m2fixWorker(st, &m2fixNode{public: public})
			sbx := db.Sandbox{ID: "bx_m2fix", OwnerID: uuid.NewV7(), NodeID: new("node-a"),
				Desired: db.Resources{VCPUs: 1, MemoryMiB: 1024}}
			vm, err := w.suspendOrStop(t.Context(), t.Context(), sbx,
				db.StopOperation{ID: "op", Memory: true}, 0, false, false)
			if err != nil || vm.GetState() != nodev1.VMState_VM_STATE_STOPPED {
				t.Fatalf("suspend: %s (%v), want the STOPPED VM", vm.GetState(), err)
			}
			if len(st.drops) != tc.drops {
				t.Fatalf("%d drop jobs, want %d", len(st.drops), tc.drops)
			}
			if tc.drops > 0 && st.drops[0] != (db.MemoryDropPayload{NodeID: "node-a", MemoryID: pending.MemoryID}) {
				t.Fatalf("drop job %+v, want node-a and %s", st.drops[0], pending.MemoryID)
			}
			if len(st.refusals) != 0 {
				t.Fatalf("refusals %v recorded for a kept file", st.refusals)
			}
		})
	}
}

// TestM2fixDropMemoryNode (review nit): a drop job whose node is known, not
// forgotten, but does not report the memory feature now (a rollback keeps
// the file) is not done: it retries with backoff. A forgotten node, or one
// with no row, holds nothing: done.
func TestM2fixDropMemoryNode(t *testing.T) {
	sandboxID := "bx_m2fix"
	payload := `{"NodeID":"node-a","MemoryID":"0193a000-0000-7000-8000-000000000001"}`
	for _, tc := range []struct {
		name  string
		node  db.Node
		err   error
		retry bool
	}{
		{"feature gone", db.Node{ID: "node-a", Features: []string{db.FeatureErase}}, nil, true},
		{"forgotten", db.Node{ID: "node-a", ForgottenAt: new(time.Now())}, nil, false},
		{"no node row", db.Node{}, db.ErrNotFound, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := &m2fixStore{node: tc.node, nodeErr: tc.err}
			w := m2fixWorker(st, nil)
			err := w.dropMemory(t.Context(), db.Job{SandboxID: &sandboxID, Payload: payload, Attempts: 1}, nil)
			re, isRetry := errors.AsType[*RetryError](err)
			switch {
			case tc.retry && (!isRetry || re.Permanent || re.Backoff <= 0):
				t.Fatalf("dropMemory = %v, want a retry with backoff", err)
			case !tc.retry && err != nil:
				t.Fatalf("dropMemory = %v, want done", err)
			}
		})
	}
}

// TestM2fixResumedFromMemory (review finding 4): only a resume that carried a
// memory id runs from memory; a VM still READY from an earlier memory resume
// reports RESTORED_FROM_MEMORY to a resume without one, which must still put
// its environment in force.
func TestM2fixResumedFromMemory(t *testing.T) {
	fromMemory := &nodev1.VM{RestoredFrom: nodev1.RestoredFrom_RESTORED_FROM_MEMORY}
	fromDisk := &nodev1.VM{RestoredFrom: nodev1.RestoredFrom_RESTORED_FROM_DISK}
	for _, tc := range []struct {
		name     string
		memoryID string
		vm       *nodev1.VM
		want     bool
	}{
		{"memory resume restored", "m1", fromMemory, true},
		{"memory resume booted the disk", "m1", fromDisk, false},
		{"resume without memory, VM from an earlier one", "", fromMemory, false},
		{"resume without memory", "", fromDisk, false},
	} {
		if got := resumedFromMemory(db.ResumePayload{MemoryID: tc.memoryID}, tc.vm); got != tc.want {
			t.Errorf("%s: resumedFromMemory = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestM2fixResumeMemoryErrors (review finding 3): the memory is worked out
// before Started is committed, so its errors are sorted there. A transient
// one (the store unreachable) is a retry that still sends the memory next
// time; a row gone or a key no retry makes usable boots the disk at once
// (interrupted), as the retry after Started did before.
func TestM2fixResumeMemoryErrors(t *testing.T) {
	_, public, err := memkey.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	resuming := db.MemorySnapshot{
		MemoryID: "0193a000-0000-7000-8000-000000000001", NodeID: "node-a",
		NodeKeyID: memkey.KeyID(public), State: db.MemoryResuming,
	}
	for _, tc := range []struct {
		name    string
		openErr error
		refused string
		retry   bool
	}{
		{"sealed", nil, "", false},
		{"store unreachable", errors.New("db: open memory key: connection reset"), "", true},
		{"row gone", db.ErrNotFound, db.MemoryRefusedInterrupted, false},
		{"key does not open", fmt.Errorf("%w: x does not open", db.ErrMemoryKeyUnusable), db.MemoryRefusedInterrupted, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := &m2fixStore{memoryOf: []m2fixRow{{resuming, true}}, openErr: tc.openErr}
			node := &m2fixNode{public: public}
			w := m2fixWorker(st, node)
			sbx := db.Sandbox{ID: "bx_m2fix", OwnerID: uuid.NewV7(), NodeID: new("node-a")}
			memory, refused, err := w.resumeMemory(t.Context(), t.Context(), node, sbx,
				db.ResumePayload{MemoryID: resuming.MemoryID})
			if (err != nil) != tc.retry || refused != tc.refused {
				t.Fatalf("resumeMemory: refused %q, err %v; want %q, error %v", refused, err, tc.refused, tc.retry)
			}
			if wantKey := tc.openErr == nil; (memory != nil) != wantKey {
				t.Fatalf("memory sent %v, want %v", memory != nil, wantKey)
			}
		})
	}
}
