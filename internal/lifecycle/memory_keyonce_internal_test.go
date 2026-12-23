package lifecycle

// A suspend's memory id and key are sent to a node at most once (B12),
// without a database: the store and the node are doubles, and each test runs
// two attempts of the stop job's suspend, as a retry does. The same paths
// through PostgreSQL and nodefake are TestMemSRRetry* in
// memory_suspend_integration_test.go. Helpers carry the keyonce prefix. No
// test prints a key: failures report ids, counts and reasons.

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/memkey"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// keyonceStore holds one sandbox's memory row and a key per memory id, as
// the store does: MarkMemorySent, RenewMemoryKey, MarkMemoryKept and the
// refusal act on that row.
type keyonceStore struct {
	Store // every other call would panic

	mu       sync.Mutex
	row      *db.MemorySnapshot
	keys     map[string][]byte
	renewed  []string // old ids
	kept     []string
	drops    []string
	refusals []string
	// refuseErrs answers RecordMemoryRefusal in turn (then nil).
	refuseErrs []error
}

func newKeyonceStore(t *testing.T, nodeKeyID string) *keyonceStore {
	t.Helper()
	s := &keyonceStore{keys: map[string][]byte{}}
	s.row = &db.MemorySnapshot{NodeID: "node-a", NodeKeyID: nodeKeyID, State: db.MemoryPending}
	s.row.MemoryID = s.newKeyLocked(t)
	return s
}

// newKeyLocked makes a memory id with a random key.
func (s *keyonceStore) newKeyLocked(t *testing.T) string {
	t.Helper()
	id := uuid.NewV7().String()
	key := make([]byte, 32)
	rand.Read(key)
	s.keys[id] = key
	return id
}

func (s *keyonceStore) MemoryOf(context.Context, uuid.UUID, string) (db.MemorySnapshot, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.row == nil {
		return db.MemorySnapshot{}, false, nil
	}
	return *s.row, true, nil
}

func (s *keyonceStore) OpenMemoryKey(_ context.Context, _ uuid.UUID, _, memoryID string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key, ok := s.keys[memoryID]
	if !ok || s.row == nil || s.row.MemoryID != memoryID {
		return nil, db.ErrNotFound
	}
	return bytes.Clone(key), nil
}

func (s *keyonceStore) MarkMemorySent(_ context.Context, memoryID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.row == nil || s.row.MemoryID != memoryID || s.row.State != db.MemoryPending {
		return db.ErrNotFound
	}
	s.row.SuspendSentAt = new(time.Now())
	return nil
}

func (s *keyonceStore) RenewMemoryKey(_ context.Context, _ uuid.UUID, _, oldMemoryID string) (db.MemorySnapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.row == nil || s.row.MemoryID != oldMemoryID || s.row.State != db.MemoryPending {
		return db.MemorySnapshot{}, db.ErrNotFound
	}
	s.renewed = append(s.renewed, oldMemoryID)
	s.drops = append(s.drops, oldMemoryID)
	next := *s.row
	next.MemoryID = uuid.NewV7().String()
	key := make([]byte, 32)
	rand.Read(key)
	s.keys[next.MemoryID] = key
	next.SuspendSentAt = nil
	s.row = &next
	return next, nil
}

func (s *keyonceStore) MarkMemoryKept(_ context.Context, memoryID string, _ int64, _ time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.row == nil || s.row.MemoryID != memoryID || s.row.State != db.MemoryPending {
		return db.ErrConflict
	}
	s.row.State = db.MemoryKept
	s.kept = append(s.kept, memoryID)
	return nil
}

func (s *keyonceStore) EnqueueMemoryDrop(_ context.Context, _ uuid.UUID, _, _, memoryID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.drops = append(s.drops, memoryID)
	return nil
}

func (s *keyonceStore) RecordMemoryRefusal(_ context.Context, _ uuid.UUID, _, memoryID, reason, _ string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.refuseErrs) > 0 {
		err := s.refuseErrs[0]
		s.refuseErrs = s.refuseErrs[1:]
		if err != nil {
			return err
		}
	}
	if s.row != nil && s.row.MemoryID == memoryID {
		s.row = nil
		s.drops = append(s.drops, memoryID)
	}
	s.refusals = append(s.refusals, reason)
	return nil
}

// keyonceSend is what one SuspendVM did on the node double.
type keyonceSend struct {
	memoryID string
	key      []byte // opened with the node's private key; nil when it did not open
}

// keyonceNode is one VM on a node with a memory key pair. suspend answers
// each SuspendVM by its number (from 1): it may change the VM and return
// an error. GetVM reports the VM.
type keyonceNode struct {
	nodev1.NodeClient // every other call would panic

	private, public []byte
	mu              sync.Mutex
	vm              *nodev1.VM
	sends           []keyonceSend
	getVMs          int
	getVMErr        error
	suspend         func(n *keyonceNode, call int, req *nodev1.SuspendVMRequest) error
}

func newKeyonceNode(t *testing.T) *keyonceNode {
	t.Helper()
	private, public, err := memkey.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	return &keyonceNode{private: private, public: public,
		vm: &nodev1.VM{SandboxId: "bx_keyonce", State: nodev1.VMState_VM_STATE_READY}}
}

func (n *keyonceNode) Info(context.Context, *nodev1.InfoRequest, ...grpc.CallOption) (*nodev1.InfoResponse, error) {
	return &nodev1.InfoResponse{
		MemorySnapshots: true, MemoryKeyPublic: n.public, MemoryKeyId: memkey.KeyID(n.public),
	}, nil
}

func (n *keyonceNode) GetVM(context.Context, *nodev1.GetVMRequest, ...grpc.CallOption) (*nodev1.VM, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.getVMs++
	if n.getVMErr != nil {
		return nil, n.getVMErr
	}
	return cloneKeyonceVM(n.vm), nil
}

func (n *keyonceNode) SuspendVM(_ context.Context, req *nodev1.SuspendVMRequest, _ ...grpc.CallOption) (*nodev1.VM, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	key, err := memkey.Open(n.private, req.GetSandboxId(), req.GetMemory().GetMemoryId(), req.GetMemory().GetSealedKey())
	if err != nil {
		key = nil
	}
	n.sends = append(n.sends, keyonceSend{memoryID: req.GetMemory().GetMemoryId(), key: key})
	if n.vm.GetState() == nodev1.VMState_VM_STATE_STOPPED {
		return cloneKeyonceVM(n.vm), nil // a repeat returns at once
	}
	if err := n.suspend(n, len(n.sends), req); err != nil {
		return nil, err
	}
	return cloneKeyonceVM(n.vm), nil
}

// keepLocked stops the VM keeping memoryID. Callers hold n.mu.
func (n *keyonceNode) keepLocked(memoryID string) {
	n.vm.State = nodev1.VMState_VM_STATE_STOPPED
	n.vm.Memory = &nodev1.MemorySnapshot{MemoryId: memoryID, SizeBytes: 4096, CreatedAtUnixMs: time.Now().UnixMilli()}
}

func cloneKeyonceVM(vm *nodev1.VM) *nodev1.VM {
	out := &nodev1.VM{SandboxId: vm.SandboxId, State: vm.State, MemoryRefused: vm.MemoryRefused}
	if vm.Memory != nil {
		out.Memory = &nodev1.MemorySnapshot{MemoryId: vm.Memory.MemoryId, SizeBytes: vm.Memory.SizeBytes,
			CreatedAtUnixMs: vm.Memory.CreatedAtUnixMs}
	}
	return out
}

// keyonceAttempts runs the stop job's suspend twice at most, as a job and
// its retry: the second runs only when the first failed. It returns both
// errors.
func keyonceAttempts(t *testing.T, st *keyonceStore, node *keyonceNode) (first, second error) {
	t.Helper()
	w := m2fixWorker(st, node)
	sbx := db.Sandbox{ID: "bx_keyonce", OwnerID: uuid.NewV7(), NodeID: new("node-a"),
		Desired: db.Resources{VCPUs: 1, MemoryMiB: 1024}}
	op := db.StopOperation{ID: "op", Memory: true}
	if _, first = w.suspendOrStop(t.Context(), t.Context(), sbx, op, 0, false, false); first == nil {
		return nil, nil
	}
	vm, second := w.suspendOrStop(t.Context(), t.Context(), sbx, op, 0, false, false)
	if second == nil && vm.GetState() != nodev1.VMState_VM_STATE_STOPPED {
		t.Fatalf("the retry returned a %s VM", vm.GetState())
	}
	return first, second
}

// TestKeyonceRetryAfterSendRenewsKey: the first SuspendVM reaches the node,
// which answers UNAVAILABLE with the VM still READY (a node that restarted
// mid-save with QEMU running). The retry asks the node, renews the id and the
// key, and sends those: two SuspendVMs with different ids and keys, the old
// id dropped, the new one kept.
func TestKeyonceRetryAfterSendRenewsKey(t *testing.T) {
	node := newKeyonceNode(t)
	node.suspend = func(n *keyonceNode, call int, req *nodev1.SuspendVMRequest) error {
		if call == 1 {
			return status.Error(codes.Unavailable, "node restarted")
		}
		n.keepLocked(req.GetMemory().GetMemoryId())
		return nil
	}
	st := newKeyonceStore(t, memkey.KeyID(node.public))
	oldID := st.row.MemoryID
	first, second := keyonceAttempts(t, st, node)
	if status.Code(first) != codes.Unavailable || second != nil {
		t.Fatalf("attempts: %v, then %v; want UNAVAILABLE, then done", first, second)
	}
	if len(node.sends) != 2 {
		t.Fatalf("%d SuspendVMs, want 2", len(node.sends))
	}
	a, b := node.sends[0], node.sends[1]
	defer clear(a.key)
	defer clear(b.key)
	if a.memoryID != oldID || b.memoryID == oldID {
		t.Fatalf("SuspendVM ids %s then %s: the retry resent the id %s", a.memoryID, b.memoryID, oldID)
	}
	if a.key == nil || b.key == nil {
		t.Fatal("a sealed key did not open with the node's key")
	}
	if bytes.Equal(a.key, b.key) {
		t.Fatal("the retry sent the same key under a new id")
	}
	if node.getVMs != 1 {
		t.Fatalf("%d GetVMs, want one, by the retry", node.getVMs)
	}
	if !slices.Equal(st.renewed, []string{oldID}) || !slices.Contains(st.drops, oldID) {
		t.Fatalf("renewed %v, drops %v; want %s renewed and dropped", st.renewed, st.drops, oldID)
	}
	if !slices.Equal(st.kept, []string{b.memoryID}) || len(st.refusals) != 0 {
		t.Fatalf("kept %v, refusals %v; want %s kept", st.kept, st.refusals, b.memoryID)
	}
}

// TestKeyonceRetryAfterKept: the first SuspendVM kept the file and its reply
// was lost. The retry finds the VM STOPPED with this id, marks it kept and
// sends nothing.
func TestKeyonceRetryAfterKept(t *testing.T) {
	node := newKeyonceNode(t)
	node.suspend = func(n *keyonceNode, _ int, req *nodev1.SuspendVMRequest) error {
		n.keepLocked(req.GetMemory().GetMemoryId())
		return status.Error(codes.Unavailable, "reply lost")
	}
	st := newKeyonceStore(t, memkey.KeyID(node.public))
	id := st.row.MemoryID
	if _, second := keyonceAttempts(t, st, node); second != nil {
		t.Fatalf("retry: %v", second)
	}
	if len(node.sends) != 1 || len(st.renewed) != 0 {
		t.Fatalf("%d SuspendVMs, renewed %v; want one and none", len(node.sends), st.renewed)
	}
	if !slices.Equal(st.kept, []string{id}) || len(st.drops) != 0 || len(st.refusals) != 0 {
		t.Fatalf("kept %v, drops %v, refusals %v; want %s kept only", st.kept, st.drops, st.refusals, id)
	}
}

// TestKeyonceRetryAfterSaveFailed: SuspendVM answered save_failed (the VM
// stopped without memory) and the refusal's record failed. The retry finds
// the VM STOPPED, records save_failed, and sends nothing.
func TestKeyonceRetryAfterSaveFailed(t *testing.T) {
	node := newKeyonceNode(t)
	node.suspend = func(n *keyonceNode, _ int, _ *nodev1.SuspendVMRequest) error {
		n.vm.State, n.vm.MemoryRefused = nodev1.VMState_VM_STATE_STOPPED, "save_failed"
		return nil
	}
	st := newKeyonceStore(t, memkey.KeyID(node.public))
	id := st.row.MemoryID
	st.refuseErrs = []error{errors.New("db: record memory refusal: connection reset")}
	if first, second := keyonceAttempts(t, st, node); first == nil || second != nil {
		t.Fatalf("attempts: %v, then %v; want a failure, then done", first, second)
	}
	if len(node.sends) != 1 || len(st.renewed) != 0 {
		t.Fatalf("%d SuspendVMs, renewed %v; want one and none", len(node.sends), st.renewed)
	}
	if !slices.Equal(st.refusals, []string{"save_failed"}) || st.row != nil || !slices.Equal(st.drops, []string{id}) {
		t.Fatalf("refusals %v, row %v, drops %v; want save_failed, no row, %s dropped", st.refusals, st.row != nil, st.drops, id)
	}
}

// TestKeyonceReplyNamesAnotherID: the STOPPED VM a SuspendVM returns holds
// another memory id than the one sent (a delayed earlier send won the stop):
// that id is dropped and ours is recorded not_kept.
func TestKeyonceReplyNamesAnotherID(t *testing.T) {
	other := uuid.NewV7().String()
	node := newKeyonceNode(t)
	node.suspend = func(n *keyonceNode, _ int, _ *nodev1.SuspendVMRequest) error {
		n.keepLocked(other)
		return nil
	}
	st := newKeyonceStore(t, memkey.KeyID(node.public))
	id := st.row.MemoryID
	if first, _ := keyonceAttempts(t, st, node); first != nil {
		t.Fatalf("suspend: %v", first)
	}
	if len(st.kept) != 0 || !slices.Equal(st.refusals, []string{db.MemoryRefusedNotKept}) {
		t.Fatalf("kept %v, refusals %v; want not_kept only", st.kept, st.refusals)
	}
	if !slices.Contains(st.drops, other) || !slices.Contains(st.drops, id) {
		t.Fatalf("drops %v, want %s and %s", st.drops, other, id)
	}
}

// TestKeyonceRetryVMGone: the retry's GetVM answers NOT_FOUND: the error
// goes to the stop job (which sorts NOT_FOUND), and nothing is sent.
func TestKeyonceRetryVMGone(t *testing.T) {
	node := newKeyonceNode(t)
	node.suspend = func(n *keyonceNode, _ int, _ *nodev1.SuspendVMRequest) error {
		n.getVMErr = status.Error(codes.NotFound, "sandbox not found")
		return status.Error(codes.Unavailable, "node restarted")
	}
	st := newKeyonceStore(t, memkey.KeyID(node.public))
	if _, second := keyonceAttempts(t, st, node); status.Code(second) != codes.NotFound {
		t.Fatalf("retry: %v, want NOT_FOUND", second)
	}
	if len(node.sends) != 1 || len(st.renewed) != 0 || len(st.refusals) != 0 {
		t.Fatalf("%d SuspendVMs, renewed %v, refusals %v; want one, none, none", len(node.sends), st.renewed, st.refusals)
	}
}

// TestKeyonceRetryDuringEarlierStop: the earlier SuspendVM is still stopping
// the VM when the retry asks (GetVM STOPPING). The retry renews the id and the
// key; the node's SuspendVM waits for that same stop and returns the VM under
// the old id. The snapshot is lost (not_kept, the old id dropped), and no
// key went out twice.
func TestKeyonceRetryDuringEarlierStop(t *testing.T) {
	node := newKeyonceNode(t)
	var firstID string
	node.suspend = func(n *keyonceNode, call int, req *nodev1.SuspendVMRequest) error {
		if call == 1 {
			firstID = req.GetMemory().GetMemoryId()
			n.vm.State = nodev1.VMState_VM_STATE_STOPPING
			return status.Error(codes.DeadlineExceeded, "suspend budget")
		}
		n.keepLocked(firstID) // the earlier stop ends
		return nil
	}
	st := newKeyonceStore(t, memkey.KeyID(node.public))
	oldID := st.row.MemoryID
	if _, second := keyonceAttempts(t, st, node); second != nil {
		t.Fatalf("retry: %v", second)
	}
	if len(node.sends) != 2 || node.sends[0].memoryID != oldID || node.sends[1].memoryID == oldID {
		t.Fatalf("SuspendVMs %d (second id renewed: %v), want 2 with a new id", len(node.sends),
			len(node.sends) == 2 && node.sends[1].memoryID != oldID)
	}
	a, b := node.sends[0], node.sends[1]
	defer clear(a.key)
	defer clear(b.key)
	if a.key == nil || b.key == nil || bytes.Equal(a.key, b.key) {
		t.Fatal("the renewed send did not carry a key of its own")
	}
	if len(st.kept) != 0 || !slices.Equal(st.refusals, []string{db.MemoryRefusedNotKept}) {
		t.Fatalf("kept %v, refusals %v; want not_kept only", st.kept, st.refusals)
	}
	if !slices.Contains(st.drops, oldID) || !slices.Contains(st.drops, b.memoryID) || st.row != nil {
		t.Fatalf("drops %v, row left %v; want both ids dropped, no row", st.drops, st.row != nil)
	}
}

// TestKeyonceCrashBeforeSend: an attempt marked the row sent and died before
// its SuspendVM. The next attempt finds the VM READY, renews (a drop of an id
// the node never got changes nothing) and keeps the new id with one send.
func TestKeyonceCrashBeforeSend(t *testing.T) {
	node := newKeyonceNode(t)
	node.suspend = func(n *keyonceNode, _ int, req *nodev1.SuspendVMRequest) error {
		n.keepLocked(req.GetMemory().GetMemoryId())
		return nil
	}
	st := newKeyonceStore(t, memkey.KeyID(node.public))
	oldID := st.row.MemoryID
	st.row.SuspendSentAt = new(time.Now())
	if first, _ := keyonceAttempts(t, st, node); first != nil {
		t.Fatalf("suspend: %v", first)
	}
	defer func() {
		for _, s := range node.sends {
			clear(s.key)
		}
	}()
	if len(node.sends) != 1 || node.sends[0].memoryID == oldID || node.getVMs != 1 {
		t.Fatalf("%d SuspendVMs (old id resent: %v), %d GetVMs; want one with a new id, one GetVM",
			len(node.sends), len(node.sends) > 0 && node.sends[0].memoryID == oldID, node.getVMs)
	}
	if !slices.Equal(st.drops, []string{oldID}) || !slices.Equal(st.kept, []string{node.sends[0].memoryID}) {
		t.Fatalf("drops %v, kept %v; want %s dropped and the new id kept", st.drops, st.kept, oldID)
	}
}
