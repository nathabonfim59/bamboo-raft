package nodefake

// Phase 5: memory snapshots and the warm pool (node.proto, "Phase 5").
//
// A fake VM's "RAM" is what the fake keeps for it outside its disk: its
// environment (phase4_env.go, under ramDir) and its detached processes,
// which are host processes. A suspend stops those processes (SIGSTOP) and
// keeps the environment; a memory resume continues them (SIGCONT); any
// other way the snapshot ends kills them and forgets the environment, as a
// disk boot would. The key opens with the fake's own memory key pair and is
// kept, opened, in the fake's memory; a real node never does that.
//
// The fake is strict where the contract is: one use, erased by every path
// the contract names, the key bound to sandbox and memory id, the size and
// key pair checked. Steps that only a real node can fail (the guest's
// preparation, the save, the load) fail on demand through BreakMemory.

import (
	"cmp"
	"context"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/nathabonfim59/bamboo-raft/internal/memkey"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// MemoryStep names a step of a SuspendVM or of a memory resume, for
// BreakMemory.
type MemoryStep string

// The steps BreakMemory can fail.
const (
	StepPrepare MemoryStep = "prepare" // SuspendVM: the guest freezes and syncs
	StepSave    MemoryStep = "save"    // SuspendVM: the RAM is written
	StepOpen    MemoryStep = "open"    // StartVM: the snapshot is checked and opened
	StepLoad    MemoryStep = "load"    // StartVM: the RAM is loaded
	StepResumed MemoryStep = "resumed" // StartVM: the guest finishes its resume
)

// The VM.memory_refused values the fake gives (node.proto).
const (
	RefusedFailed     = "failed"
	RefusedHydrating  = "hydrating"
	RefusedNoKey      = "no_key"
	RefusedGuest      = "guest"
	RefusedSaveFailed = "save_failed"
	RefusedMissing    = "missing"
	RefusedResources  = "resources"
	RefusedVersion    = "version"
	RefusedCorrupt    = "corrupt"
	RefusedLoadFailed = "load_failed"
)

// phase5 is the fake's Phase 5 state, embedded in Node. Everything but the
// settings is guarded by Node.mu.
type phase5 struct {
	// DisablePhase5 makes the fake a node of the previous phase: Info reports
	// no Phase 5 capability, the RPCs are UNIMPLEMENTED and the new request
	// fields are ignored. Set before use.
	DisablePhase5 bool

	keyPrivate, keyPublic []byte
	keyID                 string

	mems     map[string]*memory // memory snapshots of STOPPED VMs
	refused  map[string]string  // VM.memory_refused
	restored map[string]nodev1.RestoredFrom
	pool     map[string]bool   // VM.pool
	assigned map[string]string // hostname given by AssignVM
	breaks   map[breakKey]string
}

type breakKey struct {
	sandbox string
	step    MemoryStep
}

// memory is one memory snapshot.
type memory struct {
	snap      *nodev1.MemorySnapshot
	keyID     string
	key       []byte // opened; the fake's stand-in for the encrypted file
	resources *nodev1.Resources
}

func newPhase5() phase5 {
	private, public, err := memkey.GenerateKey()
	if err != nil {
		panic("nodefake: memory key pair: " + err.Error()) // crypto/rand does not fail
	}
	return phase5{
		keyPrivate: private,
		keyPublic:  public,
		keyID:      memkey.KeyID(public),
		mems:       map[string]*memory{},
		refused:    map[string]string{},
		restored:   map[string]nodev1.RestoredFrom{},
		pool:       map[string]bool{},
		assigned:   map[string]string{},
		breaks:     map[breakKey]string{},
	}
}

// phase5Enabled is the guard of every Phase 5 RPC.
func (n *Node) phase5Enabled(rpc string) error {
	if n.DisablePhase5 {
		return status.Errorf(codes.Unimplemented, "%s: this node predates it", rpc)
	}
	return nil
}

// BreakMemory makes the next pass of a sandbox's suspend or memory resume
// through step fail with refused as VM.memory_refused, once. The contract's
// fallback follows: a stop as by StopVM, or a disk boot.
func (n *Node) BreakMemory(sandboxID string, step MemoryStep, refused string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.breaks[breakKey{sandboxID, step}] = refused
}

// brokenLocked takes a BreakMemory for step. Callers hold n.mu.
func (n *Node) brokenLocked(id string, step MemoryStep) string {
	k := breakKey{id, step}
	r := n.breaks[k]
	delete(n.breaks, k)
	return r
}

// ReplaceMemoryKey simulates a node start with a new memory key pair (the
// old one lost or replaced): every memory snapshot is erased with
// memory_refused "version", and Info reports the new public key.
func (n *Node) ReplaceMemoryKey() error {
	private, public, err := memkey.GenerateKey()
	if err != nil {
		return err
	}
	n.mu.Lock()
	n.keyPrivate, n.keyPublic, n.keyID = private, public, memkey.KeyID(public)
	var erased []string
	for id := range n.mems {
		n.eraseMemoryLocked(id)
		n.refused[id] = RefusedVersion
		erased = append(erased, id)
	}
	n.mu.Unlock()
	for _, id := range erased {
		n.killProcs(id, true)
	}
	return nil
}

// phase5ViewLocked adds the Phase 5 fields to a copy of a VM. Callers hold
// n.mu.
func (n *Node) phase5ViewLocked(out *nodev1.VM) {
	if n.DisablePhase5 {
		return
	}
	id := out.SandboxId
	if m := n.mems[id]; m != nil && out.State == nodev1.VMState_VM_STATE_STOPPED {
		out.Memory = proto.CloneOf(m.snap)
	}
	out.MemoryRefused = n.refused[id]
	out.RestoredFrom = n.restored[id]
	out.Pool = n.pool[id]
}

// memoryBytesLocked is the disk space of all memory snapshots. Callers hold
// n.mu.
func (n *Node) memoryBytesLocked() uint64 {
	var total uint64
	for _, m := range n.mems {
		total += m.snap.SizeBytes
	}
	return total
}

// forgetPhase5Locked drops everything Phase 5 knows of a deleted VM.
// Callers hold n.mu.
func (n *Node) forgetPhase5Locked(id string) {
	n.eraseMemoryLocked(id)
	delete(n.refused, id)
	delete(n.restored, id)
	delete(n.pool, id)
	delete(n.assigned, id)
	for k := range n.breaks {
		if k.sandbox == id {
			delete(n.breaks, k)
		}
	}
}

// eraseMemoryLocked erases a VM's memory snapshot, if any: its suspended
// journals end LOST, its environment is gone, and its stopped processes are
// marked for killProcs(id, true), which the caller runs after unlocking.
// Callers hold n.mu.
func (n *Node) eraseMemoryLocked(id string) bool {
	if n.mems[id] == nil {
		return false
	}
	delete(n.mems, id)
	n.endCommandsLocked(id, nodev1.CommandStatus_COMMAND_STATUS_LOST, false)
	n.endRAMLocked(id)
	return true
}

// checkMemoryKey checks a MemoryKey's form (node.proto: SuspendVM).
func checkMemoryKey(m *nodev1.MemoryKey) error {
	switch {
	case m == nil:
		return status.Error(codes.InvalidArgument, "memory is required")
	case !memkey.ValidMemoryID(m.GetMemoryId()):
		return status.Errorf(codes.InvalidArgument, "bad memory_id %q", m.GetMemoryId())
	case m.GetKeyId() == "":
		return status.Error(codes.InvalidArgument, "key_id is required")
	case len(m.GetSealedKey()) == 0 || len(m.GetSealedKey()) > memkey.MaxSealedSize:
		return status.Errorf(codes.InvalidArgument, "sealed_key of %d bytes, want 1 to %d", len(m.GetSealedKey()), memkey.MaxSealedSize)
	}
	return nil
}

// openKeyLocked opens a sealed key with the fake's key pair; nil when it
// does not open or was sealed to another pair. Callers hold n.mu.
func (n *Node) openKeyLocked(id string, m *nodev1.MemoryKey) []byte {
	if m.GetKeyId() != n.keyID {
		return nil
	}
	key, err := memkey.Open(n.keyPrivate, id, m.GetMemoryId(), m.GetSealedKey())
	if err != nil {
		return nil
	}
	return key
}

// signalProcsLocked sends sig to the process groups of a VM's running detached
// processes. Callers hold n.mu.
func (n *Node) signalProcsLocked(id string, sig syscall.Signal) {
	for _, p := range n.procs[id] {
		if p.rec.State == nodev1.ProcessState_PROCESS_STATE_RUNNING {
			syscall.Kill(-p.cmd.Process.Pid, sig)
		}
	}
}

// --- SuspendVM ---------------------------------------------------------------------

// SuspendVM implements nodev1.NodeServer (node.proto: SuspendVM).
func (n *Node) SuspendVM(ctx context.Context, req *nodev1.SuspendVMRequest) (*nodev1.VM, error) {
	if err := n.phase5Enabled("SuspendVM"); err != nil {
		return nil, err
	}
	if err := checkMemoryKey(req.GetMemory()); err != nil {
		return nil, err
	}
	id := req.GetSandboxId()
	n.mu.Lock()
	vm, ok := n.vms[id]
	if !ok {
		n.mu.Unlock()
		return nil, status.Errorf(codes.NotFound, "sandbox %s not found", id)
	}
	refuse := ""
	switch vm.State {
	case nodev1.VMState_VM_STATE_STOPPED:
		out := n.viewLocked(vm)
		n.mu.Unlock()
		return out, nil
	case nodev1.VMState_VM_STATE_BOOTING:
		n.mu.Unlock()
		return nil, status.Errorf(codes.FailedPrecondition, "sandbox %s is booting", id)
	case nodev1.VMState_VM_STATE_STOPPING:
		n.mu.Unlock()
		return n.waitState(id, vm, nodev1.VMState_VM_STATE_STOPPED)
	case nodev1.VMState_VM_STATE_FAILED:
		refuse = RefusedFailed
	}
	n.refreshLocked(vm)
	key := n.openKeyLocked(id, req.GetMemory())
	switch {
	case refuse != "":
	case key == nil:
		refuse = RefusedNoKey
	case !vm.GetHydration().GetHydrated():
		refuse = RefusedHydrating
	default:
		refuse = cmp.Or(n.brokenLocked(id, StepPrepare), n.brokenLocked(id, StepSave))
	}
	if refuse != "" {
		n.mu.Unlock()
		out, err := n.StopVM(ctx, &nodev1.StopVMRequest{SandboxId: id, GraceSeconds: req.GetGraceSeconds()})
		if err != nil {
			return nil, err
		}
		n.mu.Lock()
		defer n.mu.Unlock()
		if n.vms[id] != vm {
			return out, nil
		}
		n.refused[id] = refuse
		return n.viewLocked(vm), nil
	}

	// The guest freezes: nothing of the user runs from here on. Execs lose
	// their stream; detached processes are drained and stay suspended.
	vm.State = nodev1.VMState_VM_STATE_STOPPING
	n.signalProcsLocked(id, syscall.SIGSTOP)
	for ex := range n.execs {
		if ex.sandbox == id && ex.j != nil {
			n.cutExecLocked(ex, nodev1.CommandStatus_COMMAND_STATUS_LOST, status.Errorf(codes.Unavailable, "sandbox %s was suspended", id))
		}
	}
	for key, j := range n.journals {
		if key.sandbox == id && j.end == nil && j.processID != 0 {
			n.followLocked(j, false)
		}
	}
	n.mu.Unlock()

	n.endPhase3(id, true)

	n.mu.Lock()
	defer n.mu.Unlock()
	if n.vms[id] != vm {
		return nil, status.Errorf(codes.Aborted, "sandbox %s was deleted while stopping", id)
	}
	n.pauseLazyLocked(id, time.Now())
	vm.State = nodev1.VMState_VM_STATE_STOPPED
	vm.Error = ""
	delete(n.held, id)
	delete(n.refused, id)
	n.mems[id] = &memory{
		snap: &nodev1.MemorySnapshot{
			MemoryId:        req.GetMemory().GetMemoryId(),
			SizeBytes:       1<<20 + dirSize(filepath.Join(n.vmDir(id), ramDir)),
			CreatedAtUnixMs: time.Now().UnixMilli(),
		},
		keyID:     req.GetMemory().GetKeyId(),
		key:       key,
		resources: proto.CloneOf(vm.GetResources()),
	}
	return n.viewLocked(vm), nil
}

// --- Resume (StartVM with memory) ----------------------------------------------------

// takeMemoryLocked decides, at a StartVM of a STOPPED VM, whether it resumes
// from memory, and erases the snapshot either way (single use). It returns
// whether to resume; otherwise refused is VM.memory_refused (empty when no
// memory was asked for). want is the StartVM's memory (nil without), res the
// boot's resources. Callers hold n.mu and run killProcs(id, true) after
// unlocking when resume is false.
func (n *Node) takeMemoryLocked(id string, want *nodev1.MemoryKey, res *nodev1.Resources) (resume bool, refused string) {
	m := n.mems[id]
	if n.DisablePhase5 {
		want = nil
	}
	switch {
	case want == nil:
	case m == nil || m.snap.GetMemoryId() != want.GetMemoryId():
		refused = RefusedMissing
	case want.GetKeyId() != n.keyID || m.keyID != n.keyID:
		refused = RefusedVersion
	case !slices.Equal(n.openKeyLocked(id, want), m.key):
		refused = RefusedCorrupt
	case !proto.Equal(res, m.resources):
		refused = RefusedResources
	default:
		refused = n.brokenLocked(id, StepOpen)
	}
	if want != nil && refused == "" {
		delete(n.mems, id) // unlinked before the first byte is loaded
		return true, ""
	}
	n.eraseMemoryLocked(id)
	return false, refused
}

// loadMemory runs the load and the guest's resume of a memory resume. They
// can fail (BreakMemory): the RAM is then lost, its suspended commands end
// LOST, and the caller boots the disk. It returns VM.memory_refused, empty
// when the resume held; the processes then run again.
func (n *Node) loadMemory(id string) (refused string) {
	n.mu.Lock()
	r := cmp.Or(n.brokenLocked(id, StepLoad), n.brokenLocked(id, StepResumed))
	if r == "" {
		n.signalProcsLocked(id, syscall.SIGCONT)
		n.mu.Unlock()
		return ""
	}
	n.endCommandsLocked(id, nodev1.CommandStatus_COMMAND_STATUS_LOST, false)
	n.endRAMLocked(id)
	n.mu.Unlock()
	n.killProcs(id, true)
	return r
}

// --- DropMemory ----------------------------------------------------------------------

// DropMemory implements nodev1.NodeServer (node.proto: DropMemory).
func (n *Node) DropMemory(_ context.Context, req *nodev1.DropMemoryRequest) (*nodev1.DropMemoryResponse, error) {
	if err := n.phase5Enabled("DropMemory"); err != nil {
		return nil, err
	}
	id, mid := req.GetSandboxId(), req.GetMemoryId()
	if err := checkSandboxID(id); err != nil {
		return nil, err
	}
	if mid != "" && !memkey.ValidMemoryID(mid) {
		return nil, status.Errorf(codes.InvalidArgument, "bad memory_id %q", mid)
	}
	n.mu.Lock()
	if vm := n.vms[id]; vm != nil && vm.State == nodev1.VMState_VM_STATE_STOPPING {
		n.mu.Unlock()
		if _, err := n.waitState(id, vm, nodev1.VMState_VM_STATE_STOPPED); err != nil && status.Code(err) != codes.Aborted {
			return nil, err
		}
		n.mu.Lock()
	}
	m := n.mems[id]
	if m == nil || (mid != "" && m.snap.GetMemoryId() != mid) {
		n.mu.Unlock()
		return &nodev1.DropMemoryResponse{}, nil
	}
	n.eraseMemoryLocked(id)
	n.mu.Unlock()
	n.killProcs(id, true)
	return &nodev1.DropMemoryResponse{Dropped: true}, nil
}

// --- Warm pool -------------------------------------------------------------------------

// validHostname is the node's rule for a hostname (internal/node), which
// becomes a kernel parameter there.
func validHostname(s string) bool {
	if s == "" || len(s) > 64 || strings.HasPrefix(s, ".") || strings.HasSuffix(s, ".") {
		return false
	}
	for label := range strings.SplitSeq(s, ".") {
		if label == "" || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for i := range len(label) {
			c := label[i]
			if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-') {
				return false
			}
		}
	}
	return true
}

// AssignVM implements nodev1.NodeServer (node.proto: AssignVM). The fake
// has no guest hostname; Hostname reports what was assigned.
func (n *Node) AssignVM(_ context.Context, req *nodev1.AssignVMRequest) (*nodev1.VM, error) {
	if err := n.phase5Enabled("AssignVM"); err != nil {
		return nil, err
	}
	id, h := req.GetSandboxId(), req.GetHostname()
	if !validHostname(h) {
		return nil, status.Errorf(codes.InvalidArgument, "bad hostname %q", h)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	vm, ok := n.vms[id]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "sandbox %s not found", id)
	}
	if vm.State != nodev1.VMState_VM_STATE_READY {
		return nil, status.Errorf(codes.FailedPrecondition, "sandbox %s is %s", id, vm.State)
	}
	switch {
	case n.pool[id]:
		delete(n.pool, id)
		n.assigned[id] = h
	case n.assigned[id] == h:
	case n.assigned[id] != "":
		return nil, status.Errorf(codes.FailedPrecondition, "sandbox %s is assigned already", id)
	default:
		return nil, status.Errorf(codes.FailedPrecondition, "sandbox %s is not a pool VM", id)
	}
	return n.viewLocked(vm), nil
}

// Hostname returns the hostname AssignVM gave a VM, for tests: the fake has
// no guest to ask.
func (n *Node) Hostname(sandboxID string) string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.assigned[sandboxID]
}

// memoryTraceLocked names a VM's memory snapshot for Traces. Callers hold
// n.mu.
func (n *Node) memoryTraceLocked(id string) []string {
	if n.mems[id] == nil {
		return nil
	}
	return []string{"memory " + n.mems[id].snap.GetMemoryId()}
}
