package nodetest

// Phase 5 cases: memory snapshots (SuspendVM, StartVM with memory,
// DropMemory, the erase rules) and the warm pool (CreateVM pool, AssignVM).
//
// Each group runs when Options.Phase5 demands it or when Info reports the
// capability; a demanded group the node does not support fails. The memory
// cases need StopVM and StartVM, and use command output and environments
// when Info reports them.

import (
	"context"
	"crypto/rand"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/memkey"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Phase5 selects the Phase 5 case groups. A group also runs, without being
// selected, when the node's Info reports its capability.
type Phase5 struct {
	Memory bool // SuspendVM, DropMemory, StartVMRequest.memory
	Assign bool // CreateVMRequest.pool, AssignVM
}

// AllPhase5 turns on every Phase 5 group.
var AllPhase5 = Phase5{Memory: true, Assign: true}

// Steps a BreakMemoryFunc can fail (nodefake.MemoryStep has the same
// values).
const (
	MemoryStepPrepare = "prepare" // SuspendVM: the guest freezes and syncs
	MemoryStepSave    = "save"    // SuspendVM: the RAM is written
	MemoryStepLoad    = "load"    // StartVM: the RAM is loaded
	MemoryStepResumed = "resumed" // StartVM: the guest finishes its resume
)

// BreakMemoryFunc makes the next pass of a sandbox's suspend or memory
// resume through step fail, so that the node falls back and reports
// refused as VM.memory_refused.
type BreakMemoryFunc func(ctx context.Context, t *testing.T, sandboxID, step, refused string) error

// ReplaceMemoryKeyFunc restarts the node with a new memory key pair, as when
// its old one is lost, and returns once c reaches it again.
type ReplaceMemoryKeyFunc func(ctx context.Context, t *testing.T, c nodev1.NodeClient) error

const (
	restoredDisk   = nodev1.RestoredFrom_RESTORED_FROM_DISK
	restoredMemory = nodev1.RestoredFrom_RESTORED_FROM_MEMORY
)

func (s *suite) runPhase5(t *testing.T) {
	info, err := s.c.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil {
		t.Fatalf("Info: %v", err)
	}
	p := s.opts.Phase5
	groups := []struct {
		name     string
		demanded bool
		capable  bool
		run      func(t *testing.T)
	}{
		{"Memory", p.Memory, info.MemorySnapshots, s.testMemory},
		{"Assign", p.Assign, info.Assign, s.testAssign},
	}
	for _, g := range groups {
		if !g.demanded && !g.capable {
			continue
		}
		t.Run(g.name, func(t *testing.T) {
			if !g.capable {
				t.Fatalf("nodetest: Phase5.%s is demanded, but Info does not report it", g.name)
			}
			g.run(t)
		})
	}
}

// --- Memory snapshots ------------------------------------------------------------

// memoryEnv is what the memory cases share: the node's capabilities and its
// memory key.
type memoryEnv struct {
	s    *suite
	info *nodev1.InfoResponse
}

// key makes a fresh snapshot key, sealed to the node for sandbox id.
func (m *memoryEnv) key(t *testing.T, id string) *nodev1.MemoryKey {
	t.Helper()
	mid := ids.New("mem_", 12)
	sealed, err := memkey.Seal(m.info.MemoryKeyPublic, id, mid, m.rawKey())
	if err != nil {
		t.Fatalf("memkey.Seal: %v", err)
	}
	return &nodev1.MemoryKey{MemoryId: mid, SealedKey: sealed, KeyId: m.info.MemoryKeyId}
}

func (m *memoryEnv) rawKey() []byte {
	k := make([]byte, memkey.KeySize)
	rand.Read(k)
	return k
}

// suspend suspends a READY VM and requires that its RAM was kept.
func (m *memoryEnv) suspend(t *testing.T, id string, mk *nodev1.MemoryKey) *nodev1.VM {
	t.Helper()
	vm, err := m.s.c.SuspendVM(m.s.ctx(t), &nodev1.SuspendVMRequest{SandboxId: id, Memory: mk})
	if err != nil {
		t.Fatalf("SuspendVM: %v", err)
	}
	if vm.State != nodev1.VMState_VM_STATE_STOPPED || vm.Memory.GetMemoryId() != mk.MemoryId || vm.MemoryRefused != "" {
		t.Fatalf("SuspendVM = %s with memory %v, refused %q; want STOPPED with memory %s", vm.State, vm.Memory, vm.MemoryRefused, mk.MemoryId)
	}
	if vm.Memory.SizeBytes == 0 || vm.Memory.CreatedAtUnixMs == 0 {
		t.Errorf("memory snapshot %v: want its size and time", vm.Memory)
	}
	return vm
}

// suspendRefused suspends a READY VM and requires a plain stop with reason.
func (m *memoryEnv) suspendRefused(t *testing.T, id string, mk *nodev1.MemoryKey, reason string) {
	t.Helper()
	vm, err := m.s.c.SuspendVM(m.s.ctx(t), &nodev1.SuspendVMRequest{SandboxId: id, Memory: mk})
	if err != nil {
		t.Fatalf("SuspendVM: %v", err)
	}
	if vm.State != nodev1.VMState_VM_STATE_STOPPED || vm.Memory != nil || vm.MemoryRefused != reason {
		t.Fatalf("SuspendVM = %s with memory %v, refused %q; want STOPPED without memory, refused %q", vm.State, vm.Memory, vm.MemoryRefused, reason)
	}
}

// start starts a STOPPED VM with mk (nil: without memory) and requires the
// given outcome.
func (m *memoryEnv) start(t *testing.T, id string, mk *nodev1.MemoryKey, from nodev1.RestoredFrom, reason string) *nodev1.VM {
	t.Helper()
	return m.startWith(t, &nodev1.StartVMRequest{SandboxId: id, Memory: mk}, from, reason)
}

func (m *memoryEnv) startWith(t *testing.T, req *nodev1.StartVMRequest, from nodev1.RestoredFrom, reason string) *nodev1.VM {
	t.Helper()
	vm, err := m.s.c.StartVM(m.s.ctx(t), req)
	if err != nil {
		t.Fatalf("StartVM: %v", err)
	}
	if vm.State != nodev1.VMState_VM_STATE_READY || vm.RestoredFrom != from || vm.Memory != nil {
		t.Fatalf("StartVM = %s from %s with memory %v; want READY from %s without memory", vm.State, vm.RestoredFrom, vm.Memory, from)
	}
	if req.Memory != nil && vm.MemoryRefused != reason {
		t.Fatalf("StartVM refused the memory with %q, want %q", vm.MemoryRefused, reason)
	}
	return vm
}

// gone requires that a VM holds no memory snapshot any more: a later resume
// with mk boots the disk.
func (m *memoryEnv) gone(t *testing.T, id string, mk *nodev1.MemoryKey) {
	t.Helper()
	vm := m.s.stop(t, id)
	if vm.Memory != nil {
		t.Fatalf("after StopVM the VM holds memory %v", vm.Memory)
	}
	m.start(t, id, mk, restoredDisk, "missing")
}

// longProcess is a bounded detached command that writes numbered lines.
func longProcess(lines int) string {
	return fmt.Sprintf("i=0; while [ $i -lt %d ]; do echo tick $i; i=$((i+1)); sleep 0.02; done", lines)
}

func (m *memoryEnv) env(t *testing.T, id string, rev uint64, value string) {
	t.Helper()
	if !m.info.Environment {
		return
	}
	if _, err := m.s.c.ApplyEnvironment(m.s.ctx(t), &nodev1.ApplyEnvironmentRequest{
		SandboxId: id, Revision: rev, Env: map[string]string{"BBRAFT_MEMORY_VAR": value},
	}); err != nil {
		t.Fatalf("ApplyEnvironment: %v", err)
	}
}

func (s *suite) testMemory(t *testing.T) {
	info, err := s.c.Info(s.ctx(t), &nodev1.InfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if len(info.MemoryKeyPublic) != memkey.PublicKeySize || info.MemoryKeyId != memkey.KeyID(info.MemoryKeyPublic) {
		t.Fatalf("Info memory key %x with id %q: want %d bytes and its memkey.KeyID", info.MemoryKeyPublic, info.MemoryKeyId, memkey.PublicKeySize)
	}
	m := &memoryEnv{s: s, info: info}
	t.Run("Resume", func(t *testing.T) { s.testMemoryResume(t, m) })
	t.Run("ResumeRefused", func(t *testing.T) { s.testMemoryResumeRefused(t, m) })
	t.Run("SuspendRefused", func(t *testing.T) { s.testMemorySuspendRefused(t, m) })
	t.Run("Errors", func(t *testing.T) { s.testMemoryErrors(t, m) })
	t.Run("Drop", func(t *testing.T) { s.testMemoryDrop(t, m) })
	t.Run("Erase", func(t *testing.T) { s.testMemoryErase(t, m) })
	if s.opts.ReplaceMemoryKey != nil {
		t.Run("KeyReplaced", func(t *testing.T) { s.testMemoryKeyReplaced(t, m) })
	}
}

// testMemoryResume: a memory resume keeps the processes, the environment and
// a detached command's output without a gap or a repeat, once.
func (s *suite) testMemoryResume(t *testing.T, m *memoryEnv) {
	ctx := s.ctx(t)
	id := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
	m.env(t, id, 1, "kept")
	const lines = 400
	req := &nodev1.StartProcessRequest{SandboxId: id, ProcessId: 1, Command: longProcess(lines)}
	if m.info.CommandOutput {
		req.CommandId, req.Capture = newCommandID(), &nodev1.Capture{Enabled: true}
	}
	p, err := s.c.StartProcess(ctx, req)
	if err != nil {
		t.Fatalf("StartProcess: %v", err)
	}
	poll(t, 30*time.Second, "output of the process", func() bool {
		out, err := s.c.GetProcess(ctx, &nodev1.GetProcessRequest{SandboxId: id, ProcessId: 1, LimitBytes: 1})
		return err == nil && out.Process.StdoutSize > 0
	})

	mk := m.key(t, id)
	before, err := s.c.Info(ctx, &nodev1.InfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	vm := m.suspend(t, id, mk)
	if again := m.suspend(t, id, mk); again.Memory.GetMemoryId() != mk.MemoryId {
		t.Errorf("a repeated SuspendVM: memory %v", again.Memory)
	}
	after, err := s.c.Info(ctx, &nodev1.InfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if after.MemorySnapshotBytes < before.MemorySnapshotBytes+vm.Memory.SizeBytes {
		t.Errorf("Info memory_snapshot_bytes %d after the suspend, %d before, snapshot of %d", after.MemorySnapshotBytes, before.MemorySnapshotBytes, vm.Memory.SizeBytes)
	}
	list, err := s.c.ListVMs(ctx, &nodev1.ListVMsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if i := slices.IndexFunc(list.Vms, func(v *nodev1.VM) bool { return v.SandboxId == id }); i < 0 || list.Vms[i].Memory.GetMemoryId() != mk.MemoryId {
		t.Error("ListVMs does not show the memory snapshot")
	}

	resumed := m.start(t, id, mk, restoredMemory, "")
	if m.info.Environment {
		if resumed.EnvironmentRevision != 1 {
			t.Errorf("environment revision %d after a memory resume, want 1", resumed.EnvironmentRevision)
		}
		if r := s.exec(t, id, `echo "$BBRAFT_MEMORY_VAR"`); r.Stdout != "kept\n" {
			t.Errorf("after a memory resume the environment gives %q", r.Stdout)
		}
	}
	again, err := s.c.StartVM(ctx, &nodev1.StartVMRequest{SandboxId: id, Memory: mk})
	if err != nil || again.RestoredFrom != restoredMemory {
		t.Errorf("a repeated StartVM of the READY VM = %v, %v; want it unchanged", again, err)
	}
	var final *nodev1.Process
	poll(t, 60*time.Second, "the process to end", func() bool {
		out, err := s.c.GetProcess(ctx, &nodev1.GetProcessRequest{SandboxId: id, ProcessId: 1, LimitBytes: 1})
		if err != nil {
			t.Fatalf("GetProcess: %v", err)
		}
		final = out.Process
		return final.State != nodev1.ProcessState_PROCESS_STATE_RUNNING
	})
	if final.State != nodev1.ProcessState_PROCESS_STATE_EXITED || final.Pid != p.Pid {
		t.Errorf("the process after a memory resume: %s, pid %d; want EXITED, pid %d", final.State, final.Pid, p.Pid)
	}
	if m.info.CommandOutput {
		var want strings.Builder
		for i := range lines {
			fmt.Fprintf(&want, "tick %d\n", i)
		}
		c := s.collect(t)
		if f := c.waitFinished(id, req.CommandId).finished; f.Status != exited || f.Truncated {
			t.Errorf("finished = %v, want EXITED, not truncated", f)
		}
		if got := s.readAll(t, id, req.CommandId, stdout, 0); string(got) != want.String() {
			t.Errorf("the journal across a memory resume holds %d bytes, want the %d of every line once", len(got), want.Len())
		}
		c.finish(id, req.CommandId)
	}

	// Single use.
	m.gone(t, id, mk)
}

// testMemoryResumeRefused: every refusal at a resume ends in a disk boot
// with its reason, and the snapshot is gone.
func (s *suite) testMemoryResumeRefused(t *testing.T, m *memoryEnv) {
	id := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
	bigger := &nodev1.Resources{Vcpus: s.opts.Resources.GetVcpus(), MemoryMib: s.opts.Resources.GetMemoryMib() + 256, DiskGib: s.opts.Resources.GetDiskGib()}
	cases := []struct {
		name   string
		reason string
		req    func(good *nodev1.MemoryKey) *nodev1.StartVMRequest
	}{
		{"OtherID", "missing", func(*nodev1.MemoryKey) *nodev1.StartVMRequest {
			return &nodev1.StartVMRequest{SandboxId: id, Memory: m.key(t, id)}
		}},
		{"OtherKey", "corrupt", func(good *nodev1.MemoryKey) *nodev1.StartVMRequest {
			sealed, err := memkey.Seal(m.info.MemoryKeyPublic, id, good.MemoryId, m.rawKey())
			if err != nil {
				t.Fatal(err)
			}
			return &nodev1.StartVMRequest{SandboxId: id, Memory: &nodev1.MemoryKey{MemoryId: good.MemoryId, SealedKey: sealed, KeyId: good.KeyId}}
		}},
		{"SealedForAnotherSnapshot", "corrupt", func(good *nodev1.MemoryKey) *nodev1.StartVMRequest {
			other := m.key(t, id) // a valid seal, for another memory id
			return &nodev1.StartVMRequest{SandboxId: id, Memory: &nodev1.MemoryKey{MemoryId: good.MemoryId, SealedKey: other.SealedKey, KeyId: good.KeyId}}
		}},
		{"OtherKeyPair", "version", func(good *nodev1.MemoryKey) *nodev1.StartVMRequest {
			return &nodev1.StartVMRequest{SandboxId: id, Memory: &nodev1.MemoryKey{MemoryId: good.MemoryId, SealedKey: good.SealedKey, KeyId: "0000000000000000"}}
		}},
		{"OtherSize", "resources", func(good *nodev1.MemoryKey) *nodev1.StartVMRequest {
			return &nodev1.StartVMRequest{SandboxId: id, Memory: good, Resources: bigger}
		}},
	}
	if s.opts.BreakMemory != nil {
		for _, step := range []struct{ step, reason string }{{MemoryStepLoad, "load_failed"}, {MemoryStepResumed, "guest"}} {
			cases = append(cases, struct {
				name   string
				reason string
				req    func(good *nodev1.MemoryKey) *nodev1.StartVMRequest
			}{"Broken_" + step.step, step.reason, func(good *nodev1.MemoryKey) *nodev1.StartVMRequest {
				if err := s.opts.BreakMemory(s.ctx(t), t, id, step.step, step.reason); err != nil {
					t.Fatalf("BreakMemory: %v", err)
				}
				return &nodev1.StartVMRequest{SandboxId: id, Memory: good}
			}})
		}
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m.env(t, id, uint64(2+i), "before")
			cmd := ""
			pid := uint32(10 + i) // process ids are never reused
			preq := &nodev1.StartProcessRequest{SandboxId: id, ProcessId: pid, Command: longProcess(3000)}
			if m.info.CommandOutput {
				cmd = newCommandID()
				preq.CommandId, preq.Capture = cmd, &nodev1.Capture{Enabled: true}
			}
			if _, err := s.c.StartProcess(s.ctx(t), preq); err != nil {
				t.Fatalf("StartProcess: %v", err)
			}
			good := m.key(t, id)
			m.suspend(t, id, good)
			req := tc.req(good)
			if req.Resources == nil {
				req.Resources = s.opts.Resources
			}
			vm := m.startWith(t, req, restoredDisk, tc.reason)
			if m.info.Environment && vm.EnvironmentRevision != 0 {
				t.Errorf("environment revision %d after a disk boot, want 0", vm.EnvironmentRevision)
			}
			out, err := s.c.GetProcess(s.ctx(t), &nodev1.GetProcessRequest{SandboxId: id, ProcessId: pid, LimitBytes: 1})
			if err != nil || out.Process.State != nodev1.ProcessState_PROCESS_STATE_LOST {
				t.Errorf("the suspended process after a disk boot: %v, %v; want LOST", out.GetProcess(), err)
			}
			if cmd != "" {
				c := s.collect(t)
				if f := c.waitFinished(id, cmd).finished; f.Status != lost || !f.Truncated {
					t.Errorf("the suspended command after a disk boot: %v, want LOST, truncated", f)
				}
				c.finish(id, cmd)
			}
			m.gone(t, id, good)
			// The next case starts from a READY VM with the suite's size.
			if req.Resources != s.opts.Resources {
				s.stop(t, id)
				m.startWith(t, &nodev1.StartVMRequest{SandboxId: id, Resources: s.opts.Resources}, restoredDisk, "")
			}
		})
	}
	t.Run("WithoutMemory", func(t *testing.T) {
		good := m.key(t, id)
		m.suspend(t, id, good)
		m.start(t, id, nil, restoredDisk, "")
		m.gone(t, id, good)
	})
}

// testMemorySuspendRefused: a suspend that can't keep the RAM is a plain
// stop with its reason.
func (s *suite) testMemorySuspendRefused(t *testing.T, m *memoryEnv) {
	id := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
	cases := []struct {
		name   string
		reason string
		key    func() *nodev1.MemoryKey
	}{
		{"OtherKeyPair", "no_key", func() *nodev1.MemoryKey {
			mk := m.key(t, id)
			mk.KeyId = "0000000000000000"
			return mk
		}},
		{"SealedForAnotherSandbox", "no_key", func() *nodev1.MemoryKey {
			mk := m.key(t, ids.Sandbox())
			return mk
		}},
	}
	if s.opts.BreakMemory != nil {
		for _, step := range []struct{ step, reason string }{{MemoryStepPrepare, "guest"}, {MemoryStepSave, "save_failed"}} {
			cases = append(cases, struct {
				name   string
				reason string
				key    func() *nodev1.MemoryKey
			}{"Broken_" + step.step, step.reason, func() *nodev1.MemoryKey {
				if err := s.opts.BreakMemory(s.ctx(t), t, id, step.step, step.reason); err != nil {
					t.Fatalf("BreakMemory: %v", err)
				}
				return m.key(t, id)
			}})
		}
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mk := tc.key()
			m.suspendRefused(t, id, mk, tc.reason)
			m.start(t, id, mk, restoredDisk, "missing")
		})
	}
}

// testMemoryErrors: malformed requests change nothing.
func (s *suite) testMemoryErrors(t *testing.T, m *memoryEnv) {
	ctx := s.ctx(t)
	id := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
	good := m.key(t, id)
	bad := map[string]*nodev1.MemoryKey{
		"no memory":       nil,
		"bad memory_id":   {MemoryId: "a/b", SealedKey: good.SealedKey, KeyId: good.KeyId},
		"long memory_id":  {MemoryId: strings.Repeat("a", 65), SealedKey: good.SealedKey, KeyId: good.KeyId},
		"no key_id":       {MemoryId: good.MemoryId, SealedKey: good.SealedKey},
		"no sealed_key":   {MemoryId: good.MemoryId, KeyId: good.KeyId},
		"long sealed_key": {MemoryId: good.MemoryId, SealedKey: make([]byte, memkey.MaxSealedSize+1), KeyId: good.KeyId},
	}
	for name, mk := range bad {
		_, err := s.c.SuspendVM(ctx, &nodev1.SuspendVMRequest{SandboxId: id, Memory: mk})
		if err == nil {
			t.Fatalf("SuspendVM with %s was accepted", name)
		}
		wantCode(t, err, codes.InvalidArgument)
	}
	_, err := s.c.SuspendVM(ctx, &nodev1.SuspendVMRequest{SandboxId: ids.Sandbox(), Memory: good})
	wantCode(t, err, codes.NotFound)

	m.suspend(t, id, good)
	for name, mk := range bad {
		if mk == nil {
			continue
		}
		_, err := s.c.StartVM(ctx, &nodev1.StartVMRequest{SandboxId: id, Memory: mk})
		if err == nil {
			t.Fatalf("StartVM with %s was accepted", name)
		}
		wantCode(t, err, codes.InvalidArgument)
	}
	// Nothing was erased.
	m.start(t, id, good, restoredMemory, "")

	for name, req := range map[string]*nodev1.DropMemoryRequest{
		"no sandbox_id":  {},
		"bad sandbox_id": {SandboxId: "../" + id},
		"bad memory_id":  {SandboxId: id, MemoryId: "a/b"},
	} {
		_, err := s.c.DropMemory(ctx, req)
		if err == nil {
			t.Fatalf("DropMemory with %s was accepted", name)
		}
		wantCode(t, err, codes.InvalidArgument)
	}
}

// testMemoryDrop: DropMemory erases the snapshot, ends its suspended
// commands LOST, and is idempotent.
func (s *suite) testMemoryDrop(t *testing.T, m *memoryEnv) {
	ctx := s.ctx(t)
	id := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
	drop := func(req *nodev1.DropMemoryRequest, want bool) {
		t.Helper()
		res, err := s.c.DropMemory(ctx, req)
		if err != nil {
			t.Fatalf("DropMemory(%v): %v", req, err)
		}
		if res.Dropped != want {
			t.Fatalf("DropMemory(%v) dropped %v, want %v", req, res.Dropped, want)
		}
	}
	held := func() *nodev1.MemorySnapshot {
		vm, err := s.c.GetVM(ctx, &nodev1.GetVMRequest{SandboxId: id})
		if err != nil {
			t.Fatal(err)
		}
		return vm.Memory
	}

	cmd := ""
	preq := &nodev1.StartProcessRequest{SandboxId: id, ProcessId: 3, Command: longProcess(3000)}
	if m.info.CommandOutput {
		cmd = newCommandID()
		preq.CommandId, preq.Capture = cmd, &nodev1.Capture{Enabled: true}
	}
	if _, err := s.c.StartProcess(ctx, preq); err != nil {
		t.Fatalf("StartProcess: %v", err)
	}
	mk := m.key(t, id)
	m.suspend(t, id, mk)
	drop(&nodev1.DropMemoryRequest{SandboxId: id, MemoryId: m.key(t, id).MemoryId}, false)
	drop(&nodev1.DropMemoryRequest{SandboxId: ids.Sandbox(), MemoryId: mk.MemoryId}, false)
	if held().GetMemoryId() != mk.MemoryId {
		t.Fatal("a DropMemory for another snapshot erased this one")
	}
	drop(&nodev1.DropMemoryRequest{SandboxId: id, MemoryId: mk.MemoryId}, true)
	drop(&nodev1.DropMemoryRequest{SandboxId: id, MemoryId: mk.MemoryId}, false)
	if got := held(); got != nil {
		t.Fatalf("after DropMemory the VM holds %v", got)
	}
	if cmd != "" {
		c := s.collect(t)
		if f := c.waitFinished(id, cmd).finished; f.Status != lost || !f.Truncated {
			t.Errorf("the suspended command after DropMemory: %v, want LOST, truncated", f)
		}
		c.finish(id, cmd)
	}
	m.start(t, id, mk, restoredDisk, "missing")
	out, err := s.c.GetProcess(ctx, &nodev1.GetProcessRequest{SandboxId: id, ProcessId: 3, LimitBytes: 1})
	if err != nil || out.Process.State != nodev1.ProcessState_PROCESS_STATE_LOST {
		t.Errorf("the suspended process after DropMemory: %v, %v; want LOST", out.GetProcess(), err)
	}

	// An empty memory_id drops whatever the VM holds.
	mk = m.key(t, id)
	m.suspend(t, id, mk)
	drop(&nodev1.DropMemoryRequest{SandboxId: id}, true)
	m.start(t, id, mk, restoredDisk, "missing")
}

// testMemoryErase: DeleteVM and EraseSandbox take the snapshot along, and
// EraseSandbox counts it.
func (s *suite) testMemoryErase(t *testing.T, m *memoryEnv) {
	ctx := s.ctx(t)
	bytesNow := func() uint64 {
		info, err := s.c.Info(ctx, &nodev1.InfoRequest{})
		if err != nil {
			t.Fatal(err)
		}
		return info.MemorySnapshotBytes
	}
	t.Run("Delete", func(t *testing.T) {
		id := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
		m.suspend(t, id, m.key(t, id))
		held := bytesNow()
		if _, err := s.c.DeleteVM(ctx, &nodev1.DeleteVMRequest{SandboxId: id}); err != nil {
			t.Fatal(err)
		}
		if got := bytesNow(); got >= held {
			t.Errorf("memory_snapshot_bytes %d after DeleteVM, %d before", got, held)
		}
	})
	t.Run("EraseSandbox", func(t *testing.T) {
		if !m.info.Erase {
			t.Skip("needs EraseSandbox")
		}
		id := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
		mk := m.key(t, id)
		m.suspend(t, id, mk)
		if s.opts.Traces != nil {
			left, err := s.opts.Traces(ctx, t, id)
			if err != nil {
				t.Fatalf("Traces: %v", err)
			}
			if !slices.ContainsFunc(left, func(s string) bool { return strings.Contains(s, "memory") }) {
				t.Errorf("Traces %q name no memory snapshot", left)
			}
		}
		res, err := s.c.EraseSandbox(ctx, &nodev1.EraseSandboxRequest{SandboxId: id})
		if err != nil || res.RemainingItems != 0 {
			t.Fatalf("EraseSandbox = %v, %v; want 0 items left", res, err)
		}
		if s.opts.Traces != nil {
			left, err := s.opts.Traces(ctx, t, id)
			if err != nil {
				t.Fatalf("Traces: %v", err)
			}
			if len(left) > 0 {
				t.Errorf("the node still holds %q", left)
			}
		}
		res, err = s.c.EraseSandbox(ctx, &nodev1.EraseSandboxRequest{SandboxId: id})
		if err != nil || res.RemainingItems != 0 {
			t.Fatalf("a second EraseSandbox = %v, %v", res, err)
		}
	})
}

// testMemoryKeyReplaced: a node with a new key pair erases every snapshot.
func (s *suite) testMemoryKeyReplaced(t *testing.T, m *memoryEnv) {
	ctx := s.ctx(t)
	id := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
	mk := m.key(t, id)
	m.suspend(t, id, mk)
	if err := s.opts.ReplaceMemoryKey(ctx, t, s.c); err != nil {
		t.Fatalf("ReplaceMemoryKey: %v", err)
	}
	info, err := s.c.Info(ctx, &nodev1.InfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if info.MemoryKeyId == m.info.MemoryKeyId {
		t.Fatal("the key id did not change")
	}
	vm, err := s.c.GetVM(ctx, &nodev1.GetVMRequest{SandboxId: id})
	if err != nil {
		t.Fatal(err)
	}
	if vm.Memory != nil || vm.MemoryRefused != "version" {
		t.Errorf("after a new key pair: memory %v, refused %q; want none, \"version\"", vm.Memory, vm.MemoryRefused)
	}
	m.info = info
	m.start(t, id, mk, restoredDisk, "missing")
}

// --- Warm pool -----------------------------------------------------------------------

func (s *suite) testAssign(t *testing.T) {
	ctx := s.groupCtx(t)
	info, err := s.c.Info(ctx, &nodev1.InfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.c.CreateVM(ctx, &nodev1.CreateVMRequest{SandboxId: ids.Sandbox(), Resources: s.opts.Resources, Pool: true, Hostname: "pool-host"})
	wantCode(t, err, codes.InvalidArgument)
	for _, mid := range []string{"0123", strings.Repeat("0", 32), strings.Repeat("A", 32), strings.Repeat("g", 32), strings.Repeat("a", 33)} {
		_, err = s.c.CreateVM(ctx, &nodev1.CreateVMRequest{SandboxId: ids.Sandbox(), Resources: s.opts.Resources, MachineId: mid})
		wantCode(t, err, codes.InvalidArgument)
	}

	vm := s.create(t, &nodev1.CreateVMRequest{Pool: true, MachineId: "0123456789abcdef0123456789abcdef"})
	id := vm.SandboxId
	if !vm.Pool {
		t.Fatal("a pool VM is not VM.pool")
	}
	if info.Environment && !vm.IngressHeld {
		t.Error("a pool VM's ingress is not held")
	}
	assign := func(id, hostname string) (*nodev1.VM, error) {
		return s.c.AssignVM(ctx, &nodev1.AssignVMRequest{SandboxId: id, Hostname: hostname})
	}
	for _, h := range []string{"", "bad host", "-x", strings.Repeat("a", 64) + ".b"} {
		_, err := assign(id, h)
		wantCode(t, err, codes.InvalidArgument)
	}
	_, err = assign(ids.Sandbox(), "nodetest-a")
	wantCode(t, err, codes.NotFound)

	if s.opts.Phase1.Stop {
		s.stop(t, id)
		_, err := assign(id, "nodetest-a")
		wantCode(t, err, codes.FailedPrecondition)
		_, err = s.c.StartVM(ctx, &nodev1.StartVMRequest{SandboxId: id, Hostname: "pool-start"})
		wantCode(t, err, codes.InvalidArgument)
		// No hold_ingress: a pool VM holds it anyway.
		started, err := s.c.StartVM(ctx, &nodev1.StartVMRequest{SandboxId: id})
		if err != nil {
			t.Fatalf("StartVM: %v", err)
		}
		if !started.Pool {
			t.Error("a pool VM lost VM.pool across StopVM and StartVM")
		}
		if info.Environment && !started.IngressHeld {
			t.Error("a pool VM started without hold_ingress has its ingress open")
		}
	}

	got, err := assign(id, "nodetest-a")
	if err != nil {
		t.Fatalf("AssignVM: %v", err)
	}
	if got.Pool || got.State != nodev1.VMState_VM_STATE_READY {
		t.Errorf("after AssignVM: pool %v, state %s; want false, READY", got.Pool, got.State)
	}
	if info.Environment && !got.IngressHeld {
		t.Error("AssignVM opened the ingress")
	}
	if _, err := assign(id, "nodetest-a"); err != nil {
		t.Errorf("a repeated AssignVM: %v", err)
	}
	_, err = assign(id, "nodetest-b")
	wantCode(t, err, codes.FailedPrecondition)

	plain := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
	_, err = assign(plain, "nodetest-c")
	wantCode(t, err, codes.FailedPrecondition)
}
