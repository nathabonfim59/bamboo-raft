package lifecycle_test

// Suspend and resume with a memory snapshot (Phase 5 B6): the suspend accept,
// the stop job's SuspendVM, the resume accept's decision and the resume job's
// single use, over nodefake through nodelink and the gateway. PostgreSQL
// through dbtest.Open, so these skip unless BBRAFT_TEST_DATABASE_URL is set.
// Helpers carry the memSR prefix. No test prints a key: failures report ids,
// counts and reasons.

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/lifecycle"
	"github.com/nathabonfim59/bamboo-raft/internal/memkey"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/nodelink"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/memstore"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/scheduler"
)

// memSRNode records, per call, the memory id each SuspendVM and StartVM
// carried ("" for none). It keeps no key, sealed or plain.
type memSRNode struct {
	*rsmNode

	memMu    sync.Mutex
	suspends []string
	startMem []string
	// infoCalls counts Info calls since failInfo was set; failInfo, when
	// set, answers each by its number (from 1) with an error or nil
	// (memory_m2fix_integration_test.go).
	infoCalls int
	failInfo  func(call int) error
	// suspendFault, when set, answers each SuspendVM by its number (from 1):
	// before fails it once it reached the node, without suspending (a node
	// that restarted mid-save with QEMU still running: the VM stays READY);
	// after fails it once the node answered (a lost reply).
	suspendFault func(call int) (before, after error)
}

func (n *memSRNode) SuspendVM(ctx context.Context, req *nodev1.SuspendVMRequest) (*nodev1.VM, error) {
	n.memMu.Lock()
	n.suspends = append(n.suspends, req.GetMemory().GetMemoryId())
	var before, after error
	if n.suspendFault != nil {
		before, after = n.suspendFault(len(n.suspends))
	}
	n.memMu.Unlock()
	if before != nil {
		return nil, before
	}
	vm, err := n.Node.SuspendVM(ctx, req)
	if err == nil && after != nil {
		return nil, after
	}
	return vm, err
}

// setSuspendFault sets suspendFault (nil: none).
func (n *memSRNode) setSuspendFault(f func(call int) (before, after error)) {
	n.memMu.Lock()
	defer n.memMu.Unlock()
	n.suspendFault = f
}

func (n *memSRNode) StartVM(ctx context.Context, req *nodev1.StartVMRequest) (*nodev1.VM, error) {
	n.memMu.Lock()
	n.startMem = append(n.startMem, req.GetMemory().GetMemoryId())
	n.memMu.Unlock()
	return n.rsmNode.StartVM(ctx, req)
}

// calls reports the SuspendVM and StartVM calls so far, by memory id.
func (n *memSRNode) calls() (suspends, starts []string) {
	n.memMu.Lock()
	defer n.memMu.Unlock()
	return append([]string(nil), n.suspends...), append([]string(nil), n.startMem...)
}

// memSRConnect serves n (not its rsmNode) over nodelink, so the recording
// methods answer; disconnect and the cleanup are rsmNode's.
func memSRConnect(t *testing.T, n *memSRNode) {
	t.Helper()
	srv := grpc.NewServer(nodelink.ServerOptions()...)
	nodev1.RegisterNodeServer(srv, n)
	// Node link lifetime: ended by disconnect or t.Cleanup.
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = nodelink.Serve(ctx, nodelink.DialConfig{
			Addr: n.e.addr, NodeID: n.id, Token: "node-token", Log: quiet(),
			MinBackoff: 10 * time.Millisecond, MaxBackoff: 50 * time.Millisecond,
		}, srv)
		close(done)
	}()
	n.mu.Lock()
	n.cancel, n.done = cancel, done
	n.mu.Unlock()
	waitCtx, waitCancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer waitCancel()
	if _, err := n.e.hub.Wait(waitCtx, n.id); err != nil {
		t.Fatalf("node %s did not connect: %v", n.id, err)
	}
}

// memSREnv is rsmEnv with recording nodes that report memory snapshots, and a
// scheduler and worker with the setting on.
type memSREnv struct {
	*rsmEnv
	mem  map[string]*memSRNode
	set  db.MemorySettings
	dial scheduler.Dial
}

func newMemSREnv(t *testing.T, nodeIDs ...string) *memSREnv {
	t.Helper()
	e := newLifecycleEnv(t)
	r := &rsmEnv{lifecycleEnv: e, nodes: map[string]*rsmNode{}, mem: memstore.New(), logs: &genLogBuffer{}}
	m := &memSREnv{rsmEnv: r, mem: map[string]*memSRNode{},
		set: db.MemorySettings{Enabled: true, Expiry: 72 * time.Hour}}
	for _, id := range nodeIDs {
		e.registerNode(t, id, db.Resources{VCPUs: 8, MemoryMiB: 8192, DiskGiB: 100})
		root := t.TempDir()
		fake := nodefake.New(id, root)
		fake.VCPUs = 64
		fake.MemoryMiB = 256 << 10
		fake.Store = r.mem
		e.watch(id, fake)
		n := &memSRNode{rsmNode: &rsmNode{Node: fake, id: id, root: root, e: e}}
		memSRConnect(t, n)
		t.Cleanup(func() {
			n.mu.Lock()
			cancel, done := n.cancel, n.done
			n.mu.Unlock()
			if cancel != nil {
				cancel()
				<-done
			}
		})
		r.nodes[id], m.mem[id] = n.rsmNode, n
		memoryDropFeatures(t, r, n.rsmNode, true)
	}
	m.dial = func(nodeID string) (scheduler.NodeClient, io.Closer, error) {
		c, err := e.factory.Dial(nodeID)
		if err != nil {
			return nil, nil, err
		}
		return c, c, nil
	}
	r.sched = m.scheduler(t, true)
	r.w = m.worker(t, true)
	r.own = e.owner(t)
	return m
}

// scheduler is a resume scheduler with the memory setting on or off.
func (m *memSREnv) scheduler(t *testing.T, memory bool) *scheduler.Scheduler {
	t.Helper()
	s, err := scheduler.New(scheduler.Options{
		Store: m.store, Log: quiet(), Dial: m.dial,
		FreshWithin: time.Minute, ProbeTimeout: 500 * time.Millisecond,
		ResumeElsewhere: m.store, MemorySnapshots: memory,
	})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// worker is a worker with the memory setting on or off, logging to m.logs.
func (m *memSREnv) worker(t *testing.T, memory bool) *lifecycle.Worker {
	t.Helper()
	return genWorker(t, m.lifecycleEnv, m.store, m.rsmEnv.mem, lifecycle.Options{
		Placer: m.sched, MemorySnapshots: memory,
		Logger: slog.New(slog.NewTextHandler(m.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
}

// suspend accepts a suspend of sandboxID through the store (the API path).
func (m *memSREnv) suspend(t *testing.T, sandboxID string) db.StopOperation {
	t.Helper()
	op, _, _, _, err := m.store.AcceptSandboxSuspend(t.Context(), m.own, sandboxID, false, m.set)
	if err != nil {
		t.Fatalf("accept suspend: %v", err)
	}
	if !op.Memory {
		t.Fatal("the suspend's operation does not say memory")
	}
	return op
}

// process runs one job and fails when none was claimed.
func (m *memSREnv) process(t *testing.T, what string) {
	t.Helper()
	if !mustProcess(t, m.w) {
		t.Fatalf("%s: no job claimed", what)
	}
}

// memSRRunDrops runs as many jobs as there are memory drop jobs due now. A
// refusal, an erase or a renewed key queues one, due at once and usually
// older than the job a test runs next (jobs are claimed in run_after, id
// order), so a test that runs one job after it calls this as well: together
// they run the drops and that job, whichever is claimed first. It fails when
// no job was claimed.
func (m *memSREnv) memSRRunDrops(t *testing.T) {
	t.Helper()
	due := m.count(t, `SELECT count(*) FROM jobs WHERE kind = $1 AND state = 'queued' AND run_after <= now()`,
		db.JobMemoryDrop)
	for range due {
		m.process(t, "memory drop")
	}
}

// memSROutcome is a sandbox's memory columns.
type memSROutcome struct{ restoredFrom, refused, during string }

func (m *memSREnv) outcome(t *testing.T, sandboxID string) memSROutcome {
	t.Helper()
	var o memSROutcome
	if err := m.store.Pool().QueryRow(t.Context(), `
		SELECT COALESCE(memory_restored_from, ''), COALESCE(memory_refused, ''), COALESCE(memory_refused_during, '')
		FROM sandboxes WHERE id = $1`, sandboxID).Scan(&o.restoredFrom, &o.refused, &o.during); err != nil {
		t.Fatal(err)
	}
	return o
}

// row is the sandbox's memory snapshot row, if any.
func (m *memSREnv) row(t *testing.T, sandboxID string) (db.MemorySnapshot, bool) {
	t.Helper()
	row, ok, err := m.store.MemoryOf(t.Context(), m.own, sandboxID)
	if err != nil {
		t.Fatal(err)
	}
	return row, ok
}

// dropJobs counts the memory drop jobs of a sandbox.
func (m *memSREnv) dropJobs(t *testing.T, sandboxID string) int64 {
	t.Helper()
	return m.count(t, `SELECT count(*) FROM jobs WHERE kind = $1 AND sandbox_id = $2`, db.JobMemoryDrop, sandboxID)
}

// kept boots a sandbox on node-a and suspends it: archived with a kept row.
func (m *memSREnv) kept(t *testing.T) (db.Sandbox, db.MemorySnapshot) {
	t.Helper()
	sbx := m.bootWithNote(t, "node-a", "before the suspend")
	m.suspend(t, sbx.ID)
	m.process(t, "suspend")
	if got := m.sandbox(t, m.own, sbx.ID); got.State != db.StateArchived {
		t.Fatalf("sandbox after the suspend: %s (%s)", got.State, got.ErrorReason)
	}
	row, ok := m.row(t, sbx.ID)
	if !ok || row.State != db.MemoryKept || row.SizeBytes == nil || *row.SizeBytes <= 0 || row.KeptAt == nil {
		t.Fatalf("row after the suspend: %+v (present %v)", row, ok)
	}
	return sbx, row
}

// resumeWith resumes through s with req's owner and sandbox filled in.
func (m *memSREnv) resumeWith(t *testing.T, s *scheduler.Scheduler, req scheduler.ResumeRequest) db.ResumeAcceptance {
	t.Helper()
	req.Owner = m.own
	acc, err := s.Resume(t.Context(), req)
	if err != nil {
		t.Fatalf("resume: %v", err)
	}
	return acc
}

// ready runs the due drop jobs, then the resume job, and checks the sandbox
// is ready.
func (m *memSREnv) ready(t *testing.T, sandboxID string) db.Sandbox {
	t.Helper()
	m.memSRRunDrops(t)
	m.process(t, "resume")
	sbx := m.sandbox(t, m.own, sandboxID)
	if sbx.State != db.StateReady {
		t.Fatalf("sandbox after the resume: %s (%s)", sbx.State, sbx.ErrorReason)
	}
	return sbx
}

// clonesGeneration is the lifecycle generation whose start began the setup's
// repositories: beginSetup sets it at every start of a new generation.
func (m *memSREnv) clonesGeneration(t *testing.T, sandboxID string) int64 {
	t.Helper()
	var g *int64
	if err := m.store.Pool().QueryRow(t.Context(),
		`SELECT clones_generation FROM sandbox_setup WHERE sandbox_id = $1`, sandboxID).Scan(&g); err != nil {
		t.Fatal(err)
	}
	if g == nil {
		return -1
	}
	return *g
}

// TestMemSRHappyPath: a suspend keeps the RAM (one SuspendVM with the row's id,
// no StopVM, row kept with its size); the resume takes it once (payload names
// it, row resuming), StartVM carries it, the VM resumes from memory, the row
// is gone without a drop job, and the start set nothing up again: no new
// environment revision, no new setup generation.
func TestMemSRHappyPath(t *testing.T) {
	m := newMemSREnv(t, "node-a")
	a := m.mem["node-a"]
	sbx, row := m.kept(t)
	suspends, _ := a.calls()
	if len(suspends) != 1 || suspends[0] != row.MemoryID || a.stopCalls() != 0 {
		t.Fatalf("suspend calls %v, StopVM calls %d; want one SuspendVM with %s and no StopVM",
			suspends, a.stopCalls(), row.MemoryID)
	}
	before := m.sandbox(t, m.own, sbx.ID)

	acc := m.resumeWith(t, m.sched, scheduler.ResumeRequest{SandboxID: sbx.ID})
	if p := m.payload(t, acc.Job); p.MemoryID != row.MemoryID {
		t.Fatalf("resume payload memory %q, want %s", p.MemoryID, row.MemoryID)
	}
	if got, _ := m.row(t, sbx.ID); got.State != db.MemoryResuming {
		t.Fatalf("row after the accept: %s, want resuming", got.State)
	}
	after := m.ready(t, sbx.ID)

	_, starts := a.calls()
	if len(starts) != 1 || starts[0] != row.MemoryID {
		t.Fatalf("StartVM memory ids %v, want exactly [%s]", starts, row.MemoryID)
	}
	if o := m.outcome(t, sbx.ID); o != (memSROutcome{restoredFrom: db.MemoryRestoredMemory}) {
		t.Fatalf("outcome %+v, want restored from memory without a refusal", o)
	}
	if _, ok := m.row(t, sbx.ID); ok {
		t.Fatal("the row is still there after the resume")
	}
	if n := m.dropJobs(t, sbx.ID); n != 0 {
		t.Fatalf("%d drop jobs after a memory resume, want 0 (the node erased the file)", n)
	}
	if after.EnvironmentRevision != before.EnvironmentRevision {
		t.Fatalf("environment revision %d → %d: the memory resume applied the environment again",
			before.EnvironmentRevision, after.EnvironmentRevision)
	}
	if g := m.clonesGeneration(t, sbx.ID); g == after.LifecycleGeneration {
		t.Fatalf("setup generation %d is the resume's: beginSetup ran after a memory resume", g)
	}
	vm, err := a.Node.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: sbx.ID})
	if err != nil || vm.GetRestoredFrom() != nodev1.RestoredFrom_RESTORED_FROM_MEMORY || vm.GetIngressHeld() {
		t.Fatalf("VM after the resume: restored %s, held %v (%v)", vm.GetRestoredFrom(), vm.GetIngressHeld(), err)
	}
}

// memSRDiskResume resumes sbx through the memory scheduler and checks the disk
// booted: no StartVM of this resume carried memory.
func (m *memSREnv) memSRDiskResume(t *testing.T, sandboxID string) {
	t.Helper()
	a := m.mem["node-a"]
	_, before := a.calls()
	acc := m.resumeWith(t, m.sched, scheduler.ResumeRequest{SandboxID: sandboxID})
	if p := m.payload(t, acc.Job); p.MemoryID != "" {
		t.Fatalf("a later resume took memory %s", p.MemoryID)
	}
	m.ready(t, sandboxID)
	_, starts := a.calls()
	for _, id := range starts[len(before):] {
		if id != "" {
			t.Fatalf("a later resume sent memory %s", id)
		}
	}
	vm, err := a.Node.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: sandboxID})
	if err != nil || vm.GetRestoredFrom() == nodev1.RestoredFrom_RESTORED_FROM_MEMORY {
		t.Fatalf("a later resume restored %s (%v)", vm.GetRestoredFrom(), err)
	}
}

// TestMemSRSuspendRefusals: every way a suspend keeps no RAM stops the VM
// anyway: the sandbox is archived, the reason is recorded during suspend, the
// row is gone, and a later resume boots the disk.
func TestMemSRSuspendRefusals(t *testing.T) {
	for _, tc := range []struct {
		name   string
		before func(t *testing.T, m *memSREnv, sandboxID string) // after the accept, before the job
		reason string
		// suspends is the SuspendVM calls the job makes; stops its StopVM calls.
		suspends, stops int
		dropped         bool // the row existed and was erased (drop job)
	}{
		{name: "node prepare fails", reason: nodefake.RefusedGuest, suspends: 1, stops: 0, dropped: true,
			before: func(_ *testing.T, m *memSREnv, id string) {
				m.mem["node-a"].BreakMemory(id, nodefake.StepPrepare, nodefake.RefusedGuest)
			}},
		{name: "node save fails", reason: nodefake.RefusedSaveFailed, suspends: 1, stops: 0, dropped: true,
			before: func(_ *testing.T, m *memSREnv, id string) {
				m.mem["node-a"].BreakMemory(id, nodefake.StepSave, nodefake.RefusedSaveFailed)
			}},
		{name: "setting off when the job runs", reason: db.MemoryRefusedDisabled, suspends: 0, stops: 1, dropped: true,
			before: func(t *testing.T, m *memSREnv, _ string) { m.w = m.worker(t, false) }},
		{name: "node key replaced (note a)", reason: db.MemoryRefusedNoKey, suspends: 0, stops: 1, dropped: true,
			before: func(t *testing.T, m *memSREnv, _ string) {
				if err := m.mem["node-a"].ReplaceMemoryKey(); err != nil {
					t.Fatal(err)
				}
			}},
		{name: "node lost the feature", reason: db.MemoryRefusedNodeDisabled, suspends: 0, stops: 1, dropped: true,
			before: func(_ *testing.T, m *memSREnv, _ string) { m.mem["node-a"].DisablePhase5 = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newMemSREnv(t, "node-a")
			a := m.mem["node-a"]
			sbx := m.bootWithNote(t, "node-a", "refused")
			m.suspend(t, sbx.ID)
			row, ok := m.row(t, sbx.ID)
			if !ok {
				t.Fatal("the accept made no row")
			}
			tc.before(t, m, sbx.ID)
			m.process(t, "suspend")
			if got := m.sandbox(t, m.own, sbx.ID); got.State != db.StateArchived {
				t.Fatalf("sandbox after the suspend: %s (%s)", got.State, got.ErrorReason)
			}
			if o := m.outcome(t, sbx.ID); o.refused != tc.reason || o.during != db.MemoryDuringSuspend {
				t.Fatalf("outcome %+v, want %s during suspend", o, tc.reason)
			}
			if _, ok := m.row(t, sbx.ID); ok {
				t.Fatal("the row is still there")
			}
			if got := m.dropJobs(t, sbx.ID) > 0; got != tc.dropped {
				t.Fatalf("drop job queued %v, want %v", got, tc.dropped)
			}
			suspends, _ := a.calls()
			if len(suspends) != tc.suspends || a.stopCalls() != tc.stops {
				t.Fatalf("SuspendVM %d (%v), StopVM %d; want %d and %d", len(suspends), suspends, a.stopCalls(), tc.suspends, tc.stops)
			}
			for _, id := range suspends {
				if id != row.MemoryID {
					t.Fatalf("SuspendVM carried %s, not the row's %s", id, row.MemoryID)
				}
			}
			a.DisablePhase5 = false
			m.w = m.worker(t, true)
			m.memSRDiskResume(t, sbx.ID)
		})
	}
}

// TestMemSRRefusalSurvivesRetry: a refused suspend whose StopVM fails is
// retried; the retry finds no row and stops the VM without recording another
// reason over the first.
func TestMemSRRefusalSurvivesRetry(t *testing.T) {
	m := newMemSREnv(t, "node-a")
	a := m.mem["node-a"]
	sbx := m.bootWithNote(t, "node-a", "retry")
	m.suspend(t, sbx.ID)
	m.w = m.worker(t, false)
	a.setStopErr(status.Error(codes.Unavailable, "link down"))
	m.process(t, "suspend")
	if got := m.sandbox(t, m.own, sbx.ID); got.State != db.StateArchiving {
		t.Fatalf("sandbox after the failed StopVM: %s", got.State)
	}
	a.setStopErr(nil)
	if _, err := m.store.Pool().Exec(t.Context(),
		`UPDATE jobs SET run_after = now() WHERE kind = $1 AND sandbox_id = $2`, db.JobStop, sbx.ID); err != nil {
		t.Fatal(err)
	}
	m.memSRRunDrops(t) // the refusal's, queued by the first attempt
	m.process(t, "suspend retry")
	if got := m.sandbox(t, m.own, sbx.ID); got.State != db.StateArchived {
		t.Fatalf("sandbox after the retry: %s", got.State)
	}
	if o := m.outcome(t, sbx.ID); o.refused != db.MemoryRefusedDisabled || o.during != db.MemoryDuringSuspend {
		t.Fatalf("outcome %+v, want disabled during suspend", o)
	}
}

// TestMemSRSuspendUnsupported: a node without the feature when the suspend is
// accepted gets no row; the job stops the VM and records unsupported, with no
// SuspendVM.
func TestMemSRSuspendUnsupported(t *testing.T) {
	m := newMemSREnv(t, "node-a")
	a := m.mem["node-a"]
	sbx := m.bootWithNote(t, "node-a", "unsupported")
	memoryDropFeatures(t, m.rsmEnv, a.rsmNode, false)
	m.suspend(t, sbx.ID)
	if _, ok := m.row(t, sbx.ID); ok {
		t.Fatal("a row was made for a node without the feature")
	}
	m.process(t, "suspend")
	if got := m.sandbox(t, m.own, sbx.ID); got.State != db.StateArchived {
		t.Fatalf("sandbox after the suspend: %s", got.State)
	}
	if o := m.outcome(t, sbx.ID); o.refused != db.MemoryRefusedUnsupported || o.during != db.MemoryDuringSuspend {
		t.Fatalf("outcome %+v", o)
	}
	if suspends, _ := a.calls(); len(suspends) != 0 || a.stopCalls() != 1 {
		t.Fatalf("SuspendVM %v, StopVM %d; want none and one", suspends, a.stopCalls())
	}
}

// TestMemSRSuspendZDR: zero data retention turned on after the accept: turning
// it on erases the account's snapshots at once (not_allowed during erase,
// docs/api.md), the pending row too, so the job finds no row, sends no
// SuspendVM and keeps nothing; the stop deletes the sandbox as every stop
// under ZDR does.
func TestMemSRSuspendZDR(t *testing.T) {
	m := newMemSREnv(t, "node-a")
	sbx := m.bootWithNote(t, "node-a", "zdr")
	m.suspend(t, sbx.ID)
	if _, err := m.store.SetRetention(t.Context(), m.own, db.RetentionZDR, true); err != nil {
		t.Fatal(err)
	}
	if n := m.count(t, `SELECT count(*) FROM memory_snapshots WHERE sandbox_id = $1`, sbx.ID); n != 0 {
		t.Fatalf("%d rows left after zero data retention was turned on", n)
	}
	m.memSRRunDrops(t) // with the stop job: the erase queued a drop job
	m.process(t, "suspend")
	if o := m.outcome(t, sbx.ID); o.refused != db.MemoryRefusedNotAllowed || o.during != db.MemoryDuringErase {
		t.Fatalf("outcome %+v, want not_allowed during erase", o)
	}
	if n := m.count(t, `SELECT count(*) FROM memory_snapshots WHERE sandbox_id = $1`, sbx.ID); n != 0 {
		t.Fatalf("%d rows left", n)
	}
	if suspends, _ := m.mem["node-a"].calls(); len(suspends) != 0 {
		t.Fatalf("SuspendVM under ZDR: %v", suspends)
	}
}

// TestMemSRResumeRefusals: every way a resume does not use a kept snapshot ends
// ready from the disk, with the reason recorded during resume and the row gone.
func TestMemSRResumeRefusals(t *testing.T) {
	for _, tc := range []struct {
		name string
		// resume makes the resume; it returns whether the job runs on node-a.
		resume func(t *testing.T, m *memSREnv, sandboxID string) db.ResumeAcceptance
		reason string
		// sent: the StartVM carried the memory (the node refused it); dropped:
		// the accept erased the row (drop job queued).
		sent, dropped bool
	}{
		{name: "setting off", reason: db.MemoryRefusedDisabled, dropped: true,
			resume: func(t *testing.T, m *memSREnv, id string) db.ResumeAcceptance {
				return m.resumeWith(t, m.scheduler(t, false), scheduler.ResumeRequest{SandboxID: id})
			}},
		{name: "other machine type", reason: db.MemoryRefusedResources, dropped: true,
			resume: func(t *testing.T, m *memSREnv, id string) db.ResumeAcceptance {
				return m.resumeWith(t, m.sched, scheduler.ResumeRequest{SandboxID: id, MachineType: "default",
					Resources: db.Resources{VCPUs: 2, MemoryMiB: 1024, DiskGiB: 1}})
			}},
		{name: "env change", reason: db.MemoryRefusedEnvironment, dropped: true,
			resume: func(t *testing.T, m *memSREnv, id string) db.ResumeAcceptance {
				return m.resumeWith(t, m.sched, scheduler.ResumeRequest{SandboxID: id,
					Env: db.EnvChange{Set: true, Values: map[string]string{"A": "b"}}})
			}},
		{name: "noEnv", reason: db.MemoryRefusedEnvironment, dropped: true,
			resume: func(t *testing.T, m *memSREnv, id string) db.ResumeAcceptance {
				return m.resumeWith(t, m.sched, scheduler.ResumeRequest{SandboxID: id,
					Environment: db.EnvironmentChoice{NoEnv: true}})
			}},
		{name: "elsewhere", reason: db.MemoryRefusedElsewhere, dropped: true,
			resume: func(t *testing.T, m *memSREnv, id string) db.ResumeAcceptance {
				m.fill(t, "node-a")
				return m.resumeWith(t, m.sched, scheduler.ResumeRequest{SandboxID: id})
			}},
		{name: "node key replaced (note a)", reason: db.MemoryRefusedVersion,
			resume: func(t *testing.T, m *memSREnv, id string) db.ResumeAcceptance {
				if err := m.mem["node-a"].ReplaceMemoryKey(); err != nil {
					t.Fatal(err)
				}
				return m.resumeWith(t, m.sched, scheduler.ResumeRequest{SandboxID: id})
			}},
		{name: "node lost the feature (B13)", reason: db.MemoryRefusedNodeDisabled,
			resume: func(t *testing.T, m *memSREnv, id string) db.ResumeAcceptance {
				m.mem["node-a"].DisablePhase5 = true
				return m.resumeWith(t, m.sched, scheduler.ResumeRequest{SandboxID: id})
			}},
		{name: "node open fails", reason: nodefake.RefusedCorrupt, sent: true,
			resume: func(t *testing.T, m *memSREnv, id string) db.ResumeAcceptance {
				m.mem["node-a"].BreakMemory(id, nodefake.StepOpen, nodefake.RefusedCorrupt)
				return m.resumeWith(t, m.sched, scheduler.ResumeRequest{SandboxID: id})
			}},
		{name: "node load fails", reason: nodefake.RefusedLoadFailed, sent: true,
			resume: func(t *testing.T, m *memSREnv, id string) db.ResumeAcceptance {
				m.mem["node-a"].BreakMemory(id, nodefake.StepLoad, nodefake.RefusedLoadFailed)
				return m.resumeWith(t, m.sched, scheduler.ResumeRequest{SandboxID: id})
			}},
		{name: "guest resume fails", reason: nodefake.RefusedGuest, sent: true,
			resume: func(t *testing.T, m *memSREnv, id string) db.ResumeAcceptance {
				m.mem["node-a"].BreakMemory(id, nodefake.StepResumed, nodefake.RefusedGuest)
				return m.resumeWith(t, m.sched, scheduler.ResumeRequest{SandboxID: id})
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newMemSREnv(t, "node-a", "node-b")
			sbx, row := m.kept(t)
			acc := tc.resume(t, m, sbx.ID)
			p := m.payload(t, acc.Job)
			if (p.MemoryID != "") != (tc.sent || tc.reason == db.MemoryRefusedVersion || tc.reason == db.MemoryRefusedNodeDisabled) {
				t.Fatalf("payload memory %q", p.MemoryID)
			}
			if tc.dropped {
				if _, ok := m.row(t, sbx.ID); ok || m.dropJobs(t, sbx.ID) != 1 {
					t.Fatal("the accept did not erase the row with a drop job")
				}
				if o := m.outcome(t, sbx.ID); o.refused != tc.reason || o.during != db.MemoryDuringResume {
					t.Fatalf("outcome after the accept %+v, want %s during resume", o, tc.reason)
				}
			}
			m.ready(t, sbx.ID)
			o := m.outcome(t, sbx.ID)
			if o.refused != tc.reason || o.during != db.MemoryDuringResume {
				t.Fatalf("outcome %+v, want %s during resume", o, tc.reason)
			}
			if !tc.dropped && o.restoredFrom != db.MemoryRestoredDisk {
				t.Fatalf("restored from %q, want disk", o.restoredFrom)
			}
			if _, ok := m.row(t, sbx.ID); ok {
				t.Fatal("the row is still there")
			}
			var sent []string
			for _, n := range m.mem {
				_, starts := n.calls()
				for _, id := range starts {
					if id != "" {
						sent = append(sent, id)
					}
				}
			}
			switch {
			case tc.sent && (len(sent) != 1 || sent[0] != row.MemoryID):
				t.Fatalf("StartVM memory %v, want exactly [%s]", sent, row.MemoryID)
			case !tc.sent && len(sent) != 0:
				t.Fatalf("StartVM sent memory %v", sent)
			}
			if tc.name == "node key replaced (note a)" {
				if _, starts := m.mem["node-a"].calls(); len(starts) != 1 {
					t.Fatalf("StartVM calls %v, want exactly one", starts)
				}
			}
		})
	}
}

// TestMemSRSingleUseRace: two resumes race over one kept row: one is
// accepted, exactly one StartVM carries the memory id, and a second stop and
// resume cycle never sees it again.
func TestMemSRSingleUseRace(t *testing.T) {
	m := newMemSREnv(t, "node-a")
	a := m.mem["node-a"]
	sbx, row := m.kept(t)
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		accs []db.ResumeAcceptance
	)
	for range 2 {
		wg.Go(func() {
			acc, err := m.sched.Resume(t.Context(), scheduler.ResumeRequest{Owner: m.own, SandboxID: sbx.ID})
			if err == nil {
				mu.Lock()
				accs = append(accs, acc)
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if len(accs) != 1 {
		t.Fatalf("%d resumes accepted, want 1", len(accs))
	}
	m.ready(t, sbx.ID)
	for mustProcess(t, m.w) {
	}
	_, starts := a.calls()
	if len(starts) != 1 || starts[0] != row.MemoryID {
		t.Fatalf("StartVM memory ids %v, want exactly [%s]", starts, row.MemoryID)
	}
	// An ordinary stop and resume: no memory any more.
	m.stop(t, sbx.ID)
	m.memSRDiskResume(t, sbx.ID)
	_, starts = a.calls()
	if n := strings.Count(strings.Join(starts, ","), row.MemoryID); n != 1 {
		t.Fatalf("memory %s sent %d times over two cycles", row.MemoryID, n)
	}
}

// memSRClaimResume claims the queued resume job by hand, as an attempt of
// another worker would.
func (m *memSREnv) memSRClaimResume(t *testing.T) db.Job {
	t.Helper()
	job, err := m.store.ClaimJob(t.Context(), "memsr-crash", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if job.Kind != db.JobResume {
		t.Fatalf("claimed %s, want the resume", job.Kind)
	}
	return job
}

// memSRCrash ends a hand-claimed attempt as a crash would: the job goes back
// to the queue, runnable at once.
func (m *memSREnv) memSRCrash(t *testing.T, job db.Job) {
	t.Helper()
	if err := m.store.RetryJob(t.Context(), job.ID, "memsr-crash", job.LeaseToken, 0, "crash"); err != nil {
		t.Fatal(err)
	}
}

// TestMemSRStartedBeforeStartVM: attempt 1 commits Started and "crashes"
// before its StartVM; attempt 2 sends no memory (single use), boots the disk,
// records interrupted during resume, and consumes the row.
func TestMemSRStartedBeforeStartVM(t *testing.T) {
	m := newMemSREnv(t, "node-a")
	a := m.mem["node-a"]
	sbx, _ := m.kept(t)
	m.resumeWith(t, m.sched, scheduler.ResumeRequest{SandboxID: sbx.ID})
	job := m.memSRClaimResume(t)
	if err := m.store.MarkResumeStarted(t.Context(), job.ID, "memsr-crash", job.LeaseToken); err != nil {
		t.Fatal(err)
	}
	m.memSRCrash(t, job)
	m.ready(t, sbx.ID)
	_, starts := a.calls()
	if len(starts) != 1 || starts[0] != "" {
		t.Fatalf("StartVM memory ids %v, want one StartVM without memory", starts)
	}
	if o := m.outcome(t, sbx.ID); o != (memSROutcome{db.MemoryRestoredDisk, db.MemoryRefusedInterrupted, db.MemoryDuringResume}) {
		t.Fatalf("outcome %+v", o)
	}
	if _, ok := m.row(t, sbx.ID); ok {
		t.Fatal("the row is still there")
	}
	if n := m.dropJobs(t, sbx.ID); n != 0 {
		t.Fatalf("%d drop jobs: the disk boot erased the file", n)
	}
	vm, err := a.Node.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: sbx.ID})
	if err != nil || vm.GetRestoredFrom() != nodev1.RestoredFrom_RESTORED_FROM_DISK {
		t.Fatalf("VM restored %s (%v), want disk", vm.GetRestoredFrom(), err)
	}
}

// memSRSeal seals the row's key to the node as the job would.
func (m *memSREnv) memSRSeal(t *testing.T, n *memSRNode, sandboxID string, row db.MemorySnapshot) *nodev1.MemoryKey {
	t.Helper()
	info, err := n.Node.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	key, err := m.store.OpenMemoryKey(t.Context(), m.own, sandboxID, row.MemoryID)
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := memkey.Seal(info.GetMemoryKeyPublic(), sandboxID, row.MemoryID, key)
	clear(key)
	if err != nil {
		t.Fatal(err)
	}
	return &nodev1.MemoryKey{MemoryId: row.MemoryID, SealedKey: sealed, KeyId: row.NodeKeyID}
}

// TestMemSRCrashAfterSuspendVM: the node kept the RAM but the attempt died
// before recording it; the retried job finds the VM stopped with that memory,
// marks the row kept and archives the sandbox: the same end, one snapshot.
func TestMemSRCrashAfterSuspendVM(t *testing.T) {
	m := newMemSREnv(t, "node-a")
	a := m.mem["node-a"]
	sbx := m.bootWithNote(t, "node-a", "crash")
	m.suspend(t, sbx.ID)
	row, _ := m.row(t, sbx.ID)
	if _, err := a.Node.SuspendVM(t.Context(), &nodev1.SuspendVMRequest{
		SandboxId: sbx.ID, Memory: m.memSRSeal(t, a, sbx.ID, row),
	}); err != nil {
		t.Fatal(err)
	}
	m.process(t, "suspend retry")
	if got := m.sandbox(t, m.own, sbx.ID); got.State != db.StateArchived {
		t.Fatalf("sandbox: %s", got.State)
	}
	if got, ok := m.row(t, sbx.ID); !ok || got.State != db.MemoryKept {
		t.Fatalf("row %+v (present %v), want kept", got, ok)
	}
	vm, err := a.Node.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: sbx.ID})
	if err != nil || vm.GetMemory().GetMemoryId() != row.MemoryID {
		t.Fatalf("the node holds %q (%v)", vm.GetMemory().GetMemoryId(), err)
	}
	m.resumeWith(t, m.sched, scheduler.ResumeRequest{SandboxID: sbx.ID})
	m.ready(t, sbx.ID)
	if o := m.outcome(t, sbx.ID); o.restoredFrom != db.MemoryRestoredMemory {
		t.Fatalf("outcome %+v, want memory", o)
	}
}

// TestMemSRCrashAfterStartVM: attempt 1 commits Started, StartVM resumes the
// VM from memory, and the attempt dies before it records anything; attempt 2
// sends no memory, gets the READY VM at once, and consumes the row as a
// memory resume. Exactly one StartVM ever carried the memory id.
func TestMemSRCrashAfterStartVM(t *testing.T) {
	m := newMemSREnv(t, "node-a")
	a := m.mem["node-a"]
	sbx, row := m.kept(t)
	m.resumeWith(t, m.sched, scheduler.ResumeRequest{SandboxID: sbx.ID})
	job := m.memSRClaimResume(t)
	if err := m.store.MarkResumeStarted(t.Context(), job.ID, "memsr-crash", job.LeaseToken); err != nil {
		t.Fatal(err)
	}
	vm, err := a.StartVM(t.Context(), &nodev1.StartVMRequest{
		SandboxId: sbx.ID, Resources: &nodev1.Resources{Vcpus: sbx.Desired.VCPUs, MemoryMib: sbx.Desired.MemoryMiB, DiskGib: sbx.Desired.DiskGiB},
		HoldIngress: true, Memory: m.memSRSeal(t, a, sbx.ID, row),
	})
	if err != nil || vm.GetRestoredFrom() != nodev1.RestoredFrom_RESTORED_FROM_MEMORY {
		t.Fatalf("the first attempt's StartVM: %s (%v)", vm.GetRestoredFrom(), err)
	}
	m.memSRCrash(t, job)
	m.ready(t, sbx.ID)
	_, starts := a.calls()
	if len(starts) != 2 || starts[0] != row.MemoryID || starts[1] != "" {
		t.Fatalf("StartVM memory ids %v, want [%s, \"\"]", starts, row.MemoryID)
	}
	if o := m.outcome(t, sbx.ID); o != (memSROutcome{restoredFrom: db.MemoryRestoredMemory}) {
		t.Fatalf("outcome %+v", o)
	}
	if _, ok := m.row(t, sbx.ID); ok {
		t.Fatal("the row is still there")
	}
}

// memSRLeaks reports whether text holds key raw, as hex or as base64.
func memSRLeaks(text string, key []byte) bool {
	for _, form := range []string{
		string(key), hex.EncodeToString(key),
		base64.StdEncoding.EncodeToString(key), base64.RawStdEncoding.EncodeToString(key),
		base64.URLEncoding.EncodeToString(key), base64.RawURLEncoding.EncodeToString(key),
	} {
		if strings.Contains(text, form) {
			return true
		}
	}
	return false
}

// TestMemSRPlantedKey: the keys of a happy path and of refusals at every
// step, read back through OpenMemoryKey before use, appear in no log line,
// no job error and no table.
func TestMemSRPlantedKey(t *testing.T) {
	m := newMemSREnv(t, "node-a")
	a := m.mem["node-a"]
	var planted [][]byte
	plant := func(sandboxID string) {
		row, ok := m.row(t, sandboxID)
		if !ok {
			t.Fatal("no row to plant")
		}
		key, err := m.store.OpenMemoryKey(t.Context(), m.own, sandboxID, row.MemoryID)
		if err != nil {
			t.Fatal(err)
		}
		planted = append(planted, bytes.Clone(key))
		clear(key)
	}
	// Happy path.
	ok := m.bootWithNote(t, "node-a", "planted")
	m.suspend(t, ok.ID)
	plant(ok.ID)
	m.process(t, "suspend")
	m.resumeWith(t, m.sched, scheduler.ResumeRequest{SandboxID: ok.ID})
	m.ready(t, ok.ID)
	// A refusal at every node step, at suspend and at resume.
	for _, step := range []nodefake.MemoryStep{nodefake.StepPrepare, nodefake.StepSave} {
		sbx := m.bootWithNote(t, "node-a", string(step))
		m.suspend(t, sbx.ID)
		plant(sbx.ID)
		a.BreakMemory(sbx.ID, step, nodefake.RefusedGuest)
		m.process(t, "suspend")
		m.memSRRunDrops(t) // the refusal's, before the next boot
	}
	for _, step := range []nodefake.MemoryStep{nodefake.StepOpen, nodefake.StepLoad, nodefake.StepResumed} {
		sbx := m.bootWithNote(t, "node-a", string(step))
		m.suspend(t, sbx.ID)
		plant(sbx.ID)
		m.process(t, "suspend")
		a.BreakMemory(sbx.ID, step, nodefake.RefusedCorrupt)
		m.resumeWith(t, m.sched, scheduler.ResumeRequest{SandboxID: sbx.ID})
		m.ready(t, sbx.ID)
	}
	// Note a at suspend and at resume.
	noKey := m.bootWithNote(t, "node-a", "no key")
	m.suspend(t, noKey.ID)
	plant(noKey.ID)
	if err := a.ReplaceMemoryKey(); err != nil {
		t.Fatal(err)
	}
	m.process(t, "suspend")
	m.memSRRunDrops(t)                               // the no_key refusal's, before the next boot
	memoryDropFeatures(t, m.rsmEnv, a.rsmNode, true) // the inventory learns the new key
	version := m.bootWithNote(t, "node-a", "version")
	m.suspend(t, version.ID)
	plant(version.ID)
	m.process(t, "suspend")
	if err := a.ReplaceMemoryKey(); err != nil {
		t.Fatal(err)
	}
	m.resumeWith(t, m.sched, scheduler.ResumeRequest{SandboxID: version.ID})
	m.ready(t, version.ID)
	for mustProcess(t, m.w) { // the drop jobs
	}

	var errs strings.Builder
	rows, err := m.store.Pool().Query(t.Context(), `SELECT COALESCE(last_error, '') FROM jobs`)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var e string
		if err := rows.Scan(&e); err != nil {
			t.Fatal(err)
		}
		errs.WriteString(e + "\n")
	}
	rows.Close()
	var dump strings.Builder
	for _, table := range []string{"memory_snapshots", "jobs", "sandboxes", "stop_operations", "sandbox_events", "nodes"} {
		var text string
		if err := m.store.Pool().QueryRow(t.Context(),
			`SELECT COALESCE(string_agg(row_to_json(t)::text, E'\n'), '') FROM `+table+` t`).Scan(&text); err != nil {
			t.Fatalf("dump %s: %v", table, err)
		}
		dump.WriteString(text)
	}
	m.logs.mu.Lock()
	logs := m.logs.buf.String()
	m.logs.mu.Unlock()
	if !strings.Contains(logs, "memory snapshot") {
		t.Fatal("the logs hold no memory line: the capture proves nothing")
	}
	for i, key := range planted {
		for name, text := range map[string]string{"the logs": logs, "the job errors": errs.String(), "the tables": dump.String()} {
			if memSRLeaks(text, key) {
				t.Errorf("key %d is in %s (%d bytes searched)", i, name, len(text))
			}
		}
	}
	if len(planted) != 8 {
		t.Fatalf("%d keys planted, want 8", len(planted))
	}
	if !memSRLeaks("x"+hex.EncodeToString(planted[0])+"y", planted[0]) {
		t.Fatal("the search misses a key it is given: it proves nothing")
	}
}

// memSRRetryNow makes the sandbox's failed stop job runnable at once.
func (m *memSREnv) memSRRetryNow(t *testing.T, sandboxID string) {
	t.Helper()
	if _, err := m.store.Pool().Exec(t.Context(),
		`UPDATE jobs SET run_after = now() WHERE kind = $1 AND sandbox_id = $2`, db.JobStop, sandboxID); err != nil {
		t.Fatal(err)
	}
}

// memSRDropsOf counts the memory drop jobs of a sandbox for one memory id.
func (m *memSREnv) memSRDropsOf(t *testing.T, sandboxID, memoryID string) int64 {
	t.Helper()
	return m.count(t, `SELECT count(*) FROM jobs WHERE kind = $1 AND sandbox_id = $2 AND payload->>'MemoryID' = $3`,
		db.JobMemoryDrop, sandboxID, memoryID)
}

// memSRKey reads a row's plain key; the caller clears it.
func (m *memSREnv) memSRKey(t *testing.T, sandboxID, memoryID string) []byte {
	t.Helper()
	key, err := m.store.OpenMemoryKey(t.Context(), m.own, sandboxID, memoryID)
	if err != nil {
		t.Fatalf("open the key of %s: %v", memoryID, err)
	}
	return key
}

// TestMemSRRetryAfterSendRenewsKey (B12): the first SuspendVM reaches the
// node and fails there with the VM still READY. The retry asks the node,
// renews the memory id and the key, and sends those: the second SuspendVM
// carries another id and another key, the sandbox ends archived and kept
// under the new id, the old id has a drop job, and no refusal is recorded.
func TestMemSRRetryAfterSendRenewsKey(t *testing.T) {
	m := newMemSREnv(t, "node-a")
	a := m.mem["node-a"]
	sbx := m.bootWithNote(t, "node-a", "renew")
	m.suspend(t, sbx.ID)
	old, _ := m.row(t, sbx.ID)
	oldKey := m.memSRKey(t, sbx.ID, old.MemoryID)
	defer clear(oldKey)
	a.setSuspendFault(func(call int) (error, error) {
		if call == 1 {
			return status.Error(codes.Unavailable, "node restarted mid-save"), nil
		}
		return nil, nil
	})
	m.process(t, "suspend")
	if got := m.sandbox(t, m.own, sbx.ID); got.State != db.StateArchiving {
		t.Fatalf("sandbox after the failed SuspendVM: %s", got.State)
	}
	if row, ok := m.row(t, sbx.ID); !ok || row.MemoryID != old.MemoryID || row.SuspendSentAt == nil {
		t.Fatalf("row after the first attempt: %+v (present %v), want %s marked sent", row, ok, old.MemoryID)
	}
	m.memSRRetryNow(t, sbx.ID)
	m.process(t, "suspend retry")
	if got := m.sandbox(t, m.own, sbx.ID); got.State != db.StateArchived {
		t.Fatalf("sandbox after the retry: %s (%s)", got.State, got.ErrorReason)
	}
	suspends, _ := a.calls()
	if len(suspends) != 2 || suspends[0] != old.MemoryID || suspends[1] == old.MemoryID {
		t.Fatalf("SuspendVM memory ids %v: want %s, then a new id", suspends, old.MemoryID)
	}
	row, ok := m.row(t, sbx.ID)
	if !ok || row.MemoryID != suspends[1] || row.State != db.MemoryKept {
		t.Fatalf("row after the retry: %+v (present %v), want %s kept", row, ok, suspends[1])
	}
	if row.NodeKeyID != old.NodeKeyID || !row.CreatedAt.Equal(old.CreatedAt) || !row.ExpiresAt.Equal(old.ExpiresAt) ||
		row.StopOperationID != old.StopOperationID || row.NodeID != old.NodeID {
		t.Fatalf("the renewed row changed a kept column: %+v, was %+v", row, old)
	}
	newKey := m.memSRKey(t, sbx.ID, row.MemoryID)
	defer clear(newKey)
	if bytes.Equal(oldKey, newKey) {
		t.Fatal("the renewed row has the old key")
	}
	if _, err := m.store.OpenMemoryKey(t.Context(), m.own, sbx.ID, old.MemoryID); err == nil {
		t.Fatal("the old id's key still opens")
	}
	if n := m.memSRDropsOf(t, sbx.ID, old.MemoryID); n != 1 {
		t.Fatalf("%d drop jobs for the old id, want 1", n)
	}
	if o := m.outcome(t, sbx.ID); o.refused != "" {
		t.Fatalf("outcome %+v, want no refusal", o)
	}
	vm, err := a.Node.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: sbx.ID})
	if err != nil || vm.GetMemory().GetMemoryId() != row.MemoryID {
		t.Fatalf("the node holds %q (%v), want %s", vm.GetMemory().GetMemoryId(), err, row.MemoryID)
	}
	m.resumeWith(t, m.sched, scheduler.ResumeRequest{SandboxID: sbx.ID})
	m.ready(t, sbx.ID)
	if o := m.outcome(t, sbx.ID); o.restoredFrom != db.MemoryRestoredMemory {
		t.Fatalf("outcome %+v, want memory", o)
	}
}

// TestMemSRRetryAfterKeptSendsNothing (B12): the first SuspendVM kept the
// file and its reply was lost. The retry finds the VM STOPPED with the row's
// id, marks it kept and sends no second SuspendVM.
func TestMemSRRetryAfterKeptSendsNothing(t *testing.T) {
	m := newMemSREnv(t, "node-a")
	a := m.mem["node-a"]
	sbx := m.bootWithNote(t, "node-a", "reply lost")
	m.suspend(t, sbx.ID)
	old, _ := m.row(t, sbx.ID)
	a.setSuspendFault(func(int) (error, error) { return nil, status.Error(codes.Unavailable, "reply lost") })
	m.process(t, "suspend")
	m.memSRRetryNow(t, sbx.ID)
	m.process(t, "suspend retry")
	if got := m.sandbox(t, m.own, sbx.ID); got.State != db.StateArchived {
		t.Fatalf("sandbox after the retry: %s (%s)", got.State, got.ErrorReason)
	}
	if suspends, _ := a.calls(); len(suspends) != 1 || suspends[0] != old.MemoryID {
		t.Fatalf("SuspendVM memory ids %v, want only %s", suspends, old.MemoryID)
	}
	if row, ok := m.row(t, sbx.ID); !ok || row.MemoryID != old.MemoryID || row.State != db.MemoryKept {
		t.Fatalf("row %+v (present %v), want %s kept", row, ok, old.MemoryID)
	}
	if n := m.dropJobs(t, sbx.ID); n != 0 {
		t.Fatalf("%d drop jobs, want none", n)
	}
}

// memSRRefusalFails is the store with RecordMemoryRefusal failing the first
// fails times.
type memSRRefusalFails struct {
	lifecycle.Store
	mu    sync.Mutex
	fails int
}

func (s *memSRRefusalFails) RecordMemoryRefusal(ctx context.Context, owner uuid.UUID, sandboxID, memoryID, reason, during string) error {
	s.mu.Lock()
	fail := s.fails > 0
	s.fails--
	s.mu.Unlock()
	if fail {
		return errors.New("db: record memory refusal: connection reset")
	}
	return s.Store.RecordMemoryRefusal(ctx, owner, sandboxID, memoryID, reason, during)
}

// TestMemSRRetryAfterSaveFailed (B12): SuspendVM answers save_failed (the VM
// stopped without memory) and recording the refusal fails once. The retry
// finds the VM STOPPED, sends nothing, records save_failed, and the row is
// gone with its drop job.
func TestMemSRRetryAfterSaveFailed(t *testing.T) {
	m := newMemSREnv(t, "node-a")
	a := m.mem["node-a"]
	m.w = genWorker(t, m.lifecycleEnv, &memSRRefusalFails{Store: m.store, fails: 1}, m.rsmEnv.mem, lifecycle.Options{
		Placer: m.sched, MemorySnapshots: true, Logger: quiet(),
	})
	sbx := m.bootWithNote(t, "node-a", "save failed")
	m.suspend(t, sbx.ID)
	old, _ := m.row(t, sbx.ID)
	a.BreakMemory(sbx.ID, nodefake.StepSave, nodefake.RefusedSaveFailed)
	m.process(t, "suspend")
	if got := m.sandbox(t, m.own, sbx.ID); got.State != db.StateArchiving {
		t.Fatalf("sandbox after the failed record: %s", got.State)
	}
	m.memSRRetryNow(t, sbx.ID)
	m.process(t, "suspend retry")
	if got := m.sandbox(t, m.own, sbx.ID); got.State != db.StateArchived {
		t.Fatalf("sandbox after the retry: %s (%s)", got.State, got.ErrorReason)
	}
	if suspends, _ := a.calls(); len(suspends) != 1 {
		t.Fatalf("SuspendVM memory ids %v, want one", suspends)
	}
	if o := m.outcome(t, sbx.ID); o.refused != nodefake.RefusedSaveFailed || o.during != db.MemoryDuringSuspend {
		t.Fatalf("outcome %+v, want save_failed during suspend", o)
	}
	if _, ok := m.row(t, sbx.ID); ok {
		t.Fatal("the row is still there")
	}
	if n := m.memSRDropsOf(t, sbx.ID, old.MemoryID); n != 1 {
		t.Fatalf("%d drop jobs for %s, want 1", n, old.MemoryID)
	}
}
