package lifecycle_test

// Fixes from the M2 review (B6F) through the resume job: a transient failure
// while the memory is worked out leaves Started unset, so the retry still
// resumes from memory; and a VM still READY from an earlier memory resume
// does not let a resume without memory skip its environment start. Over
// nodefake through nodelink and the gateway, PostgreSQL through dbtest.Open,
// so these skip unless BBRAFT_TEST_DATABASE_URL is set. Helpers carry the
// m2fix prefix; the memSR ones are memory_suspend_integration_test.go's.

import (
	"context"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/scheduler"
)

// Info answers through failInfo when it is set.
func (n *memSRNode) Info(ctx context.Context, req *nodev1.InfoRequest) (*nodev1.InfoResponse, error) {
	n.memMu.Lock()
	fail := n.failInfo
	n.infoCalls++
	call := n.infoCalls
	n.memMu.Unlock()
	if fail != nil {
		if err := fail(call); err != nil {
			return nil, err
		}
	}
	return n.Node.Info(ctx, req)
}

// m2fixFailInfo makes the call-th Info call of n from now on fail UNAVAILABLE.
func m2fixFailInfo(n *memSRNode, call int) {
	n.memMu.Lock()
	defer n.memMu.Unlock()
	n.infoCalls = 0
	n.failInfo = func(c int) error {
		if c == call {
			return status.Error(codes.Unavailable, "m2fix: Info fails once")
		}
		return nil
	}
}

// m2fixResumeJob is the sandbox's latest resume job as stored.
func (m *memSREnv) m2fixResumeJob(t *testing.T, sandboxID string) db.Job {
	t.Helper()
	j, err := m.store.LatestSandboxJob(t.Context(), m.own, sandboxID, db.JobResume)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

// TestM2fixMemoryWorkedOutBeforeStarted (review finding 3): the resume job's
// Info for the memory key fails once (the first Info of the job is
// bootOptions', the second the memory's). The attempt retries without
// committing Started and without any StartVM; the next attempt sends the
// memory and the VM resumes from it. Before the fix Started was committed
// first, so the retry sent no memory and booted the disk (interrupted).
func TestM2fixMemoryWorkedOutBeforeStarted(t *testing.T) {
	m := newMemSREnv(t, "node-a")
	a := m.mem["node-a"]
	sbx, row := m.kept(t)
	_, before := a.calls()

	acc := m.resumeWith(t, m.sched, scheduler.ResumeRequest{SandboxID: sbx.ID})
	if p := m.payload(t, acc.Job); p.MemoryID != row.MemoryID {
		t.Fatalf("resume payload memory %q, want %s", p.MemoryID, row.MemoryID)
	}
	m2fixFailInfo(a, 2)
	m.process(t, "resume, Info fails")
	job := m.m2fixResumeJob(t, sbx.ID)
	if job.State != db.JobQueued {
		t.Fatalf("resume job after the failed Info: %s, want queued for a retry", job.State)
	}
	if p := m.payload(t, job); p.Started {
		t.Fatal("Started was committed by the attempt whose memory failed")
	}
	if _, starts := a.calls(); len(starts) != len(before) {
		t.Fatalf("StartVM calls %v after the failed attempt, want none", starts[len(before):])
	}
	if _, err := m.store.Pool().Exec(t.Context(), `UPDATE jobs SET run_after = now() WHERE id = $1`, job.ID); err != nil {
		t.Fatal(err)
	}
	m.ready(t, sbx.ID)

	_, starts := a.calls()
	if got := starts[len(before):]; len(got) != 1 || got[0] != row.MemoryID {
		t.Fatalf("StartVM memory ids %v, want exactly [%s]", got, row.MemoryID)
	}
	if o := m.outcome(t, sbx.ID); o != (memSROutcome{restoredFrom: db.MemoryRestoredMemory}) {
		t.Fatalf("outcome %+v, want restored from memory without a refusal", o)
	}
	if _, ok := m.row(t, sbx.ID); ok {
		t.Fatal("the row is still there after the resume")
	}
}

// TestM2fixReadyFromMemoryResumeWithout (review finding 4): a sandbox
// resumed from memory is stopped, and a resume takes the stop over before its
// job ran: the VM is still READY and reports RESTORED_FROM_MEMORY, but this
// resume carries no memory id, so its environment start runs (setup begins at
// its generation) as for any disk boot.
func TestM2fixReadyFromMemoryResumeWithout(t *testing.T) {
	m := newMemSREnv(t, "node-a")
	a := m.mem["node-a"]
	sbx, _ := m.kept(t)
	m.resumeWith(t, m.sched, scheduler.ResumeRequest{SandboxID: sbx.ID})
	m.ready(t, sbx.ID)
	if o := m.outcome(t, sbx.ID); o.restoredFrom != db.MemoryRestoredMemory {
		t.Fatalf("first resume: outcome %+v, want restored from memory", o)
	}

	op, _, _, _, err := m.store.AcceptSandboxStop(t.Context(), m.own, sbx.ID, false)
	if err != nil {
		t.Fatalf("stop: %v", err)
	}
	acc := m.resumeWith(t, m.sched, scheduler.ResumeRequest{SandboxID: sbx.ID, SupersedeStopID: op.ID})
	if p := m.payload(t, acc.Job); p.MemoryID != "" {
		t.Fatalf("the superseding resume took memory %s", p.MemoryID)
	}
	vm, err := a.Node.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: sbx.ID})
	if err != nil || vm.GetState() != nodev1.VMState_VM_STATE_READY ||
		vm.GetRestoredFrom() != nodev1.RestoredFrom_RESTORED_FROM_MEMORY {
		t.Fatalf("VM before the second resume: %s restored %s (%v); want READY from memory",
			vm.GetState(), vm.GetRestoredFrom(), err)
	}
	after := m.ready(t, sbx.ID)
	if g := m.clonesGeneration(t, sbx.ID); g != after.LifecycleGeneration {
		t.Fatalf("setup generation %d, want the resume's %d: the environment start was skipped",
			g, after.LifecycleGeneration)
	}
}
