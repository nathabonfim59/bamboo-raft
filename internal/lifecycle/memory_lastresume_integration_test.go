package lifecycle_test

// lastResume after every resume, memory or not (the e2e's finding): the resume
// job records how its boot began even when it carried no memory id. Over
// nodefake through nodelink with PostgreSQL through dbtest.Open, so these skip
// unless BBRAFT_TEST_DATABASE_URL is set. Uses memory_suspend_integration_test.go's
// memSREnv; no test prints a key.

import (
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/scheduler"
)

// TestMemLastResumePlainAfterMemory: a memory stop and a memory resume say
// lastResume memory; the plain stop and plain resume after them say disk (the
// record used to stay memory, as a resume without a memory id recorded nothing).
func TestMemLastResumePlainAfterMemory(t *testing.T) {
	m := newMemSREnv(t, "node-a")
	sbx, _ := m.kept(t)
	m.resumeWith(t, m.sched, scheduler.ResumeRequest{SandboxID: sbx.ID})
	m.ready(t, sbx.ID)
	if o := m.outcome(t, sbx.ID); o != (memSROutcome{restoredFrom: db.MemoryRestoredMemory}) {
		t.Fatalf("after the memory resume: %+v, want memory without a refusal", o)
	}

	m.stop(t, sbx.ID)
	m.memSRDiskResume(t, sbx.ID)
	if o := m.outcome(t, sbx.ID); o != (memSROutcome{restoredFrom: db.MemoryRestoredDisk}) {
		t.Fatalf("after the plain stop and resume: %+v, want disk without a refusal", o)
	}
}

// TestMemLastResumeRefusedAtAccept: a resume the server refused memory for at
// accept time (another machine type: the row is erased, the payload carries no
// memory id) records disk when it is ready, and keeps the refusal it recorded
// at accept; a later plain stop and resume change neither.
func TestMemLastResumeRefusedAtAccept(t *testing.T) {
	// One node: memSRDiskResume reads the VM on node-a.
	m := newMemSREnv(t, "node-a")
	sbx, _ := m.kept(t)
	acc := m.resumeWith(t, m.sched, scheduler.ResumeRequest{SandboxID: sbx.ID, MachineType: "default",
		Resources: db.Resources{VCPUs: 2, MemoryMiB: 1024, DiskGiB: 1}})
	if p := m.payload(t, acc.Job); p.MemoryID != "" {
		t.Fatalf("payload memory %q, want none: the accept refused it", p.MemoryID)
	}
	want := memSROutcome{restoredFrom: db.MemoryRestoredDisk, refused: db.MemoryRefusedResources, during: db.MemoryDuringResume}
	m.ready(t, sbx.ID)
	if o := m.outcome(t, sbx.ID); o != want {
		t.Fatalf("after the refused resume: %+v, want %+v", o, want)
	}

	m.stop(t, sbx.ID)
	m.memSRDiskResume(t, sbx.ID)
	if o := m.outcome(t, sbx.ID); o != want {
		t.Fatalf("after a plain stop and resume: %+v, want %+v (the refusal is kept)", o, want)
	}
}
