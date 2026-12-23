package lifecycle_test

// Fenced-VM reconciliation: a node's self-fence stops every running VM and
// marks it fenced. A sandbox that stayed on the node gets one sandbox.unfence
// job per fence, which starts the VM again in place; a sandbox that node loss
// moved has its copy deleted instead and is never started on the old node.
// PostgreSQL plus nodefakes sharing one memstore through nodelink and the
// gateway; they skip unless BBRAFT_TEST_DATABASE_URL is set (dbtest.Open).

import (
	"encoding/json/v2"
	"os"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// fenceVM reads the fake's own record of the sandbox's VM.
func fenceVM(t *testing.T, n *rsmNode, sandboxID string) *nodev1.VM {
	t.Helper()
	vm, err := n.Node.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: sandboxID})
	if err != nil {
		t.Fatalf("GetVM on %s: %v", n.id, err)
	}
	return vm
}

// fenceJobs counts the sandbox's unfence jobs, in any state.
func fenceJobs(t *testing.T, r *rsmEnv, sandboxID string) int64 {
	t.Helper()
	return r.count(t, `SELECT count(*) FROM jobs WHERE sandbox_id = $1 AND kind = $2`, sandboxID, db.JobUnfence)
}

// fenceJob returns the sandbox's latest unfence job.
func fenceJob(t *testing.T, r *rsmEnv, sandboxID string) db.Job {
	t.Helper()
	job, err := r.store.LatestSandboxJob(t.Context(), r.own, sandboxID, db.JobUnfence)
	if err != nil {
		t.Fatalf("unfence job: %v", err)
	}
	return job
}

// fencePayload decodes an unfence job's payload.
func fencePayload(t *testing.T, job db.Job) db.UnfencePayload {
	t.Helper()
	var p db.UnfencePayload
	if err := json.Unmarshal([]byte(job.Payload), &p); err != nil {
		t.Fatal(err)
	}
	return p
}

// fenceStarts is node n's StartVM count.
func fenceStarts(n *rsmNode) int {
	_, starts, _ := n.counts()
	return starts
}

// fenceStartProcess starts a detached idle process in the sandbox's VM on
// the fake directly and returns its id.
func fenceStartProcess(t *testing.T, n *rsmNode, sandboxID string) uint32 {
	t.Helper()
	const pid = 1
	p, err := n.Node.StartProcess(t.Context(), &nodev1.StartProcessRequest{
		SandboxId: sandboxID, ProcessId: pid, Command: "sleep 300",
	})
	if err != nil {
		t.Fatalf("start process: %v", err)
	}
	if p.GetState() != nodev1.ProcessState_PROCESS_STATE_RUNNING {
		t.Fatalf("process state = %s", p.GetState())
	}
	return pid
}

// fenceFenced fences node n and checks the sandbox's VM is STOPPED and
// fenced; it returns the fence time.
func fenceFenced(t *testing.T, n *rsmNode, sandboxID string) int64 {
	t.Helper()
	n.Fence()
	vm := fenceVM(t, n, sandboxID)
	if vm.GetState() != nodev1.VMState_VM_STATE_STOPPED || vm.GetFencedAtUnixMs() == 0 {
		t.Fatalf("after the fence: %s fenced_at=%d", vm.GetState(), vm.GetFencedAtUnixMs())
	}
	return vm.GetFencedAtUnixMs()
}

// TestUnfenceRestartsFencedVM: the node fences while its sandbox stays
// ready on it. Reconciliation enqueues one unfence job (a second round while
// it is queued enqueues nothing), the job starts the VM in place with
// StartVM (READY, fenced_at cleared, the disk kept, sandbox.fence_resumed),
// the detached process started before is LOST, and the sandbox row never
// leaves ready.
func TestUnfenceRestartsFencedVM(t *testing.T) {
	r := newRsmEnv(t, "node-a")
	a := r.nodes["node-a"]
	sbx := r.bootWithNote(t, "node-a", "kept through the fence")
	pid := fenceStartProcess(t, a, sbx.ID)
	fencedAt := fenceFenced(t, a, sbx.ID)

	r.w.ReapOnce(t.Context())
	if n := fenceJobs(t, r, sbx.ID); n != 1 {
		t.Fatalf("unfence jobs = %d, want 1", n)
	}
	job := fenceJob(t, r, sbx.ID)
	if p := fencePayload(t, job); p.NodeID != "node-a" || p.Generation != sbx.LifecycleGeneration || p.FencedAtUnixMs != fencedAt {
		t.Fatalf("payload = %+v, want node-a, generation %d, fenced_at %d", p, sbx.LifecycleGeneration, fencedAt)
	}
	r.w.ReapOnce(t.Context())
	if n := fenceJobs(t, r, sbx.ID); n != 1 {
		t.Fatalf("unfence jobs after a second round = %d, want 1", n)
	}
	if got := r.sandbox(t, r.own, sbx.ID); got.State != db.StateReady {
		t.Fatalf("state while fenced = %s (%s)", got.State, got.ErrorReason)
	}

	starts := fenceStarts(a)
	if !mustProcess(t, r.w) {
		t.Fatal("unfence job not claimed")
	}
	if got := r.jobState(t, job.ID); got != db.JobDone {
		t.Fatalf("unfence job state = %s", got)
	}
	if n := fenceStarts(a); n != starts+1 {
		t.Fatalf("StartVM calls = %d, want %d", n, starts+1)
	}
	vm := fenceVM(t, a, sbx.ID)
	if vm.GetState() != nodev1.VMState_VM_STATE_READY || vm.GetFencedAtUnixMs() != 0 {
		t.Fatalf("after the job: %s fenced_at=%d, want READY and cleared", vm.GetState(), vm.GetFencedAtUnixMs())
	}
	if vm.GetResources().GetDiskGib() != sbx.Reserved.DiskGiB || vm.GetResources().GetVcpus() != sbx.Reserved.VCPUs {
		t.Fatalf("VM resources = %+v, want the reservation %+v", vm.GetResources(), sbx.Reserved)
	}
	out, err := a.Node.GetProcess(t.Context(), &nodev1.GetProcessRequest{SandboxId: sbx.ID, ProcessId: pid})
	if err != nil {
		t.Fatalf("get process: %v", err)
	}
	if st := out.GetProcess().GetState(); st != nodev1.ProcessState_PROCESS_STATE_LOST {
		t.Fatalf("detached process = %s, want LOST", st)
	}
	if note, err := os.ReadFile(rsmNotePath(a, sbx.ID)); err != nil || string(note) != "kept through the fence" {
		t.Fatalf("note = %q, %v", note, err)
	}
	if n := r.events(t, sbx.ID)["sandbox.fence_resumed"]; n != 1 {
		t.Fatalf("sandbox.fence_resumed events = %d, want 1", n)
	}
	got := r.sandbox(t, r.own, sbx.ID)
	if got.State != db.StateReady || derefString(got.NodeID) != "node-a" || got.LifecycleGeneration != sbx.LifecycleGeneration {
		t.Fatalf("after the job: %s on %v generation %d", got.State, got.NodeID, got.LifecycleGeneration)
	}

	r.w.ReapOnce(t.Context())
	if n := fenceJobs(t, r, sbx.ID); n != 1 {
		t.Fatalf("unfence jobs after the restart = %d, want 1", n)
	}
}

// TestUnfenceNotForMovedSandbox: the node fences and is then lost, so node
// loss moves the sandbox to node-b. When node-a returns, its copy is deleted
// as an eviction: no unfence job is enqueued and StartVM is never called on
// node-a.
func TestUnfenceNotForMovedSandbox(t *testing.T) {
	r := newRsmEnv(t, "node-a", "node-b")
	a := r.nodes["node-a"]
	w := nlWorker(t, r, nlGrace, nil)
	sbx := r.bootWithNote(t, "node-a", "moved while fenced")
	nlGeneration(t, r, sbx)
	fenceFenced(t, a, sbx.ID)
	startsA := fenceStarts(a)

	nlLoseA(t, r)
	w.ReapOnce(t.Context())
	if moved := r.sandbox(t, r.own, sbx.ID); moved.State != db.StateProvisioning || derefString(moved.NodeID) != "node-b" {
		t.Fatalf("after the grace: %s on %v, want provisioning on node-b", moved.State, moved.NodeID)
	}
	if !mustProcess(t, w) {
		t.Fatal("resume job not claimed")
	}
	if got := r.sandbox(t, r.own, sbx.ID); got.State != db.StateReady || derefString(got.NodeID) != "node-b" {
		t.Fatalf("after the move: %s on %v", got.State, got.NodeID)
	}

	nlReturnA(t, r, w)
	w.ReapOnce(t.Context())
	if a.hasVM(t, sbx.ID) {
		t.Fatal("node-a kept the fenced copy")
	}
	if ev := r.evictions(t, sbx.ID); len(ev) != 1 || ev[0].open {
		t.Fatalf("evictions = %+v, want one done row", ev)
	}
	if n := fenceJobs(t, r, sbx.ID); n != 0 {
		t.Fatalf("unfence jobs = %d, want 0", n)
	}
	for range 10 {
		if !mustProcess(t, w) {
			break
		}
	}
	if n := fenceStarts(a); n != startsA {
		t.Fatalf("StartVM calls on node-a = %d, want %d", n, startsA)
	}
	if got := r.sandbox(t, r.own, sbx.ID); got.State != db.StateReady || derefString(got.NodeID) != "node-b" {
		t.Fatalf("after the return: %s on %v", got.State, got.NodeID)
	}
}

// TestUnfenceJobNoOp: the sandbox is deleted, stopped (archiving), moved to
// another node, booted again or given an evicted copy on the node between
// enqueue and run. The queued job then finishes without calling StartVM and
// the VM stays fenced (or is left to the deletion).
func TestUnfenceJobNoOp(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(t *testing.T, r *rsmEnv, sbx db.Sandbox)
	}{
		{"deleted", func(t *testing.T, r *rsmEnv, sbx db.Sandbox) {
			if _, _, err := r.store.AcceptSandboxDeletion(t.Context(), r.own, sbx.ID, db.DeletionExplicit); err != nil {
				t.Fatalf("accept deletion: %v", err)
			}
		}},
		{"stopped", func(t *testing.T, r *rsmEnv, sbx db.Sandbox) {
			r.acceptStop(t, r.own, sbx.ID, false)
		}},
		{"moved", func(t *testing.T, r *rsmEnv, sbx db.Sandbox) {
			rsmExec(t, r, `UPDATE sandboxes SET node_id = 'node-b' WHERE id = $1`, sbx.ID)
		}},
		{"booted again", func(t *testing.T, r *rsmEnv, sbx db.Sandbox) {
			rsmExec(t, r, `UPDATE sandboxes SET lifecycle_generation = lifecycle_generation + 1 WHERE id = $1`, sbx.ID)
		}},
		{"evicted copy", func(t *testing.T, r *rsmEnv, sbx db.Sandbox) {
			rsmExec(t, r, `INSERT INTO vm_evictions (id, node_id, sandbox_id, reason)
				VALUES ($1, 'node-a', $2, $3)`, uuid.NewV7(), sbx.ID, db.EvictionReasonNodeLost)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRsmEnv(t, "node-a", "node-b")
			a := r.nodes["node-a"]
			sbx := r.bootWithNote(t, "node-a", "no-op")
			fencedAt := fenceFenced(t, a, sbx.ID)
			r.w.ReapOnce(t.Context())
			job := fenceJob(t, r, sbx.ID)
			starts := fenceStarts(a)

			tc.change(t, r, sbx)
			if !mustProcess(t, r.w) {
				t.Fatal("no job claimed")
			}
			if got := r.jobState(t, job.ID); got != db.JobDone {
				t.Fatalf("unfence job state = %s, want done (the first job claimed)", got)
			}
			if n := fenceStarts(a); n != starts {
				t.Fatalf("StartVM calls = %d, want %d", n, starts)
			}
			if vm := fenceVM(t, a, sbx.ID); vm.GetState() != nodev1.VMState_VM_STATE_STOPPED || vm.GetFencedAtUnixMs() != fencedAt {
				t.Fatalf("VM after the no-op: %s fenced_at=%d", vm.GetState(), vm.GetFencedAtUnixMs())
			}
			if n := r.count(t, `SELECT count(*) FROM sandbox_events WHERE sandbox_id = $1 AND type LIKE 'sandbox.fence_%'`, sbx.ID); n != 0 {
				t.Fatalf("fence events = %d, want 0", n)
			}
		})
	}
}

// TestUnfenceOneJobPerFence: a fenced VM that StartVM cannot restart (here
// the reservation asks for a smaller disk than the VM has, which the node
// refuses with INVALID_ARGUMENT) records sandbox.fence_resume_failed and the
// job finishes. Later rounds enqueue nothing for that fence and warn once. A
// stop and resume recovers the sandbox; a new fence then gets a new job.
func TestUnfenceOneJobPerFence(t *testing.T) {
	r := newRsmEnv(t, "node-a")
	a := r.nodes["node-a"]
	sbx := r.bootWithNote(t, "node-a", "one job per fence")
	first := fenceFenced(t, a, sbx.ID)
	rsmExec(t, r, `UPDATE sandboxes SET reserved_disk_gib = 0 WHERE id = $1`, sbx.ID)

	r.w.ReapOnce(t.Context())
	job := fenceJob(t, r, sbx.ID)
	if !mustProcess(t, r.w) {
		t.Fatal("unfence job not claimed")
	}
	if got := r.jobState(t, job.ID); got != db.JobDone {
		t.Fatalf("unfence job state = %s, want done", got)
	}
	if n := r.events(t, sbx.ID)["sandbox.fence_resume_failed"]; n != 1 {
		t.Fatalf("sandbox.fence_resume_failed events = %d, want 1", n)
	}
	if vm := fenceVM(t, a, sbx.ID); vm.GetState() != nodev1.VMState_VM_STATE_STOPPED || vm.GetFencedAtUnixMs() != first {
		t.Fatalf("VM after the failure: %s fenced_at=%d", vm.GetState(), vm.GetFencedAtUnixMs())
	}

	// The restart would work now, but the fence is spent.
	rsmExec(t, r, `UPDATE sandboxes SET reserved_disk_gib = $2 WHERE id = $1`, sbx.ID, sbx.Reserved.DiskGiB)
	r.w.ReapOnce(t.Context())
	r.w.ReapOnce(t.Context())
	if n := fenceJobs(t, r, sbx.ID); n != 1 {
		t.Fatalf("unfence jobs = %d, want 1 for the fence", n)
	}
	const warning = "fenced VM could not be restarted; stop and resume the sandbox"
	if n := r.logs.count(warning); n != 1 {
		t.Fatalf("spent-fence warnings = %d, want 1", n)
	}
	if got := r.sandbox(t, r.own, sbx.ID); got.State != db.StateReady {
		t.Fatalf("state = %s, want still ready", got.State)
	}

	r.stop(t, sbx.ID)
	r.resume(t, sbx.ID)
	if !mustProcess(t, r.w) {
		t.Fatal("resume job not claimed")
	}
	if got := r.sandbox(t, r.own, sbx.ID); got.State != db.StateReady || derefString(got.NodeID) != "node-a" {
		t.Fatalf("after stop and resume: %s on %v", got.State, got.NodeID)
	}
	if vm := fenceVM(t, a, sbx.ID); vm.GetState() != nodev1.VMState_VM_STATE_READY || vm.GetFencedAtUnixMs() != 0 {
		t.Fatalf("VM after stop and resume: %s fenced_at=%d", vm.GetState(), vm.GetFencedAtUnixMs())
	}

	time.Sleep(5 * time.Millisecond) // a new fence has a new fenced_at
	if second := fenceFenced(t, a, sbx.ID); second == first {
		t.Fatalf("second fence has the first one's time %d", first)
	}
	resumed := r.sandbox(t, r.own, sbx.ID)
	r.w.ReapOnce(t.Context())
	if n := fenceJobs(t, r, sbx.ID); n != 2 {
		t.Fatalf("unfence jobs after a new fence = %d, want 2", n)
	}
	if p := fencePayload(t, fenceJob(t, r, sbx.ID)); p.NodeID != "node-a" || p.Generation != resumed.LifecycleGeneration {
		t.Fatalf("second job payload node=%s generation=%d, want node-a at %d", p.NodeID, p.Generation, resumed.LifecycleGeneration)
	}
	if !mustProcess(t, r.w) {
		t.Fatal("second unfence job not claimed")
	}
	if vm := fenceVM(t, a, sbx.ID); vm.GetState() != nodev1.VMState_VM_STATE_READY || vm.GetFencedAtUnixMs() != 0 {
		t.Fatalf("VM after the second job: %s fenced_at=%d", vm.GetState(), vm.GetFencedAtUnixMs())
	}
	if n := r.logs.count(warning); n != 1 {
		t.Fatalf("spent-fence warnings = %d, want still 1", n)
	}
}
