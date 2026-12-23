package lifecycle_test

// The sandbox.memory_drop job: a memory snapshot's key row is erased first,
// then the job asks the node to delete the file. nodefake holds the snapshot
// (a real SuspendVM sealed to its key); PostgreSQL through dbtest.Open, so
// these skip unless BBRAFT_TEST_DATABASE_URL is set. Helpers carry the
// memoryDrop prefix.

import (
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/lifecycle"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// memoryDropCase is a sandbox on node-a suspended through the store and the
// stop job, with its memory snapshot kept on the fake.
type memoryDropCase struct {
	r        *rsmEnv
	node     *rsmNode
	sandbox  string
	memoryID string
}

// memoryDropFeatures registers node-a with or without the memory feature and
// the fake's key.
func memoryDropFeatures(t *testing.T, r *rsmEnv, n *rsmNode, with bool) {
	t.Helper()
	info, err := n.Node.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	features := []string{db.FeatureEnvironment, db.FeatureErase}
	if with {
		features = append(features, db.FeatureMemorySnapshots)
	}
	if err := r.store.UpsertNodeInfo(t.Context(), db.NodeInfo{
		ID: n.id, CPUModel: "test", QEMUVersion: "9", DefaultImage: info.GetDefaultImage(),
		Capacity: db.Resources{VCPUs: 8, MemoryMiB: 8192}, DiskFreeGiB: 100, SeenAt: time.Now(),
		Features: features, MemoryKeyPublic: info.GetMemoryKeyPublic(), MemoryKeyID: info.GetMemoryKeyId(),
	}); err != nil {
		t.Fatal(err)
	}
}

func newMemoryDropCase(t *testing.T) *memoryDropCase {
	t.Helper()
	r := newRsmEnv(t, "node-a")
	n := r.nodes["node-a"]
	sbx := r.bootWithNote(t, "node-a", "memory drop")
	memoryDropFeatures(t, r, n, true)
	// The row comes from the suspend accept and the node keeps the RAM
	// through the stop job, as in production.
	if _, _, _, _, err := r.store.AcceptSandboxSuspend(t.Context(), r.own, sbx.ID, false,
		db.MemorySettings{Enabled: true, Expiry: time.Hour}); err != nil {
		t.Fatalf("accept suspend: %v", err)
	}
	w := genWorker(t, r.lifecycleEnv, r.store, r.mem, lifecycle.Options{Placer: r.sched, MemorySnapshots: true})
	if !mustProcess(t, w) {
		t.Fatal("suspend job not claimed")
	}
	row, ok, err := r.store.MemoryOf(t.Context(), r.own, sbx.ID)
	if err != nil || !ok || row.State != db.MemoryKept {
		t.Fatalf("no kept snapshot after the suspend: %+v (present %v, %v)", row, ok, err)
	}
	mid := row.MemoryID
	vm, err := n.Node.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: sbx.ID})
	if err != nil {
		t.Fatal(err)
	}
	if vm.GetMemory().GetMemoryId() != mid {
		t.Fatalf("the fake kept no snapshot %s (refused %q)", mid, vm.GetMemoryRefused())
	}
	return &memoryDropCase{r: r, node: n, sandbox: sbx.ID, memoryID: mid}
}

// held reports whether the node still holds the snapshot.
func (c *memoryDropCase) held(t *testing.T) bool {
	t.Helper()
	vm, err := c.node.Node.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: c.sandbox})
	if status.Code(err) == codes.NotFound {
		return false // the VM is gone, and the file with it
	}
	if err != nil {
		t.Fatal(err)
	}
	return vm.GetMemory().GetMemoryId() == c.memoryID
}

// erase erases the snapshot's row, which queues the drop job.
func (c *memoryDropCase) erase(t *testing.T) {
	t.Helper()
	n, err := c.r.store.EraseMemory(t.Context(), db.MemoryOfSandbox(c.r.own, c.sandbox), "expired")
	if err != nil || n != 1 {
		t.Fatalf("erase: %d %v", n, err)
	}
	if !c.held(t) {
		t.Fatal("the node dropped the file before the job ran")
	}
}

// job returns the state and attempts of the drop job.
func (c *memoryDropCase) job(t *testing.T) (db.JobState, int) {
	t.Helper()
	j, err := c.r.store.LatestSandboxJob(t.Context(), c.r.own, c.sandbox, db.JobMemoryDrop)
	if err != nil {
		t.Fatalf("drop job: %v", err)
	}
	return j.State, j.Attempts
}

// TestMemoryDropJob: the key row is gone before the job runs; the job calls
// DropMemory with the sandbox and memory id and is done; the file is gone.
func TestMemoryDropJob(t *testing.T) {
	c := newMemoryDropCase(t)
	c.erase(t)
	if st, _ := c.job(t); st != db.JobQueued {
		t.Fatalf("job state before the run = %s", st)
	}
	if !mustProcess(t, c.r.w) {
		t.Fatal("drop job not claimed")
	}
	if st, _ := c.job(t); st != db.JobDone {
		t.Fatalf("job state = %s", st)
	}
	if c.held(t) {
		t.Fatal("the node still holds the snapshot after the job")
	}
	// A second drop for the same id is a no-op on the node (idempotent).
	if _, err := c.node.Node.DropMemory(t.Context(), &nodev1.DropMemoryRequest{SandboxId: c.sandbox, MemoryId: c.memoryID}); err != nil {
		t.Fatalf("repeat drop: %v", err)
	}
}

// TestMemoryDropNodeWithoutFeature: a known node that does not report memory
// snapshots now (rolled back, file still there) is not called and the job is
// not done: it goes back to the queue with a backoff, and drops the file once
// the node reports the feature again. A node rolled back to a build without
// the feature reports no snapshot bytes, so its inventory report itself erases
// the row (node_disabled) and queues the drop job.
func TestMemoryDropNodeWithoutFeature(t *testing.T) {
	c := newMemoryDropCase(t)
	memoryDropFeatures(t, c.r, c.node, false)
	if _, ok, err := c.r.store.MemoryOf(t.Context(), c.r.own, c.sandbox); err != nil || ok {
		t.Fatalf("row after the report without the feature: present %v (%v)", ok, err)
	}
	if st, _ := c.job(t); st != db.JobQueued {
		t.Fatalf("drop job after the report without the feature: %s, want queued", st)
	}
	if !c.held(t) {
		t.Fatal("the node dropped the file before the job ran")
	}
	if !mustProcess(t, c.r.w) {
		t.Fatal("drop job not claimed")
	}
	if st, attempts := c.job(t); st != db.JobQueued || attempts != 1 {
		t.Fatalf("job on a node without the feature: %s after %d attempts, want queued after 1", st, attempts)
	}
	if !c.held(t) {
		t.Fatal("DropMemory was called on a node without the feature")
	}
	memoryDropFeatures(t, c.r, c.node, true)
	if _, err := c.r.store.Pool().Exec(t.Context(),
		`UPDATE jobs SET run_after = now() WHERE kind = $1`, db.JobMemoryDrop); err != nil {
		t.Fatal(err)
	}
	if !mustProcess(t, c.r.w) {
		t.Fatal("drop job not claimed after the feature came back")
	}
	if st, _ := c.job(t); st != db.JobDone || c.held(t) {
		t.Fatalf("after the feature came back: job %s, held %v", st, c.held(t))
	}
}

// TestMemoryDropUnimplemented: a node that reports the feature but answers
// UNIMPLEMENTED has nothing to drop; the job is done, not retried.
func TestMemoryDropUnimplemented(t *testing.T) {
	c := newMemoryDropCase(t)
	c.erase(t)
	c.node.DisablePhase5 = true
	if !mustProcess(t, c.r.w) {
		t.Fatal("drop job not claimed")
	}
	if st, _ := c.job(t); st != db.JobDone {
		t.Fatalf("job state = %s", st)
	}
}

// TestMemoryDropOfflineRetries: with the node's link down the job goes back to
// the queue with a backoff, keeps no key, and finishes once the node is back.
func TestMemoryDropOfflineRetries(t *testing.T) {
	c := newMemoryDropCase(t)
	c.erase(t)
	c.node.disconnect(t)
	if !mustProcess(t, c.r.w) {
		t.Fatal("drop job not claimed")
	}
	st, attempts := c.job(t)
	if st != db.JobQueued || attempts != 1 {
		t.Fatalf("job after the offline attempt: %s after %d attempts, want queued after 1", st, attempts)
	}
	if !c.held(t) {
		t.Fatal("the snapshot vanished while the node was offline")
	}
	c.node.connect(t)
	if _, err := c.r.store.Pool().Exec(t.Context(),
		`UPDATE jobs SET run_after = now() WHERE kind = $1`, db.JobMemoryDrop); err != nil {
		t.Fatal(err)
	}
	if !mustProcess(t, c.r.w) {
		t.Fatal("drop job not claimed after the node came back")
	}
	if st, _ := c.job(t); st != db.JobDone || c.held(t) {
		t.Fatalf("after the node came back: job %s, held %v", st, c.held(t))
	}
}
