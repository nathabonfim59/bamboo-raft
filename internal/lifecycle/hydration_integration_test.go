package lifecycle_test

// The hydration watcher end to end: lazy restores through the provision and
// resume paths stay hydration_pending at READY, the watcher records each one
// once its node reports it hydrated, a same-node resume keeps hydrating and a
// resume elsewhere starts over. PostgreSQL plus nodefakes sharing one
// memstore, reached through nodelink and the gateway; they skip unless
// BBRAFT_TEST_DATABASE_URL is set (dbtest.Open).

import (
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// hydrVM reads the fake's own VM record (whatever its link state).
func hydrVM(t *testing.T, n *rsmNode, sandboxID string) *nodev1.VM {
	t.Helper()
	vm, err := n.Node.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: sandboxID})
	if err != nil {
		t.Fatalf("GetVM %s on %s: %v", sandboxID, n.id, err)
	}
	return vm
}

// hydrWaitHydrated waits until n reports sandboxID's VM hydrated and returns
// the node's hydration time.
func hydrWaitHydrated(t *testing.T, n *rsmNode, sandboxID string) time.Time {
	t.Helper()
	var at int64
	waitFor(t, sandboxID+" hydrated on "+n.id, func() bool {
		h := hydrVM(t, n, sandboxID).GetHydration()
		at = h.GetHydratedAtUnixMs()
		return h.GetHydrated()
	})
	return time.UnixMilli(at)
}

// hydrWatch runs one watcher round and checks how many restores it marked.
func hydrWatch(t *testing.T, r *rsmEnv, want int) {
	t.Helper()
	n, err := r.w.WatchHydrationOnce(t.Context())
	if err != nil {
		t.Fatalf("watch hydration: %v", err)
	}
	if n != want {
		t.Fatalf("watch hydration marked %d, want %d", n, want)
	}
}

// hydrRestoreSource reads sandboxes.restore_source_generation_id.
func hydrRestoreSource(t *testing.T, r *rsmEnv, sandboxID string) string {
	t.Helper()
	var src *string
	if err := r.store.Pool().QueryRow(t.Context(),
		`SELECT restore_source_generation_id::text FROM sandboxes WHERE id = $1`, sandboxID).Scan(&src); err != nil {
		t.Fatalf("read restore source: %v", err)
	}
	if src == nil {
		return ""
	}
	return *src
}

// hydrCheckMarked asserts a sandbox recorded hydrated at the node's time,
// with want hydrated events and its version unchanged from version.
func hydrCheckMarked(t *testing.T, r *rsmEnv, sandboxID string, at time.Time, version int64, want int) {
	t.Helper()
	got := r.sandbox(t, r.own, sandboxID)
	switch {
	case got.HydrationPending:
		t.Fatal("still hydration_pending after the watcher marked it")
	case got.HydratedAt == nil || !got.HydratedAt.Equal(at):
		t.Fatalf("hydrated_at = %v, want the VM's %v", got.HydratedAt, at)
	case got.Version != version:
		t.Fatalf("version = %d, want %d: the watcher must not bump it", got.Version, version)
	}
	if n := r.events(t, sandboxID)[db.EventSandboxHydrated]; n != want {
		t.Fatalf("sandbox.hydrated events = %d, want %d", n, want)
	}
}

// TestHydrationCreateFromGeneration: a create from a generation on a lazy
// node is ready but pending, with its source recorded at admission; the
// watcher does nothing before the node reports it hydrated and then records
// it exactly once, at the VM's time and without a version bump. The same
// create on an eager node is hydrated in the READY move.
func TestHydrationCreateFromGeneration(t *testing.T) {
	r := newHydrEnv(t, map[string]time.Duration{"node-b": 1500 * time.Millisecond}, "node-a", "node-b")
	src := r.bootWithNote(t, "node-a", "the source")
	from := hydrSnapshot(t, r, src)

	create := func(nodeID string) db.Sandbox {
		res, err := r.store.CreateSandbox(t.Context(), db.CreateSandboxParams{
			ID: ids.Sandbox(), Owner: r.own, MachineType: "small", Name: "restored", NodeID: nodeID,
			Reserve: db.Resources{VCPUs: 1, MemoryMiB: 512, DiskGiB: 1}, MaxAttempts: 3,
			FromManifest: from.ManifestKey, SourceGenerationID: &from.ID,
		})
		if err != nil {
			t.Fatalf("create from generation on %s: %v", nodeID, err)
		}
		if !res.Sandbox.HydrationPending || res.Sandbox.HydratedAt != nil {
			t.Fatalf("admitted pending=%v hydrated_at=%v, want pending", res.Sandbox.HydrationPending, res.Sandbox.HydratedAt)
		}
		if got := hydrRestoreSource(t, r, res.Sandbox.ID); got != from.ID.String() {
			t.Fatalf("restore source at admission = %q, want %s", got, from.ID)
		}
		if !mustProcess(t, r.w) {
			t.Fatal("provision job not claimed")
		}
		sbx := r.sandbox(t, r.own, res.Sandbox.ID)
		if sbx.State != db.StateReady {
			t.Fatalf("state = %s (%s)", sbx.State, sbx.ErrorReason)
		}
		if err := r.store.SetSnapshotSchedule(t.Context(), r.own, sbx.ID, time.Now().Add(time.Hour)); err != nil {
			t.Fatal(err)
		}
		return sbx
	}

	eager := create("node-a")
	at := time.UnixMilli(hydrVM(t, r.nodes["node-a"], eager.ID).GetHydration().GetHydratedAtUnixMs())
	hydrCheckMarked(t, r, eager.ID, at, eager.Version, 1)

	lazy := create("node-b")
	if !lazy.HydrationPending || lazy.HydratedAt != nil {
		t.Fatalf("lazy READY pending=%v hydrated_at=%v, want pending", lazy.HydrationPending, lazy.HydratedAt)
	}
	if got := hydrRestoreSource(t, r, lazy.ID); got != from.ID.String() {
		t.Fatalf("restore source at READY = %q, want %s", got, from.ID)
	}
	if n := r.events(t, lazy.ID)[db.EventSandboxHydrated]; n != 0 {
		t.Fatalf("sandbox.hydrated events at READY = %d, want 0", n)
	}
	if !hydrVM(t, r.nodes["node-b"], lazy.ID).GetHydration().GetHydrated() {
		hydrWatch(t, r, 0) // not hydrated yet: nothing to record
	}
	at = hydrWaitHydrated(t, r.nodes["node-b"], lazy.ID)
	hydrWatch(t, r, 1)
	hydrCheckMarked(t, r, lazy.ID, at, lazy.Version, 1)
	hydrWatch(t, r, 0) // idempotent: nothing left
	hydrCheckMarked(t, r, lazy.ID, at, lazy.Version, 1)
}

// TestHydrationSameNodeResumeKeepsHydrating: a lazy resume elsewhere is
// stopped before it hydrates and resumed on the same node. The stopped and
// the resumed sandbox stay pending (a same-node resume never touches the
// hydration state), the restore source stays live through the stop's own
// final generation, and the watcher marks the restore once the node has
// hydrated it. Only a generation cut after hydrated_at then releases the
// source.
func TestHydrationSameNodeResumeKeepsHydrating(t *testing.T) {
	r := newHydrEnv(t, map[string]time.Duration{"node-b": 3 * time.Second}, "node-a", "node-b")
	b := r.nodes["node-b"]
	sbx := r.bootWithNote(t, "node-a", "kept while hydrating")
	r.stop(t, sbx.ID)
	source, _, err := r.store.LatestGeneration(t.Context(), r.own, sbx.ID)
	if err != nil {
		t.Fatal(err)
	}
	r.fill(t, "node-a")
	r.resume(t, sbx.ID)
	if !mustProcess(t, r.w) {
		t.Fatal("resume job not claimed")
	}
	if got := r.sandbox(t, r.own, sbx.ID); got.State != db.StateReady || !got.HydrationPending {
		t.Fatalf("after resume elsewhere: state=%s pending=%v", got.State, got.HydrationPending)
	}

	stopped := r.stop(t, sbx.ID)
	if vm := hydrVM(t, b, sbx.ID); vm.GetState() != nodev1.VMState_VM_STATE_STOPPED || vm.GetHydration().GetHydrated() {
		t.Fatalf("node-b VM after the stop: %s %+v, want STOPPED and not hydrated (raise HydrateDuration?)",
			vm.GetState(), vm.GetHydration())
	}
	if !stopped.HydrationPending || stopped.HydratedAt != nil {
		t.Fatalf("stopped pending=%v hydrated_at=%v, want pending", stopped.HydrationPending, stopped.HydratedAt)
	}
	if !hydrLive(t, r, source.ManifestKey) {
		t.Fatal("restore source not live for a stopped, unhydrated restore")
	}

	acc := r.resume(t, sbx.ID)
	if p := r.payload(t, acc.Job); p.NodeID != "node-b" || p.FromManifest != "" {
		t.Fatalf("resume payload = %+v, want a same-node resume on node-b", p)
	}
	if !mustProcess(t, r.w) {
		t.Fatal("same-node resume not claimed")
	}
	resumed := r.sandbox(t, r.own, sbx.ID)
	if resumed.State != db.StateReady || !resumed.HydrationPending || resumed.HydratedAt != nil {
		t.Fatalf("same-node resume: state=%s pending=%v hydrated_at=%v, want ready and pending",
			resumed.State, resumed.HydrationPending, resumed.HydratedAt)
	}
	if n := r.events(t, sbx.ID)[db.EventSandboxHydrated]; n != 0 {
		t.Fatalf("sandbox.hydrated events before hydration = %d", n)
	}

	at := hydrWaitHydrated(t, b, sbx.ID)
	hydrWatch(t, r, 1)
	hydrCheckMarked(t, r, sbx.ID, at, resumed.Version, 1)

	// The stop's generation was cut before hydrated_at: the source stays.
	if !hydrLive(t, r, source.ManifestKey) {
		t.Fatal("restore source released by a generation cut before hydration")
	}
	hydrSnapshot(t, r, resumed)
	if hydrLive(t, r, source.ManifestKey) {
		t.Fatal("restore source still live after hydration and a newer generation")
	}
}

// TestHydrationStopThenResumeElsewhereStartsOver: a lazy restore on node-b
// is stopped before it hydrates and resumed on node-c. The admission makes it
// pending again with the stop's final generation as its restore source; the
// watcher marks it once node-c hydrates it, with one sandbox.hydrated event.
func TestHydrationStopThenResumeElsewhereStartsOver(t *testing.T) {
	r := newHydrEnv(t, map[string]time.Duration{
		"node-b": time.Hour, "node-c": 1500 * time.Millisecond,
	}, "node-a", "node-b", "node-c")
	sbx := r.bootWithNote(t, "node-a", "moved twice")
	r.stop(t, sbx.ID)
	r.fill(t, "node-a")
	r.fill(t, "node-c")
	r.resume(t, sbx.ID)
	if !mustProcess(t, r.w) {
		t.Fatal("resume to node-b not claimed")
	}
	if got := r.sandbox(t, r.own, sbx.ID); derefString(got.NodeID) != "node-b" || !got.HydrationPending {
		t.Fatalf("first resume: node=%v pending=%v, want pending on node-b", got.NodeID, got.HydrationPending)
	}
	r.stop(t, sbx.ID)
	final, _, err := r.store.LatestGeneration(t.Context(), r.own, sbx.ID)
	if err != nil {
		t.Fatal(err)
	}

	r.fill(t, "node-b")
	if _, err := r.store.Pool().Exec(t.Context(),
		`UPDATE nodes SET reserved_vcpus = 0 WHERE id = 'node-c'`); err != nil {
		t.Fatal(err)
	}
	acc := r.resume(t, sbx.ID)
	if p := r.payload(t, acc.Job); p.NodeID != "node-c" || p.FromManifest != final.ManifestKey {
		t.Fatalf("second resume payload = %+v, want node-c from %s", p, final.ManifestKey)
	}
	if !acc.Sandbox.HydrationPending || acc.Sandbox.HydratedAt != nil {
		t.Fatalf("second admission pending=%v hydrated_at=%v", acc.Sandbox.HydrationPending, acc.Sandbox.HydratedAt)
	}
	if got := hydrRestoreSource(t, r, sbx.ID); got != final.ID.String() {
		t.Fatalf("restore source after the second admission = %q, want %s", got, final.ID)
	}
	if !mustProcess(t, r.w) {
		t.Fatal("resume to node-c not claimed")
	}
	ready := r.sandbox(t, r.own, sbx.ID)
	if ready.State != db.StateReady || derefString(ready.NodeID) != "node-c" || !ready.HydrationPending {
		t.Fatalf("second resume: state=%s node=%v pending=%v", ready.State, ready.NodeID, ready.HydrationPending)
	}
	at := hydrWaitHydrated(t, r.nodes["node-c"], sbx.ID)
	hydrWatch(t, r, 1)
	hydrCheckMarked(t, r, sbx.ID, at, ready.Version, 1)
}
