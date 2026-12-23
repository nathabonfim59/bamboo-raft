package lifecycle_test

// Lazy restore and the chunk collector (R1): a restore that reached READY
// lazily still reads its source's chunks from the object store, so the
// source must stay live until the disk is hydrated, even after the sandbox
// cut a newer generation of its own. These tests use only Phase 2a APIs (the
// hydration column is read with SQL, last), so they also run against the
// Phase 2a lifecycle, where they fail. PostgreSQL plus nodefakes sharing one
// memstore, reached through nodelink and the gateway; they skip unless
// BBRAFT_TEST_DATABASE_URL is set (dbtest.Open).

import (
	"context"
	"io"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/lifecycle"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/memstore"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/scheduler"
)

// hydrStartNode is rsmStartNode with the fake's lazy restore configured
// before the node link starts: a hydrate of zero leaves the node eager.
func hydrStartNode(t *testing.T, e *lifecycleEnv, id string, mem *memstore.Store, hydrate time.Duration) *rsmNode {
	t.Helper()
	e.registerNode(t, id, db.Resources{VCPUs: 8, MemoryMiB: 8192, DiskGiB: 100})
	root := t.TempDir()
	fake := nodefake.New(id, root)
	fake.VCPUs = 64
	fake.MemoryMiB = 256 << 10
	fake.Store = mem
	if hydrate > 0 {
		fake.LazyRestore = true
		fake.HydrateDuration = hydrate
	}
	e.watch(id, fake)
	n := &rsmNode{Node: fake, id: id, root: root, e: e}
	n.connect(t)
	t.Cleanup(func() {
		n.mu.Lock()
		cancel, done := n.cancel, n.done
		n.mu.Unlock()
		if cancel != nil {
			cancel()
			<-done
		}
	})
	return n
}

// newHydrEnv is newRsmEnv where the nodes named in lazy restore lazily and
// hydrate after the given running time.
func newHydrEnv(t *testing.T, lazy map[string]time.Duration, nodeIDs ...string) *rsmEnv {
	t.Helper()
	e := newLifecycleEnv(t)
	r := &rsmEnv{lifecycleEnv: e, nodes: map[string]*rsmNode{}, mem: memstore.New(), logs: &genLogBuffer{}}
	for _, id := range nodeIDs {
		r.nodes[id] = hydrStartNode(t, e, id, r.mem, lazy[id])
	}
	dial := func(nodeID string) (scheduler.NodeClient, io.Closer, error) {
		c, err := e.factory.Dial(nodeID)
		if err != nil {
			return nil, nil, err
		}
		return c, c, nil
	}
	var err error
	r.sched, err = scheduler.New(scheduler.Options{
		Store: e.store, Log: quiet(), Dial: dial,
		FreshWithin: time.Minute, ProbeTimeout: 500 * time.Millisecond,
		ResumeElsewhere: e.store,
	})
	if err != nil {
		t.Fatal(err)
	}
	r.w = genWorker(t, e, e.store, r.mem, lifecycle.Options{
		Placer: r.sched,
		Logger: slog.New(slog.NewTextHandler(r.logs, nil)),
	})
	r.own = e.owner(t)
	return r
}

// hydrLive reports whether the chunk collector keeps the generation with
// manifest key: with a history cutoff in the future only the liveness rules,
// not the history window, keep a generation.
func hydrLive(t *testing.T, r *rsmEnv, key string) bool {
	t.Helper()
	gens, err := r.store.GCLiveGenerations(t.Context(), time.Now().Add(time.Minute))
	if err != nil {
		t.Fatalf("live generations: %v", err)
	}
	return slices.ContainsFunc(gens, func(g db.GCLiveGeneration) bool { return g.ManifestKey == key })
}

// hydrPendingSQL reads sandboxes.hydration_pending.
func hydrPendingSQL(t *testing.T, r *rsmEnv, sandboxID string) bool {
	t.Helper()
	var pending bool
	if err := r.store.Pool().QueryRow(t.Context(),
		`SELECT hydration_pending FROM sandboxes WHERE id = $1`, sandboxID).Scan(&pending); err != nil {
		t.Fatalf("read hydration_pending: %v", err)
	}
	return pending
}

// hydrSnapshot makes sbx due and takes one generation, then returns its
// latest generation and moves the next one an hour out.
func hydrSnapshot(t *testing.T, r *rsmEnv, sbx db.Sandbox) db.Generation {
	t.Helper()
	genMakeDue(t, r.lifecycleEnv, sbx)
	if genRound(t, r.w) != 1 {
		t.Fatalf("no snapshot job for %s", sbx.ID)
	}
	gen, ok, err := r.store.LatestGeneration(t.Context(), r.own, sbx.ID)
	if err != nil || !ok {
		t.Fatalf("latest generation of %s: %v, %v", sbx.ID, ok, err)
	}
	if err := r.store.SetSnapshotSchedule(t.Context(), r.own, sbx.ID, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	return gen
}

// TestHydrationLazyResumeKeepsRestoreSource: a sandbox resumes on node-b,
// which restores lazily and does not hydrate during the test. READY does
// not record it hydrated, and after it cuts a newer generation of its own
// its restore source is still live. Phase 2a recorded hydrated_at at READY,
// so that newer generation released the source the disk still reads.
func TestHydrationLazyResumeKeepsRestoreSource(t *testing.T) {
	r := newHydrEnv(t, map[string]time.Duration{"node-b": time.Hour}, "node-a", "node-b")
	sbx := r.bootWithNote(t, "node-a", "restored lazily")
	r.stop(t, sbx.ID)
	source, ok, err := r.store.LatestGeneration(t.Context(), r.own, sbx.ID)
	if err != nil || !ok {
		t.Fatalf("final generation: %v, %v", ok, err)
	}
	r.fill(t, "node-a")
	if p := r.payload(t, r.resume(t, sbx.ID).Job); p.NodeID != "node-b" || p.FromManifest != source.ManifestKey {
		t.Fatalf("resume payload = %+v, want node-b from %s", p, source.ManifestKey)
	}
	if !mustProcess(t, r.w) {
		t.Fatal("resume job not claimed")
	}
	got := r.sandbox(t, r.own, sbx.ID)
	if got.State != db.StateReady || derefString(got.NodeID) != "node-b" {
		t.Fatalf("state=%s node=%v, want ready on node-b", got.State, got.NodeID)
	}
	if vm, err := r.nodes["node-b"].Node.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: sbx.ID}); err != nil ||
		vm.GetHydration().GetHydrated() {
		t.Fatalf("node-b VM = %+v, %v; want a lazy, unhydrated restore", vm.GetHydration(), err)
	}
	if got.HydratedAt != nil {
		t.Errorf("hydrated_at = %v at READY of a lazy restore, want unset", got.HydratedAt)
	}

	newer := hydrSnapshot(t, r, got)
	if newer.Number <= source.Number || newer.ChainID != source.ChainID {
		t.Fatalf("newer generation %d on %s, want after %d on %s", newer.Number, newer.ChainID, source.Number, source.ChainID)
	}
	if !hydrLive(t, r, source.ManifestKey) {
		t.Error("restore source not live while the restore hydrates, after a newer generation of its own")
	}
	if !hydrPendingSQL(t, r, sbx.ID) {
		t.Error("hydration_pending is false for a lazy restore that has not hydrated")
	}
}

// TestHydrationMidBootStopKeepsRestoreSource: a sandbox created from
// another sandbox's generation on node-b (lazy) has its stop accepted while
// CreateVM runs. The boot ends in the "stop accepted mid-boot" branch (no
// READY move) and the stop archives it with a final generation of its own.
// The sandbox is archived and still pending, and the generation it restored
// from stays live although nothing else keeps it (not its chain's latest, no
// job, no saved snapshot). Phase 2a recorded the restore source only in the
// READY move, so this branch left it unrecorded and the source dead.
func TestHydrationMidBootStopKeepsRestoreSource(t *testing.T) {
	r := newHydrEnv(t, map[string]time.Duration{"node-b": time.Hour}, "node-a", "node-b")
	src := r.bootWithNote(t, "node-a", "the restore source")
	from := hydrSnapshot(t, r, src)
	if latest := hydrSnapshot(t, r, src); latest.Number <= from.Number {
		t.Fatalf("second source generation %d, want after %d", latest.Number, from.Number)
	}

	id := ids.Sandbox()
	accepted := make(chan error, 1)
	r.nodes["node-b"].setCreateHook(func(req *nodev1.CreateVMRequest) error {
		if req.GetSandboxId() == id && req.GetFromManifest() != "" {
			_, _, _, _, err := r.store.AcceptSandboxStop(context.WithoutCancel(t.Context()), r.own, id, false)
			select {
			case accepted <- err:
			default: // a redelivered CreateVM: the stop is accepted already
			}
		}
		return nil
	})
	if _, err := r.store.CreateSandbox(t.Context(), db.CreateSandboxParams{
		ID: id, Owner: r.own, MachineType: "small", Name: "restored", NodeID: "node-b",
		Reserve: db.Resources{VCPUs: 1, MemoryMiB: 512, DiskGiB: 1}, MaxAttempts: 3,
		FromManifest: from.ManifestKey, SourceGenerationID: &from.ID,
	}); err != nil {
		t.Fatalf("create from generation: %v", err)
	}
	if !mustProcess(t, r.w) {
		t.Fatal("provision job not claimed")
	}
	select {
	case err := <-accepted:
		if err != nil {
			t.Fatalf("accept stop mid-boot: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("CreateVM never reached node-b")
	}
	r.nodes["node-b"].setCreateHook(nil)
	if got := r.sandbox(t, r.own, id); got.State != db.StateArchiving || got.LifecycleGeneration != 0 {
		t.Fatalf("after the boot: state=%s generation=%d, want archiving at 0", got.State, got.LifecycleGeneration)
	}
	for range 5 {
		if r.sandbox(t, r.own, id).State == db.StateArchived || !mustProcess(t, r.w) {
			break
		}
	}
	got := r.sandbox(t, r.own, id)
	if got.State != db.StateArchived {
		t.Fatalf("state = %s (%s), want archived", got.State, got.ErrorReason)
	}
	own, ok, err := r.store.LatestGeneration(t.Context(), r.own, id)
	if err != nil || !ok {
		t.Fatalf("final generation of the restored sandbox: %v, %v", ok, err)
	}
	if own.ChainID == from.ChainID {
		t.Fatalf("restored sandbox wrote to its source's chain %s", own.ChainID)
	}
	if got.HydratedAt != nil {
		t.Errorf("hydrated_at = %v, want unset", got.HydratedAt)
	}
	if !hydrLive(t, r, from.ManifestKey) {
		t.Error("restore source not live for an archived, unhydrated restore with a newer generation of its own")
	}
	if !hydrPendingSQL(t, r, id) {
		t.Error("hydration_pending is false for an unhydrated restore")
	}
}
