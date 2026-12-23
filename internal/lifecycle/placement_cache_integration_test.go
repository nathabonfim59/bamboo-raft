package lifecycle_test

// Cache-aware placement at the lifecycle role's restore call sites: a node
// that already holds the generation's manifest (it reports it in its live
// recent_manifests) is chosen over nodes that rank higher on free memory and
// id. Every test seeds one node by restoring the manifest on it, so the
// default order (equal memory, then id) would pick another node. PostgreSQL
// plus nodefakes sharing one memstore through nodelink and the gateway; they
// skip unless BBRAFT_TEST_DATABASE_URL is set (dbtest.Open).

import (
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// cacheSeed makes node report key in its recent manifests: it restores the
// manifest into a scratch VM and deletes the VM again, which leaves the
// manifest recent (the cache outlives the VM).
func cacheSeed(t *testing.T, node *nodefake.Node, key string) {
	t.Helper()
	scratch := ids.Sandbox()
	if _, err := node.CreateVM(t.Context(), &nodev1.CreateVMRequest{
		SandboxId: scratch, FromManifest: key,
		Resources: &nodev1.Resources{Vcpus: 1, MemoryMib: 512, DiskGib: 1},
	}); err != nil {
		t.Fatalf("seed %s: %v", key, err)
	}
	if _, err := node.DeleteVM(t.Context(), &nodev1.DeleteVMRequest{SandboxId: scratch}); err != nil {
		t.Fatalf("delete the seed VM: %v", err)
	}
	info, err := node.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil || len(info.GetRecentManifests()) == 0 || info.GetRecentManifests()[0] != key {
		t.Fatalf("recent manifests after seeding = %v, %v; want %s first", info.GetRecentManifests(), err, key)
	}
}

// TestNodeLossMoveGoesToTheCacheNode: node-a is lost; node-b and node-c can
// take its sandbox, and only node-c holds the last generation's manifest.
func TestNodeLossMoveGoesToTheCacheNode(t *testing.T) {
	r := newRsmEnv(t, "node-a", "node-b", "node-c")
	w := nlWorker(t, r, nlGrace, nil)
	sbx := r.bootWithNote(t, "node-a", "cached on c")
	gen := nlGeneration(t, r, sbx)
	cacheSeed(t, r.nodes["node-c"].Node, gen.ManifestKey)

	r.nodes["node-a"].disconnect(t)
	nlDown(t, r, "node-a", time.Hour)
	nlUp(t, r, "node-b", "node-c")
	w.ReapOnce(t.Context())

	moved := r.sandbox(t, r.own, sbx.ID)
	if moved.State != db.StateProvisioning || derefString(moved.NodeID) != "node-c" {
		t.Fatalf("after the grace: %s on %v, want provisioning on the cache node node-c", moved.State, moved.NodeID)
	}
}

// TestMoveResumeGoesToTheCacheNode: the resume's first node refuses the
// manifest restore; the move goes to the other node that holds the manifest
// (node-d) instead of the lower id node-c.
func TestMoveResumeGoesToTheCacheNode(t *testing.T) {
	r := newRsmEnv(t, "node-a", "node-b", "node-c", "node-d")
	sbx := r.bootWithNote(t, "node-a", "moved to the cache")
	r.stop(t, sbx.ID)
	gen, ok, err := r.store.LatestGeneration(t.Context(), r.own, sbx.ID)
	if err != nil || !ok {
		t.Fatalf("latest generation: %v, %v", ok, err)
	}
	r.fill(t, "node-a")
	cacheSeed(t, r.nodes["node-b"].Node, gen.ManifestKey)
	cacheSeed(t, r.nodes["node-d"].Node, gen.ManifestKey)
	r.nodes["node-b"].setCreateHook(refuseManifests)

	acc := r.resume(t, sbx.ID)
	if p := r.payload(t, acc.Job); p.NodeID != "node-b" {
		t.Fatalf("first placement = %s, want node-b (a cache node, lowest id)", p.NodeID)
	}
	if !mustProcess(t, r.w) {
		t.Fatal("resume job not claimed")
	}
	moved := r.sandbox(t, r.own, sbx.ID)
	if derefString(moved.NodeID) != "node-d" || moved.State != db.StateProvisioning {
		t.Fatalf("after the refusal: %s on %v, want provisioning on the cache node node-d", moved.State, moved.NodeID)
	}
}

// TestManifestRefusedPlacesOnTheCacheNode: a create from a generation prefers
// node-a, which refuses the manifest; the boot is placed again on node-c, the
// node that wrote the generation, rather than on node-b.
func TestManifestRefusedPlacesOnTheCacheNode(t *testing.T) {
	p := newPlaceEnv(t)
	c := placeStartNode(t, p.lifecycleEnv, "node-c", p.mem)
	src := p.boot(t, "node-c")
	gen := p.generation(t, c, src, "from node c")
	p.a.setCreateHook(refuseManifests)

	res := p.admit(t, gen, 3, "node-a")
	if *res.Sandbox.NodeID != "node-a" {
		t.Fatalf("admitted on %s, want the preferred node-a", *res.Sandbox.NodeID)
	}
	if !mustProcess(t, p.w) {
		t.Fatal("provision job not claimed")
	}
	moved := p.sandbox(t, p.own, res.Sandbox.ID)
	if moved.State != db.StateProvisioning || *moved.NodeID != "node-c" {
		t.Fatalf("after the refusal: %s on %v, want provisioning on the cache node node-c", moved.State, *moved.NodeID)
	}
}
