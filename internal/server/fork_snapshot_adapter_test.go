package server

// Admission adapter tests for a fork from a named snapshot: the pin, the
// locality of the named generation and the keyed replay. Fakes only.

import (
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/scheduler"
)

// TestForkAdapterPinsTheNamedSnapshot: whatever the source's state, a pinned
// generation reaches AdmitFork as SourceGenerationID, with its manifest as the
// placement cache hint, its image and node as locality and its disk in the
// reservation; the latest generation is never what is pinned.
func TestForkAdapterPinsTheNamedSnapshot(t *testing.T) {
	pinned := db.Generation{
		ID: uuid.NewV7(), SandboxID: "bx_23456789", NodeID: "node-b",
		Image: "img-old", ManifestKey: "chains/c/gen/1.json", DiskBytes: 70 << 30,
	}
	latest := db.Generation{
		ID: uuid.NewV7(), SandboxID: "bx_23456789", NodeID: "node-a",
		Image: "img-new", ManifestKey: "chains/c/gen/9.json", DiskBytes: 20 << 30,
	}
	for _, state := range []db.SandboxState{
		db.StateReady, db.StateRunning, db.StateArchived, db.StateArchiving, db.StateProvisioning, db.StateError,
	} {
		t.Run(string(state), func(t *testing.T) {
			request := forkTestRequest("default")
			request.Source.State = state
			request.Pinned = &pinned
			store := &forkTestStore{nodes: map[string]db.Node{"node-a": {ID: "node-a"}}}
			placer := &forkTestPlacer{res: []scheduler.Candidate{{Node: db.Node{ID: "node-b"}}}}
			if _, err := (apiForkAdmission{placer: placer, store: store}).Fork(t.Context(), request); err != nil {
				t.Fatalf("fork: %v", err)
			}
			if len(store.admits) != 1 || store.admits[0].SourceGenerationID == nil ||
				*store.admits[0].SourceGenerationID != pinned.ID {
				t.Fatalf("admission = %+v, want pinned %s", store.admits, pinned.ID)
			}
			got := placer.req
			if got.Manifest != pinned.ManifestKey || got.Chain != "" || got.Image != "img-old" ||
				got.Reserve.DiskGiB != 70 || len(got.Prefer) != 2 || got.Prefer[1] != "node-b" {
				t.Fatalf("placement = %+v, want the pinned generation's manifest, image, node and disk", got)
			}
		})
	}

	// A pin wins over a Latest the request also carries.
	request := forkTestRequest("default")
	request.Pinned, request.Latest = &pinned, &latest
	store := &forkTestStore{nodes: map[string]db.Node{}}
	placer := &forkTestPlacer{res: []scheduler.Candidate{{Node: db.Node{ID: "node-b"}}}}
	if _, err := (apiForkAdmission{placer: placer, store: store}).Fork(t.Context(), request); err != nil {
		t.Fatalf("fork: %v", err)
	}
	if *store.admits[0].SourceGenerationID != pinned.ID {
		t.Fatal("the latest generation was pinned instead of the named one")
	}
}

// TestForkAdapterReplayWithoutPlacement: Replay answers a keyed duplicate from
// the store and never places; no key finds nothing.
func TestForkAdapterReplayWithoutPlacement(t *testing.T) {
	store := &forkTestStore{replayed: db.Sandbox{ID: "bx_9876543a", State: db.StateProvisioning}}
	placer := &forkTestPlacer{}
	var adapter api.ForkReplayer = apiForkAdmission{placer: placer, store: store}
	result, found, err := adapter.Replay(t.Context(), api.ForkRequest{IdempotencyKey: "k"})
	if err != nil || !found || result.Sandbox.ID != "bx_9876543a" || !result.Replayed {
		t.Fatalf("replay = %+v/%t (%v)", result, found, err)
	}
	if placer.got {
		t.Fatal("a replay placed the fork")
	}
	if _, found, _ := adapter.Replay(t.Context(), api.ForkRequest{}); found || store.replays != 1 {
		t.Fatalf("a request without a key asked the store (replays = %d)", store.replays)
	}
}
