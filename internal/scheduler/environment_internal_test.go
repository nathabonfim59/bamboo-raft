package scheduler

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// envNodeInfo is [rsmInfo] of a node with or without the environment feature.
func envNodeInfo(id string, feature bool) *nodev1.InfoResponse {
	info := rsmInfo(id)
	info.Environment = feature
	return info
}

// envPlacement is three nodes in the order placement prefers them: the old node
// first. Only "new" has the environment feature.
func envPlacement(needs bool) (*rsmStore, map[string]*nodev1.InfoResponse) {
	store := &rsmStore{roomStore: &roomStore{
		startNeeds: startNeeds{needs: needs},
		nodes:      []db.Node{rsmNodeRow("node-old", 8192), rsmNodeRow("node-new", 2048)},
	}}
	return store, map[string]*nodev1.InfoResponse{
		"node-old": envNodeInfo("node-old", false), "node-new": envNodeInfo("node-new", true),
	}
}

// TestPlaceNeedsEnvironment: a request that needs the feature skips the nodes
// without it, and without any other node it is a capacity refusal, not a missing
// machine.
func TestPlaceNeedsEnvironment(t *testing.T) {
	need := db.Resources{VCPUs: 1, MemoryMiB: 512, DiskGiB: 1}
	store, infos := envPlacement(false)
	s := rsmScheduler(t, store, infos, false)
	for _, tc := range []struct {
		name  string
		needs bool
		want  []string
	}{
		{"any node", false, []string{"node-old", "node-new"}},
		{"feature only", true, []string{"node-new"}},
	} {
		cands, err := s.Place(t.Context(), PlaceRequest{Reserve: need, NeedEnvironment: tc.needs})
		if err != nil || !slices.Equal(cacheIDs(cands), tc.want) {
			t.Errorf("%s: %v, %v; want %v", tc.name, cacheIDs(cands), err, tc.want)
		}
	}
	infos["node-new"].Environment = false
	if _, err := s.Place(t.Context(), PlaceRequest{Reserve: need, NeedEnvironment: true}); !errors.Is(err, ErrNoCapacity) || errors.Is(err, ErrNoNode) {
		t.Errorf("no node with the feature = %v, want ErrNoCapacity", err)
	}
}

// TestAdmitAsksWhatTheStartNeeds: a create asks the store once, about its own
// choice and the copy it restores, and goes where the answer allows. The choice
// and the setup reach the store's admission.
func TestAdmitAsksWhatTheStartNeeds(t *testing.T) {
	owner, generation := uuid.NewV7(), uuid.NewV7()
	choice := db.EnvironmentChoice{Name: "staging"}
	setup := db.SetupInput{Script: "true"}
	for _, tc := range []struct {
		name   string
		needs  bool
		source *GenerationSource
		want   string
	}{
		{"fresh disk, needs nothing", false, nil, "node-old"},
		{"fresh disk, needs the feature", true, nil, "node-new"},
		{"generation, needs the feature", true, &GenerationSource{GenerationID: generation, ManifestKey: "m"}, "node-new"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, infos := envPlacement(tc.needs)
			s := rsmScheduler(t, store, infos, false)
			_, err := s.Admit(t.Context(), AdmitRequest{
				ID: "bx_env", Owner: owner, MachineType: "small", Reserve: db.Resources{VCPUs: 1, MemoryMiB: 512, DiskGiB: 1},
				Source: tc.source, Environment: choice, Setup: setup,
			})
			if err != nil {
				t.Fatal(err)
			}
			if len(store.created) != 1 || store.created[0].NodeID != tc.want || store.created[0].Environment != choice || store.created[0].Setup.Script != setup.Script {
				t.Fatalf("created = %+v, want one on %s with the choice and the setup", store.created, tc.want)
			}
			if len(store.asked) != 1 || store.asked[0].Owner != owner || store.asked[0].Environment != choice || store.asked[0].SandboxID != "" {
				t.Fatalf("asked = %+v", store.asked)
			}
			if got := store.asked[0].GenerationID; (got != nil) != (tc.source != nil) || (got != nil && *got != generation) {
				t.Fatalf("asked about generation %v", got)
			}
		})
	}
}

// TestAdmitRefusesBeforePlacing: an unknown environment, and a feature that no
// node has, write nothing.
func TestAdmitRefusesBeforePlacing(t *testing.T) {
	req := AdmitRequest{ID: "bx_env", Owner: uuid.NewV7(), MachineType: "small", Reserve: db.Resources{VCPUs: 1, MemoryMiB: 512, DiskGiB: 1}}
	for _, tc := range []struct {
		name string
		err  error // the store's answer; nil is "needs the feature", which no node has
		want error
	}{
		{"unknown environment", db.ErrUnknownEnvironment, db.ErrUnknownEnvironment},
		{"no node has the feature", nil, ErrNoCapacity},
	} {
		store, infos := envPlacement(true)
		store.needsErr = tc.err
		infos["node-new"].Environment = false
		if _, err := rsmScheduler(t, store, infos, false).Admit(t.Context(), req); !errors.Is(err, tc.want) || len(store.created) != 0 {
			t.Errorf("%s: %v with %d created, want %v", tc.name, err, len(store.created), tc.want)
		}
	}
}

// TestAdmitEnvironmentLookupLosesToReplay: the environment of a keyed request
// may be deleted after its duplicate committed; the duplicate's answer wins.
func TestAdmitEnvironmentLookupLosesToReplay(t *testing.T) {
	// The first lookup misses, the one after the refusal hits.
	store := &cancelReplayStore{replays: 1, startNeeds: startNeeds{needsErr: db.ErrUnknownEnvironment}, hit: db.CreateSandboxResult{
		Sandbox: db.Sandbox{ID: "bx_replayed"}, Replayed: true,
	}}
	res, err := batchScheduler(t, store, nil).Admit(t.Context(), AdmitRequest{
		ID: "bx_env", Owner: uuid.NewV7(), MachineType: "small", IdempotencyKey: "key", RequestSHA256: []byte{1},
	})
	if err != nil || !res.Replayed || res.Sandbox.ID != "bx_replayed" {
		t.Fatalf("admit = %+v, %v; want the replay", res, err)
	}
}

// TestLegacyRestoreNeedsEnvironment: a node-local copy boots only on its node,
// so a node without the feature refuses it, one at a time and in a batch.
func TestLegacyRestoreNeedsEnvironment(t *testing.T) {
	rowID := uuid.NewV7()
	source := db.SnapshotSource{RowID: rowID, NodeID: "node-1"}
	need := db.Resources{VCPUs: 1, MemoryMiB: 512, DiskGiB: 1}
	choice := db.EnvironmentChoice{NoEnv: true}
	for _, feature := range []bool{false, true} {
		for _, needs := range []bool{false, true} {
			t.Run(fmt.Sprintf("feature=%t needs=%t", feature, needs), func(t *testing.T) {
				refused := needs && !feature
				one := &roomStore{startNeeds: startNeeds{needs: needs}}
				s, _ := roomScheduler(t, one, envNodeInfo("node-1", feature), roomRestore{source: source, machine: "default", need: need})
				_, err := s.Admit(t.Context(), AdmitRequest{ID: "bx_env", Owner: uuid.NewV7(), From: "base", Environment: choice})
				if errors.Is(err, ErrNoCapacity) != refused || (err == nil) == refused || len(one.created) != map[bool]int{true: 0, false: 1}[refused] {
					t.Fatalf("admit = %v with %d created", err, len(one.created))
				}
				if len(one.asked) != 1 || one.asked[0].SavedSnapshotID == nil || *one.asked[0].SavedSnapshotID != rowID {
					t.Fatalf("asked = %+v, want the saved copy", one.asked)
				}
				if !refused && one.created[0].Environment != choice {
					t.Fatalf("created = %+v", one.created[0])
				}

				many := &batchFromStore{startNeeds: startNeeds{needs: needs}}
				b, _ := roomScheduler(t, many, envNodeInfo("node-1", feature), &batchFromResolver{source: source, machine: "default", reserve: need})
				reqs := batchRequests(uuid.NewV7(), 2)
				for i := range reqs {
					reqs[i].Environment = choice
				}
				_, err = b.AdmitBatchFrom(t.Context(), reqs)
				if errors.Is(err, ErrNoCapacity) != refused || (err == nil) == refused || len(many.created) != map[bool]int{true: 0, false: 2}[refused] {
					t.Fatalf("batch = %v with %d created", err, len(many.created))
				}
				if len(many.asked) != 1 || *many.asked[0].SavedSnapshotID != rowID {
					t.Fatalf("batch asked = %+v, want once about the saved copy", many.asked)
				}
				if !refused && many.created[1].Environment != choice {
					t.Fatalf("batch created = %+v", many.created[1])
				}
			})
		}
	}
}

// TestBatchNeedsEnvironment: a batch asks once and goes only to nodes that can
// take it.
func TestBatchNeedsEnvironment(t *testing.T) {
	store, infos := envPlacement(true)
	batch := &cacheBatchStore{roomStore: store.roomStore}
	s := rsmScheduler(t, struct {
		*cacheBatchStore
		ResumeElsewhereStore
	}{batch, store}, infos, false)
	source := &GenerationSource{GenerationID: uuid.NewV7(), ManifestKey: "m"}
	owner := uuid.NewV7()
	reqs := make([]AdmitRequest, 2)
	for i := range reqs {
		reqs[i] = AdmitRequest{ID: fmt.Sprintf("bx_%d", i), Owner: owner, MachineType: "small", Reserve: db.Resources{VCPUs: 1, MemoryMiB: 512, DiskGiB: 1}, Source: source}
	}
	if _, err := s.AdmitBatch(t.Context(), reqs); err != nil {
		t.Fatal(err)
	}
	if len(store.asked) != 1 || len(batch.batch) != 2 || batch.batch[0].NodeID != "node-new" || batch.batch[1].NodeID != "node-new" {
		t.Fatalf("asked %d times, batch = %+v", len(store.asked), batch.batch)
	}
	reqs[1].Environment = db.EnvironmentChoice{NoEnv: true}
	if _, err := s.AdmitBatch(t.Context(), reqs); err == nil || !strings.Contains(err.Error(), "one environment") {
		t.Fatalf("a batch with two environments = %v", err)
	}
}

// TestResumeNeedsEnvironment: a sandbox whose disk is on a node without the
// feature resumes there only when it needs nothing of it. Otherwise it moves with
// its last generation, or is refused with nothing written.
func TestResumeNeedsEnvironment(t *testing.T) {
	gen := &db.Generation{ID: uuid.NewV7(), ManifestKey: "m", DiskBytes: 1 << 30}
	choice := db.EnvironmentChoice{Name: "staging"}
	for _, tc := range []struct {
		name           string
		feature, needs bool
		gen            *db.Generation
		unsaved        bool
		state          db.SandboxState
		want           string // node of the admission, "" for a refusal
		wantErr        error
		wantAsked      int
	}{
		{name: "feature", feature: true, needs: true, gen: gen, want: "node-old"},
		{name: "needs nothing", gen: gen, want: "node-old", wantAsked: 1},
		{name: "moves", needs: true, gen: gen, want: "node-new", wantAsked: 2},
		{name: "nothing to move with", needs: true, wantErr: ErrNoCapacity, wantAsked: 1},
		{name: "unsaved disk", needs: true, gen: gen, unsaved: true, wantErr: db.ErrKeptDiskUnsaved, wantAsked: 1},
		{name: "a running one is the store's to refuse", needs: true, gen: gen, state: db.StateRunning, want: "node-old"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, infos := envPlacement(tc.needs)
			infos["node-old"].Environment = tc.feature
			// Another old node that placement would prefer to node-new.
			store.nodes = append(store.nodes, rsmNodeRow("node-old-2", 4096))
			infos["node-old-2"] = envNodeInfo("node-old-2", false)
			store.gen = tc.gen
			store.sbx = db.Sandbox{
				ID: "bx_rsm", State: db.StateArchived, SnapshotsEnabled: true, KeptDiskUnsaved: tc.unsaved,
				NodeID: new("node-old"), DiskNodeID: new("node-old"),
				Desired: db.Resources{VCPUs: 1, MemoryMiB: 512, DiskGiB: 1},
			}
			if tc.state != "" {
				store.sbx.State = tc.state
			}
			_, err := rsmScheduler(t, store, infos, true).Resume(t.Context(), ResumeRequest{Owner: uuid.NewV7(), SandboxID: "bx_rsm", Environment: choice})
			if !errors.Is(err, tc.wantErr) || (tc.wantErr == nil && err != nil) {
				t.Fatalf("resume = %v, want %v", err, tc.wantErr)
			}
			var got string
			for _, p := range store.sameCalls {
				got = "node-old"
				if p.Environment != choice {
					t.Errorf("admitted with %+v", p.Environment)
				}
			}
			for _, p := range store.elseCalls {
				got = p.ToNode
				if p.Environment != choice {
					t.Errorf("admitted elsewhere with %+v", p.Environment)
				}
			}
			if got != tc.want || len(store.sameCalls)+len(store.elseCalls) > 1 {
				t.Errorf("admitted on %q (%d same, %d elsewhere), want %q", got, len(store.sameCalls), len(store.elseCalls), tc.want)
			}
			if len(store.asked) != tc.wantAsked {
				t.Fatalf("asked %d times, want %d", len(store.asked), tc.wantAsked)
			}
			for i, r := range store.asked {
				if r.SandboxID != "bx_rsm" || r.Environment != choice || (r.GenerationID != nil) != (i == 1) {
					t.Errorf("question %d = %+v", i, r)
				}
			}
		})
	}
}

// TestRebalanceIgnoresNodesWithoutTheFeature: no stopped disk is evicted on a
// node that could not take the sandbox anyway.
func TestRebalanceIgnoresNodesWithoutTheFeature(t *testing.T) {
	for _, feature := range []bool{true, false} {
		info := envNodeInfo("node-1", feature)
		info.DiskFreeMib = 1
		req := PlaceRequest{Reserve: db.Resources{VCPUs: 1, MemoryMiB: 512, DiskGiB: 10}, NeedEnvironment: true}
		if got := diskOnlyShortfall(info, req); got != feature {
			t.Errorf("feature %t: disk is the only shortfall = %t", feature, got)
		}
	}
}

// TestRestoreRefusalNamesItsReason: the log of a refused node-local restore has
// the resource that is short, or the missing feature, and not both.
func TestRestoreRefusalNamesItsReason(t *testing.T) {
	const noRoom, noFeature = `"msg":"node has no room"`, `"reason":"no environment feature"`
	for _, tc := range []struct {
		name          string
		need          db.Resources
		feature       bool
		want, without string
	}{
		{"no room", db.Resources{VCPUs: 1 << 20, MemoryMiB: 512, DiskGiB: 1}, true, noRoom, noFeature},
		{"no feature", db.Resources{VCPUs: 1, MemoryMiB: 512, DiskGiB: 1}, false, noFeature, noRoom},
		{"neither", db.Resources{VCPUs: 1 << 20, MemoryMiB: 512, DiskGiB: 1}, false, noRoom, noFeature},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &roomStore{startNeeds: startNeeds{needs: true}}
			s, logs := roomScheduler(t, store, envNodeInfo("node-1", tc.feature),
				roomRestore{source: db.SnapshotSource{RowID: uuid.NewV7(), NodeID: "node-1"}, machine: "default", need: tc.need})
			if _, err := s.Admit(t.Context(), AdmitRequest{ID: "bx_env", Owner: uuid.NewV7(), From: "base"}); !errors.Is(err, ErrNoCapacity) {
				t.Fatalf("admit = %v, want ErrNoCapacity", err)
			}
			if got := logs.String(); strings.Count(got, tc.want) != 1 || strings.Contains(got, tc.without) {
				t.Errorf("log = %s, want %s only", got, tc.want)
			}
		})
	}
}
