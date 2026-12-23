package scheduler

// Cache-aware placement: the cache score, the ranking order and every
// scheduler path that restores a manifest (saved snapshot, count, resume
// elsewhere) against nodes whose live Info reports different
// recent_manifests. Deterministic fakes, no PostgreSQL.

import (
	"context"
	"io"
	"log/slog"
	"slices"
	"testing"
	"time"

	"google.golang.org/grpc"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

const (
	cacheChainA = "018f4b1c-7e2d-7a3b-9c4d-123456789abc"
	cacheChainB = "018f4b1c-7e2d-7a3b-9c4d-123456789abd"
)

// cacheInfo is a live inventory with room, reporting recent manifests.
func cacheInfo(id string, recent ...string) *nodev1.InfoResponse {
	info := rsmInfo(id)
	info.RecentManifests = recent
	return info
}

func cacheIDs(cands []Candidate) []string {
	ids := make([]string, len(cands))
	for i, c := range cands {
		ids[i] = c.Node.ID
	}
	return ids
}

// TestCacheScore: 2 for the exact manifest, 1 for another manifest of the
// chain (named by Chain, or taken from Manifest), 0 otherwise; keys that do
// not parse never match a chain.
func TestCacheScore(t *testing.T) {
	exact := snapformat.ManifestKey(cacheChainA, 3)
	older := snapformat.ManifestKey(cacheChainA, 1)
	other := snapformat.ManifestKey(cacheChainB, 3)
	for _, tc := range []struct {
		name   string
		req    PlaceRequest
		recent []string
		want   int
	}{
		{"no manifest and no chain", PlaceRequest{}, []string{exact}, 0},
		{"exact manifest", PlaceRequest{Manifest: exact}, []string{other, exact}, 2},
		{"exact beats a chain match listed first", PlaceRequest{Manifest: exact}, []string{older, exact}, 2},
		{"same chain, other generation", PlaceRequest{Manifest: exact}, []string{other, older}, 1},
		{"other chain only", PlaceRequest{Manifest: exact}, []string{other}, 0},
		{"empty list", PlaceRequest{Manifest: exact}, nil, 0},
		{"chain only", PlaceRequest{Chain: cacheChainA}, []string{older}, 1},
		{"chain only, other chain", PlaceRequest{Chain: cacheChainA}, []string{other}, 0},
		{"chain only never scores exact", PlaceRequest{Chain: cacheChainA}, []string{exact}, 1},
		{"unparseable listed key", PlaceRequest{Manifest: exact}, []string{"manifests/not-a-chain/3.json.zst", "garbage", ""}, 0},
		{"unparseable request manifest, exact key still matches", PlaceRequest{Manifest: "garbage"}, []string{"garbage"}, 2},
		{"unparseable request manifest has no chain", PlaceRequest{Manifest: "garbage"}, []string{exact}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := cacheScore(tc.req, &nodev1.InfoResponse{RecentManifests: tc.recent}); got != tc.want {
				t.Fatalf("cacheScore = %d, want %d", got, tc.want)
			}
		})
	}
}

// TestRankCandidatesCache: Prefer beats the cache, an exact hit beats a chain
// hit, a chain hit beats free memory, and the rest of the order stands.
func TestRankCandidatesCache(t *testing.T) {
	exact := snapformat.ManifestKey(cacheChainA, 3)
	older := snapformat.ManifestKey(cacheChainA, 1)
	big := db.Resources{VCPUs: 8, MemoryMiB: 8192, DiskGiB: 10}
	cand := func(id string, reservedMem uint64, recent ...string) Candidate {
		return Candidate{
			Node: db.Node{ID: id, Total: big, Reserved: db.Resources{MemoryMiB: reservedMem}},
			Info: &nodev1.InfoResponse{NodeId: id, RecentManifests: recent},
		}
	}
	cands := []Candidate{
		cand("a", 0),                 // most free memory, no cache
		cand("b", 2048, older),       // chain hit
		cand("c", 4096, exact),       // exact hit
		cand("d", 6144, exact),       // exact hit, least memory
		cand("e", 2048, "x", older),  // chain hit, same memory as b
		cand("f", 0, "manifests/x/"), // unparseable: no hit
	}
	for _, tc := range []struct {
		name string
		req  PlaceRequest
		want []string
	}{
		{"no manifest: memory, then id", PlaceRequest{}, []string{"a", "f", "b", "e", "c", "d"}},
		{"exact, then chain, then memory", PlaceRequest{Manifest: exact}, []string{"c", "d", "b", "e", "a", "f"}},
		{"Prefer beats an exact hit", PlaceRequest{Manifest: exact, Prefer: []string{"a"}}, []string{"a", "c", "d", "b", "e", "f"}},
		{"Prefer order is kept over the cache", PlaceRequest{Manifest: exact, Prefer: []string{"b", "a"}}, []string{"b", "a", "c", "d", "e", "f"}},
		{"chain only: every manifest of the chain scores alike, then memory", PlaceRequest{Chain: cacheChainA}, []string{"b", "e", "c", "d", "a", "f"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := slices.Clone(cands)
			rankCandidates(tc.req, got)
			if ids := cacheIDs(got); !slices.Equal(ids, tc.want) {
				t.Fatalf("order %v, want %v", ids, tc.want)
			}
		})
	}
}

// cacheNode serves a fixed Info after a delay (negative: never answers).
type cacheNode struct {
	info  *nodev1.InfoResponse
	delay time.Duration
}

func (n cacheNode) Info(ctx context.Context, _ *nodev1.InfoRequest, _ ...grpc.CallOption) (*nodev1.InfoResponse, error) {
	if n.delay != 0 {
		var after <-chan time.Time
		if n.delay > 0 {
			after = time.After(n.delay)
		}
		select {
		case <-after:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return n.info, nil
}

// cachePlaceScheduler serves the nodes of store, each with its own cacheNode.
func cachePlaceScheduler(t *testing.T, store Store, nodes map[string]cacheNode) *Scheduler {
	t.Helper()
	s, err := New(Options{
		Store: store,
		Dial: func(id string) (NodeClient, io.Closer, error) {
			return nodes[id], io.NopCloser(nil), nil
		},
		Log:          slog.New(slog.NewTextHandler(io.Discard, nil)),
		FreshWithin:  time.Minute,
		ProbeTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// cacheStore is three equal-memory-ordered nodes: node-a has the most free
// memory and the lowest id, node-c the least, so without a cache signal the
// order is a, b, c.
func cacheStore() *roomStore {
	return &roomStore{nodes: []db.Node{rsmNodeRow("node-a", 8192), rsmNodeRow("node-b", 6144), rsmNodeRow("node-c", 4096)}}
}

// TestPlaceCacheRanking runs the ranking through Place with live Info, and
// shows Prefer still wins over another node's exact hit.
func TestPlaceCacheRanking(t *testing.T) {
	exact := snapformat.ManifestKey(cacheChainA, 3)
	older := snapformat.ManifestKey(cacheChainA, 1)
	need := db.Resources{VCPUs: 1, MemoryMiB: 512, DiskGiB: 1}
	nodes := map[string]cacheNode{
		"node-a": {info: cacheInfo("node-a")},
		"node-b": {info: cacheInfo("node-b", older)},
		"node-c": {info: cacheInfo("node-c", snapformat.ManifestKey(cacheChainB, 0), exact)},
	}
	s := cachePlaceScheduler(t, cacheStore(), nodes)
	for _, tc := range []struct {
		name string
		req  PlaceRequest
		want []string
	}{
		{"without a manifest the most free memory wins", PlaceRequest{Reserve: need}, []string{"node-a", "node-b", "node-c"}},
		{"exact hit first, then the chain hit", PlaceRequest{Reserve: need, Manifest: exact}, []string{"node-c", "node-b", "node-a"}},
		{"chain only: the chain hit first", PlaceRequest{Reserve: need, Chain: cacheChainA}, []string{"node-b", "node-c", "node-a"}},
		{"Prefer wins over another node's exact hit", PlaceRequest{Reserve: need, Manifest: exact, Prefer: []string{"node-a"}},
			[]string{"node-a", "node-c", "node-b"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cands, err := s.Place(t.Context(), tc.req)
			if err != nil || !slices.Equal(cacheIDs(cands), tc.want) {
				t.Fatalf("place = %v, %v; want %v", cacheIDs(cands), err, tc.want)
			}
		})
	}
}

// TestPlaceCacheUnderFailFastCut: under a failFast deadline the score uses the
// answers that arrived. A hung node is cut off, the caching node that
// answered still ranks first, and Place returns without waiting.
func TestPlaceCacheUnderFailFastCut(t *testing.T) {
	exact := snapformat.ManifestKey(cacheChainA, 3)
	need := db.Resources{VCPUs: 1, MemoryMiB: 512, DiskGiB: 1}
	s := cachePlaceScheduler(t, cacheStore(), map[string]cacheNode{
		"node-a": {info: cacheInfo("node-a")},
		"node-b": {info: cacheInfo("node-b"), delay: -1}, // hung
		"node-c": {info: cacheInfo("node-c", exact)},
	})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	start := time.Now()
	cands, err := s.Place(ctx, PlaceRequest{Reserve: need, Manifest: exact})
	if err != nil || !slices.Equal(cacheIDs(cands), []string{"node-c", "node-a"}) {
		t.Fatalf("place = %v, %v; want [node-c node-a]", cacheIDs(cands), err)
	}
	if elapsed := time.Since(start); elapsed > 800*time.Millisecond {
		t.Fatalf("place took %v under a failFast deadline", elapsed)
	}
}

// cacheBatchStore records the nodes of a batch creation.
type cacheBatchStore struct {
	*roomStore
	batch []db.CreateSandboxParams
}

func (s *cacheBatchStore) CreateSandboxes(_ context.Context, ps []db.CreateSandboxParams) ([]db.CreateSandboxResult, error) {
	s.batch = ps
	out := make([]db.CreateSandboxResult, len(ps))
	for i, p := range ps {
		out[i] = db.CreateSandboxResult{Sandbox: db.Sandbox{ID: p.ID, OwnerID: p.Owner, NodeID: new(p.NodeID)}}
	}
	return out, nil
}

// TestAdmitFromGenerationPlacesOnTheCacheNode: a create from a saved snapshot
// (Source) lands on the node that holds its manifest although node-a has more
// free memory and the lower id.
func TestAdmitFromGenerationPlacesOnTheCacheNode(t *testing.T) {
	exact := snapformat.ManifestKey(cacheChainA, 3)
	store := cacheStore()
	s := cachePlaceScheduler(t, store, map[string]cacheNode{
		"node-a": {info: cacheInfo("node-a", snapformat.ManifestKey(cacheChainB, 3))},
		"node-b": {info: cacheInfo("node-b")},
		"node-c": {info: cacheInfo("node-c", exact)},
	})
	_, err := s.Admit(t.Context(), AdmitRequest{
		ID: "bx_cache", Owner: uuid.NewV7(), Reserve: db.Resources{VCPUs: 1, MemoryMiB: 512, DiskGiB: 1},
		Source: &GenerationSource{GenerationID: uuid.NewV7(), ManifestKey: exact},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(store.created) != 1 || store.created[0].NodeID != "node-c" {
		t.Fatalf("created = %+v, want one on node-c", store.created)
	}
	// Same request without the manifest: the free-memory order puts it on node-a.
	store.created = nil
	_, err = s.Admit(t.Context(), AdmitRequest{
		ID: "bx_plain", Owner: uuid.NewV7(), Reserve: db.Resources{VCPUs: 1, MemoryMiB: 512, DiskGiB: 1},
		Source: &GenerationSource{GenerationID: uuid.NewV7()},
	})
	if err != nil || len(store.created) != 1 || store.created[0].NodeID != "node-a" {
		t.Fatalf("without a manifest: %+v, %v; want node-a", store.created, err)
	}
}

// TestAdmitBatchStartsOnTheCacheNode: count spreads round-robin over the
// ranked list, so the cache node gets the first and every n-th sandbox.
func TestAdmitBatchStartsOnTheCacheNode(t *testing.T) {
	exact := snapformat.ManifestKey(cacheChainA, 3)
	store := &cacheBatchStore{roomStore: cacheStore()}
	s := cachePlaceScheduler(t, store, map[string]cacheNode{
		"node-a": {info: cacheInfo("node-a")},
		"node-b": {info: cacheInfo("node-b")},
		"node-c": {info: cacheInfo("node-c", exact)},
	})
	owner, gen := uuid.NewV7(), uuid.NewV7()
	reqs := make([]AdmitRequest, 4)
	for i := range reqs {
		reqs[i] = AdmitRequest{
			ID: "bx_batch" + string(rune('a'+i)), Owner: owner, Reserve: db.Resources{VCPUs: 1, MemoryMiB: 512, DiskGiB: 1},
			Source: &GenerationSource{GenerationID: gen, ManifestKey: exact},
		}
	}
	if _, err := s.AdmitBatch(t.Context(), reqs); err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, p := range store.batch {
		got = append(got, p.NodeID)
	}
	if want := []string{"node-c", "node-a", "node-b", "node-c"}; !slices.Equal(got, want) {
		t.Fatalf("batch nodes = %v, want %v", got, want)
	}
}

// TestResumeElsewherePlacesOnTheCacheNode: a resume that leaves its full disk
// node restores on the node holding the generation's manifest.
func TestResumeElsewherePlacesOnTheCacheNode(t *testing.T) {
	exact := snapformat.ManifestKey(cacheChainA, 3)
	store := &rsmStore{
		roomStore: &roomStore{nodes: []db.Node{rsmNodeRow("node-b", 8192), rsmNodeRow("node-c", 4096)}},
		sbx: db.Sandbox{
			ID: "bx_rsm", State: db.StateArchived, SnapshotsEnabled: true,
			NodeID: new("node-a"), DiskNodeID: new("node-a"),
			Desired:  db.Resources{VCPUs: 1, MemoryMiB: 512, DiskGiB: 1},
			Reserved: db.Resources{DiskGiB: 1},
		},
		gen: &db.Generation{ID: uuid.NewV7(), ManifestKey: exact, NodeID: "node-a", Image: "img-1", DiskBytes: 1 << 30},
	}
	store.sameErr = db.ErrNoCapacity // the disk node is full
	s := rsmScheduler(t, store, map[string]*nodev1.InfoResponse{
		"node-a": rsmInfo("node-a", "img-1"),
		"node-b": rsmInfo("node-b", "img-1"),
		"node-c": func() *nodev1.InfoResponse {
			info := rsmInfo("node-c", "img-1")
			info.RecentManifests = []string{exact}
			return info
		}(),
	}, true)
	if _, err := s.Resume(t.Context(), ResumeRequest{Owner: uuid.NewV7(), SandboxID: "bx_rsm"}); err != nil {
		t.Fatalf("resume: %v", err)
	}
	if len(store.elseCalls) != 1 || store.elseCalls[0].ToNode != "node-c" {
		t.Fatalf("resume elsewhere calls = %+v, want one to node-c", store.elseCalls)
	}
}
