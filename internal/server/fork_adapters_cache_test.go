package server

// Fork placement is cache-aware: through the real scheduler ranking, a fork
// lands on the node whose live recent_manifests hold the source's manifest
// (archived source) or any manifest of the source's chain (live source),
// built with snapformat.ManifestKey so the chain string the adapter passes is
// the one ParseManifestKey reads back from real keys. No database, no node.

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"google.golang.org/grpc"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/scheduler"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// forkRankStore lists fixed node rows; the scheduler's other store methods are
// never reached by Place.
type forkRankStore struct {
	scheduler.Store
	nodes []db.Node
}

func (s forkRankStore) NodesWithCapacity(context.Context, db.Resources, time.Duration) ([]db.Node, error) {
	return s.nodes, nil
}

// forkInfoNode answers Info with fixed recent manifests.
type forkInfoNode struct{ info *nodev1.InfoResponse }

func (n forkInfoNode) Info(context.Context, *nodev1.InfoRequest, ...grpc.CallOption) (*nodev1.InfoResponse, error) {
	return n.info, nil
}

// forkRankPlacer is a real scheduler over node-b (more free memory, no cache
// of the source's chain) and node-c (the caching node). The source's own node,
// node-a, is not a candidate (it is full).
func forkRankPlacer(t *testing.T, recent map[string][]string) *scheduler.Scheduler {
	t.Helper()
	total := db.Resources{VCPUs: 8, MemoryMiB: 8192, DiskGiB: 100}
	store := forkRankStore{nodes: []db.Node{
		{ID: "node-b", ObjectStoreOK: true, Total: total},
		{ID: "node-c", ObjectStoreOK: true, Total: total, Reserved: db.Resources{MemoryMiB: 4096}},
	}}
	s, err := scheduler.New(scheduler.Options{
		Store: store,
		Dial: func(id string) (scheduler.NodeClient, io.Closer, error) {
			info := &nodev1.InfoResponse{
				NodeId: id, Vcpus: 8, MemoryMib: 8192, DiskFreeMib: 100 << 10, RecentManifests: recent[id],
				Images: []*nodev1.Image{{Id: "img"}},
			}
			return forkInfoNode{info: info}, io.NopCloser(nil), nil
		},
		Log:         slog.New(slog.NewTextHandler(io.Discard, nil)),
		FreshWithin: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// TestForkPlacementFollowsTheCache covers a fork of a live source (matched by
// chain: its generation is cut later) and of an archived one (matched by its
// Latest manifest, an exact hit beating a chain hit).
func TestForkPlacementFollowsTheCache(t *testing.T) {
	chain := uuid.NewV7()
	otherChain := uuid.NewV7()
	live := forkTestRequest("default")
	live.Source.ChainID = chain

	archived := forkTestRequest("default")
	archived.Source.State = db.StateArchived
	archived.Source.ChainID = chain
	archived.Latest = &db.Generation{
		ID: uuid.NewV7(), ChainID: chain, NodeID: "node-d", Image: "img",
		Number: 5, ManifestKey: snapformat.ManifestKey(chain.String(), 5), DiskBytes: 1 << 30,
	}

	for _, tc := range []struct {
		name   string
		req    api.ForkRequest
		recent map[string][]string
		want   string
	}{
		{"live source: a manifest of the chain", live, map[string][]string{
			"node-b": {snapformat.ManifestKey(otherChain.String(), 2)},
			"node-c": {snapformat.ManifestKey(chain.String(), 2)},
		}, "node-c"},
		{"live source: no cache, most free memory", live, map[string][]string{
			"node-b": {snapformat.ManifestKey(otherChain.String(), 2)},
		}, "node-b"},
		{"archived source: the exact manifest beats the chain", archived, map[string][]string{
			"node-b": {snapformat.ManifestKey(chain.String(), 1)},
			"node-c": {snapformat.ManifestKey(chain.String(), 5)},
		}, "node-c"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &forkTestStore{nodes: map[string]db.Node{"node-a": {ID: "node-a", DefaultImage: "img"}}}
			adapter := apiForkAdmission{placer: forkRankPlacer(t, tc.recent), store: store}
			if _, err := adapter.Fork(t.Context(), tc.req); err != nil {
				t.Fatalf("fork: %v", err)
			}
			if len(store.admits) != 1 || store.admits[0].NodeID != tc.want {
				t.Fatalf("admissions = %+v, want one on %s", store.admits, tc.want)
			}
		})
	}
}

// TestForkCacheHints: what the adapter hands the placement.
func TestForkCacheHints(t *testing.T) {
	chain := uuid.NewV7()
	key := snapformat.ManifestKey(chain.String(), 4)

	live := forkTestRequest("default")
	live.Source.ChainID = chain
	live.Latest = &db.Generation{ManifestKey: snapformat.ManifestKey(chain.String(), 3)}
	archived := live
	archived.Source.State = db.StateArchived
	archived.Latest = &db.Generation{ManifestKey: key}
	nochain := forkTestRequest("default") // a source with no chain yet

	for _, tc := range []struct {
		name            string
		req             api.ForkRequest
		manifest, chain string
	}{
		{"live source: the chain, never the older generation", live, "", chain.String()},
		{"archived source: the Latest manifest", archived, key, ""},
		{"no chain", nochain, "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			manifest, gotChain := forkCache(tc.req)
			if manifest != tc.manifest || gotChain != tc.chain {
				t.Fatalf("forkCache = %q, %q; want %q, %q", manifest, gotChain, tc.manifest, tc.chain)
			}
			if gotChain != "" && !snapformat.ValidChainID(gotChain) {
				t.Fatalf("chain %q is not a valid chain id", gotChain)
			}
		})
	}
}
