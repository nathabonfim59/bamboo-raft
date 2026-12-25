package scheduler_test

// Which nodes can open a snapshot. They need PostgreSQL and skip unless
// BBRAFT_TEST_DATABASE_URL is set (dbtest.Open).

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/scheduler"
)

const m4aManifestKey = "manifests/018f4b1c-7e2d-7a3b-9c4d-000000000456/2.json.zst"

// m4aInfoNode is a fake whose Info answer edit changes.
type m4aInfoNode struct {
	*nodefake.Node
	edit func(*nodev1.InfoResponse)
}

func (n *m4aInfoNode) Info(ctx context.Context, req *nodev1.InfoRequest) (*nodev1.InfoResponse, error) {
	info, err := n.Node.Info(ctx, req)
	if err == nil {
		n.edit(info)
	}
	return info, err
}

// m4aNodeSpec is one node of a test's fleet.
type m4aNodeSpec struct {
	id      string
	edit    func(*nodev1.InfoResponse) // its Info answer, nil: a node that can
	silent  bool                       // its Info never answers
	noStore bool                       // known to have no object store
	total   db.Resources               // zero: plenty
}

// m4aFleet connects and registers nodes.
func m4aFleet(t *testing.T, nodes ...m4aNodeSpec) *schedEnv {
	t.Helper()
	e := newSchedEnv(t)
	for _, n := range nodes {
		total := n.total
		if total == (db.Resources{}) {
			total = db.Resources{VCPUs: 8, MemoryMiB: 16384, DiskGiB: 100}
		}
		e.registerNode(t, n.id, total)
		if n.noStore {
			if err := e.store.MarkNodeObjectStore(t.Context(), n.id, false); err != nil {
				t.Fatal(err)
			}
		}
		fake := nodefake.New(n.id, t.TempDir())
		fake.VCPUs, fake.MemoryMiB = 64, 256<<10
		switch {
		case n.silent:
			placeStartServer(t, e, n.id, &placeHangingNode{Node: fake})
		case n.edit != nil:
			placeStartServer(t, e, n.id, &m4aInfoNode{Node: fake, edit: n.edit})
		default:
			placeStartServer(t, e, n.id, fake)
		}
	}
	return e
}

// TestM4aInspectorNodes: which nodes can open a snapshot, best first, and why
// none can. A node that did not answer might be one that can, so it never turns
// into "no node has it".
func TestM4aInspectorNodes(t *testing.T) {
	var (
		noInspector = func(i *nodev1.InfoResponse) { i.Inspector = false }
		otherImage  = func(i *nodev1.InfoResponse) { i.Images = []*nodev1.Image{{Id: "another-image"}} }
		hasManifest = func(i *nodev1.InfoResponse) { i.RecentManifests = []string{m4aManifestKey} }
		noRoom      = func(i *nodev1.InfoResponse) { i.Vcpus, i.MemoryMib = 0, 0 }
	)
	for _, tt := range []struct {
		name    string
		nodes   []m4aNodeSpec
		exclude []string
		want    []string
		wantErr error
	}{
		{name: "no node", wantErr: scheduler.ErrNoCapacity},
		{name: "two that can", nodes: []m4aNodeSpec{{id: "a"}, {id: "b"}}, want: []string{"a", "b"}},
		{name: "the manifest ranks first", nodes: []m4aNodeSpec{{id: "a"}, {id: "b", edit: hasManifest}}, want: []string{"b", "a"}},
		{name: "a full node is last, not left out", nodes: []m4aNodeSpec{{id: "a", edit: noRoom}, {id: "b"}}, want: []string{"b", "a"}},
		{name: "only full nodes", nodes: []m4aNodeSpec{{id: "a", edit: noRoom}}, want: []string{"a"}},
		{name: "full by its reservations", nodes: []m4aNodeSpec{{id: "a", total: db.Resources{VCPUs: 1, MemoryMiB: 256, DiskGiB: 1}}, {id: "b"}}, want: []string{"b", "a"}},
		{name: "excluded", nodes: []m4aNodeSpec{{id: "a"}, {id: "b"}}, exclude: []string{"a"}, want: []string{"b"}},
		{name: "all excluded", nodes: []m4aNodeSpec{{id: "a"}}, exclude: []string{"a"}, wantErr: scheduler.ErrNoCapacity},
		{name: "no inspector", nodes: []m4aNodeSpec{{id: "a", edit: noInspector}}, wantErr: scheduler.ErrNoInspector},
		{name: "no object store", nodes: []m4aNodeSpec{{id: "a", noStore: true}}, wantErr: scheduler.ErrNoInspector},
		{name: "no image", nodes: []m4aNodeSpec{{id: "a", edit: otherImage}, {id: "b", edit: noInspector}}, wantErr: scheduler.ErrNoInspectorImage},
		{name: "silent node", nodes: []m4aNodeSpec{{id: "a", edit: otherImage}, {id: "b", silent: true}}, wantErr: scheduler.ErrNoCapacity},
		{name: "silent node beside one that can", nodes: []m4aNodeSpec{{id: "a", silent: true}, {id: "b"}}, want: []string{"b"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			// The probe timeout only passes in the cases with a silent node.
			s := m4aFleet(t, tt.nodes...).scheduler(scheduler.Options{ProbeTimeout: 2 * time.Second})
			got, err := s.InspectorNodes(t.Context(), scheduler.InspectorRequest{
				Image: nodefake.Image, Manifest: m4aManifestKey, Exclude: tt.exclude,
			})
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want %v", err, tt.wantErr)
			}
			if ids := placeIDs(got); !slices.Equal(ids, tt.want) && len(ids)+len(tt.want) > 0 {
				t.Errorf("nodes = %v, want %v", ids, tt.want)
			}
		})
	}
}
