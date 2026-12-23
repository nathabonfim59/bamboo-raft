package server

// Saved snapshots with an object store, through the public API: POST
// /saved-snapshots pins a generation and makes no node artifact, for a ready
// source (a fresh generation) and a stopped one (its latest completed
// generation). The real api, lifecycle and nodehub roles run against
// PostgreSQL and a nodefake node behind nodelink.
//
// The tests skip unless BBRAFT_TEST_DATABASE_URL is set.

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/nodelink"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/memstore"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// gensaveNode is a nodefake that can refuse every SnapshotVM and counts the
// DeleteSnapshot calls it gets.
type gensaveNode struct {
	*nodefake.Node
	refuse  atomic.Bool
	deletes atomic.Int64
}

// SnapshotVM implements nodev1.NodeServer.
func (n *gensaveNode) SnapshotVM(ctx context.Context, req *nodev1.SnapshotVMRequest) (*nodev1.Generation, error) {
	if n.refuse.Load() {
		return nil, status.Error(codes.FailedPrecondition, "test: snapshots refused")
	}
	return n.Node.SnapshotVM(ctx, req)
}

// DeleteSnapshot implements nodev1.NodeServer.
func (n *gensaveNode) DeleteSnapshot(ctx context.Context, req *nodev1.DeleteSnapshotRequest) (*nodev1.DeleteSnapshotResponse, error) {
	n.deletes.Add(1)
	return n.Node.DeleteSnapshot(ctx, req)
}

// gensaveStart runs the server with an object store and one gensaveNode, and
// returns the owner's account id.
func gensaveStart(t *testing.T) (*runEnv, *gensaveNode, uuid.UUID) {
	t.Helper()
	env := newRunEnv(t)
	objects := memstore.New()
	env.p2snapStart(objects)

	env.nodeRoot = t.TempDir()
	env.node = nodefake.New(runTestNodeID, env.nodeRoot)
	env.node.Store = objects
	node := &gensaveNode{Node: env.node}
	server := grpc.NewServer(nodelink.ServerOptions()...)
	nodev1.RegisterNodeServer(server, node)
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	wg.Go(func() {
		_ = nodelink.Serve(ctx, nodelink.DialConfig{
			Addr: env.listeners.Node.Addr().String(), NodeID: runTestNodeID, Token: env.nodeToken,
			Log: testLogger(), MinBackoff: 10 * time.Millisecond, MaxBackoff: 50 * time.Millisecond,
		}, server)
	})
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})
	env.waitNodeFresh()
	env.waitAPI()
	account, err := env.store.EnsureAccount(t.Context(), env.owner)
	if err != nil {
		t.Fatalf("owner account: %v", err)
	}
	return env, node, account.ID
}

// gensaveSave posts a save of sandboxID under name and requires 202.
func (e *runEnv) gensaveSave(sandboxID, name string) {
	e.t.Helper()
	response := e.do(http.MethodPost, "/api/v1/saved-snapshots", e.key,
		`{"sandboxId":"`+sandboxID+`","name":"`+name+`"}`, nil)
	if response.status != http.StatusAccepted {
		e.t.Fatalf("save %s of %s = %d %s", name, sandboxID, response.status, response.body)
	}
}

// gensaveSettled waits until the current row of name is no longer saving and
// returns it.
func (e *runEnv) gensaveSettled(owner uuid.UUID, name string) db.SavedSnapshot {
	e.t.Helper()
	var row db.SavedSnapshot
	e.waitFor(p2snapWait, "the save of "+name+" to end", func() bool {
		got, err := e.store.SavedSnapshotByName(e.t.Context(), owner, name)
		if err != nil {
			return false
		}
		row = got
		return got.Status != db.SnapshotSaving
	})
	return row
}

// TestGenerationSaveThroughAPI saves a ready and a stopped sandbox through
// POST /saved-snapshots with an object store. Both rows end ready, pin a
// completed generation of their source and record no node; the stopped one
// pins the generation its stop took. Before the API passed GenerationBacked,
// the stopped save answered 409 sandbox_not_ready.
func TestGenerationSaveThroughAPI(t *testing.T) {
	env, _, owner := gensaveStart(t)
	v1, _ := runTestValidators(t)

	// A stopped source pins the generation its stop took.
	stopped := env.createSandbox(`{"type":"small"}`)
	env.waitReady(stopped)
	env.p2snapStop(v1, stopped)
	latest, ok, err := env.store.LatestGeneration(t.Context(), owner, stopped)
	if err != nil || !ok {
		t.Fatalf("the stop left no completed generation: %v, %v", ok, err)
	}
	env.gensaveSave(stopped, "stopped-save")
	row := env.gensaveSettled(owner, "stopped-save")
	if row.Status != db.SnapshotReady {
		t.Fatalf("stopped source: saved row %s (error %q), want ready", row.Status, row.ErrorReason)
	}
	if row.GenerationID == nil || *row.GenerationID != latest.ID {
		t.Fatalf("stopped source: saved row pins %v, want the stop's generation %s", row.GenerationID, latest.ID)
	}
	if row.NodeID != nil {
		t.Fatalf("stopped source: saved row records node %q, want none", *row.NodeID)
	}

	// A ready source pins a fresh generation of its own.
	ready := env.createSandbox(`{"type":"small"}`)
	env.waitReady(ready)
	env.gensaveSave(ready, "ready-save")
	row = env.gensaveSettled(owner, "ready-save")
	if row.Status != db.SnapshotReady {
		t.Fatalf("ready source: saved row %s (error %q), want ready", row.Status, row.ErrorReason)
	}
	if row.GenerationID == nil {
		t.Fatal("ready source: saved row pins no generation")
	}
	if row.NodeID != nil {
		t.Fatalf("ready source: saved row records node %q, want none", *row.NodeID)
	}
	var sandboxID string
	if err := env.store.Pool().QueryRow(t.Context(),
		`SELECT sandbox_id FROM snapshots WHERE id = $1 AND status = 'completed'`,
		*row.GenerationID).Scan(&sandboxID); err != nil || sandboxID != ready {
		t.Fatalf("ready source: pinned generation belongs to %q (%v), want %s", sandboxID, err, ready)
	}
}

// TestGenerationSaveFailureAsksNoNode: a ready source's save with an object
// store whose cut the node refuses ends failed with no node recorded, and
// neither the failure nor deleting the name queues a snapshot.delete job or
// calls DeleteSnapshot on a node: there is no node artifact. Before the API
// passed GenerationBacked the row kept its source's node and the failure
// queued a node cleanup of an artifact that was never made.
func TestGenerationSaveFailureAsksNoNode(t *testing.T) {
	env, node, owner := gensaveStart(t)
	id := env.createSandbox(`{"type":"small"}`)
	env.waitReady(id)

	node.refuse.Store(true)
	env.gensaveSave(id, "refused-save")
	row := env.gensaveSettled(owner, "refused-save")
	if row.Status != db.SnapshotFailed {
		t.Fatalf("saved row %s, want failed", row.Status)
	}
	if row.NodeID != nil {
		t.Fatalf("failed generation save records node %q, want none", *row.NodeID)
	}
	if row.GenerationID != nil {
		t.Fatalf("failed save pins generation %s", *row.GenerationID)
	}
	deleteJobs := func() int {
		t.Helper()
		var n int
		if err := env.store.Pool().QueryRow(t.Context(),
			`SELECT count(*) FROM jobs WHERE snapshot_id = $1 AND kind = $2`,
			row.ID, db.JobDeleteSnapshot).Scan(&n); err != nil {
			t.Fatalf("count delete jobs: %v", err)
		}
		return n
	}
	if n := deleteJobs(); n != 0 {
		t.Fatalf("the failure queued %d snapshot.delete jobs, want none", n)
	}

	response := env.do(http.MethodDelete, "/api/v1/saved-snapshots/refused-save", env.key, "", nil)
	if response.status != http.StatusOK {
		t.Fatalf("delete = %d %s", response.status, response.body)
	}
	deleted, err := env.store.SavedSnapshot(t.Context(), owner, row.ID)
	if err != nil || deleted.DeletedAt == nil {
		t.Fatalf("deleted row = %+v, %v; want deleted", deleted, err)
	}
	if n := deleteJobs(); n != 0 {
		t.Fatalf("deleting the name queued %d snapshot.delete jobs, want none", n)
	}
	if n := node.deletes.Load(); n != 0 {
		t.Fatalf("the node got %d DeleteSnapshot calls, want none", n)
	}
}
