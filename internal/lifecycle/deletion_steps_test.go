package lifecycle_test

// The deletion steps' runners (deletion_steps.go) against PostgreSQL and a
// node behind the real hub and gateway. They need BBRAFT_TEST_DATABASE_URL.

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"iter"
	"strings"
	"testing"
	"time"

	"uuid"

	"google.golang.org/grpc"

	"github.com/nathabonfim59/bamboo-raft/internal/cmdlog/collector"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/lifecycle"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/memstore"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// delrunAccept creates a sandbox on node-a and accepts its deletion.
func delrunAccept(t *testing.T, e *lifecycleEnv) (uuid.UUID, db.CreateSandboxResult, db.DeletionOperation) {
	t.Helper()
	own := e.owner(t)
	res := e.createSandbox(t, own, "node-a", 2)
	op, _, err := e.store.AcceptSandboxDeletion(t.Context(), own, res.Sandbox.ID, db.DeletionExplicit)
	if err != nil {
		t.Fatal(err)
	}
	return own, res, op
}

// delrunStep returns one step of an operation.
func delrunStep(t *testing.T, e *lifecycleEnv, own uuid.UUID, opID string, kind db.DeletionStepKind) db.DeletionStep {
	t.Helper()
	steps, err := e.store.DeletionSteps(t.Context(), own, opID)
	if err != nil {
		t.Fatal(err)
	}
	for _, st := range steps {
		if st.Kind == kind {
			return st
		}
	}
	t.Fatalf("no %s step", kind)
	return db.DeletionStep{}
}

// delrunDue makes every pending step of the operation due now.
func delrunDue(t *testing.T, e *lifecycleEnv, opID string) {
	t.Helper()
	if _, err := e.store.Pool().Exec(t.Context(), `
		UPDATE deletion_steps SET next_attempt_at = now() WHERE operation_id = $1 AND status = 'pending'`, opID); err != nil {
		t.Fatal(err)
	}
}

// delrunRun runs the due steps once.
func delrunRun(t *testing.T, w *lifecycle.Worker) {
	t.Helper()
	if _, err := w.RunDeletionSteps(t.Context()); err != nil {
		t.Fatalf("deletion steps: %v", err)
	}
}

// delrunEvidence decodes a done step's evidence.
func delrunEvidence(t *testing.T, st db.DeletionStep) map[string]any {
	t.Helper()
	if !st.Done {
		t.Fatalf("%s step not done: wait %s", st.Kind, st.Wait)
	}
	var ev map[string]any
	if err := json.Unmarshal(st.Evidence, &ev); err != nil {
		t.Fatal(err)
	}
	return ev
}

// TestDeletePlantedOrphan: the node step erases what DeleteVM leaves (a
// quarantined copy) and proves it with remaining 0; the reservation is back
// with the proof, and the deletion completes with every step's evidence.
func TestDeletePlantedOrphan(t *testing.T) {
	e := newLifecycleEnv(t)
	e.registerNode(t, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
	n := e.startNode(t, "node-a")
	own, res, op := delrunAccept(t, e)
	if err := n.PlantOrphan(res.Sandbox.ID); err != nil {
		t.Fatal(err)
	}
	w := e.worker(t, lifecycle.Options{ObjectStore: memstore.New()})
	if !mustProcess(t, w) {
		t.Fatal("delete job not claimed")
	}
	if traces, err := n.Traces(res.Sandbox.ID); err != nil || len(traces) != 0 {
		t.Fatalf("left on the node: %v %v", traces, err)
	}
	if r := e.nodeReserved(t, "node-a"); r != (db.Resources{}) {
		t.Fatalf("reservation after the proof: %+v", r)
	}
	ev := delrunEvidence(t, delrunStep(t, e, own, op.ID, db.StepNode))
	if ev["kind"] != "erase" || ev["remaining"] != float64(0) {
		t.Fatalf("node evidence %v", ev)
	}
	lifeRunDeletion(t, e, w, own, op.ID)
}

// delrunEraseClient answers EraseSandbox with items left.
type delrunEraseClient struct {
	lifecycle.NodeClient
	left uint32
}

func (c delrunEraseClient) EraseSandbox(context.Context, *nodev1.EraseSandboxRequest, ...grpc.CallOption) (*nodev1.EraseSandboxResponse, error) {
	return &nodev1.EraseSandboxResponse{RemainingItems: c.left}, nil
}

// TestDeleteRemainingNotZero: an erase that leaves items proves nothing: the
// step waits as failed, the reservation stays, and the operation is blocked
// once its expected time passed.
func TestDeleteRemainingNotZero(t *testing.T) {
	e := newLifecycleEnv(t)
	e.registerNode(t, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
	e.startNode(t, "node-a")
	own, _, op := delrunAccept(t, e)
	w := e.worker(t, lifecycle.Options{Dial: func(id string) (lifecycle.NodeClient, io.Closer, error) {
		c, closer, err := e.dial(id)
		if err != nil {
			return nil, nil, err
		}
		return delrunEraseClient{NodeClient: c, left: 2}, closer, nil
	}})
	if !mustProcess(t, w) {
		t.Fatal("delete job not claimed")
	}
	st := delrunStep(t, e, own, op.ID, db.StepNode)
	if st.Done || st.Wait != db.WaitFailed {
		t.Fatalf("node step after 2 items left: %+v", st)
	}
	if r := e.nodeReserved(t, "node-a"); r == (db.Resources{}) {
		t.Fatal("the reservation went without a proof")
	}
	if _, err := e.store.Pool().Exec(t.Context(), `
		UPDATE deletion_steps SET expected_by = now() - interval '1 second' WHERE operation_id = $1`, op.ID); err != nil {
		t.Fatal(err)
	}
	delrunDue(t, e, op.ID)
	delrunRun(t, w)
	got, err := e.store.DeletionOperation(t.Context(), own, op.ID)
	if err != nil || got.Status != db.DeletionBlocked || got.Stage != db.StageRetrying {
		t.Fatalf("operation: %+v %v", got, err)
	}
}

// TestDeleteNodeOffline: while the node is away its step waits offline and is
// asked again; once it is back the erase proves it.
func TestDeleteNodeOffline(t *testing.T) {
	e := newLifecycleEnv(t)
	e.registerNode(t, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
	e.startNode(t, "node-a")
	own, _, op := delrunAccept(t, e)
	e.stops["node-a"]()
	delete(e.stops, "node-a")
	w := e.worker(t, lifecycle.Options{})
	if !mustProcess(t, w) {
		t.Fatal("delete job not claimed")
	}
	st := delrunStep(t, e, own, op.ID, db.StepNode)
	if st.Done || st.Wait != db.WaitOffline {
		t.Fatalf("node step while away: %+v", st)
	}
	if st.NextAttemptAt.After(time.Now().Add(time.Minute + 5*time.Second)) {
		t.Fatalf("an away node is asked again after %v", time.Until(st.NextAttemptAt))
	}
	e.startNode(t, "node-a")
	delrunDue(t, e, op.ID)
	lifeRunDeletion(t, e, w, own, op.ID)
	if ev := delrunEvidence(t, delrunStep(t, e, own, op.ID, db.StepNode)); ev["kind"] != "erase" {
		t.Fatalf("node evidence %v", ev)
	}
}

// TestDeleteForgottenNode: a node the operator forgot ends its step with
// evidence of kind forgotten, without a call, and returns the reservation.
func TestDeleteForgottenNode(t *testing.T) {
	e := newLifecycleEnv(t)
	e.registerNode(t, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
	n := e.startNode(t, "node-a")
	own, _, op := delrunAccept(t, e)
	e.stops["node-a"]()
	delete(e.stops, "node-a")
	if _, err := e.store.Pool().Exec(t.Context(), `
		UPDATE nodes SET last_seen_at = 'epoch', last_up_at = 'epoch', linked_at = NULL WHERE id = 'node-a'`); err != nil {
		t.Fatal(err)
	}
	if _, err := e.store.ForgetNode(t.Context(), "node-a", time.Minute, 0); err != nil {
		t.Fatalf("forget: %v", err)
	}
	before := len(n.deleteCalls())
	w := e.worker(t, lifecycle.Options{})
	if !mustProcess(t, w) {
		t.Fatal("delete job not claimed")
	}
	ev := delrunEvidence(t, delrunStep(t, e, own, op.ID, db.StepNode))
	if ev["kind"] != "forgotten" || ev["forgottenAt"] == nil {
		t.Fatalf("node evidence %v", ev)
	}
	if len(n.deleteCalls()) != before {
		t.Fatal("a forgotten node was called")
	}
	if r := e.nodeReserved(t, "node-a"); r != (db.Resources{}) {
		t.Fatalf("reservation: %+v", r)
	}
	lifeRunDeletion(t, e, w, own, op.ID)
}

// TestOldNodeWithoutErase: a node without the erase feature deletes the VM,
// returns the reservation and the step waits for its upgrade; once the node
// has the feature the erase proves it.
func TestOldNodeWithoutErase(t *testing.T) {
	e := newLifecycleEnv(t)
	e.registerNode(t, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
	n := e.startNode(t, "node-a")
	if _, err := e.store.Pool().Exec(t.Context(), `UPDATE nodes SET features = '{environment}' WHERE id = 'node-a'`); err != nil {
		t.Fatal(err)
	}
	own, res, op := delrunAccept(t, e)
	w := e.worker(t, lifecycle.Options{})
	if !mustProcess(t, w) {
		t.Fatal("delete job not claimed")
	}
	if _, err := n.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: res.Sandbox.ID}); err == nil {
		t.Fatal("the VM is still there")
	}
	st := delrunStep(t, e, own, op.ID, db.StepNode)
	if st.Done || st.Wait != db.WaitUpgrade {
		t.Fatalf("node step on an old node: %+v", st)
	}
	if r := e.nodeReserved(t, "node-a"); r != (db.Resources{}) {
		t.Fatalf("reservation after DeleteVM: %+v", r)
	}
	if _, err := e.store.Pool().Exec(t.Context(), `UPDATE nodes SET features = '{environment,erase}' WHERE id = 'node-a'`); err != nil {
		t.Fatal(err)
	}
	delrunDue(t, e, op.ID)
	lifeRunDeletion(t, e, w, own, op.ID)
}

// TestDeletionWorkerKilledBetweenSteps: a runner that took a step and died
// leaves it to the next one once its lease ended; nothing is recorded twice.
func TestDeletionWorkerKilledBetweenSteps(t *testing.T) {
	e := newLifecycleEnv(t)
	e.registerNode(t, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
	e.startNode(t, "node-a")
	own, _, op := delrunAccept(t, e)
	// The dead runner holds the output step for an hour, so the lease cannot
	// run out while the job and the first run happen, however slow the
	// machine; the test ends it by SQL below.
	if _, err := e.store.ClaimDeletionStepByKey(t.Context(), "dead-runner", time.Hour,
		db.DeletionStepKey{OperationID: op.ID, Kind: db.StepOutput}); err != nil {
		t.Fatal(err)
	}
	w := e.worker(t, lifecycle.Options{})
	if !mustProcess(t, w) {
		t.Fatal("delete job not claimed")
	}
	delrunRun(t, w)
	if st := delrunStep(t, e, own, op.ID, db.StepOutput); st.Done {
		t.Fatal("a held step ran")
	}
	// The lease ends (token kept, as when the runner died).
	if _, err := e.store.Pool().Exec(t.Context(),
		`UPDATE deletion_steps SET lease_expires_at = now() - interval '1 second'
		 WHERE operation_id = $1 AND step = $2`, op.ID, string(db.StepOutput)); err != nil {
		t.Fatal(err)
	}
	done := lifeRunDeletion(t, e, w, own, op.ID)
	// The dead runner's hold counted no attempt (records waited once for
	// the output step).
	for _, kind := range []db.DeletionStepKind{db.StepNode, db.StepOutput} {
		if st := delrunStep(t, e, own, op.ID, kind); st.Attempts != 1 {
			t.Errorf("%s step recorded %d attempts", st.Kind, st.Attempts)
		}
	}
	if done.ReleasedAt == nil {
		t.Fatal("completed without a release")
	}
}

// delrunStore is an object store whose listing fails or is cut.
type delrunStore struct {
	objstore.Store
	list func(ctx context.Context, prefix string) iter.Seq2[objstore.Info, error]
}

func (s *delrunStore) List(ctx context.Context, prefix string) iter.Seq2[objstore.Info, error] {
	return s.list(ctx, prefix)
}

// delrunPlant writes an output object under the sandbox's prefix.
func delrunPlant(t *testing.T, store objstore.Store, own uuid.UUID, sandboxID, name string) string {
	t.Helper()
	key := collector.SandboxPrefix(own, sandboxID) + "cmd_planted/" + name
	if err := store.PutIfAbsent(t.Context(), key, strings.NewReader("output"), 6); err != nil {
		t.Fatal(err)
	}
	return key
}

// TestDeleteOutputObjects: the output step deletes every object under the
// sandbox's prefix, leaves another sandbox's, and proves it with a listing
// that began after the quiet window and found nothing.
func TestDeleteOutputObjects(t *testing.T) {
	e := newLifecycleEnv(t)
	e.registerNode(t, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
	e.startNode(t, "node-a")
	objects := memstore.New()
	own, res, op := delrunAccept(t, e)
	for _, name := range []string{"stdout-0-a", "stderr-0-b", "stdout-9-c"} {
		delrunPlant(t, objects, own, res.Sandbox.ID, name)
	}
	other := delrunPlant(t, objects, own, "bx_zzzzzzzz", "stdout-0-x")
	w := e.worker(t, lifecycle.Options{ObjectStore: objects, DeletionQuiet: 3 * time.Second})
	if !mustProcess(t, w) {
		t.Fatal("delete job not claimed")
	}
	delrunRun(t, w)
	st := delrunStep(t, e, own, op.ID, db.StepOutput)
	if st.Done || st.Wait != db.WaitTime || st.NotBefore == nil {
		t.Fatalf("output step inside the quiet window: %+v", st)
	}
	if keys := delrunKeys(t, objects, own, res.Sandbox.ID); keys != 3 {
		t.Fatalf("%d objects went inside the quiet window", 3-keys)
	}
	time.Sleep(time.Until(*st.NotBefore) + 100*time.Millisecond)
	lifeRunDeletion(t, e, w, own, op.ID)
	ev := delrunEvidence(t, delrunStep(t, e, own, op.ID, db.StepOutput))
	if ev["objectsDeleted"] != float64(3) || ev["objects"] != float64(0) || ev["objectStore"] != true {
		t.Fatalf("output evidence %v", ev)
	}
	quietFrom, _ := time.Parse(time.RFC3339Nano, ev["quietFrom"].(string))
	listed, _ := time.Parse(time.RFC3339Nano, ev["listStartedAt"].(string))
	if listed.Before(quietFrom) {
		t.Fatalf("the proving listing began %v before the quiet window ended", quietFrom.Sub(listed))
	}
	if _, err := objects.Head(t.Context(), other); err != nil {
		t.Fatalf("another sandbox's object went: %v", err)
	}
}

// TestDeleteOutputManyObjects: more output objects than one listing reads
// (25,000 against a cap of 10,000) all go: a capped listing deletes what it
// listed and lists again, and only the complete empty listing is the proof.
// Mutation control (K1): a capped listing read as an empty one -> red.
func TestDeleteOutputManyObjects(t *testing.T) {
	e := newLifecycleEnv(t)
	e.registerNode(t, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
	e.startNode(t, "node-a")
	objects := memstore.New()
	own, res, op := delrunAccept(t, e)
	const planted = 25_000
	for i := range planted {
		delrunPlant(t, objects, own, res.Sandbox.ID, fmt.Sprintf("stdout-%d-a", i))
	}
	w := e.worker(t, lifecycle.Options{ObjectStore: objects})
	if !mustProcess(t, w) {
		t.Fatal("delete job not claimed")
	}
	lifeRunDeletion(t, e, w, own, op.ID)
	ev := delrunEvidence(t, delrunStep(t, e, own, op.ID, db.StepOutput))
	if ev["objectsDeleted"] != float64(planted) || ev["objects"] != float64(0) {
		t.Fatalf("output evidence %v", ev)
	}
	if n := delrunKeys(t, objects, own, res.Sandbox.ID); n != 0 {
		t.Fatalf("%d objects left", n)
	}
}

// TestDeleteOutputListingNotProof: a listing that fails, or that ends
// quietly because its time ran out, is never taken for an empty one: the
// step waits as failed. Mutation controls: without the error check, or
// without the check of the listing's context, the step would be done.
func TestDeleteOutputListingNotProof(t *testing.T) {
	for _, tc := range []struct {
		name string
		list func(ctx context.Context, prefix string) iter.Seq2[objstore.Info, error]
	}{
		{"error", func(context.Context, string) iter.Seq2[objstore.Info, error] {
			return func(yield func(objstore.Info, error) bool) { yield(objstore.Info{}, errors.New("listing failed")) }
		}},
		{"cut", func(ctx context.Context, _ string) iter.Seq2[objstore.Info, error] {
			// A store that gives up silently when the listing's time is over.
			return func(func(objstore.Info, error) bool) { <-ctx.Done() }
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newLifecycleEnv(t)
			e.registerNode(t, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
			e.startNode(t, "node-a")
			own, _, op := delrunAccept(t, e)
			objects := &delrunStore{Store: memstore.New(), list: tc.list}
			w := e.worker(t, lifecycle.Options{ObjectStore: objects, DeletionListTimeout: 100 * time.Millisecond})
			if !mustProcess(t, w) {
				t.Fatal("delete job not claimed")
			}
			delrunDue(t, e, op.ID)
			delrunRun(t, w)
			st := delrunStep(t, e, own, op.ID, db.StepOutput)
			if st.Done || st.Wait != db.WaitFailed {
				t.Fatalf("output step after a %s listing: %+v", tc.name, st)
			}
		})
	}
}

// TestDeletionEvidenceHasNoNames: the evidence of every step holds counts,
// times and kinds: no sandbox, owner, node, command or object name, and no
// name from its setup's repositories or its queued telemetry, which the
// records step erases and counts.
func TestDeletionEvidenceHasNoNames(t *testing.T) {
	e := newLifecycleEnv(t)
	e.registerNode(t, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
	e.startNode(t, "node-a")
	objects := memstore.New()
	own, res, op := delrunAccept(t, e)
	key := delrunPlant(t, objects, own, res.Sandbox.ID, "stdout-0-secretname")
	// Rows of its setup (00029) and its queued telemetry (00030), with names.
	// Each statement gets exactly the arguments it names: pgx refuses more.
	for _, st := range []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO sandbox_setup (sandbox_id, owner_id, setup_status, setup_reason, clone_temporaries)
		 VALUES ($1, $2, 'failed', 'exit_code', ARRAY[$3::text])
		 ON CONFLICT (sandbox_id) DO UPDATE SET clone_temporaries = excluded.clone_temporaries`,
			[]any{res.Sandbox.ID, own, "planted-setup-dir"}},
		{`INSERT INTO sandbox_setup_repositories (sandbox_id, position, owner_id, repository_id, version_id,
		     directory, clone_status, clone_reason)
		 VALUES ($1, 0, $2, gen_random_uuid(), gen_random_uuid(), $3, 'failed', 'exists')`,
			[]any{res.Sandbox.ID, own, "planted-setup-dir"}},
		{`INSERT INTO telemetry_targets (owner_id, endpoint) VALUES ($1, 'https://otlp.example.com')
		 ON CONFLICT (owner_id) DO NOTHING`,
			[]any{own}},
		{`INSERT INTO telemetry_deliveries (owner_id, sandbox_id, event_id, event_type, record)
		 VALUES ($2, $1, (SELECT COALESCE(max(id), 0) + 1000 FROM sandbox_events), 'state.ready',
		         jsonb_build_object('name', $3::text))`,
			[]any{res.Sandbox.ID, own, "planted-telemetry-name"}},
	} {
		if _, err := e.store.Pool().Exec(t.Context(), st.sql, st.args...); err != nil {
			t.Fatalf("plant setup and telemetry rows: %v", err)
		}
	}
	w := e.worker(t, lifecycle.Options{ObjectStore: objects})
	if !mustProcess(t, w) {
		t.Fatal("delete job not claimed")
	}
	lifeRunDeletion(t, e, w, own, op.ID)
	records := delrunEvidence(t, delrunStep(t, e, own, op.ID, db.StepRecords))
	if deleted, _ := records["deleted"].(map[string]any); deleted["setupRepositories"] != float64(1) || deleted["telemetryDeliveries"] != float64(1) {
		t.Fatalf("records evidence %v", records)
	}
	for _, st := range delrunSteps(t, e, own, op.ID) {
		text := string(st.Evidence)
		for _, name := range []string{res.Sandbox.ID, own.String(), "node-a", "cmd_planted", "secretname", key,
			"planted-setup-dir", "planted-telemetry-name"} {
			if strings.Contains(text, name) {
				t.Errorf("%s evidence %s names %q", st.Kind, text, name)
			}
		}
	}
}

// delrunSteps returns an operation's steps.
func delrunSteps(t *testing.T, e *lifecycleEnv, own uuid.UUID, opID string) []db.DeletionStep {
	t.Helper()
	steps, err := e.store.DeletionSteps(t.Context(), own, opID)
	if err != nil {
		t.Fatal(err)
	}
	return steps
}

// delrunKeys counts the objects under a sandbox's output prefix.
func delrunKeys(t *testing.T, store objstore.Store, own uuid.UUID, sandboxID string) int {
	t.Helper()
	n := 0
	for _, err := range store.List(t.Context(), collector.SandboxPrefix(own, sandboxID)) {
		if err != nil {
			t.Fatal(err)
		}
		n++
	}
	return n
}
