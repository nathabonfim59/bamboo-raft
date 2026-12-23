package db_test

// Deletion steps (P17): the steps an accepted deletion gets, their leases and
// outcomes, the release of the reservation, the derived status, the stable
// order of node steps, placements, node forget, the records step and the
// fences of the output writes. These need PostgreSQL
// (BBRAFT_TEST_DATABASE_URL).

import (
	"encoding/json/v2"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// delstepsStep returns the step of kind (and target) from rows.
func delstepsStep(t *testing.T, s *db.Store, own uuid.UUID, opID string, kind db.DeletionStepKind, target string) db.DeletionStep {
	t.Helper()
	steps, err := s.DeletionSteps(t.Context(), own, opID)
	if err != nil {
		t.Fatalf("deletion steps: %v", err)
	}
	for _, st := range steps {
		if st.Kind == kind && st.Target == target {
			return st
		}
	}
	t.Fatalf("no %s step %q in %+v", kind, target, steps)
	return db.DeletionStep{}
}

// delstepsKey names a step of an operation.
func delstepsKey(opID string, kind db.DeletionStepKind, target string) db.DeletionStepKey {
	return db.DeletionStepKey{OperationID: opID, Kind: kind, Target: target}
}

// delstepsSettle claims a step by key and records out.
func delstepsSettle(t *testing.T, s *db.Store, key db.DeletionStepKey, out db.StepOutcome) db.StepResult {
	t.Helper()
	st, err := s.ClaimDeletionStepByKey(t.Context(), "delsteps-test", time.Minute, key)
	if err != nil {
		t.Fatalf("claim %s: %v", key.Kind, err)
	}
	res, err := s.SettleDeletionStep(t.Context(), key, st.Token, out)
	if err != nil {
		t.Fatalf("settle %s: %v", key.Kind, err)
	}
	return res
}

// TestDeletionStepsAtAcceptance: an accepted sandbox deletion has a memory
// step (B9: every sandbox deletion has one, done at its first run when the
// sandbox kept no memory) and a node step for its node, both expected at
// once, an output and a records step, expected by
// the end of the quiet window, and the collector's snapshots and caches steps (P18),
// expected one grace and one interval after the request (the defaults, as
// no collector published its settings) and 10 minutes after that. The
// operation is expected by the latest of them; it stays pending and keeps
// the reservation.
func TestDeletionStepsAtAcceptance(t *testing.T) {
	s := dbtestOpen(t)
	node(t, s, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 40})
	own := owner(t, s)
	res := create(t, s, db.CreateSandboxParams{Owner: own})
	op := acceptDelete(t, s, own, res.Sandbox.ID)

	steps, err := s.DeletionSteps(t.Context(), own, op.ID)
	if err != nil {
		t.Fatal(err)
	}
	round := db.DefaultGCGrace + db.DefaultGCInterval
	expected := map[db.DeletionStepKind]time.Duration{
		db.StepMemory: 0, db.StepNode: 0, db.StepOutput: db.DeletionQuiet, db.StepRecords: db.DeletionQuiet,
		db.StepSnapshots: round, db.StepCaches: round + 10*time.Minute,
	}
	var got []string
	for _, st := range steps {
		got = append(got, string(st.Kind)+":"+st.Target)
		if st.Done || st.Wait != db.WaitDue || st.Evidence != nil || st.ExpectedBy == nil {
			t.Errorf("new step %+v", st)
			continue
		}
		if after := st.ExpectedBy.Sub(op.RequestedAt).Round(time.Second); after != expected[st.Kind] {
			t.Errorf("%s step expected %v after the request, want %v", st.Kind, after, expected[st.Kind])
		}
	}
	if want := []string{"memory:", "node:node-a", "output:", "records:", "snapshots:", "caches:"}; !slices.Equal(got, want) {
		t.Fatalf("steps %v, want %v", got, want)
	}
	op, err = s.DeletionOperation(t.Context(), own, op.ID)
	if err != nil {
		t.Fatal(err)
	}
	if op.Status != db.DeletionPending || op.ExpectedBy == nil ||
		op.ExpectedBy.Sub(op.RequestedAt).Round(time.Second) != expected[db.StepCaches] {
		t.Fatalf("operation %+v", op)
	}
	if got := nodeReserved(t, s, "node-a"); got.VCPUs != 1 {
		t.Fatalf("reservation went at acceptance: %+v", got)
	}
	if _, err := s.DeletionSteps(t.Context(), owner(t, s), op.ID); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("foreign steps: %v", err)
	}
}

// TestDeletionStepLease: a claimed step is held by its token. Another claim,
// a wrong token or an expired lease records nothing; the step is claimed
// again once the lease ends.
func TestDeletionStepLease(t *testing.T) {
	s := dbtestOpen(t)
	node(t, s, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 40})
	own := owner(t, s)
	op := acceptDelete(t, s, own, create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox.ID)
	key := delstepsKey(op.ID, db.StepOutput, "")

	held, err := s.ClaimDeletionStepByKey(t.Context(), "runner-1", time.Minute, key)
	if err != nil {
		t.Fatal(err)
	}
	if held.Operation.ID != op.ID || held.OwnerID != own {
		t.Fatalf("claimed %+v", held)
	}
	if _, err := s.ClaimDeletionStepByKey(t.Context(), "runner-2", time.Minute, key); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("second claim of a held step: %v", err)
	}
	evidence := db.StepOutcome{Evidence: map[string]any{"kind": "test"}}
	if _, err := s.SettleDeletionStep(t.Context(), key, uuid.NewV7(), evidence); !errors.Is(err, db.ErrStepLeaseLost) {
		t.Fatalf("settle with a wrong token: %v", err)
	}
	if err := s.RenewDeletionStep(t.Context(), key, held.Token, time.Minute); err != nil {
		t.Fatalf("renew: %v", err)
	}
	if _, err := s.Pool().Exec(t.Context(), `
		UPDATE deletion_steps SET lease_expires_at = now() - interval '1 second'
		WHERE operation_id = $1 AND step = 'output'`, op.ID); err != nil {
		t.Fatal(err)
	}
	if err := s.RenewDeletionStep(t.Context(), key, held.Token, time.Minute); !errors.Is(err, db.ErrStepLeaseLost) {
		t.Fatalf("renew of an expired lease: %v", err)
	}
	if _, err := s.SettleDeletionStep(t.Context(), key, held.Token, evidence); !errors.Is(err, db.ErrStepLeaseLost) {
		t.Fatalf("settle of an expired lease: %v", err)
	}
	if st := delstepsStep(t, s, own, op.ID, db.StepOutput, ""); st.Done {
		t.Fatal("an expired lease recorded its outcome")
	}
	again, err := s.ClaimDeletionStep(t.Context(), "runner-2", time.Minute, []db.DeletionStepKind{db.StepOutput})
	if err != nil || again.DeletionStepKey != key {
		t.Fatalf("claim after the lease ended: %+v %v", again.DeletionStepKey, err)
	}
	if _, err := s.SettleDeletionStep(t.Context(), key, again.Token, db.StepOutcome{}); err == nil {
		t.Fatal("an outcome with neither evidence nor a wait was recorded")
	}
	if _, err := s.SettleDeletionStep(t.Context(), key, again.Token, db.StepOutcome{Evidence: []int{1}}); err == nil {
		t.Fatal("evidence that is not an object was recorded")
	}
}

// TestDeletionStepWaits: a waiting step is not due before its time; a step
// waiting for a dependency is due as soon as another step of its operation
// is done.
func TestDeletionStepWaits(t *testing.T) {
	s := dbtestOpen(t)
	node(t, s, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 40})
	own := owner(t, s)
	op := acceptDelete(t, s, own, create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox.ID)

	later := time.Now().Add(time.Hour)
	delstepsSettle(t, s, delstepsKey(op.ID, db.StepOutput, ""), db.StepOutcome{Wait: db.WaitTime, Delay: time.Hour, NotBefore: &later})
	delstepsSettle(t, s, delstepsKey(op.ID, db.StepRecords, ""), db.StepOutcome{Wait: db.WaitDependency, Delay: time.Hour})
	if _, err := s.ClaimDeletionStep(t.Context(), "r", time.Minute, []db.DeletionStepKind{db.StepOutput, db.StepRecords}); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("a waiting step was due: %v", err)
	}
	got, err := s.DeletionOperation(t.Context(), own, op.ID)
	if err != nil || got.Status != db.DeletionProcessing || got.ExpectedBy == nil || got.ExpectedBy.Before(later.Add(-time.Second)) {
		t.Fatalf("operation while waiting: %+v %v", got, err)
	}
	// The node step finishing wakes the records step, not the timed one.
	delstepsSettle(t, s, delstepsKey(op.ID, db.StepNode, "node-a"), db.StepOutcome{Evidence: map[string]any{"kind": "erase"}})
	st, err := s.ClaimDeletionStep(t.Context(), "r", time.Minute, []db.DeletionStepKind{db.StepOutput, db.StepRecords})
	if err != nil || st.Kind != db.StepRecords {
		t.Fatalf("after a step was done: %+v %v", st.DeletionStepKey, err)
	}
}

// TestDeletionReleaseOnce: the own node's proof returns the reservation in
// its transaction, once; the operation completes with the last step and its
// release time stays the first one.
func TestDeletionReleaseOnce(t *testing.T) {
	s := dbtestOpen(t)
	node(t, s, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 40})
	own := owner(t, s)
	op := acceptDelete(t, s, own, create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox.ID)

	res := delstepsSettle(t, s, delstepsKey(op.ID, db.StepNode, "node-a"),
		db.StepOutcome{Evidence: map[string]any{"kind": "erase", "remaining": 0, "at": "the runner's clock"}, Release: true})
	if !res.Released || res.Operation.ReleasedAt == nil || res.Operation.Status == db.DeletionCompleted {
		t.Fatalf("after the node step: %+v", res)
	}
	if got := nodeReserved(t, s, "node-a"); got != (db.Resources{}) {
		t.Fatalf("reservation after the proof: %+v", got)
	}
	first := *res.Operation.ReleasedAt
	// Another outcome that asks for the release returns nothing more.
	if again := delstepsSettle(t, s, delstepsKey(op.ID, db.StepOutput, ""), db.StepOutcome{Wait: db.WaitFailed, Release: true}); again.Released {
		t.Fatal("released twice")
	}
	delstepsSettle(t, s, delstepsKey(op.ID, db.StepOutput, ""), db.StepOutcome{Evidence: map[string]any{"rows": 0}})
	delstepsSettle(t, s, delstepsKey(op.ID, db.StepMemory, ""), db.StepOutcome{Evidence: map[string]any{"kind": "memory"}})    // 00039
	delstepsSettle(t, s, delstepsKey(op.ID, db.StepSnapshots, ""), db.StepOutcome{Evidence: map[string]any{"generations": 0}}) // 00033
	delstepsSettle(t, s, delstepsKey(op.ID, db.StepCaches, ""), db.StepOutcome{Evidence: map[string]any{"nodes": 1}})          // 00033
	res = delstepsSettle(t, s, delstepsKey(op.ID, db.StepRecords, ""), db.StepOutcome{Evidence: map[string]any{"remaining": 0}})
	if res.Released || res.Operation.Status != db.DeletionCompleted || res.Operation.Stage != db.StageCompleted ||
		res.Operation.CompletedAt == nil || !res.Operation.ReleasedAt.Equal(first) {
		t.Fatalf("completion: %+v", res)
	}
	if got := nodeReserved(t, s, "node-a"); got != (db.Resources{}) {
		t.Fatalf("double release: %+v", got)
	}
	for _, st := range delstepsList(t, s, own, op.ID) {
		// The evidence's time is the database's: the step's done_at.
		var ev struct {
			At time.Time `json:"at"`
		}
		if err := json.Unmarshal(st.Evidence, &ev); err != nil || st.DoneAt == nil || !ev.At.Equal(*st.DoneAt) {
			t.Errorf("%s evidence at %v, done at %v (%v)", st.Kind, ev.At, st.DoneAt, err)
		}
		if want := map[db.DeletionStepKind]int{db.StepMemory: 1, db.StepNode: 1, db.StepOutput: 2, db.StepRecords: 1, db.StepSnapshots: 1, db.StepCaches: 1}[st.Kind]; !st.Done || st.DoneAt == nil || st.Wait != "" || st.Attempts != want {
			t.Errorf("finished step %+v", st)
		}
	}
}

// TestDeletionBlocked: a step whose attempts fail makes the stage retrying,
// and the operation blocked once its expected time has passed; done steps
// bring it back.
func TestDeletionBlocked(t *testing.T) {
	s := dbtestOpen(t)
	node(t, s, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 40})
	own := owner(t, s)
	op := acceptDelete(t, s, own, create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox.ID)
	key := delstepsKey(op.ID, db.StepNode, "node-a")

	res := delstepsSettle(t, s, key, db.StepOutcome{Wait: db.WaitOffline})
	if res.Operation.Status != db.DeletionProcessing || res.Operation.Stage != db.StageRetrying {
		t.Fatalf("early: %+v", res.Operation)
	}
	if _, err := s.Pool().Exec(t.Context(), `
		UPDATE deletion_steps SET expected_by = now() - interval '1 minute' WHERE operation_id = $1`, op.ID); err != nil {
		t.Fatal(err)
	}
	res = delstepsSettle(t, s, key, db.StepOutcome{Wait: db.WaitFailed})
	if res.Operation.Status != db.DeletionBlocked || res.Operation.Stage != db.StageRetrying {
		t.Fatalf("late: %+v", res.Operation)
	}
	if st := delstepsStep(t, s, own, op.ID, db.StepNode, "node-a"); st.Attempts != 2 || st.Wait != db.WaitFailed {
		t.Fatalf("step %+v", st)
	}
	res = delstepsSettle(t, s, key, db.StepOutcome{Evidence: map[string]any{"kind": "erase"}, Release: true})
	if res.Operation.Status != db.DeletionProcessing || res.Operation.Stage != db.StageRemoving {
		t.Fatalf("after the proof: %+v", res.Operation)
	}
}

// TestDeletionStepsStableOrder: node steps come in the order the sandbox
// first used their nodes, on every read and after a node is forgotten, not
// in the order of the node ids.
func TestDeletionStepsStableOrder(t *testing.T) {
	s := dbtestOpen(t)
	for _, id := range []string{"node-a", "node-m", "node-z"} {
		node(t, s, id, db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 40})
	}
	own := owner(t, s)
	sbx := create(t, s, db.CreateSandboxParams{Owner: own, NodeID: "node-z"}).Sandbox
	for _, to := range []string{"node-a", "node-m"} {
		if _, err := s.Pool().Exec(t.Context(), `UPDATE sandboxes SET node_id = $2 WHERE id = $1`, sbx.ID, to); err != nil {
			t.Fatal(err)
		}
	}
	// node-z first, then node-m, then node-a, whatever the writes' clock.
	if _, err := s.Pool().Exec(t.Context(), `
		UPDATE sandbox_placements SET first_at = CASE node_id
			WHEN 'node-z' THEN now() - interval '3 hours'
			WHEN 'node-m' THEN now() - interval '2 hours'
			ELSE now() - interval '1 hour' END
		WHERE sandbox_id = $1`, sbx.ID); err != nil {
		t.Fatal(err)
	}
	op := acceptDelete(t, s, own, sbx.ID)
	// Steps of another kind that target the same nodes (P18's caches) follow
	// the same order.
	if _, err := s.Pool().Exec(t.Context(), `
		INSERT INTO deletion_steps (operation_id, owner_id, step, target)
		VALUES ($1, $2, 'caches', 'node-a'), ($1, $2, 'caches', 'node-z')`, op.ID, own); err != nil {
		t.Fatal(err)
	}
	order := func() []string {
		var out []string
		for _, st := range delstepsList(t, s, own, op.ID) {
			if st.Target != "" {
				out = append(out, string(st.Kind)+":"+st.Target)
			}
		}
		return out
	}
	want := []string{"node:node-z", "node:node-m", "node:node-a", "caches:node-z", "caches:node-a"}
	for range 3 {
		if got := order(); !slices.Equal(got, want) {
			t.Fatalf("node steps %v, want %v", got, want)
		}
	}
	if _, err := s.Pool().Exec(t.Context(), `UPDATE nodes SET last_seen_at = 'epoch', last_up_at = 'epoch' WHERE id = 'node-z'`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ForgetNode(t.Context(), "node-z", time.Minute, 0); err != nil {
		t.Fatalf("forget: %v", err)
	}
	if got := order(); !slices.Equal(got, want) {
		t.Fatalf("after a forget: %v, want %v", got, want)
	}
}

// TestPlacementsEveryWriter: every way a sandbox comes to a node records a
// placement: creation, a move of node_id, a kept disk elsewhere and an
// eviction row. A sandbox made after the migration has complete placements.
func TestPlacementsEveryWriter(t *testing.T) {
	s := dbtestOpen(t)
	for _, id := range []string{"node-a", "node-b", "node-c", "node-d"} {
		node(t, s, id, db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 40})
	}
	own := owner(t, s)
	sbx := create(t, s, db.CreateSandboxParams{Owner: own, NodeID: "node-a"}).Sandbox
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := s.Pool().Exec(t.Context(), sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`UPDATE sandboxes SET node_id = 'node-b' WHERE id = $1`, sbx.ID)
	exec(`UPDATE sandboxes SET disk_node_id = 'node-c' WHERE id = $1`, sbx.ID)
	exec(`INSERT INTO vm_evictions (id, sandbox_id, node_id, reason) VALUES ($2, $1, 'node-d', 'disk_pressure')`, sbx.ID, uuid.NewV7())
	exec(`UPDATE sandboxes SET node_id = NULL WHERE id = $1`, sbx.ID) // no placement for no node

	var got []string
	rows, err := s.Pool().Query(t.Context(), `SELECT node_id FROM sandbox_placements WHERE sandbox_id = $1 AND owner_id = $2 ORDER BY node_id`, sbx.ID, own)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		got = append(got, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if want := []string{"node-a", "node-b", "node-c", "node-d"}; !slices.Equal(got, want) {
		t.Fatalf("placements %v, want %v", got, want)
	}
	if n := count(t, s, `SELECT count(*) FROM sandboxes WHERE id = $1 AND placements_complete`, sbx.ID); n != 1 {
		t.Fatal("a new sandbox's placements are not complete")
	}
}

// TestOldSandboxAsksEveryNode: a sandbox from before placements existed
// (placements_complete false) gets a node step for every registered node
// that is not forgotten.
func TestOldSandboxAsksEveryNode(t *testing.T) {
	s := dbtestOpen(t)
	for _, id := range []string{"node-a", "node-b", "node-gone"} {
		node(t, s, id, db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 40})
	}
	if _, err := s.Pool().Exec(t.Context(), `UPDATE nodes SET forgotten_at = now(), last_seen_at = 'epoch' WHERE id = 'node-gone'`); err != nil {
		t.Fatal(err)
	}
	own := owner(t, s)
	sbx := create(t, s, db.CreateSandboxParams{Owner: own, NodeID: "node-a"}).Sandbox
	if _, err := s.Pool().Exec(t.Context(), `UPDATE sandboxes SET placements_complete = false WHERE id = $1`, sbx.ID); err != nil {
		t.Fatal(err)
	}
	op := acceptDelete(t, s, own, sbx.ID)
	var targets []string
	for _, st := range delstepsList(t, s, own, op.ID) {
		if st.Kind == db.StepNode {
			targets = append(targets, st.Target)
		}
	}
	slices.Sort(targets)
	if want := []string{"node-a", "node-b"}; !slices.Equal(targets, want) {
		t.Fatalf("node steps %v, want %v", targets, want)
	}
}

// TestNodeForget: a node is forgotten only when it is neither linked nor
// seen nor up within the windows; then its link is refused and a second
// forget answers the first time. Linking makes the node's waiting steps due.
func TestNodeForget(t *testing.T) {
	s := dbtestOpen(t)
	node(t, s, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 40})
	exec := func(sql string) {
		t.Helper()
		if _, err := s.Pool().Exec(t.Context(), sql); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.ForgetNode(t.Context(), "node-missing", time.Minute, 0); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("unknown node: %v", err)
	}
	for _, tc := range []struct{ name, set string }{
		{"seen", `UPDATE nodes SET last_seen_at = now(), last_up_at = 'epoch', linked_at = NULL WHERE id = 'node-a'`},
		{"linked", `UPDATE nodes SET last_seen_at = 'epoch', last_up_at = 'epoch', linked_at = now() WHERE id = 'node-a'`},
		{"up within the grace", `UPDATE nodes SET last_seen_at = 'epoch', last_up_at = now() - interval '5 minutes', linked_at = NULL WHERE id = 'node-a'`},
	} {
		exec(tc.set)
		if _, err := s.ForgetNode(t.Context(), "node-a", time.Minute, 10*time.Minute); !errors.Is(err, db.ErrNodeLinked) {
			t.Fatalf("%s: %v", tc.name, err)
		}
	}
	// A link opened while node loss is off is still refused.
	exec(`UPDATE nodes SET last_seen_at = 'epoch', last_up_at = 'epoch', linked_at = now() WHERE id = 'node-a'`)
	if _, err := s.ForgetNode(t.Context(), "node-a", time.Minute, 0); !errors.Is(err, db.ErrNodeLinked) {
		t.Fatalf("linked, node loss off: %v", err)
	}

	own := owner(t, s)
	op := acceptDelete(t, s, own, create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox.ID)
	delstepsSettle(t, s, delstepsKey(op.ID, db.StepNode, "node-a"), db.StepOutcome{Wait: db.WaitOffline, Delay: time.Hour})
	if err := s.LinkNode(t.Context(), "node-a"); err != nil {
		t.Fatalf("link: %v", err)
	}
	if st, err := s.ClaimDeletionStep(t.Context(), "r", time.Minute, []db.DeletionStepKind{db.StepNode}); err != nil || st.Target != "node-a" {
		t.Fatalf("the returning node's step is not due: %+v %v", st.DeletionStepKey, err)
	}

	exec(`UPDATE nodes SET last_seen_at = 'epoch', last_up_at = now() - interval '1 hour', linked_at = now() - interval '1 hour' WHERE id = 'node-a'`)
	at, err := s.ForgetNode(t.Context(), "node-a", time.Minute, 10*time.Minute)
	if err != nil {
		t.Fatalf("forget: %v", err)
	}
	if again, err := s.ForgetNode(t.Context(), "node-a", time.Minute, 10*time.Minute); err != nil || !again.Equal(at) {
		t.Fatalf("second forget: %v %v, want %v", again, err, at)
	}
	if err := s.LinkNode(t.Context(), "node-a"); !errors.Is(err, db.ErrNodeForgotten) {
		t.Fatalf("link of a forgotten node: %v", err)
	}
	if n, err := s.Node(t.Context(), "node-a"); err != nil || n.ForgottenAt == nil {
		t.Fatalf("node row: %+v %v", n, err)
	}
	if err := s.LinkNode(t.Context(), "node-never-seen"); err != nil {
		t.Fatalf("link of a new node: %v", err)
	}
}

// delstepsRecordsFixture is a deleted sandbox with rows in every table the
// records step erases, and its operation.
func delstepsRecordsFixture(t *testing.T, s *db.Store) (own uuid.UUID, sandboxID string, op db.DeletionOperation) {
	t.Helper()
	own = owner(t, s)
	sandboxID = commandSandboxFor(t, s, own)
	c := outputStart(t, s, own, sandboxID, true)
	c.data(db.StreamStdout, 10)
	psamplesStore(t, s, "node-a", psamplesSample(sandboxID, time.Now(), 5))
	if _, err := s.Pool().Exec(t.Context(), `
		INSERT INTO stop_operations (id, owner_id, sandbox_id, status, error, ended_at)
		VALUES ('stop_' || substr(md5(random()::text), 1, 16), $1, $2, 'completed', $3, now())`,
		own, sandboxID, "guest said "+delstepsStopSecret); err != nil {
		t.Fatal(err)
	}
	delstepsPlantSetupTelemetry(t, s, own, sandboxID)
	op = acceptDelete(t, s, own, sandboxID)
	return own, sandboxID, op
}

const (
	// delstepsStopSecret is planted in a stop operation's error text.
	delstepsStopSecret = "planted-stop-error-91ac"
	// delstepsSetupName is planted as a clone's directory and temporary name.
	delstepsSetupName = "planted-setup-dir-5e0c"
	// delstepsTelemetryName is planted in a queued telemetry record.
	delstepsTelemetryName = "planted-telemetry-name-77d1"
)

// delstepsPlantSetupTelemetry gives a sandbox the rows of migrations 00029
// (its setup and a repository of its last start) and 00030 (a telemetry
// record queued for the owner's destination), each holding a planted name.
func delstepsPlantSetupTelemetry(t *testing.T, s *db.Store, own uuid.UUID, sandboxID string) {
	t.Helper()
	// Each statement gets exactly the arguments it names: pgx refuses more.
	for _, st := range []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO sandbox_setup (sandbox_id, owner_id, setup_status, setup_reason, clone_temporaries)
		 VALUES ($1, $2, 'failed', 'exit_code', ARRAY[$3::text])
		 ON CONFLICT (sandbox_id) DO UPDATE SET clone_temporaries = excluded.clone_temporaries`,
			[]any{sandboxID, own, delstepsSetupName}},
		{`INSERT INTO sandbox_setup_repositories (sandbox_id, position, owner_id, repository_id, version_id,
		     directory, clone_status, clone_reason)
		 VALUES ($1, 0, $2, gen_random_uuid(), gen_random_uuid(), $3, 'failed', 'exists')`,
			[]any{sandboxID, own, delstepsSetupName}},
		{`INSERT INTO telemetry_targets (owner_id, endpoint) VALUES ($1, 'https://otlp.example.com')
		 ON CONFLICT (owner_id) DO NOTHING`,
			[]any{own}},
		{`INSERT INTO telemetry_deliveries (owner_id, sandbox_id, event_id, event_type, record)
		 VALUES ($2, $1, (SELECT COALESCE(max(id), 0) + 1000 FROM sandbox_events), 'state.ready',
		         jsonb_build_object('name', $3::text))`,
			[]any{sandboxID, own, delstepsTelemetryName}},
	} {
		if _, err := s.Pool().Exec(t.Context(), st.sql, st.args...); err != nil {
			t.Fatalf("plant setup and telemetry rows: %v", err)
		}
	}
}

// TestRecordsTombstone: the records step waits for the output step, then
// erases every row of the sandbox (with those of its setup and its queued
// telemetry) and leaves a tombstone without its name, labels or environment;
// a recount finds nothing and the evidence names nothing planted.
func TestRecordsTombstone(t *testing.T) {
	s := outputOpen(t)
	own, sandboxID, op := delstepsRecordsFixture(t, s)
	params := db.EraseRecordsParams{Owner: own, SandboxID: sandboxID, OperationID: op.ID, WebhookWait: time.Hour}

	if _, err := s.EraseSandboxRecords(t.Context(), params); !errors.Is(err, db.ErrDeletionWaits) {
		t.Fatalf("records before output: %v", err)
	}
	if _, err := s.DeleteSandboxOutput(t.Context(), own, sandboxID, 2); err != nil {
		t.Fatal(err)
	}
	delstepsSettle(t, s, delstepsKey(op.ID, db.StepOutput, ""), db.StepOutcome{Evidence: map[string]any{"rows": 0}})

	got, err := s.EraseSandboxRecords(t.Context(), params)
	if err != nil {
		t.Fatalf("erase records: %v", err)
	}
	if got.CommandRecords == 0 || got.ProcessSamples == 0 || got.Events == 0 || got.StopErrors != 1 || got.Tombstone != 1 ||
		got.Setup != 1 || got.SetupRepositories != 1 || got.TelemetryDeliveries != 1 {
		t.Fatalf("erased %+v", got)
	}
	left, err := s.SandboxRecordsLeft(t.Context(), own, sandboxID)
	if err != nil || !left.Zero() {
		t.Fatalf("left %+v %v", left, err)
	}
	if n := count(t, s, `SELECT count(*) FROM sandboxes WHERE id = $1 AND deleted_at IS NOT NULL
		AND name = '' AND labels = '{}' AND env_sealed IS NULL AND subdomain IS NULL`, sandboxID); n != 1 {
		t.Fatal("the tombstone keeps user data")
	}
	if n := count(t, s, `SELECT count(*) FROM stop_operations WHERE sandbox_id = $1 AND error LIKE '%' || $2 || '%'`,
		sandboxID, delstepsStopSecret); n != 0 {
		t.Fatal("a stop operation keeps its error text")
	}
	if n := count(t, s, `SELECT (SELECT count(*) FROM sandbox_setup_repositories WHERE directory = $1)
		+ (SELECT count(*) FROM telemetry_deliveries WHERE record::text LIKE '%' || $2 || '%')`,
		delstepsSetupName, delstepsTelemetryName); n != 0 {
		t.Fatalf("%d setup or telemetry rows keep a planted name", n)
	}
	raw, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{sandboxID, psamplesSecret, delstepsStopSecret, delstepsSetupName, delstepsTelemetryName} {
		if strings.Contains(string(raw), name) {
			t.Fatalf("evidence %s names %q", raw, name)
		}
	}
	// Again: nothing left to erase, nothing fails.
	if again, err := s.EraseSandboxRecords(t.Context(), params); err != nil || again.CommandRecords != 0 {
		t.Fatalf("second erase: %+v %v", again, err)
	}
}

// TestRecordsWebhookWait: with no webhook the records step does not wait for
// the fan-out of the sandbox's events; with a webhook and a pending delivery
// it waits, and erases once the delivery settled.
func TestRecordsWebhookWait(t *testing.T) {
	ready := func(t *testing.T, s *db.Store, own uuid.UUID, sandboxID string, op db.DeletionOperation) db.EraseRecordsParams {
		t.Helper()
		if _, err := s.DeleteSandboxOutput(t.Context(), own, sandboxID, 100); err != nil {
			t.Fatal(err)
		}
		delstepsSettle(t, s, delstepsKey(op.ID, db.StepOutput, ""), db.StepOutcome{Evidence: map[string]any{"rows": 0}})
		return db.EraseRecordsParams{Owner: own, SandboxID: sandboxID, OperationID: op.ID, WebhookWait: time.Hour}
	}
	t.Run("no webhook", func(t *testing.T) {
		s := outputOpen(t)
		own, sandboxID, op := delstepsRecordsFixture(t, s)
		if n := count(t, s, `SELECT count(*) FROM sandbox_events WHERE sandbox_id = $1 AND webhook_fanout_at IS NULL`, sandboxID); n == 0 {
			t.Fatal("fixture: no event waits for fan-out")
		}
		if _, err := s.EraseSandboxRecords(t.Context(), ready(t, s, own, sandboxID, op)); err != nil {
			t.Fatalf("without a webhook: %v", err)
		}
	})
	t.Run("pending delivery", func(t *testing.T) {
		s := outputOpen(t)
		own, sandboxID, op := delstepsRecordsFixture(t, s)
		hook, err := webhookCreate(t, s, own, "https://example.com/hook", "whsec_"+strings.Repeat("2", 64))
		if err != nil {
			t.Fatal(err)
		}
		params := ready(t, s, own, sandboxID, op)
		if _, err := s.EraseSandboxRecords(t.Context(), params); !errors.Is(err, db.ErrDeletionWaits) {
			t.Fatalf("unfanned events with a webhook: %v", err)
		}
		if _, err := s.Pool().Exec(t.Context(), `
			UPDATE sandbox_events SET webhook_fanout_at = now() WHERE sandbox_id = $1`, sandboxID); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Pool().Exec(t.Context(), `
			INSERT INTO webhook_deliveries (id, webhook_id, owner_id, event_id, event_type, payload)
			SELECT 'evt_' || md5(random()::text), $2, $3, id, type, '{}'
			FROM sandbox_events WHERE sandbox_id = $1 ORDER BY id LIMIT 1`, sandboxID, hook.ID, own); err != nil {
			t.Fatal(err)
		}
		if _, err := s.EraseSandboxRecords(t.Context(), params); !errors.Is(err, db.ErrDeletionWaits) {
			t.Fatalf("pending delivery: %v", err)
		}
		if _, err := s.Pool().Exec(t.Context(), `UPDATE webhook_deliveries SET status = 'delivered' WHERE owner_id = $1`, own); err != nil {
			t.Fatal(err)
		}
		got, err := s.EraseSandboxRecords(t.Context(), params)
		if err != nil || got.WebhookDeliveries != 1 {
			t.Fatalf("after the delivery: %+v %v", got, err)
		}
	})
}

// TestSamplesBehindDeletionFence: samples a node delivers after the deletion
// are not stored.
func TestSamplesBehindDeletionFence(t *testing.T) {
	s := psamplesOpen(t)
	own := owner(t, s)
	id := psamplesSandbox(t, s, own, "node-a")
	acceptDelete(t, s, own, id)
	if got := psamplesStore(t, s, "node-a", psamplesSample(id, time.Now(), 5)); len(got) != 0 {
		t.Fatalf("stored %v after the deletion", psamplesIDs(got))
	}
	if n := count(t, s, `SELECT count(*) FROM process_samples WHERE sandbox_id = $1`, id); n != 0 {
		t.Fatalf("%d samples after the deletion", n)
	}
}

// TestUnspoolBehindDeletionFence (point h): an upload that finished after the
// deletion is not written into the index: UnspoolSegment answers false and
// the row keeps no key.
func TestUnspoolBehindDeletionFence(t *testing.T) {
	s := outputOpen(t)
	c := outputNew(t, s)
	if _, err := c.add(db.StreamStdout, 10, outputUnlimited, true); err != nil {
		t.Fatal(err)
	}
	acceptDelete(t, s, c.own, c.sandbox)
	ok, err := s.UnspoolSegment(t.Context(), c.id, db.StreamStdout, 0, "logs/late-object")
	if err != nil || ok {
		t.Fatalf("unspool after the deletion: %v %v", ok, err)
	}
	if n := count(t, s, `SELECT count(*) FROM command_output_segments WHERE command_id = $1 AND object_key IS NOT NULL`, c.id); n != 0 {
		t.Fatal("a late upload entered the index")
	}
	if _, err := c.add(db.StreamStdout, 10, outputUnlimited, false); !errors.Is(err, db.ErrOutputRefused) {
		t.Fatalf("append after the deletion: %v", err)
	}
}

// TestDeleteSandboxOutput: the output rows of a deleted sandbox go in
// batches; a sandbox that is not deleted is refused.
func TestDeleteSandboxOutput(t *testing.T) {
	s := outputOpen(t)
	c := outputNew(t, s)
	for range 5 {
		c.data(db.StreamStdout, 3)
	}
	if _, err := s.DeleteSandboxOutput(t.Context(), c.own, c.sandbox, 2); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("live sandbox: %v", err)
	}
	acceptDelete(t, s, c.own, c.sandbox)
	n, err := s.DeleteSandboxOutput(t.Context(), c.own, c.sandbox, 2)
	if err != nil || n != 5 {
		t.Fatalf("deleted %d %v", n, err)
	}
	if left, err := s.SandboxOutputRows(t.Context(), c.own, c.sandbox); err != nil || left != 0 {
		t.Fatalf("left %d %v", left, err)
	}
}

// delstepsList returns the steps of an operation.
func delstepsList(t *testing.T, s *db.Store, own uuid.UUID, opID string) []db.DeletionStep {
	t.Helper()
	steps, err := s.DeletionSteps(t.Context(), own, opID)
	if err != nil {
		t.Fatalf("deletion steps: %v", err)
	}
	return steps
}
