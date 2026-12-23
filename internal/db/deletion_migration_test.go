package db_test

// Migration 00032 (deletion steps): up/down/up, the refusals of its Down and
// the upgrade of a populated database. They need BBRAFT_TEST_DATABASE_URL.
// After a Down, refused or not, only plain SQL runs until the next Up.

import (
	"slices"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

// delmigVersion is the version of the deletion steps migration.
func delmigVersion(t *testing.T) int64 {
	t.Helper()
	return hydrMigrationVersion(t, "_phase4_deletion.sql")
}

// delmigDown rolls back the deletion steps migration only.
func delmigDown(t *testing.T, s *db.Store) error {
	t.Helper()
	_, err := phase1Provider(t, s).DownTo(t.Context(), delmigVersion(t)-1)
	return err
}

// delmigClearMemorySteps drops the deletion steps of kind memory. The memory
// step's migration (00039) refuses its own Down while one exists, which would
// stop a rollback to this migration first (TestMemLifeMigration
// proves that refusal); the other steps stay for this migration's Down.
func delmigClearMemorySteps(t *testing.T, s *db.Store) {
	t.Helper()
	if _, err := s.Pool().Exec(t.Context(), `DELETE FROM deletion_steps WHERE step = 'memory'`); err != nil {
		t.Fatalf("clear memory steps before rollback: %v", err)
	}
}

// delmigSchemaObjects counts what the migration adds, in plain SQL.
func delmigSchemaObjects(t *testing.T, s *db.Store) int64 {
	t.Helper()
	return count(t, s, `
		SELECT (SELECT count(*) FROM information_schema.tables WHERE table_schema = current_schema()
		          AND table_name IN ('deletion_steps', 'sandbox_placements'))
		     + (SELECT count(*) FROM information_schema.columns WHERE table_schema = current_schema()
		          AND (table_name, column_name) IN (('nodes', 'forgotten_at'), ('nodes', 'linked_at'),
		              ('deletion_operations', 'released_at'), ('sandboxes', 'placements_complete')))
		     + (SELECT count(*) FROM pg_proc WHERE pronamespace = current_schema()::regnamespace
		          AND proname IN ('bbraft_sandbox_placement', 'bbraft_eviction_placement'))`)
}

func TestDeletionMigrationUpDownUp(t *testing.T) {
	s := dbtestOpen(t)
	node(t, s, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 40})
	own := owner(t, s)
	sbx := create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox
	if n := delmigSchemaObjects(t, s); n != 8 {
		t.Fatalf("%d schema objects before the down, want 8", n)
	}
	if err := delmigDown(t, s); err != nil {
		t.Fatalf("down: %v", err)
	}
	if version := phase1SchemaVersion(t, s); version != delmigVersion(t)-1 {
		t.Fatalf("schema version after down: %d", version)
	}
	if n := delmigSchemaObjects(t, s); n != 0 {
		t.Fatalf("%d schema objects survived the down", n)
	}
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("up again: %v", err)
	}
	// The sandbox from before is backfilled and marked incomplete; a new one
	// is complete.
	if n := count(t, s, `SELECT count(*) FROM sandbox_placements WHERE sandbox_id = $1 AND node_id = 'node-a'`, sbx.ID); n != 1 {
		t.Fatal("the existing sandbox was not backfilled")
	}
	if n := count(t, s, `SELECT count(*) FROM sandboxes WHERE id = $1 AND NOT placements_complete`, sbx.ID); n != 1 {
		t.Fatal("an existing sandbox is marked complete")
	}
	fresh := create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox
	if n := count(t, s, `SELECT count(*) FROM sandboxes WHERE id = $1 AND placements_complete`, fresh.ID); n != 1 {
		t.Fatal("a new sandbox is not complete")
	}
	finishDeletion(t, s, own, acceptDelete(t, s, own, fresh.ID).ID)
}

// TestDeletionMigrationDownRefusals: the Down refuses while a step exists (an
// open one or the evidence of a finished one) or a node is forgotten, and
// leaves the schema as it was.
func TestDeletionMigrationDownRefusals(t *testing.T) {
	for _, tc := range []struct {
		name, message string
		apply         func(t *testing.T, s *db.Store)
	}{
		{"open step", "deletion steps exist", func(t *testing.T, s *db.Store) {
			own := owner(t, s)
			acceptDelete(t, s, own, create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox.ID)
		}},
		{"evidence", "deletion steps exist", func(t *testing.T, s *db.Store) {
			own := owner(t, s)
			finishDeletion(t, s, own, acceptDelete(t, s, own, create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox.ID).ID)
		}},
		{"forgotten node", "a node is forgotten", func(t *testing.T, s *db.Store) {
			node(t, s, "node-gone", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 40})
			if _, err := s.Pool().Exec(t.Context(), `UPDATE nodes SET forgotten_at = now() WHERE id = 'node-gone'`); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := dbtestOpen(t)
			node(t, s, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 40})
			tc.apply(t, s)
			delmigClearMemorySteps(t, s)
			steps := count(t, s, `SELECT count(*) FROM deletion_steps`)
			err := delmigDown(t, s)
			if err == nil || !strings.Contains(err.Error(), tc.message) {
				t.Fatalf("rollback: %v, want it to say %q", err, tc.message)
			}
			if version := phase1SchemaVersion(t, s); version != delmigVersion(t) {
				t.Fatalf("schema version after a refused rollback: %d", version)
			}
			if delmigSchemaObjects(t, s) != 8 || count(t, s, `SELECT count(*) FROM deletion_steps`) != steps {
				t.Fatal("the refused rollback changed the schema or the rows")
			}
			if err := s.Migrate(t.Context()); err != nil {
				t.Fatalf("up after a refused down: %v", err)
			}
		})
	}
}

// delmigPendingDeletion00023 adds to a database at version 23 (populate00023)
// a deleted sandbox on node-b whose deletion was accepted and not finished:
// what an install upgrades with while a deletion runs. Its rows are plain SQL
// and stay out of fx.sandboxes, so the other upgrade tests see the fixture as
// it was (a step would hold their rollbacks below this migration).
func delmigPendingDeletion00023(t *testing.T, s *db.Store, fx *populated) (sandboxID, opID string) {
	t.Helper()
	sandboxID, opID = ids.Sandbox(), "bdop_"+populateHex(32)
	if _, err := s.Pool().Exec(t.Context(), `
		INSERT INTO sandboxes (id, owner_id, state, name, node_id, deleted_at)
		VALUES ($1, $2, 'ready', 'fx deleting', 'node-b', now() - interval '1 minute')`, sandboxID, fx.ownerA); err != nil {
		t.Fatalf("pending deletion sandbox: %v", err)
	}
	if _, err := s.Pool().Exec(t.Context(), `
		INSERT INTO deletion_operations (id, owner_id, kind, target_id, reason, status, stage)
		VALUES ($1, $2, 'sandbox', $3, 'explicit', 'processing', 'removing')`, opID, fx.ownerA, sandboxID); err != nil {
		t.Fatalf("pending deletion operation: %v", err)
	}
	return sandboxID, opID
}

// TestDeletionMigrationUpgradePopulated upgrades a database that holds what a
// server at version 23 holds, plus a deletion under way: nothing is lost,
// placements are backfilled from every source, the open deletion asks every
// node, and the finished one gets no steps.
func TestDeletionMigrationUpgradePopulated(t *testing.T) {
	s := dbtestOpen(t)
	fx := populate00023(t, s)
	deleting, opID := delmigPendingDeletion00023(t, s, fx)
	before := populatedCounts(t, s)
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("upgrade: %v", err)
	}
	after := populatedCounts(t, s)
	for _, table := range populatedTables {
		if before[table] != after[table] {
			t.Errorf("%s: %d rows before, %d after", table, before[table], after[table])
		}
	}
	for _, c := range []struct{ sandbox, node string }{
		{fx.sandboxes["running"], "node-a"},
		{fx.sandboxes["other"], "node-b"},
		{fx.sandboxes["deleted"], "node-a"},
		{deleting, "node-b"},
	} {
		if n := count(t, s, `SELECT count(*) FROM sandbox_placements WHERE sandbox_id = $1 AND node_id = $2`, c.sandbox, c.node); n != 1 {
			t.Errorf("no placement of %s on %s", c.sandbox, c.node)
		}
	}
	if n := count(t, s, `SELECT count(*) FROM sandboxes WHERE placements_complete`); n != 0 {
		t.Errorf("%d upgraded sandboxes are marked complete", n)
	}
	if n := count(t, s, `SELECT count(*) FROM deletion_steps WHERE operation_id = $1`, fx.deletionID); n != 0 {
		t.Errorf("the finished deletion got %d steps", n)
	}

	steps, err := s.DeletionSteps(t.Context(), fx.ownerA, opID)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, st := range steps {
		got = append(got, string(st.Kind)+":"+st.Target)
		if st.Done || st.ExpectedBy == nil {
			t.Errorf("backfilled step %+v", st)
		}
	}
	slices.Sort(got)
	if want := []string{"caches:", "node:node-a", "node:node-b", "output:", "records:", "snapshots:"}; !slices.Equal(got, want) { // snapshots, caches: 00033
		t.Fatalf("steps of the open deletion %v, want %v", got, want)
	}
	fx.verifyThroughStore(t, s)
}
