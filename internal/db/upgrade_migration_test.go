package db_test

// Migration 00028 (the marker of an applying environment version): up/down/up,
// what its Down does with a set marker, and the upgrade of a populated database
// (the shared populate00023 fixture). They need BBRAFT_TEST_DATABASE_URL.

import (
	"maps"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// upgradeMigration is the version this migration has.
const upgradeMigration = 28

const upgradeMarkerColumn = `SELECT count(*) FROM information_schema.columns
	WHERE table_schema = current_schema() AND table_name = 'sandboxes' AND column_name = 'env_applying_version_id'`

func upgradeDown(t *testing.T, s *db.Store) error {
	t.Helper()
	_, err := phase1Provider(t, s).DownTo(t.Context(), upgradeMigration-1)
	return err
}

// TestUpgradeMigrationUpDownUp: the Down never refuses. For a row whose marker is
// set it raises the revision by one, so that a build without the marker sees a VM
// that is behind its row and applies the pin's set again; a row without a marker
// keeps its revision.
func TestUpgradeMigrationUpDownUp(t *testing.T) {
	s, own := genStore(t)
	envsSetVar(t, s, own, envsBase(t, s, own).ID, "A", "1")
	marked := create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox
	plain := create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox
	genExec(t, s, `UPDATE sandboxes SET environment_revision = 7 WHERE id IN ($1, $2)`, marked.ID, plain.ID)
	genExec(t, s, `UPDATE sandboxes SET env_applying_version_id = $2 WHERE id = $1`, marked.ID, uuid.NewV7())
	if n := count(t, s, upgradeMarkerColumn); n != 1 {
		t.Fatalf("the marker column is missing after the up migration (%d)", n)
	}

	if err := upgradeDown(t, s); err != nil {
		t.Fatalf("down with a marker set: %v", err)
	}
	if version := phase1SchemaVersion(t, s); version != upgradeMigration-1 {
		t.Fatalf("schema version after down: %d", version)
	}
	if n := count(t, s, upgradeMarkerColumn); n != 0 {
		t.Fatal("the marker column survived the down migration")
	}
	revision := func(id string) int64 {
		return count(t, s, `SELECT environment_revision FROM sandboxes WHERE id = $1`, id)
	}
	if got := revision(marked.ID); got != 8 {
		t.Errorf("revision of the marked row after down: %d, want 8", got)
	}
	if got := revision(plain.ID); got != 7 {
		t.Errorf("revision of the plain row after down: %d, want 7", got)
	}

	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("up again: %v", err)
	}
	if n := count(t, s, `SELECT count(*) FROM sandboxes WHERE env_applying_version_id IS NOT NULL`); n != 0 {
		t.Fatalf("%d rows have a marker after up again", n)
	}
	if got := revision(marked.ID); got != 8 {
		t.Errorf("revision after up again: %d, want 8", got)
	}
	got, err := s.Sandbox(t.Context(), own, marked.ID)
	if err != nil || got.EnvApplyingVersionID != nil {
		t.Fatalf("read back: %v, marker %v", err, got.EnvApplyingVersionID)
	}
}

// TestUpgradeMigrationUpgradePopulated upgrades a database that holds what a
// server at version 23 holds: nothing is lost, no row has a marker, and the down
// migration and the next up keep every row.
func TestUpgradeMigrationUpgradePopulated(t *testing.T) {
	s := dbtestOpen(t)
	fx := populate00023(t, s)
	before := populatedCounts(t, s)
	genExec(t, s, `UPDATE sandboxes SET from_share_id = NULL`)
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("upgrade: %v", err)
	}
	if version := phase1SchemaVersion(t, s); version < upgradeMigration {
		t.Fatalf("schema version %d after the upgrade", version)
	}
	if after := populatedCounts(t, s); !maps.Equal(before, after) {
		t.Fatalf("row counts changed by the upgrade:\nbefore %v\nafter  %v", before, after)
	}
	if n := count(t, s, `SELECT count(*) FROM sandboxes WHERE env_applying_version_id IS NOT NULL`); n != 0 {
		t.Fatalf("%d upgraded sandboxes have a marker", n)
	}
	fx.verifyThroughStore(t, s)
	if err := upgradeDown(t, s); err != nil {
		t.Fatalf("down: %v", err)
	}
	if after := populatedCounts(t, s); !maps.Equal(before, after) {
		t.Fatalf("row counts changed by the down migration:\nbefore %v\nafter  %v", before, after)
	}
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("up again: %v", err)
	}
}
