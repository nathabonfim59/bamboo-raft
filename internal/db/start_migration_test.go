package db_test

// Migration 00026 (the start pipeline): up/down/up, the refusals of its Down and
// the upgrade of a populated database. They need BBRAFT_TEST_DATABASE_URL.

import (
	"maps"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// startMigration is the version this migration has.
const startMigration = 26

// startDown rolls back migration 00026 only.
func startDown(t *testing.T, s *db.Store) error {
	t.Helper()
	_, err := phase1Provider(t, s).DownTo(t.Context(), startMigration-1)
	return err
}

func TestStartMigrationUpDownUp(t *testing.T) {
	s, own := genStore(t)
	// A sandbox pinned to an untouched base, as every plain create makes, does
	// not hold the Down back.
	sbx := create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox
	if err := startDown(t, s); err != nil {
		t.Fatalf("down: %v", err)
	}
	if version := phase1SchemaVersion(t, s); version != startMigration-1 {
		t.Fatalf("schema version after down: %d", version)
	}
	if environmentsTable(t, s, "sandbox_setup") {
		t.Fatal("sandbox_setup survived the down migration")
	}
	if n := count(t, s, `SELECT count(*) FROM information_schema.columns WHERE table_schema = current_schema()
		AND column_name IN ('no_env', 'environment_revision', 'env_delivery', 'disk_env_versions', 'disk_foreign')`); n != 0 {
		t.Fatalf("%d columns survived the down migration", n)
	}
	if n := count(t, s, `SELECT count(*) FROM pg_proc WHERE proname = 'sandboxes_environment_one_way'
		AND pronamespace = current_schema()::regnamespace`); n != 0 {
		t.Fatal("the trigger function survived the down migration")
	}
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("up again: %v", err)
	}
	got, err := s.Sandbox(t.Context(), own, sbx.ID)
	if err != nil {
		t.Fatal(err)
	}
	startPinned(t, got, uuid.Nil(), false)
	if got.Disk.Versions != nil || got.EnvDelivery != db.EnvDeliveryVM {
		t.Fatalf("an old row has record %+v delivery %s", got.Disk, got.EnvDelivery)
	}
	genExec(t, s, `UPDATE sandboxes SET no_env = true WHERE id = $1`, sbx.ID)
	if _, err := s.Pool().Exec(t.Context(), `UPDATE sandboxes SET no_env = false WHERE id = $1`, sbx.ID); err == nil {
		t.Fatal("the one-way trigger is gone after up")
	}
}

// TestStartMigrationDownRefusals: the Down refuses, with its reason, while
// something exists that the previous build would lose or treat wrongly.
func TestStartMigrationDownRefusals(t *testing.T) {
	cases := []struct {
		name, message string
		apply         func(t *testing.T, s *db.Store, own uuid.UUID)
	}{
		{"noEnv sandbox", "noEnv sandboxes or snapshots exist", func(t *testing.T, s *db.Store, own uuid.UUID) {
			create(t, s, db.CreateSandboxParams{Owner: own, Environment: db.EnvironmentChoice{NoEnv: true}})
		}},
		{"noEnv generation", "noEnv sandboxes or snapshots exist", func(t *testing.T, s *db.Store, own uuid.UUID) {
			gen := genComplete(t, s, own, genSandbox(t, s, own, "").ID, time.Now())
			genExec(t, s, `UPDATE snapshots SET no_env = true, environment_version_id = NULL WHERE id = $1`, gen.ID)
		}},
		{"pinned to an environment", "sandboxes are pinned to an environment", func(t *testing.T, s *db.Store, own uuid.UUID) {
			envsSetVar(t, s, own, envsBase(t, s, own).ID, "A", "1")
			create(t, s, db.CreateSandboxParams{Owner: own})
		}},
		{"unscrubbed copy", "an unscrubbed copy of another account", func(t *testing.T, s *db.Store, own uuid.UUID) {
			sbx := create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox
			genExec(t, s, `UPDATE sandboxes SET disk_foreign = true WHERE id = $1`, sbx.ID)
		}},
		{"setup script", "files or setup scripts are waiting", func(t *testing.T, s *db.Store, own uuid.UUID) {
			create(t, s, db.CreateSandboxParams{Owner: own, Setup: db.SetupInput{Script: "true"}})
		}},
		{"files", "files or setup scripts are waiting", func(t *testing.T, s *db.Store, own uuid.UUID) {
			create(t, s, db.CreateSandboxParams{Owner: own, Setup: db.SetupInput{Files: []db.SetupFile{{Path: "/tmp/a"}}}})
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, own := genStore(t)
			tc.apply(t, s, own)
			sandboxes := count(t, s, `SELECT count(*) FROM sandboxes`)
			err := startDown(t, s)
			if err == nil || !strings.Contains(err.Error(), tc.message) {
				t.Fatalf("rollback: %v, want it to say %q", err, tc.message)
			}
			if version := phase1SchemaVersion(t, s); version < startMigration {
				t.Fatalf("schema version after a refused rollback: %d", version)
			}
			if !environmentsTable(t, s, "sandbox_setup") || count(t, s, `SELECT count(*) FROM sandboxes WHERE disk_foreign IS NOT NULL`) != sandboxes {
				t.Fatal("the refused rollback changed the schema or the rows")
			}
		})
	}
}

// TestStartMigrationUpgradePopulated upgrades a database that holds what a
// server at version 23 holds: nothing is lost, nobody is pinned or noEnv, and no
// disk of the same account is marked for a scrub.
func TestStartMigrationUpgradePopulated(t *testing.T) {
	s := dbtestOpen(t)
	fx := populate00023(t, s)
	before := populatedCounts(t, s)
	genExec(t, s, `UPDATE sandboxes SET from_share_id = NULL`)
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("upgrade: %v", err)
	}
	if after := populatedCounts(t, s); !maps.Equal(before, after) {
		t.Fatalf("row counts changed by the upgrade:\nbefore %v\nafter  %v", before, after)
	}
	if n := count(t, s, `SELECT count(*) FROM sandboxes WHERE no_env OR disk_foreign OR environment_version_id IS NOT NULL
		OR disk_env_versions IS NOT NULL OR environment_revision <> 0 OR env_delivery <> 'vm'`); n != 0 {
		t.Fatalf("%d upgraded sandboxes are not plain", n)
	}
	if n := count(t, s, `SELECT count(*) FROM snapshots WHERE no_env IS NOT NULL OR disk_env_versions IS NOT NULL`); n != 0 {
		t.Fatalf("%d upgraded generations claim to know their environment", n)
	}
	fx.verifyThroughStore(t, s)
	if err := startDown(t, s); err != nil {
		t.Fatalf("down: %v", err)
	}
	if after := populatedCounts(t, s); !maps.Equal(before, after) {
		t.Fatalf("row counts changed by the down migration:\nbefore %v\nafter  %v", before, after)
	}
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("up again: %v", err)
	}
}

// TestStartMigrationMarksUnbootedCopies: a copy of another account's disk that
// the previous build admitted and that has not booted is scrubbed, also when its
// share is gone. One that is in use is not, nor is a copy of the account's own.
func TestStartMigrationMarksUnbootedCopies(t *testing.T) {
	s, sharer := genStore(t)
	other := owner(t, s)
	_, snap, _ := shareGenerationSnapshot(t, s, sharer)
	const gone = `DELETE FROM snapshot_shares WHERE id = $1`
	const revoked = `UPDATE snapshot_shares SET status = 'revoked', revoked_at = now() WHERE id = $1`
	cases := []struct {
		name    string
		own     uuid.UUID
		noShare bool
		// change is run on the row, and share on the share's.
		change, share string
		want          bool
		id            string
	}{
		{name: "another account's share", own: other, want: true},
		{name: "another account's share, revoked", own: other, share: revoked, want: true},
		{name: "another account's share, deleted", own: other, share: gone, want: true},
		{name: "its own share", own: sharer},
		{name: "its own share, revoked", own: sharer, share: revoked},
		{name: "its own share, deleted", own: sharer, share: gone, want: true},
		{name: "ready", own: other, change: `UPDATE sandboxes SET state = 'ready' WHERE id = $1`},
		{name: "a later start", own: other, change: `UPDATE sandboxes SET lifecycle_generation = 1 WHERE id = $1`},
		{name: "no share", own: other, noShare: true},
	}
	for i := range cases {
		tc := &cases[i]
		genExec(t, s, `UPDATE nodes SET reserved_vcpus = 0, reserved_memory_mib = 0, reserved_disk_gib = 0`)
		tc.id = create(t, s, db.CreateSandboxParams{Owner: tc.own}).Sandbox.ID
		if tc.change != "" {
			genExec(t, s, tc.change, tc.id)
		}
		if tc.noShare {
			continue
		}
		share, _, err := s.CreateSnapshotShare(t.Context(), sharer, snap.Name)
		if err != nil {
			t.Fatal(err)
		}
		genExec(t, s, `UPDATE sandboxes SET from_share_id = $2 WHERE id = $1`, tc.id, share.ID)
		if tc.share != "" {
			genExec(t, s, tc.share, share.ID)
		}
	}
	if err := startDown(t, s); err != nil {
		t.Fatal(err)
	}
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, tc := range cases {
		sbx, err := s.Sandbox(t.Context(), tc.own, tc.id)
		if err != nil {
			t.Fatal(err)
		}
		if sbx.Disk.Foreign != tc.want {
			t.Errorf("%s: foreign %v, want %v", tc.name, sbx.Disk.Foreign, tc.want)
		}
	}
}
