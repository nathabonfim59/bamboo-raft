package db_test

// Real-Postgres tests of the sandbox machine id (migration 00036): every way a
// sandbox row is made stores a valid, distinct id, the column's CHECK, the
// migration's up/down/up and the upgrade of a populated database. Gated by
// BBRAFT_TEST_DATABASE_URL through dbtest.Open. Helpers carry the machineID
// prefix.

import (
	"regexp"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

// machineIDMigration is the version of this migration.
const machineIDMigration = 36

var machineIDHex = regexp.MustCompile(`^[0-9a-f]{32}$`)

const machineIDColumn = `SELECT count(*) FROM information_schema.columns
	WHERE table_schema = current_schema() AND table_name = 'sandboxes' AND column_name = 'machine_id'`

// machineIDRead reads the id of a sandbox through the Store and straight from
// the row: they must agree.
func machineIDRead(t *testing.T, s *db.Store, own uuid.UUID, id string) string {
	t.Helper()
	sbx, err := s.Sandbox(t.Context(), own, id)
	if err != nil {
		t.Fatalf("read %s: %v", id, err)
	}
	var raw *string
	if err := s.Pool().QueryRow(t.Context(), `SELECT machine_id FROM sandboxes WHERE id = $1`, id).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	if raw == nil || *raw != sbx.MachineID {
		t.Fatalf("%s: row has %v, Store reads %q", id, raw, sbx.MachineID)
	}
	if !machineIDHex.MatchString(sbx.MachineID) {
		t.Fatalf("%s: machine id %q is not 32 lowercase hex", id, sbx.MachineID)
	}
	return sbx.MachineID
}

// TestMachineIDAtCreate: a create stores a valid id; every member of a batch
// gets its own.
func TestMachineIDAtCreate(t *testing.T) {
	s, own := genStore(t)
	one := create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox
	if one.MachineID == "" || machineIDRead(t, s, own, one.ID) != one.MachineID {
		t.Fatalf("create returned %q", one.MachineID)
	}

	batch := make([]db.CreateSandboxParams, 3)
	for i := range batch {
		batch[i] = db.CreateSandboxParams{
			ID: ids.Sandbox(), Owner: own, NodeID: "node-a",
			Reserve: db.Resources{VCPUs: 1, MemoryMiB: 1024, DiskGiB: 10},
		}
	}
	res, err := s.CreateSandboxes(t.Context(), batch)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{one.MachineID: true}
	for _, r := range res {
		got := machineIDRead(t, s, own, r.Sandbox.ID)
		if seen[got] {
			t.Fatalf("machine id %q is shared", got)
		}
		seen[got] = true
	}
}

// TestMachineIDOfCopies: a fork, a fork from a snapshot, a create from a saved
// snapshot (by name and by generation) and from a share code each get a new id,
// never the source's.
func TestMachineIDOfCopies(t *testing.T) {
	for _, c := range commandCopies {
		t.Run(c.name, func(t *testing.T) {
			s, own := genStore(t)
			sourceID := c.prepare(t, s, own)
			copyOwner, copyID := c.copy(t, s, own, sourceID)
			source := machineIDRead(t, s, own, sourceID)
			got := machineIDRead(t, s, copyOwner, copyID)
			if got == source {
				t.Fatalf("the copy has the source's machine id %q", got)
			}
		})
	}
}

// TestMachineIDCheck: the column refuses all zeros, upper case, a wrong length
// and non-hex, and takes NULL.
func TestMachineIDCheck(t *testing.T) {
	s, own := genStore(t)
	sbx := create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox
	for _, tc := range []struct {
		name string
		id   any
		ok   bool
	}{
		{"valid", "0123456789abcdef0123456789abcdef", true},
		{"null", nil, true},
		{"all zeros", "00000000000000000000000000000000", false},
		{"upper case", "0123456789ABCDEF0123456789ABCDEF", false},
		{"short", "0123456789abcdef", false},
		{"long", "0123456789abcdef0123456789abcdef0", false},
		{"not hex", "g123456789abcdef0123456789abcdef", false},
		{"dashes", "01234567-89ab-cdef-0123-456789abcdef", false},
	} {
		_, err := s.Pool().Exec(t.Context(), `UPDATE sandboxes SET machine_id = $2 WHERE id = $1`, sbx.ID, tc.id)
		if (err == nil) != tc.ok {
			t.Errorf("%s: update err = %v, want ok = %v", tc.name, err, tc.ok)
		}
	}
}

// TestMachineIDMigrationUpDownUp: Down drops the column, the next Up adds it
// back and rows made meanwhile stay NULL (a sandbox without an id reads as "").
func TestMachineIDMigrationUpDownUp(t *testing.T) {
	s, own := genStore(t)
	if n := count(t, s, machineIDColumn); n != 1 {
		t.Fatalf("the column is missing after up (%d)", n)
	}
	if _, err := phase1Provider(t, s).DownTo(t.Context(), machineIDMigration-1); err != nil {
		t.Fatalf("down: %v", err)
	}
	if n := count(t, s, machineIDColumn); n != 0 {
		t.Fatal("the column survived the down migration")
	}
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("up again: %v", err)
	}
	if n := count(t, s, machineIDColumn); n != 1 {
		t.Fatal("the column is missing after up again")
	}
	sbx := create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox
	if machineIDRead(t, s, own, sbx.ID) == "" {
		t.Fatal("a new sandbox has no machine id")
	}
}

// TestMachineIDUpgradePopulated upgrades the populated fixture: every old row
// is NULL and reads as "", nothing is lost, and the fixture reads back through
// the Store.
func TestMachineIDUpgradePopulated(t *testing.T) {
	s := dbtestOpen(t)
	fx := populate00023(t, s)
	before := populatedCounts(t, s)
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("upgrade: %v", err)
	}
	if version := phase1SchemaVersion(t, s); version < machineIDMigration {
		t.Fatalf("schema version %d after the upgrade", version)
	}
	if n := count(t, s, `SELECT count(*) FROM sandboxes WHERE machine_id IS NOT NULL`); n != 0 {
		t.Fatalf("%d upgraded sandboxes have a machine id", n)
	}
	after := populatedCounts(t, s)
	for table, n := range before {
		if after[table] != n {
			t.Errorf("%s: %d rows before the upgrade, %d after", table, n, after[table])
		}
	}
	fx.verifyThroughStore(t, s)
	for state, id := range fx.sandboxes {
		owner := fx.ownerA
		if state == "other" {
			owner = fx.ownerB
		}
		if state == "deleted" {
			continue
		}
		sbx, err := s.Sandbox(t.Context(), owner, id)
		if err != nil || sbx.MachineID != "" {
			t.Errorf("%s: machine id %q, err %v; want empty", state, sbx.MachineID, err)
		}
	}
}
