package db_test

// Migration 00024 (Phase 4 output): up/down/up, the refusals of its Down, and
// the upgrade of a populated database (the shared populate00023 fixture).

import (
	"errors"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// outputMigration is the version this migration has.
const outputMigration = 24

// outputDown rolls back migration 00024 only.
func outputDown(t *testing.T, s *db.Store) error {
	t.Helper()
	_, err := phase1Provider(t, s).DownTo(t.Context(), outputMigration-1)
	return err
}

// outputColumn reports whether a column exists in the test's schema.
func outputColumn(t *testing.T, s *db.Store, table, column string) bool {
	t.Helper()
	return count(t, s, `SELECT count(*) FROM information_schema.columns
		WHERE table_schema = current_schema() AND table_name = $1 AND column_name = $2`, table, column) == 1
}

// TestOutputMigrationUpDownUp rolls 00024 back and forward over a populated
// database: detached records survive both ways, the new structures go and
// come, and the Phase 1 mode check is back while it is down.
func TestOutputMigrationUpDownUp(t *testing.T) {
	s := outputOpen(t)
	own := owner(t, s)
	sandboxID := commandSandboxFor(t, s, own)
	det, err := s.AllocateCommand(t.Context(), own, db.AllocateCommandParams{SandboxID: sandboxID, Command: "sleep 5", Captured: true})
	if err != nil {
		t.Fatal(err)
	}
	// State only the new schema holds, none of it a reason to refuse.
	genExec(t, s, `INSERT INTO output_usage (owner_id, hour, encoded_bytes) VALUES ($1, date_trunc('hour', now()), 10)`, own)
	genExec(t, s, `INSERT INTO output_spool (owner_id, encoded_bytes) VALUES ($1, 0)`, own)
	node(t, s, "node-lease", db.Resources{VCPUs: 1, MemoryMiB: 512, DiskGiB: 10})
	if _, err := s.AcquireCollector(t.Context(), "node-lease", "logs", 30*time.Second); err != nil {
		t.Fatal(err)
	}

	if err := outputDown(t, s); err != nil {
		t.Fatalf("down: %v", err)
	}
	for _, table := range []string{"command_output_segments", "output_usage", "output_spool", "node_collectors"} {
		if n := count(t, s, `SELECT count(*) FROM information_schema.tables
			WHERE table_schema = current_schema() AND table_name = $1`, table); n != 0 {
			t.Fatalf("table %s survived the down migration", table)
		}
	}
	for _, c := range [][2]string{
		{"command_records", "captured"}, {"command_records", "node_status"}, {"command_records", "stored_stdout"},
		{"command_records", "stored_stderr"}, {"command_records", "output_complete_at"}, {"command_records", "node_id"},
		{"sandboxes", "monitoring"}, {"nodes", "command_output_since"}, {"nodes", "command_output_until"},
	} {
		if outputColumn(t, s, c[0], c[1]) {
			t.Fatalf("column %s.%s survived the down migration", c[0], c[1])
		}
	}
	if n := count(t, s, `SELECT count(*) FROM command_records WHERE id = $1 AND process_id = $2`, det.CommandID, det.ProcessID); n != 1 {
		t.Fatal("the detached record was lost by the down migration")
	}
	// Phase 1's constraints are back: no other mode, process id required.
	for name, mode := range map[string]string{"sync": "sync", "process": "process"} {
		_, err := s.Pool().Exec(t.Context(), `
			INSERT INTO command_records (id, owner_id, sandbox_id, process_id, mode, command, status)
			VALUES ('cmd_zzzzzzzzzzzz', $1, $2, 99, $3, 'x', 'starting')`, own, sandboxID, mode)
		if err == nil {
			t.Fatalf("mode %s was accepted after the down migration (%s)", mode, name)
		}
	}
	if _, err := s.Pool().Exec(t.Context(), `
		INSERT INTO command_records (id, owner_id, sandbox_id, process_id, mode, command, status)
		VALUES ('cmd_zzzzzzzzzzzz', $1, $2, NULL, 'detached', 'x', 'starting')`, own, sandboxID); err == nil {
		t.Fatal("a record without a process id was accepted after the down migration")
	}

	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("up again: %v", err)
	}
	got, err := s.CommandRecord(t.Context(), own, sandboxID, det.ProcessID)
	if err != nil || got.CommandID != det.CommandID || got.Captured || got.NodeStatus != "" || got.StoredStdout != 0 || got.NodeID != "" {
		t.Fatalf("detached record after up: %+v %v", got, err)
	}
	if n := count(t, s, `SELECT count(*) FROM sandboxes WHERE monitoring`); n != 1 {
		t.Fatalf("monitoring after up: %d sandboxes, want the existing one on", n)
	}
	// The new schema works again.
	c := outputStart(t, s, own, sandboxID, true)
	c.data(db.StreamStdout, 3)
}

// TestOutputMigrationDownRefusals: the Down refuses, with its reason, while
// rows exist that the Phase 1 schema cannot hold, and leaves everything.
func TestOutputMigrationDownRefusals(t *testing.T) {
	cases := []struct {
		name    string
		message string
		apply   func(t *testing.T, s *db.Store)
	}{
		{"sync record", "command records of other modes exist", func(t *testing.T, s *db.Store) {
			own := owner(t, s)
			outputStart(t, s, own, commandSandboxFor(t, s, own), false)
		}},
		{"process record", "command records of other modes exist", func(t *testing.T, s *db.Store) {
			own := owner(t, s)
			if _, err := s.StartCommand(t.Context(), own, db.StartCommandParams{
				SandboxID: commandSandboxFor(t, s, own), Mode: db.CommandModeProcess, Command: "setup",
			}); err != nil {
				t.Fatal(err)
			}
		}},
		{"stored output", "stored command output exists", func(t *testing.T, s *db.Store) {
			own := owner(t, s)
			sandboxID := commandSandboxFor(t, s, own)
			det, err := s.AllocateCommand(t.Context(), own, db.AllocateCommandParams{SandboxID: sandboxID, Command: "x", Captured: true})
			if err != nil {
				t.Fatal(err)
			}
			c := &outputCmd{t: t, ctx: outputBound(t, outputTestBound), s: s, own: own, sandbox: sandboxID, id: det.CommandID}
			c.gap(db.StreamStdout, 5, db.GapLost)
		}},
		{"monitoring off", "a sandbox has monitoring off", func(t *testing.T, s *db.Store) {
			own := owner(t, s)
			sandboxID := commandSandboxFor(t, s, own)
			genExec(t, s, `UPDATE sandboxes SET monitoring = false WHERE id = $1`, sandboxID)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := outputOpen(t)
			tc.apply(t, s)
			rows := count(t, s, `SELECT count(*) FROM command_records`)
			err := outputDown(t, s)
			if err == nil {
				t.Fatalf("rollback with %s was allowed", tc.name)
			}
			if !strings.Contains(err.Error(), tc.message) {
				t.Fatalf("rollback error %q does not contain %q", err, tc.message)
			}
			if version := phase1SchemaVersion(t, s); version < outputMigration {
				t.Fatalf("schema version after a refused rollback: %d", version)
			}
			if got := count(t, s, `SELECT count(*) FROM command_records`); got != rows {
				t.Fatalf("records after a refused rollback: %d, want %d", got, rows)
			}
			if !outputColumn(t, s, "command_records", "captured") {
				t.Fatal("the refused rollback changed the schema")
			}
		})
	}
}

// TestOutputMigrationUpgradePopulated upgrades a database that holds what a
// server at version 23 holds: every row is still there and reads through the
// Store, and the new code works on top of it.
func TestOutputMigrationUpgradePopulated(t *testing.T) {
	// Not outputOpen: the fixture registers node-a itself.
	s := dbtestOpen(t)
	fx := populate00023(t, s)
	before := populatedCounts(t, s)

	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("upgrade: %v", err)
	}
	if after := populatedCounts(t, s); !maps.Equal(before, after) {
		t.Fatalf("row counts changed by the upgrade:\nbefore %v\nafter  %v", before, after)
	}
	fx.verifyThroughStore(t, s)
	if n := count(t, s, `SELECT count(*) FROM nodes
		WHERE (command_output_until IS NULL) <> ('command_output' = ANY (features))`); n != 0 {
		t.Fatalf("%d upgraded nodes have a wrong command_output_until", n)
	}

	// New columns got their defaults on old rows.
	if n := count(t, s, `SELECT count(*) FROM sandboxes WHERE NOT monitoring`); n != 0 {
		t.Fatalf("%d upgraded sandboxes have monitoring off", n)
	}
	if n := count(t, s, `SELECT count(*) FROM command_records WHERE captured OR node_status IS NOT NULL OR node_id IS NOT NULL
		OR stored_stdout <> 0 OR stored_stderr <> 0 OR output_complete_at IS NOT NULL`); n != 0 {
		t.Fatalf("%d upgraded command records claim captured output", n)
	}

	// The new code works on the upgraded data: process ids continue, a sync
	// command gets a record, an old open record can be finalized by its id.
	next, err := s.AllocateCommand(t.Context(), fx.ownerA, db.AllocateCommandParams{SandboxID: fx.sandboxes["running"], Command: "echo after"})
	if err != nil || next.ProcessID != uint32(len(fx.detached)+1) {
		t.Fatalf("next process id: %+v %v, want %d", next, err, len(fx.detached)+1)
	}
	if _, err := s.StartCommand(t.Context(), fx.ownerA, db.StartCommandParams{
		SandboxID: fx.sandboxes["running"], Mode: db.CommandModeSync, Command: "echo sync", Captured: true,
	}); err != nil {
		t.Fatalf("StartCommand after upgrade: %v", err)
	}
	open := fx.detached["running"]
	fin, err := s.FinalizeCommand(t.Context(), fx.ownerA, fx.sandboxes["running"], open.id, outputExited(0, 0, 0))
	if err != nil || fin.Status != db.CommandExited {
		t.Fatalf("finalize an upgraded record: %+v %v", fin, err)
	}
	// It is not captured, so no output is taken for it.
	if _, err := s.AppendSegment(t.Context(), db.AppendSegmentParams{
		SandboxID: fx.sandboxes["running"], CommandID: open.id, Stream: db.StreamStdout,
		Start: 0, End: 1, Kind: db.SegmentData, Inline: []byte("x"), Limits: outputUnlimited,
	}); !errors.Is(err, db.ErrOutputRefused) {
		t.Fatalf("append to an upgraded, uncaptured record: %v, want ErrOutputRefused", err)
	}

	// The sync record just written is something Phase 1 cannot hold: the Down
	// refuses, with the populated rows around it.
	if err := outputDown(t, s); err == nil || !strings.Contains(err.Error(), "command records of other modes exist") {
		t.Fatalf("down after upgrade and a sync command: %v", err)
	}
}
