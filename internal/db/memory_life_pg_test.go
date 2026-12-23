package db_test

// Memory life cycle (Phase 5 B9) on real PostgreSQL, gated by
// BBRAFT_TEST_DATABASE_URL through dbtest.Open: the memory deletion step and
// migration 00039, the sweep's view of suspended commands, and the commands
// the memory read lists. Helpers carry the memLife prefix.

import (
	"errors"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/cmdlog"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// memLifeSuspended gives a ready sandbox one open detached command (48 h old)
// and a kept memory snapshot made by a suspend, with a stop event 30 h in the past. It returns
// the sandbox, the command and the memory id.
func memLifeSuspended(t *testing.T, s *db.Store, own uuid.UUID) (sandboxID, commandID, memoryID string) {
	t.Helper()
	sandboxID = commandSandboxFor(t, s, own)
	commandID = sweepCommand(t, s, own, sandboxID, db.CommandModeDetached, false, 48*time.Hour)
	if _, _, _, _, err := s.AcceptSandboxSuspend(t.Context(), own, sandboxID, false,
		db.MemorySettings{Enabled: true, Expiry: 100 * time.Hour}); err != nil {
		t.Fatalf("suspend: %v", err)
	}
	row, ok, err := s.MemoryOf(t.Context(), own, sandboxID)
	if err != nil || !ok {
		t.Fatalf("no row after the suspend (%v)", err)
	}
	if err := s.MarkMemoryKept(t.Context(), row.MemoryID, 4096, time.Now()); err != nil {
		t.Fatal(err)
	}
	// The suspend was accepted 31 h ago and the VM left 30 h ago.
	genExec(t, s, `UPDATE memory_snapshots SET created_at = now() - interval '31 hours' WHERE memory_id = $1`, row.MemoryID)
	sweepStateEvent(t, s, own, sandboxID, "archiving", 30*time.Hour)
	return sandboxID, commandID, row.MemoryID
}

// memLifeVerdict is the sweep's verdict for a command at now.
func memLifeVerdict(c db.SweepCommand, now time.Time) bool {
	lose, _ := cmdlog.SweepVerdict(c, cmdlog.SweepParams{Now: now, Margin: 5 * time.Minute})
	return lose
}

// TestMemLifeSweepSuspended: a command of a sandbox with a snapshot row is
// listed as suspended and never lost, however long the VM has been gone; after
// the row is erased the margin counts from the erase, not from the stop.
func TestMemLifeSweepSuspended(t *testing.T) {
	s := dbtestOpen(t)
	memSRNode(t, s, true)
	own := owner(t, s)
	sandboxID, commandID, _ := memLifeSuspended(t, s, own)

	c := sweepOpen(t, s)[commandID]
	if !c.Suspended || c.GoneSince == nil || c.ErasedAt != nil {
		t.Fatalf("with the row: %+v", c)
	}
	if memLifeVerdict(c, time.Now().Add(1000*time.Hour)) {
		t.Fatal("a suspended command was lost")
	}

	if _, err := s.EraseSandboxMemory(t.Context(), own, sandboxID); err != nil {
		t.Fatal(err)
	}
	c = sweepOpen(t, s)[commandID]
	if c.Suspended || c.ErasedAt == nil || time.Since(*c.ErasedAt) > time.Minute {
		t.Fatalf("after the erase: %+v", c)
	}
	// The VM went away 30 h ago, long past the margin: before the erase it
	// would be lost at once. Now the margin counts from the erase.
	if memLifeVerdict(c, time.Now()) || memLifeVerdict(c, c.ErasedAt.Add(4*time.Minute)) {
		t.Fatal("lost before the margin after the erase")
	}
	if !memLifeVerdict(c, c.ErasedAt.Add(5*time.Minute)) {
		t.Fatal("not lost once the margin after the erase passed")
	}
}

// TestMemLifeSweepAfterMemoryResume: a resume that restored memory after the
// command started keeps it alive: the stop before the resume does not count,
// a stop after it does; a resume from disk does not reset anything.
func TestMemLifeSweepAfterMemoryResume(t *testing.T) {
	for _, tc := range []struct {
		name         string
		restoredFrom string
		stopAfter    bool
		wantGone     bool
	}{
		{"memory resume", db.MemoryRestoredMemory, false, false},
		{"memory resume, stopped again", db.MemoryRestoredMemory, true, true},
		{"disk resume", db.MemoryRestoredDisk, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := dbtestOpen(t)
			memSRNode(t, s, true)
			own := owner(t, s)
			sandboxID, commandID, memoryID := memLifeSuspended(t, s, own)
			if err := s.ConsumeMemory(t.Context(), own, sandboxID, memoryID, tc.restoredFrom, ""); err != nil {
				t.Fatal(err)
			}
			genExec(t, s, `UPDATE sandboxes SET state = 'ready' WHERE id = $1`, sandboxID)
			sweepStateEvent(t, s, own, sandboxID, "ready", 0)
			if tc.stopAfter {
				genExec(t, s, `UPDATE sandboxes SET state = 'archived', stopped_at = now() WHERE id = $1`, sandboxID)
				sweepStateEvent(t, s, own, sandboxID, "archived", -time.Minute) // after the resume
			}
			c := sweepOpen(t, s)[commandID]
			if c.Suspended {
				t.Fatal("the row is consumed, the command is not suspended")
			}
			if got := c.GoneSince != nil; got != tc.wantGone {
				t.Fatalf("GoneSince %v, want set=%v", c.GoneSince, tc.wantGone)
			}
			if tc.wantGone && tc.stopAfter && time.Since(*c.GoneSince) > time.Hour {
				t.Fatalf("GoneSince %v is the stop before the resume", c.GoneSince)
			}
		})
	}
}

// TestMemLifeSweepEarlierStop: a command killed by a plain stop, then the
// sandbox resumed from disk, suspended and resumed from memory is not alive
// again: its first move away from a VM was the plain stop, which is not the
// suspend whose memory was restored. It is lost after the margin; a command
// whose first move away was that suspend lives on.
func TestMemLifeSweepEarlierStop(t *testing.T) {
	for _, tc := range []struct {
		name      string
		plainStop bool
		wantLost  bool
	}{
		{"plain stop, disk resume, memory cycle", true, true},
		{"one memory cycle", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := dbtestOpen(t)
			memSRNode(t, s, true)
			own := owner(t, s)
			sandboxID, commandID, memoryID := memLifeSuspended(t, s, own) // command 48 h old, suspend 31 h ago
			if tc.plainStop {
				sweepStateEvent(t, s, own, sandboxID, "archiving", 40*time.Hour) // t1
			}
			if err := s.ConsumeMemory(t.Context(), own, sandboxID, memoryID, db.MemoryRestoredMemory, ""); err != nil {
				t.Fatal(err)
			}
			genExec(t, s, `UPDATE sandboxes SET state = 'ready' WHERE id = $1`, sandboxID)
			c := sweepOpen(t, s)[commandID]
			if got := c.GoneSince != nil; got != tc.wantLost {
				t.Fatalf("GoneSince %v, want set=%v", c.GoneSince, tc.wantLost)
			}
			if got := memLifeVerdict(c, time.Now()); got != tc.wantLost {
				t.Fatalf("lost = %v, want %v", got, tc.wantLost)
			}
			if tc.plainStop && time.Since(*c.GoneSince) < 39*time.Hour {
				t.Fatalf("GoneSince %v is not the plain stop", c.GoneSince)
			}
		})
	}
}

// TestMemLifeSuspendedCommandsView: the memory read lists the open commands
// while there is a row (their text, their start), not finished ones nor
// another sandbox's, and nothing after the erase.
func TestMemLifeSuspendedCommandsView(t *testing.T) {
	s := dbtestOpen(t)
	memSRNode(t, s, true)
	own := owner(t, s)
	sandboxID := commandSandboxFor(t, s, own)
	open := sweepCommand(t, s, own, sandboxID, db.CommandModeDetached, false, time.Hour)
	done := sweepCommand(t, s, own, sandboxID, db.CommandModeSync, false, 2*time.Hour)
	genExec(t, s, `UPDATE command_records SET status = 'exited', exit_code = 0, finished_at = now() WHERE id = $1`, done)
	other := commandSandboxFor(t, s, own)
	sweepCommand(t, s, own, other, db.CommandModeDetached, false, time.Hour)

	if v, err := s.SandboxMemory(t.Context(), own, sandboxID); err != nil || len(v.SuspendedCommands) != 0 {
		t.Fatalf("without a row: %+v (%v)", v.SuspendedCommands, err)
	}
	if _, _, _, _, err := s.AcceptSandboxSuspend(t.Context(), own, sandboxID, false,
		db.MemorySettings{Enabled: true, Expiry: time.Hour}); err != nil {
		t.Fatal(err)
	}
	v, err := s.SandboxMemory(t.Context(), own, sandboxID)
	if err != nil || len(v.SuspendedCommands) != 1 {
		t.Fatalf("with a row: %+v (%v)", v.SuspendedCommands, err)
	}
	if got := v.SuspendedCommands[0]; got.CommandID != open || got.Command != "sleep 1000" || got.StartedAt.IsZero() {
		t.Fatalf("listed %+v, want the open command %s", got, open)
	}
	v, err = s.EraseSandboxMemory(t.Context(), own, sandboxID)
	if err != nil || len(v.SuspendedCommands) != 0 {
		t.Fatalf("after the erase: %+v (%v)", v.SuspendedCommands, err)
	}
}

// TestMemLifeDeletionSteps: accepting a sandbox deletion writes the memory
// step, first in the list.
func TestMemLifeDeletionSteps(t *testing.T) {
	s := dbtestOpen(t)
	node(t, s, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 40})
	own := owner(t, s)
	op := acceptDelete(t, s, own, create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox.ID)
	steps, err := s.DeletionSteps(t.Context(), own, op.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(steps) < 2 || steps[0].Kind != db.StepMemory || steps[0].Done || steps[1].Kind != db.StepNode {
		t.Fatalf("steps %+v: want memory first, then node", steps)
	}
}

// TestMemLifeMigration: up, down, up; the down puts the old step CHECK back
// and refuses while a memory step row exists.
func TestMemLifeMigration(t *testing.T) {
	version := hydrMigrationVersion(t, "_phase5_memory_life.sql")
	down := func(s *db.Store) error {
		_, err := phase1Provider(t, s).DownTo(t.Context(), version-1)
		return err
	}
	stepKinds := `SELECT count(*) FROM pg_constraint WHERE conname = 'deletion_steps_step_check'
		AND pg_get_constraintdef(oid) LIKE '%memory%'`
	t.Run("up down up", func(t *testing.T) {
		s := dbtestOpen(t)
		if count(t, s, stepKinds) != 1 {
			t.Fatal("the step check does not allow memory")
		}
		if err := down(s); err != nil {
			t.Fatalf("down: %v", err)
		}
		if count(t, s, stepKinds) != 0 || count(t, s, `SELECT count(*) FROM information_schema.columns
			WHERE table_schema = current_schema() AND column_name = 'memory_restored_at'`) != 0 {
			t.Fatal("the down left the new check or column")
		}
		if err := s.Migrate(t.Context()); err != nil {
			t.Fatalf("up again: %v", err)
		}
		if count(t, s, stepKinds) != 1 {
			t.Fatal("the step check does not allow memory after the second up")
		}
	})
	t.Run("down refused with a memory step", func(t *testing.T) {
		s := dbtestOpen(t)
		node(t, s, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 40})
		own := owner(t, s)
		acceptDelete(t, s, own, create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox.ID)
		err := down(s)
		if err == nil || !strings.Contains(err.Error(), "memory deletion step") {
			t.Fatalf("down: %v, want the refusal", err)
		}
		if count(t, s, stepKinds) != 1 {
			t.Fatal("the refused down changed the check")
		}
		if err := s.Migrate(t.Context()); err != nil {
			t.Fatalf("up after a refused down: %v", err)
		}
	})
}

// TestMemLifeRecordsSkipMemoryDrop: the memory step's erase queues a drop job
// for the deleted sandbox; the records step neither waits for it nor counts
// its payload (ids only), as with the deletion's own delete_vm job: it erases
// and proves the records while the drop is still queued, which may retry
// against an away node for long.
func TestMemLifeRecordsSkipMemoryDrop(t *testing.T) {
	s, own := memEraseStore(t)
	sbx := memEraseReady(t, s, own, "node-a")
	_, _, mid := memEraseKept(t, s, own, sbx.ID)
	op := acceptDelete(t, s, own, sbx.ID)
	if n, err := s.EraseMemory(t.Context(), db.MemoryOfSandbox(own, sbx.ID), db.MemoryRefusedDeleted); err != nil || n != 1 {
		t.Fatalf("memory step's erase: %d (%v)", n, err)
	}
	if n := memSRDropJobsFor(t, s, mid); n != 1 {
		t.Fatalf("%d drop jobs after the erase, want 1", n)
	}
	delstepsSettle(t, s, delstepsKey(op.ID, db.StepOutput, ""), db.StepOutcome{Evidence: map[string]any{"rows": 0}})
	params := db.EraseRecordsParams{Owner: own, SandboxID: sbx.ID, OperationID: op.ID}
	if _, err := s.EraseSandboxRecords(t.Context(), params); errors.Is(err, db.ErrDeletionWaits) {
		t.Fatal("the records step waits for the memory drop job")
	} else if err != nil {
		t.Fatalf("erase records: %v", err)
	}
	left, err := s.SandboxRecordsLeft(t.Context(), own, sbx.ID)
	if err != nil || !left.Zero() {
		t.Fatalf("records left with the drop job queued: %+v (%v)", left, err)
	}
	if _, ok := memoryDropJobs(t, s)[mid]; !ok {
		t.Fatal("the drop job is no longer queued: the test proves nothing")
	}
}
