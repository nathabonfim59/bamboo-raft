package db_test

// The suspend accept (Phase 5 B6) on real PostgreSQL: the refusals of the
// setting, zero data retention and snapshots off write nothing, and an
// accepted suspend marks its stop and makes the snapshot's row only on a node
// that can keep memory. Gated by BBRAFT_TEST_DATABASE_URL through dbtest.Open.
// Helpers carry the memSR prefix.

import (
	"errors"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// memSRNode registers node-a, with or without memory snapshots and a key.
func memSRNode(t *testing.T, s *db.Store, memory bool) {
	t.Helper()
	info := db.NodeInfo{
		ID: "node-a", CPUModel: "test-cpu", QEMUVersion: "9.2", DefaultImage: "img",
		Capacity: db.Resources{VCPUs: 64, MemoryMiB: 65536}, DiskFreeGiB: 1000, SeenAt: time.Now(),
	}
	if memory {
		info.Features = []string{db.FeatureMemorySnapshots}
		info.MemoryKeyPublic, info.MemoryKeyID = make([]byte, 32), "key-1"
	}
	if err := s.UpsertNodeInfo(t.Context(), info); err != nil {
		t.Fatal(err)
	}
}

// memSRCounts is what a refused suspend must not change.
type memSRCounts struct {
	stops, jobs, rows int64
	state             db.SandboxState
	version           int64
}

func memSRCount(t *testing.T, s *db.Store, own uuid.UUID, sandboxID string) memSRCounts {
	t.Helper()
	var c memSRCounts
	if err := s.Pool().QueryRow(t.Context(), `
		SELECT (SELECT count(*) FROM stop_operations WHERE sandbox_id = $1),
		       (SELECT count(*) FROM jobs WHERE sandbox_id = $1),
		       (SELECT count(*) FROM memory_snapshots WHERE sandbox_id = $1)`, sandboxID).
		Scan(&c.stops, &c.jobs, &c.rows); err != nil {
		t.Fatal(err)
	}
	sbx, err := s.Sandbox(t.Context(), own, sandboxID)
	if err != nil {
		t.Fatal(err)
	}
	c.state, c.version = sbx.State, sbx.Version
	return c
}

// TestMemSRSuspendRefusedBeforeWrite (decision Q2): the setting off, zero data
// retention or a sandbox with snapshots off refuse the suspend and write
// nothing: no stop, no job, no row, the sandbox as it was.
func TestMemSRSuspendRefusedBeforeWrite(t *testing.T) {
	on := db.MemorySettings{Enabled: true, Expiry: time.Hour}
	for _, tc := range []struct {
		name      string
		set       db.MemorySettings
		zdr       bool
		snapshots *bool
		want      error
	}{
		{name: "setting off", set: db.MemorySettings{Expiry: time.Hour}, want: db.ErrMemoryDisabled},
		{name: "zero data retention", set: on, zdr: true, want: db.ErrMemoryNotAllowed},
		{name: "snapshots off", set: on, snapshots: new(false), want: db.ErrMemoryNotAllowed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := dbtestOpen(t)
			memSRNode(t, s, true)
			own := owner(t, s)
			sbx := create(t, s, db.CreateSandboxParams{Owner: own, SnapshotsEnabled: tc.snapshots}).Sandbox
			if tc.zdr {
				if _, err := s.SetRetention(t.Context(), own, db.RetentionZDR, true); err != nil {
					t.Fatal(err)
				}
			}
			before := memSRCount(t, s, own, sbx.ID)
			_, _, _, _, err := s.AcceptSandboxSuspend(t.Context(), own, sbx.ID, false, tc.set)
			if !errors.Is(err, tc.want) {
				t.Fatalf("suspend: %v, want %v", err, tc.want)
			}
			if after := memSRCount(t, s, own, sbx.ID); after != before {
				t.Fatalf("a refused suspend wrote: %+v → %+v", before, after)
			}
		})
	}
}

// TestMemSRSuspendAccept: on a node with memory snapshots the suspend is a
// stop with memory set and a pending row for this stop, under the node's key
// id, expiring at the shorter of the expiry and the retention; a repeat
// returns the same stop and makes no second row. On a node without the
// feature the stop has memory set and no row.
func TestMemSRSuspendAccept(t *testing.T) {
	for _, memory := range []bool{true, false} {
		t.Run(map[bool]string{true: "memory node", false: "node without memory"}[memory], func(t *testing.T) {
			memSRSuspendAccept(t, memory)
		})
	}
	t.Run("plain stop", func(t *testing.T) {
		s := dbtestOpen(t)
		memSRNode(t, s, true)
		own := owner(t, s)
		sbx := create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox
		op, _, _, _, err := s.AcceptSandboxStop(t.Context(), own, sbx.ID, false)
		if err != nil || op.Memory {
			t.Fatalf("plain stop memory %v (%v)", op.Memory, err)
		}
		if _, ok, _ := s.MemoryOf(t.Context(), own, sbx.ID); ok {
			t.Fatal("a plain stop made a row")
		}
	})
}

// memSRSuspendAccept is one case of TestMemSRSuspendAccept.
func memSRSuspendAccept(t *testing.T, memory bool) {
	t.Helper()
	s := dbtestOpen(t)
	memSRNode(t, s, memory)
	own := owner(t, s)
	sbx := create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox
	set := db.MemorySettings{Enabled: true, Expiry: 72 * time.Hour, Retention: 24 * time.Hour}
	start := time.Now()
	op, got, _, created, err := s.AcceptSandboxSuspend(t.Context(), own, sbx.ID, false, set)
	if err != nil || !created || !op.Memory || got.State != db.StateArchiving {
		t.Fatalf("memory %v: suspend %+v %s created %v (%v)", memory, op, got.State, created, err)
	}
	row, ok, err := s.MemoryOf(t.Context(), own, sbx.ID)
	if err != nil || ok != memory {
		t.Fatalf("memory %v: row present %v (%v)", memory, ok, err)
	}
	var refused, during string
	if err := s.Pool().QueryRow(t.Context(), `
		SELECT COALESCE(memory_refused, ''), COALESCE(memory_refused_during, '') FROM sandboxes WHERE id = $1`,
		sbx.ID).Scan(&refused, &during); err != nil {
		t.Fatal(err)
	}
	if want := map[bool]string{true: "", false: db.MemoryRefusedUnsupported}[memory]; refused != want ||
		(want != "" && during != db.MemoryDuringSuspend) {
		t.Fatalf("memory %v: refusal %q during %q at the accept, want %q", memory, refused, during, want)
	}
	if memory {
		// The sandbox runs the account's base environment, version 1: its git
		// helper is on and it is not safe for third parties, so the guest may
		// hold a git credential in its RAM and the row says git access.
		if row.State != db.MemoryPending || row.NodeKeyID != "key-1" || row.NodeID != "node-a" ||
			row.StopOperationID != op.ID || !row.GitAccess || row.EnvironmentID == nil {
			t.Fatalf("row: state %s, key %s, node %s, stop %s (want %s), git access %v, environment set %v",
				row.State, row.NodeKeyID, row.NodeID, row.StopOperationID, op.ID, row.GitAccess, row.EnvironmentID != nil)
		}
		if d := row.ExpiresAt.Sub(start); d < 23*time.Hour || d > 25*time.Hour {
			t.Fatalf("row expires in %s, want about the 24h retention", d)
		}
	}
	again, _, _, created, err := s.AcceptSandboxSuspend(t.Context(), own, sbx.ID, false, set)
	if err != nil || created || again.ID != op.ID {
		t.Fatalf("repeat: %s created %v (%v), want %s", again.ID, created, err, op.ID)
	}
	if c := memSRCount(t, s, own, sbx.ID); c.rows > 1 || c.stops != 1 {
		t.Fatalf("after the repeat: %+v", c)
	}
	if stop, err := s.StopOperation(t.Context(), own, sbx.ID, op.ID); err != nil || !stop.Memory {
		t.Fatalf("stored stop memory %v (%v)", stop.Memory, err)
	}
}

// memSRResumingRow makes a sandbox whose snapshot a memory resume has taken
// (row resuming, sandbox provisioning): suspended, kept, then resumed over the
// suspend before its stop finished. It returns the sandbox and the old id.
func memSRResumingRow(t *testing.T, s *db.Store, own uuid.UUID) (string, string) {
	t.Helper()
	sbx, stopID, memoryID := memSRSuspended(t, s, own)
	if err := s.MarkMemoryKept(t.Context(), memoryID, 4096, time.Now()); err != nil {
		t.Fatal(err)
	}
	acc, err := s.AcceptSandboxResume(t.Context(), memSRResumeOver(own, sbx, stopID))
	if err != nil {
		t.Fatalf("resume: %v", err)
	}
	if got, _, _ := s.MemoryOf(t.Context(), own, sbx); got.State != db.MemoryResuming || !db.StartingState(acc.Sandbox.State) {
		t.Fatalf("after the resume: row %s, sandbox %s; want resuming and starting", got.State, acc.Sandbox.State)
	}
	return sbx, memoryID
}

// memSRSuspended makes a sandbox whose first boot is over and suspends it on
// node-a (a memory node): the stop is still running and the snapshot's row is
// pending. It returns the sandbox, the stop and the memory id.
func memSRSuspended(t *testing.T, s *db.Store, own uuid.UUID) (sandboxID, stopID, memoryID string) {
	t.Helper()
	sbx := create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox
	// The first boot is over, so a resume may take over the stop.
	if _, err := s.Pool().Exec(t.Context(),
		`UPDATE jobs SET state = 'done' WHERE sandbox_id = $1 AND kind = 'sandbox.provision'`, sbx.ID); err != nil {
		t.Fatal(err)
	}
	op, _, _, _, err := s.AcceptSandboxSuspend(t.Context(), own, sbx.ID, false, db.MemorySettings{Enabled: true, Expiry: time.Hour})
	if err != nil {
		t.Fatalf("suspend: %v", err)
	}
	row, ok, err := s.MemoryOf(t.Context(), own, sbx.ID)
	if err != nil || !ok || row.State != db.MemoryPending {
		t.Fatalf("after the suspend: row %+v present %v (%v), want pending", row, ok, err)
	}
	return sbx.ID, op.ID, row.MemoryID
}

// memSRResumeOver is a resume over the running stop stopID, memory snapshots
// on: the accept that may take the sandbox's snapshot.
func memSRResumeOver(own uuid.UUID, sandboxID, stopID string) db.ResumeParams {
	return db.ResumeParams{Owner: own, SandboxID: sandboxID, SupersedeStopID: stopID, MemorySnapshots: true}
}

// memSRResumeJobsWith counts the resume jobs whose payload names memoryID:
// the resumes that took that snapshot.
func memSRResumeJobsWith(t *testing.T, s *db.Store, memoryID string) int64 {
	t.Helper()
	var n int64
	if err := s.Pool().QueryRow(t.Context(),
		`SELECT count(*) FROM jobs WHERE kind = $1 AND payload->>'MemoryID' = $2`, db.JobResume, memoryID).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// TestMemSRResumeTakesOnlyAKeptRow: the resume accept (AcceptSandboxResume)
// takes a snapshot once and only when it is kept. A row still pending (the
// save is not over) is not taken: it is erased with interrupted during
// resume and one drop job, and the job boots the disk. Of four resumes at once
// over a kept row exactly one is accepted, and only its job names the
// snapshot, now resuming. An erased row is taken by nobody.
func TestMemSRResumeTakesOnlyAKeptRow(t *testing.T) {
	t.Run("pending", func(t *testing.T) {
		s := dbtestOpen(t)
		memSRNode(t, s, true)
		own := owner(t, s)
		sbx, stopID, mid := memSRSuspended(t, s, own)
		if _, err := s.AcceptSandboxResume(t.Context(), memSRResumeOver(own, sbx, stopID)); err != nil {
			t.Fatalf("resume over a pending row: %v", err)
		}
		if n := memSRResumeJobsWith(t, s, mid); n != 0 {
			t.Fatalf("%d resume jobs took a pending snapshot", n)
		}
		if row, ok, err := s.MemoryOf(t.Context(), own, sbx); err != nil || ok {
			t.Fatalf("the pending row survived the resume: %+v (%v)", row, err)
		}
		if n := memSRDropJobsFor(t, s, mid); n != 1 {
			t.Fatalf("%d drop jobs for the pending snapshot, want 1", n)
		}
		var refused, during string
		if err := s.Pool().QueryRow(t.Context(), `
			SELECT COALESCE(memory_refused, ''), COALESCE(memory_refused_during, '') FROM sandboxes WHERE id = $1`,
			sbx).Scan(&refused, &during); err != nil {
			t.Fatal(err)
		}
		if refused != db.MemoryRefusedInterrupted || during != db.MemoryDuringResume {
			t.Fatalf("refusal %q during %q, want %q during %q", refused, during, db.MemoryRefusedInterrupted, db.MemoryDuringResume)
		}
	})

	t.Run("kept, four resumes at once", func(t *testing.T) {
		s := dbtestOpen(t)
		memSRNode(t, s, true)
		own := owner(t, s)
		sbx, stopID, mid := memSRSuspended(t, s, own)
		if err := s.MarkMemoryKept(t.Context(), mid, 4096, time.Now()); err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		results := make([]error, 4)
		for i := range results {
			wg.Go(func() {
				_, results[i] = s.AcceptSandboxResume(t.Context(), memSRResumeOver(own, sbx, stopID))
			})
		}
		wg.Wait()
		wins := 0
		for _, err := range results {
			switch {
			case err == nil:
				wins++
			case !errors.Is(err, db.ErrInvalidState) && !errors.Is(err, db.ErrConflict):
				t.Fatalf("resume: %v", err)
			}
		}
		if wins != 1 {
			t.Fatalf("%d of 4 resumes were accepted, want exactly 1", wins)
		}
		if n := memSRResumeJobsWith(t, s, mid); n != 1 {
			t.Fatalf("%d resume jobs took the snapshot, want exactly 1", n)
		}
		if row, ok, err := s.MemoryOf(t.Context(), own, sbx); err != nil || !ok || row.State != db.MemoryResuming {
			t.Fatalf("row after the take: %+v present %v (%v), want resuming", row, ok, err)
		}
	})

	t.Run("erased", func(t *testing.T) {
		s := dbtestOpen(t)
		memSRNode(t, s, true)
		own := owner(t, s)
		sbx, stopID, mid := memSRSuspended(t, s, own)
		if err := s.MarkMemoryKept(t.Context(), mid, 4096, time.Now()); err != nil {
			t.Fatal(err)
		}
		if n, err := s.EraseMemory(t.Context(), db.MemoryByID(mid), "expired"); err != nil || n != 1 {
			t.Fatalf("erase: %d (%v)", n, err)
		}
		if _, err := s.AcceptSandboxResume(t.Context(), memSRResumeOver(own, sbx, stopID)); err != nil {
			t.Fatalf("resume after the erase: %v", err)
		}
		if n := memSRResumeJobsWith(t, s, mid); n != 0 {
			t.Fatalf("%d resume jobs took an erased snapshot", n)
		}
	})
}

// memSRDropJobsFor counts the memory drop jobs for one memory id.
func memSRDropJobsFor(t *testing.T, s *db.Store, memoryID string) int64 {
	t.Helper()
	var n int64
	if err := s.Pool().QueryRow(t.Context(),
		`SELECT count(*) FROM jobs WHERE kind = $1 AND payload->>'MemoryID' = $2`, db.JobMemoryDrop, memoryID).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// TestMemSRSuspendOverResumingRow: a suspend accepted while a memory resume
// still holds the sandbox's row (resuming, sandbox starting) succeeds: the old
// row is erased with interrupted during resume and exactly one drop job, and,
// on a memory node, a new pending row with a new id is made. The refusal the
// sandbox shows: the erase's when the suspend makes a row (it is not cleared),
// the suspend's own unsupported when its node can't keep memory.
func TestMemSRSuspendOverResumingRow(t *testing.T) {
	for _, tc := range []struct {
		name                string
		memory              bool
		wantRefused, during string
	}{
		{"memory node", true, db.MemoryRefusedInterrupted, db.MemoryDuringResume},
		{"node lost the feature", false, db.MemoryRefusedUnsupported, db.MemoryDuringSuspend},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := dbtestOpen(t)
			memSRNode(t, s, true)
			own := owner(t, s)
			sbx, oldID := memSRResumingRow(t, s, own)
			if !tc.memory {
				memSRNode(t, s, false)
			}
			op, _, _, created, err := s.AcceptSandboxSuspend(t.Context(), own, sbx, false,
				db.MemorySettings{Enabled: true, Expiry: time.Hour})
			if err != nil || !created || !op.Memory {
				t.Fatalf("suspend over a resuming row: created %v memory %v (%v)", created, op.Memory, err)
			}
			row, ok, err := s.MemoryOf(t.Context(), own, sbx)
			if err != nil || ok != tc.memory {
				t.Fatalf("row present %v (%v), want %v", ok, err, tc.memory)
			}
			if tc.memory && (row.MemoryID == oldID || row.State != db.MemoryPending || row.StopOperationID != op.ID) {
				t.Fatalf("new row %s %s for stop %s; want a new pending id for %s", row.MemoryID, row.State, row.StopOperationID, op.ID)
			}
			if n := memSRDropJobsFor(t, s, oldID); n != 1 {
				t.Fatalf("%d drop jobs for the old snapshot, want 1", n)
			}
			var refused, during string
			if err := s.Pool().QueryRow(t.Context(), `
				SELECT COALESCE(memory_refused, ''), COALESCE(memory_refused_during, '') FROM sandboxes WHERE id = $1`,
				sbx).Scan(&refused, &during); err != nil {
				t.Fatal(err)
			}
			if refused != tc.wantRefused || during != tc.during {
				t.Fatalf("refusal %q during %q, want %q during %q", refused, during, tc.wantRefused, tc.during)
			}
		})
	}
}
