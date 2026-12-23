package db_test

// Process ids of a sandbox whose disk is a copy. The copy's guest finds the
// source's process records on that disk and returns them for their ids instead
// of starting anything (TestProcessIDsOfACopiedDisk in internal/guest), so the
// copy must only hand out ids the source never used.
//
// These are PostgreSQL tests: they skip unless BBRAFT_TEST_DATABASE_URL is set.

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// commandCopyReserve fits the disk of every saved snapshot of these tests.
var commandCopyReserve = db.Resources{VCPUs: 1, MemoryMiB: 1024, DiskGiB: 60}

// commandCopies are the ways to get a sandbox with a copy of a disk. prepare
// makes the ready source; copy, called after the source ran its commands, makes
// the copy, ready, and returns its owner and id.
var commandCopies = []struct {
	name    string
	prepare func(t *testing.T, s *db.Store, own uuid.UUID) string
	copy    func(t *testing.T, s *db.Store, own uuid.UUID, sourceID string) (uuid.UUID, string)
}{
	{"fork", commandCopySource, func(t *testing.T, s *db.Store, own uuid.UUID, sourceID string) (uuid.UUID, string) {
		return own, commandFork(t, s, own, sourceID)
	}},
	{"saved snapshot on the node", func(t *testing.T, s *db.Store, own uuid.UUID) string {
		sbx, _ := shareReadySnapshot(t, s, own)
		return sbx.ID
	}, func(t *testing.T, s *db.Store, own uuid.UUID, _ string) (uuid.UUID, string) {
		source, err := s.SnapshotRestoreSource(t.Context(), own, "web")
		if err != nil {
			t.Fatalf("resolve snapshot: %v", err)
		}
		return own, commandCopyReady(t, s, db.CreateSandboxParams{Owner: own, Restore: &source})
	}},
	{"saved snapshot by name", func(t *testing.T, s *db.Store, own uuid.UUID) string {
		sbx, _, _ := shareGenerationSnapshot(t, s, own)
		return sbx.ID
	}, func(t *testing.T, s *db.Store, own uuid.UUID, _ string) (uuid.UUID, string) {
		source, err := s.SnapshotRestoreSource(t.Context(), own, "web")
		if err != nil {
			t.Fatalf("resolve snapshot: %v", err)
		}
		return own, commandCopyReady(t, s, db.CreateSandboxParams{
			Owner: own, FromManifest: source.ManifestKey, SourceGenerationID: source.GenerationID,
			SavedSnapshotID: &source.RowID,
		})
	}},
	{"share code of another account", func(t *testing.T, s *db.Store, own uuid.UUID) string {
		sbx, _, _ := shareGenerationSnapshot(t, s, own)
		return sbx.ID
	}, func(t *testing.T, s *db.Store, own uuid.UUID, _ string) (uuid.UUID, string) {
		_, code, err := s.CreateSnapshotShare(t.Context(), own, "web")
		if err != nil {
			t.Fatalf("create share: %v", err)
		}
		source, err := s.SnapshotShareSource(t.Context(), code)
		if err != nil {
			t.Fatalf("resolve share: %v", err)
		}
		other := owner(t, s)
		return other, commandCopyReady(t, s, db.CreateSandboxParams{
			Owner: other, FromManifest: source.ManifestKey, SourceGenerationID: source.GenerationID,
			ShareID: source.ShareID,
		})
	}},
	{"snapshot id", commandCopySource, func(t *testing.T, s *db.Store, own uuid.UUID, sourceID string) (uuid.UUID, string) {
		gen := genComplete(t, s, own, sourceID, time.Now().UTC())
		return own, commandCopyReady(t, s, db.CreateSandboxParams{
			Owner: own, FromManifest: gen.ManifestKey, SourceGenerationID: &gen.ID,
		})
	}},
}

// commandCopySource creates a ready sandbox with a disk of its own.
func commandCopySource(t *testing.T, s *db.Store, own uuid.UUID) string {
	t.Helper()
	return genSandbox(t, s, own, db.StateReady).ID
}

// commandCopyReady creates a sandbox and stands in for its first boot.
func commandCopyReady(t *testing.T, s *db.Store, p db.CreateSandboxParams) string {
	t.Helper()
	p.Reserve = commandCopyReserve
	id := create(t, s, p).Sandbox.ID
	genExec(t, s, `UPDATE sandboxes SET state = 'ready' WHERE id = $1`, id)
	return id
}

// commandFork forks a ready sandbox the way the server does, admission and
// hand-off, and stands in for the fork's first boot.
func commandFork(t *testing.T, s *db.Store, own uuid.UUID, sourceID string) string {
	t.Helper()
	gen := genComplete(t, s, own, sourceID, time.Now().UTC())
	p := forkAdmitParams(own, sourceID)
	p.IdempotencyKey = p.ID
	res, err := s.AdmitFork(t.Context(), p)
	if err != nil {
		t.Fatalf("admit fork: %v", err)
	}
	job := phase1ClaimKind(t, s, "fork-worker", db.JobFork)
	if _, err := s.StartFork(t.Context(), job.ID, "fork-worker", job.LeaseToken, db.StartForkParams{
		ForkID: res.Sandbox.ID, Owner: own, SourceID: sourceID, NodeID: "node-a", GenerationID: gen.ID,
	}); err != nil {
		t.Fatalf("start fork: %v", err)
	}
	genExec(t, s, `UPDATE sandboxes SET state = 'ready' WHERE id = $1`, res.Sandbox.ID)
	return res.Sandbox.ID
}

// commandCounter is the last process id a sandbox handed out, 0 for none.
func commandCounter(t *testing.T, s *db.Store, sandboxID string) int64 {
	t.Helper()
	return count(t, s, `SELECT COALESCE(max(last_process_id), 0) FROM command_process_counters WHERE sandbox_id = $1`, sandboxID)
}

// commandSetCounter makes last the last process id a sandbox handed out.
func commandSetCounter(t *testing.T, s *db.Store, sandboxID string, last int64) {
	t.Helper()
	genExec(t, s, `INSERT INTO command_process_counters (sandbox_id, last_process_id) VALUES ($1, $2)
		ON CONFLICT (sandbox_id) DO UPDATE SET last_process_id = $2`, sandboxID, last)
}

// commandClock is the database's clock in whole unix seconds.
func commandClock(t *testing.T, s *db.Store) int64 {
	t.Helper()
	return count(t, s, `SELECT floor(extract(epoch FROM now()))::bigint`)
}

// TestCommandIDsOfACopiedDisk: whatever way a sandbox got a copy of a disk, its
// first process id is the clock, above all the source used; the next ones go up
// by one, and the source goes on where it was.
func TestCommandIDsOfACopiedDisk(t *testing.T) {
	for _, way := range commandCopies {
		t.Run(way.name, func(t *testing.T) {
			s, own := genStore(t)
			sourceID := way.prepare(t, s, own)
			for want := range uint32(3) {
				if rec := commandAllocate(t, s, own, sourceID, "true"); rec.ProcessID != want+1 {
					t.Fatalf("process id of the source = %d, want %d", rec.ProcessID, want+1)
				}
			}
			copyOwner, copyID := way.copy(t, s, own, sourceID)

			before := commandClock(t, s)
			first := commandAllocate(t, s, copyOwner, copyID, "true")
			if after := commandClock(t, s); int64(first.ProcessID) < before || int64(first.ProcessID) > after {
				t.Fatalf("the copy's first process id = %d, want the clock, %d to %d", first.ProcessID, before, after)
			}
			for i := range uint32(3) {
				if rec := commandAllocate(t, s, copyOwner, copyID, "true"); rec.ProcessID != first.ProcessID+i+1 {
					t.Fatalf("process id = %d, want %d: one jump only", rec.ProcessID, first.ProcessID+i+1)
				}
			}
			if rec := commandAllocate(t, s, own, sourceID, "true"); rec.ProcessID != 4 {
				t.Fatalf("the source's next process id = %d, want 4", rec.ProcessID)
			}
		})
	}
}

// TestCommandIDsOfACopyAheadOfTheClock: a copy that started more commands than
// seconds went by is ahead of the clock; every kind of copy of it begins right
// above it.
func TestCommandIDsOfACopyAheadOfTheClock(t *testing.T) {
	for _, way := range commandCopies {
		t.Run(way.name, func(t *testing.T) {
			s, own := genStore(t)
			sourceID := way.prepare(t, s, own)
			ahead := commandClock(t, s) + 3600
			commandSetCounter(t, s, sourceID, ahead)
			copyOwner, copyID := way.copy(t, s, own, sourceID)
			for i := range int64(2) {
				if rec := commandAllocate(t, s, copyOwner, copyID, "true"); int64(rec.ProcessID) != ahead+1+i {
					t.Fatalf("process id = %d, want %d; the source used up to %d", rec.ProcessID, ahead+1+i, ahead)
				}
			}
		})
	}
}

// TestCommandIDsOfACopyOfAnIdleCopy: a copy that never ran a command has no
// counter, but its disk still holds the processes of the sandbox it came from.
func TestCommandIDsOfACopyOfAnIdleCopy(t *testing.T) {
	s, own := genStore(t)
	sourceID := commandCopySource(t, s, own)
	ahead := commandClock(t, s) + 3600
	commandSetCounter(t, s, sourceID, ahead)
	last := sourceID
	for range 3 {
		last = commandFork(t, s, own, last)
	}
	if rec := commandAllocate(t, s, own, last, "true"); int64(rec.ProcessID) != ahead+1 {
		t.Fatalf("process id = %d, want %d", rec.ProcessID, ahead+1)
	}
}

// TestCommandIDsOfAnOldCopy: a copy that handed out low ids before the counter
// knew of copies jumps at its next command and never again.
func TestCommandIDsOfAnOldCopy(t *testing.T) {
	s, own := genStore(t)
	sourceID := commandCopySource(t, s, own)
	commandSetCounter(t, s, sourceID, 500)
	copyID := commandFork(t, s, own, sourceID)
	commandSetCounter(t, s, copyID, 7)

	before := commandClock(t, s)
	first := commandAllocate(t, s, own, copyID, "true")
	if int64(first.ProcessID) < before {
		t.Fatalf("process id = %d, want the clock, at least %d", first.ProcessID, before)
	}
	if rec := commandAllocate(t, s, own, copyID, "true"); rec.ProcessID != first.ProcessID+1 {
		t.Fatalf("process id after the jump = %d, want %d", rec.ProcessID, first.ProcessID+1)
	}
}

// TestCommandIDsJumpOnce: a counter that jumped only goes up by one, also when
// the clock now says less than when it jumped (it stepped back) or far more
// (the copy sat idle), and also when the source went on past it.
func TestCommandIDsJumpOnce(t *testing.T) {
	s, own := genStore(t)
	sourceID := commandCopySource(t, s, own)
	copyID := commandFork(t, s, own, sourceID)
	now := commandClock(t, s)
	commandSetCounter(t, s, sourceID, now+7200)
	for _, tc := range []struct {
		name string
		last int64
	}{
		{"the clock stepped back an hour", now + 3600},
		{"the copy sat idle for years", 1_100_000_000},
		{"the lowest counter that jumped", 1_000_000_000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			commandSetCounter(t, s, copyID, tc.last)
			// The record of an id is unique; the cases reuse none.
			if rec := commandAllocate(t, s, own, copyID, "true"); int64(rec.ProcessID) != tc.last+1 {
				t.Fatalf("process id after %d = %d, want %d", tc.last, rec.ProcessID, tc.last+1)
			}
		})
	}
}

// TestCommandIDsOfACopyConcurrent: allocations at once on a copy that has not
// jumped yet get different ids, in one row of consecutive ones.
func TestCommandIDsOfACopyConcurrent(t *testing.T) {
	s, own := genStore(t)
	copyID := commandFork(t, s, own, commandCopySource(t, s, own))
	before := commandClock(t, s)

	const n = 16
	var (
		wg   sync.WaitGroup
		recs [n]db.CommandRecord
		errs [n]error
	)
	for i := range n {
		wg.Go(func() {
			recs[i], errs[i] = s.AllocateCommand(t.Context(), own, db.AllocateCommandParams{SandboxID: copyID, Command: "true"})
		})
	}
	wg.Wait()
	seen := map[uint32]bool{}
	lowest := uint32(1<<32 - 1)
	for i := range n {
		if errs[i] != nil {
			t.Fatalf("allocate %d: %v", i, errs[i])
		}
		seen[recs[i].ProcessID] = true
		lowest = min(lowest, recs[i].ProcessID)
	}
	if int64(lowest) < before {
		t.Fatalf("lowest process id = %d, want at least the clock, %d", lowest, before)
	}
	for id := lowest; id < lowest+n; id++ {
		if !seen[id] {
			t.Fatalf("process id %d missing from %v", id, seen)
		}
	}
}

// TestCommandIDsOfACopyAtTheLimit: the last id of the uint32 range is handed out
// once and never wrapped, also when the limit is the source's.
func TestCommandIDsOfACopyAtTheLimit(t *testing.T) {
	const limit = int64(4294967295)
	for _, tc := range []struct {
		name         string
		source, copy int64 // last ids; copy 0 is no counter row
		want         int64 // 0: exhausted
	}{
		{"one id left above the source", limit - 1, 0, limit},
		{"the source used the last id", limit, 0, 0},
		{"the source used the last id, an old copy", limit, 7, 0},
		{"one id left in the copy", 3, limit - 1, limit},
		{"the copy used the last id", 3, limit, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, own := genStore(t)
			sourceID := commandCopySource(t, s, own)
			copyID := commandFork(t, s, own, sourceID)
			commandSetCounter(t, s, sourceID, tc.source)
			if tc.copy > 0 {
				commandSetCounter(t, s, copyID, tc.copy)
			}
			rec, err := s.AllocateCommand(t.Context(), own, db.AllocateCommandParams{SandboxID: copyID, Command: "true"})
			if tc.want == 0 {
				if !errors.Is(err, db.ErrCommandIDExhausted) {
					t.Fatalf("allocate = %d, %v; want ErrCommandIDExhausted", rec.ProcessID, err)
				}
				if got := commandCounter(t, s, copyID); got != tc.copy {
					t.Fatalf("counter after the refusal = %d, want %d", got, tc.copy)
				}
				if n := count(t, s, `SELECT count(*) FROM command_records WHERE sandbox_id = $1`, copyID); n != 0 {
					t.Fatalf("records after the refusal = %d, want 0", n)
				}
				return
			}
			if err != nil || int64(rec.ProcessID) != tc.want {
				t.Fatalf("allocate = %d, %v; want %d", rec.ProcessID, err, tc.want)
			}
		})
	}
}

// TestCommandIDsOfACopyWithoutItsSource: a deleted source still tells its last
// id; when its counter is gone the copy begins at the clock.
func TestCommandIDsOfACopyWithoutItsSource(t *testing.T) {
	s, own := genStore(t)
	ahead := commandClock(t, s) + 3600
	fork := func() (sourceID, copyID string) {
		sourceID = commandCopySource(t, s, own)
		commandSetCounter(t, s, sourceID, ahead)
		return sourceID, commandFork(t, s, own, sourceID)
	}

	sourceID, copyID := fork()
	genExec(t, s, `UPDATE sandboxes SET deleted_at = now() WHERE id = $1`, sourceID)
	if rec := commandAllocate(t, s, own, copyID, "true"); int64(rec.ProcessID) != ahead+1 {
		t.Fatalf("deleted source: process id = %d, want %d", rec.ProcessID, ahead+1)
	}

	sourceID, copyID = fork()
	genExec(t, s, `DELETE FROM command_process_counters WHERE sandbox_id = $1`, sourceID)
	before := commandClock(t, s)
	rec := commandAllocate(t, s, own, copyID, "true")
	if got, after := int64(rec.ProcessID), commandClock(t, s); got < before || got > after {
		t.Fatalf("no counter: process id = %d, want the clock, %d to %d", got, before, after)
	}
}

// TestCommandIDsOfASandboxWithItsOwnDisk: a sandbox that is no copy starts at 1
// and goes up by one, also after it came back from a generation of its own.
func TestCommandIDsOfASandboxWithItsOwnDisk(t *testing.T) {
	s, own := genStore(t)
	sandboxID := commandCopySource(t, s, own)
	if rec := commandAllocate(t, s, own, sandboxID, "true"); rec.ProcessID != 1 {
		t.Fatalf("first process id = %d, want 1", rec.ProcessID)
	}
	gen := genComplete(t, s, own, sandboxID, time.Now().UTC())
	genExec(t, s, `UPDATE sandboxes SET restore_source_generation_id = $2 WHERE id = $1`, sandboxID, gen.ID)
	if rec := commandAllocate(t, s, own, sandboxID, "true"); rec.ProcessID != 2 {
		t.Fatalf("process id after a restore of its own disk = %d, want 2", rec.ProcessID)
	}
}

// TestCommandIDsTellNothingOfTheSource: a sandbox from another account's share
// code gets an id above the source's, and neither its records and events nor the
// error at the limit name the source or its last id.
func TestCommandIDsTellNothingOfTheSource(t *testing.T) {
	s, own := genStore(t)
	source, _, _ := shareGenerationSnapshot(t, s, own)
	_, code, err := s.CreateSnapshotShare(t.Context(), own, "web")
	if err != nil {
		t.Fatalf("create share: %v", err)
	}
	grant, err := s.SnapshotShareSource(t.Context(), code)
	if err != nil {
		t.Fatalf("resolve share: %v", err)
	}
	other := owner(t, s)
	copyID := commandCopyReady(t, s, db.CreateSandboxParams{
		Owner: other, FromManifest: grant.ManifestKey, SourceGenerationID: grant.GenerationID, ShareID: grant.ShareID,
	})

	// At the limit the caller learns that there is no id, not why.
	commandSetCounter(t, s, source.ID, 4294967295)
	_, err = s.AllocateCommand(t.Context(), other, db.AllocateCommandParams{SandboxID: copyID, Command: "true"})
	if !errors.Is(err, db.ErrCommandIDExhausted) || err.Error() != db.ErrCommandIDExhausted.Error() {
		t.Fatalf("at the source's limit: %v, want the plain ErrCommandIDExhausted", err)
	}

	// Below the clock the id is the clock's and tells nothing.
	const used = 98765432 // too long to be part of a timestamp
	commandSetCounter(t, s, source.ID, used)
	before := commandClock(t, s)
	rec := commandAllocate(t, s, other, copyID, "true")
	if int64(rec.ProcessID) < before {
		t.Fatalf("process id = %d, want the clock, at least %d", rec.ProcessID, before)
	}
	var rows string
	if err := s.Pool().QueryRow(t.Context(), `
		SELECT COALESCE((SELECT string_agg(to_jsonb(c)::text, ' ') FROM command_records c WHERE c.sandbox_id = $1), '')
			|| COALESCE((SELECT string_agg(to_jsonb(e)::text, ' ') FROM sandbox_events e WHERE e.sandbox_id = $1), '')`,
		copyID).Scan(&rows); err != nil {
		t.Fatalf("read the copy's rows: %v", err)
	}
	for _, secret := range []string{source.ID, fmt.Sprint(used)} {
		if strings.Contains(rows, secret) {
			t.Fatalf("the copy's rows hold %q: %s", secret, rows)
		}
	}
}
