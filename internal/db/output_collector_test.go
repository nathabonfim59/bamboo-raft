package db_test

// Real-Postgres tests of what the output collector reads and locks. Gated by
// BBRAFT_TEST_DATABASE_URL through dbtest.Open; helpers are those of
// command_output_test.go.

import (
	"errors"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

func TestOutputCommand(t *testing.T) {
	s := outputOpen(t)
	c := outputNew(t, s)
	want := func(what string, want db.OutputCommandState) {
		t.Helper()
		got, err := s.OutputCommand(c.ctx, c.sandbox, c.id)
		if err != nil || got != want {
			t.Errorf("%s: %+v, %v; want %+v", what, got, err, want)
		}
	}
	want("new", db.OutputCommandState{OwnerID: c.own})
	c.data(db.StreamStdout, 10)
	c.data(db.StreamStderr, 7)
	want("with data", db.OutputCommandState{OwnerID: c.own, StoredStdout: 10, StoredStderr: 7})
	c.gap(db.StreamStderr, 3, db.GapBudget)
	want("with a gap", db.OutputCommandState{OwnerID: c.own, StoredStdout: 10, StoredStderr: 10, HasGap: true})
	if _, err := s.FinishOutput(c.ctx, db.FinishOutputParams{
		SandboxID: c.sandbox, CommandID: c.id, NodeStatus: "exited",
		Observation: db.CommandObservation{Status: db.CommandExited, StdoutBytes: 10, StderrBytes: 10},
	}); err != nil {
		t.Fatalf("finish: %v", err)
	}
	want("complete", db.OutputCommandState{OwnerID: c.own, StoredStdout: 10, StoredStderr: 10, Complete: true, HasGap: true})
}

// TestOutputCommandRefusals: the call has no owner, so everything a node must
// not learn or write answers ErrOutputRefused.
func TestOutputCommandRefusals(t *testing.T) {
	s := outputOpen(t)
	c := outputNew(t, s)
	foreign := outputNew(t, s) // another account's
	sibling := outputStart(t, s, c.own, commandSandboxFor(t, s, c.own), true)
	plain := outputStart(t, s, c.own, c.sandbox, false)
	deleted := outputNew(t, s)
	if _, err := s.Pool().Exec(t.Context(), `UPDATE sandboxes SET deleted_at = now() WHERE id = $1`, deleted.sandbox); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ name, sandbox, command string }{
		{"unknown sandbox", "bx_unknown", c.id},
		{"unknown command", c.sandbox, "cmd_unknown"},
		{"command of another account's sandbox", c.sandbox, foreign.id},
		{"command of another sandbox of the account", c.sandbox, sibling.id},
		{"not captured", c.sandbox, plain.id},
		{"deleted sandbox", deleted.sandbox, deleted.id},
	} {
		if st, err := s.OutputCommand(c.ctx, tc.sandbox, tc.command); !errors.Is(err, db.ErrOutputRefused) || st != (db.OutputCommandState{}) {
			t.Errorf("%s: %+v, %v", tc.name, st, err)
		}
	}
}

// TestSpooledAfter pages through the spool: oldest first, every segment once,
// nothing that is not spooled.
func TestSpooledAfter(t *testing.T) {
	s := outputOpen(t)
	a, b := outputNew(t, s), outputNew(t, s)
	for i := range 3 {
		for _, c := range []*outputCmd{a, b} {
			if _, err := c.add(db.StreamStdout, 10+i, outputUnlimited, true); err != nil {
				t.Fatalf("spool: %v", err)
			}
		}
	}
	a.data(db.StreamStdout, 5)
	// Two of them in the same microsecond: the cursor must not lose one.
	if _, err := s.Pool().Exec(t.Context(), `
		UPDATE command_output_segments SET created_at = '2026-01-01T00:00:00Z' WHERE start_offset = 0`); err != nil {
		t.Fatal(err)
	}
	var (
		after *db.SpoolCursor
		seen  = map[db.SpoolCursor]bool{}
		last  db.OutputSegment
	)
	for {
		segs, err := s.SpooledAfter(t.Context(), after, 1)
		if err != nil {
			t.Fatal(err)
		}
		if len(segs) == 0 {
			break
		}
		seg := segs[0]
		cur := db.SpoolCursor{CreatedAt: seg.CreatedAt, CommandID: seg.CommandID, Stream: seg.Stream, Start: seg.Start}
		if len(segs) != 1 || seen[cur] || !seg.Spooled || int64(len(seg.Inline)) != seg.EncodedBytes || seg.CreatedAt.Before(last.CreatedAt) {
			t.Fatalf("page %d: %+v", len(seen), segs)
		}
		seen[cur], last, after = true, seg, &cur
	}
	if len(seen) != 6 {
		t.Errorf("%d segments, want 6", len(seen))
	}
	if segs, err := s.SpooledAfter(t.Context(), nil, 100); err != nil || len(segs) != 6 {
		t.Errorf("one page: %d segments, %v", len(segs), err)
	}
}

// TestStoredOutputObjects: only the row that names exactly the key counts, not
// one at the same offset.
func TestStoredOutputObjects(t *testing.T) {
	s := outputOpen(t)
	c := outputNew(t, s)
	if _, err := s.AppendSegment(c.ctx, db.AppendSegmentParams{
		SandboxID: c.sandbox, CommandID: c.id, Stream: db.StreamStdout, Start: 0, End: 10,
		Kind: db.SegmentData, ObjectKey: "logs/named", EncodedBytes: 5, Limits: outputUnlimited,
	}); err != nil {
		t.Fatal(err)
	}
	c.next[db.StreamStdout] = 10
	c.data(db.StreamStdout, 10) // inline, without an object
	obj := func(key string, stream db.OutputStream, start int64) db.OutputObject {
		return db.OutputObject{Key: key, CommandID: c.id, Stream: stream, Start: start}
	}
	got, err := s.StoredOutputObjects(t.Context(), []db.OutputObject{
		obj("logs/named", db.StreamStdout, 0),
		obj("logs/same-offset", db.StreamStdout, 0),
		obj("logs/inline", db.StreamStdout, 10),
		obj("logs/other-stream", db.StreamStderr, 0),
		{Key: "logs/unknown", CommandID: "cmd_unknown", Stream: db.StreamStdout},
	})
	if err != nil || len(got) != 1 || !got["logs/named"] {
		t.Errorf("got %v, %v", got, err)
	}
	if got, err := s.StoredOutputObjects(t.Context(), nil); err != nil || len(got) != 0 {
		t.Errorf("no objects: %v, %v", got, err)
	}
}

// TestTryLockOutputJob: one holder per job and schema, and the jobs don't block
// each other.
func TestTryLockOutputJob(t *testing.T) {
	s := outputOpen(t)
	lock := func(s *db.Store, job db.OutputJob, want bool) func() {
		t.Helper()
		release, locked, err := s.TryLockOutputJob(t.Context(), job)
		if err != nil || locked != want {
			t.Fatalf("lock %s: %t, %v; want %t", job, locked, err, want)
		}
		return release
	}
	release := lock(s, db.OutputMover, true)
	lock(s, db.OutputMover, false)
	lock(s, db.OutputSweep, true)()
	lock(outputOpen(t), db.OutputMover, true)() // another install
	release()
	lock(s, db.OutputMover, true)()
	if _, _, err := s.TryLockOutputJob(t.Context(), db.OutputJob(uuid.NewV7().String())); err == nil {
		t.Error("an unknown job was accepted")
	}
}
