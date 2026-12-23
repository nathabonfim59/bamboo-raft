package db_test

// Real-Postgres tests for the Phase 4 output store: command records of every
// mode, the segment index with its compare-and-set on the stored offset, the
// hourly budget and the deletion fence. They are gated by
// BBRAFT_TEST_DATABASE_URL through dbtest.Open. Helpers carry the output
// prefix so they do not collide with those of other areas.

import (
	"bytes"
	"context"
	"errors"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// outputUnlimited charges nothing and caps nothing.
var outputUnlimited = db.OutputLimits{
	HourlyBudget:    -1,
	SpoolInstallCap: math.MaxInt64 / 4,
	SpoolAccountCap: math.MaxInt64 / 4,
}

// outputOpen is a test store with a node that has room for many sandboxes.
func outputOpen(t *testing.T) *db.Store {
	t.Helper()
	s := dbtestOpen(t)
	node(t, s, "node-a", db.Resources{VCPUs: 64, MemoryMiB: 65536, DiskGiB: 2000})
	return s
}

// outputCmd is one command with a record and the offsets its test has
// appended so far (index by db.OutputStream).
type outputCmd struct {
	t *testing.T
	// ctx bounds every store call made for this command, so a lock that never
	// frees fails the test instead of hanging it.
	ctx     context.Context
	s       *db.Store
	own     uuid.UUID
	sandbox string
	id      string
	next    [3]int64
}

// outputStart commits the record of one sync command.
func outputStart(t *testing.T, s *db.Store, own uuid.UUID, sandboxID string, captured bool) *outputCmd {
	t.Helper()
	rec, err := s.StartCommand(t.Context(), own, db.StartCommandParams{
		SandboxID: sandboxID, Mode: db.CommandModeSync, Command: "echo output", Captured: captured,
	})
	if err != nil {
		t.Fatalf("start command: %v", err)
	}
	return &outputCmd{t: t, ctx: outputBound(t, outputTestBound), s: s, own: own, sandbox: sandboxID, id: rec.CommandID}
}

// outputTestBound is how long one command's store calls may take in all.
const outputTestBound = 90 * time.Second

// outputBound is a context that ends after d or with the test.
func outputBound(t *testing.T, d time.Duration) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), d)
	t.Cleanup(cancel)
	return ctx
}

// outputNew is an owner with a ready sandbox and one captured command.
func outputNew(t *testing.T, s *db.Store) *outputCmd {
	t.Helper()
	own := owner(t, s)
	return outputStart(t, s, own, commandSandboxFor(t, s, own), true)
}

// add appends n inline bytes at the command's tracked offset; on success the
// tracked offset moves.
func (c *outputCmd) add(stream db.OutputStream, n int, lim db.OutputLimits, spooled bool) (int64, error) {
	return c.addCtx(c.ctx, stream, n, lim, spooled)
}

// addCtx is add with the caller's context.
func (c *outputCmd) addCtx(ctx context.Context, stream db.OutputStream, n int, lim db.OutputLimits, spooled bool) (int64, error) {
	stored, err := c.s.AppendSegment(ctx, db.AppendSegmentParams{
		SandboxID: c.sandbox, CommandID: c.id, Stream: stream,
		Start: c.next[stream], End: c.next[stream] + int64(n),
		Kind: db.SegmentData, Inline: bytes.Repeat([]byte{'x'}, n),
		Spooled: spooled, Limits: lim,
	})
	if err == nil {
		c.next[stream] = stored
	}
	return stored, err
}

// data appends n bytes with no limits.
func (c *outputCmd) data(stream db.OutputStream, n int) {
	c.t.Helper()
	if _, err := c.add(stream, n, outputUnlimited, false); err != nil {
		c.t.Fatalf("append data: %v", err)
	}
}

// gap appends a gap of n bytes.
func (c *outputCmd) gap(stream db.OutputStream, n int, reason db.GapReason) {
	c.t.Helper()
	stored, err := c.s.AppendSegment(c.ctx, db.AppendSegmentParams{
		SandboxID: c.sandbox, CommandID: c.id, Stream: stream,
		Start: c.next[stream], End: c.next[stream] + int64(n),
		Kind: db.SegmentGap, GapReason: reason,
	})
	if err != nil {
		c.t.Fatalf("append gap: %v", err)
	}
	c.next[stream] = stored
}

// outputStored reads the stored offsets of a command straight from the row.
func outputStored(t *testing.T, s *db.Store, commandID string) (stdout, stderr int64) {
	t.Helper()
	if err := s.Pool().QueryRow(t.Context(),
		`SELECT stored_stdout, stored_stderr FROM command_records WHERE id = $1`,
		commandID).Scan(&stdout, &stderr); err != nil {
		t.Fatalf("read stored offsets: %v", err)
	}
	return stdout, stderr
}

// outputRows counts the segments of one command.
func outputRows(t *testing.T, s *db.Store, commandID string) int64 {
	t.Helper()
	return count(t, s, `SELECT count(*) FROM command_output_segments WHERE command_id = $1`, commandID)
}

// outputWaitForLock blocks until a backend of this test's store waits for a
// row lock in a statement that contains both fragments, so a test knows a
// competing call reached its fence without sleeping.
func outputWaitForLock(t *testing.T, s *db.Store, from, lock string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		var waiting int
		if err := s.Pool().QueryRow(t.Context(), `
			SELECT count(*) FROM pg_stat_activity
			WHERE wait_event_type = 'Lock'
				AND datname = current_database()
				AND application_name = current_setting('application_name')
				AND query ILIKE '%' || $1 || '%'
				AND query ILIKE '%' || $2 || '%'`, from, lock).Scan(&waiting); err != nil {
			t.Fatalf("inspect lock waits: %v", err)
		}
		if waiting > 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("no backend waited for %q %q", from, lock)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestStartCommandModes proves sync, stream and process rows are written
// without a process id by the code AllocateCommand uses, and that detached
// allocation still hands out ids and records captured.
func TestStartCommandModes(t *testing.T) {
	s := outputOpen(t)
	own := owner(t, s)
	sandboxID := commandSandboxFor(t, s, own)

	for _, mode := range []db.CommandMode{db.CommandModeSync, db.CommandModeStream, db.CommandModeProcess} {
		t.Run(string(mode), func(t *testing.T) {
			rec, err := s.StartCommand(t.Context(), own, db.StartCommandParams{
				SandboxID: sandboxID, Mode: mode, Command: "echo " + string(mode), Captured: true,
			})
			if err != nil {
				t.Fatalf("start: %v", err)
			}
			if rec.Mode != mode || rec.ProcessID != 0 || rec.Status != db.CommandStarting ||
				!rec.Captured || rec.OwnerID != own || rec.SandboxID != sandboxID ||
				rec.StoredStdout != 0 || rec.StoredStderr != 0 || rec.OutputCompleteAt != nil || rec.NodeStatus != "" {
				t.Fatalf("record = %+v", rec)
			}
			got, err := s.CommandByID(t.Context(), own, sandboxID, rec.CommandID)
			if err != nil || got.CommandID != rec.CommandID {
				t.Fatalf("read back: %+v %v", got, err)
			}
		})
	}
	if nullIDs := count(t, s, `SELECT count(*) FROM command_records WHERE process_id IS NULL`); nullIDs != 3 {
		t.Fatalf("rows without a process id = %d, want 3", nullIDs)
	}

	// Process ids stay a detached matter: StartCommand takes none and the
	// counter is untouched.
	d1 := commandAllocate(t, s, own, sandboxID, "sleep 1")
	if d1.ProcessID != 1 || d1.Mode != db.CommandModeDetached || d1.Captured {
		t.Fatalf("detached = %+v", d1)
	}
	d2, err := s.AllocateCommand(t.Context(), own, db.AllocateCommandParams{
		SandboxID: sandboxID, Command: "sleep 2", Captured: true,
	})
	if err != nil || d2.ProcessID != 2 || !d2.Captured {
		t.Fatalf("captured detached = %+v %v", d2, err)
	}

	t.Run("rejected", func(t *testing.T) {
		for _, mode := range []db.CommandMode{db.CommandModeDetached, "", "bogus"} {
			_, err := s.StartCommand(t.Context(), own, db.StartCommandParams{SandboxID: sandboxID, Mode: mode, Command: "x"})
			if !errors.Is(err, db.ErrInvalidCommandMode) {
				t.Fatalf("mode %q: %v, want ErrInvalidCommandMode", mode, err)
			}
		}
		if _, err := s.StartCommand(t.Context(), uuid.Nil(), db.StartCommandParams{SandboxID: sandboxID, Mode: db.CommandModeSync, Command: "x"}); !errors.Is(err, db.ErrNoOwner) {
			t.Fatalf("nil owner: %v", err)
		}
		other := owner(t, s)
		if _, err := s.StartCommand(t.Context(), other, db.StartCommandParams{SandboxID: sandboxID, Mode: db.CommandModeSync, Command: "x"}); !errors.Is(err, db.ErrNotFound) {
			t.Fatalf("foreign owner: %v, want ErrNotFound", err)
		}
		if _, err := s.StartCommand(t.Context(), own, db.StartCommandParams{SandboxID: "bx_unknown1", Mode: db.CommandModeSync, Command: "x"}); !errors.Is(err, db.ErrNotFound) {
			t.Fatalf("unknown sandbox: %v, want ErrNotFound", err)
		}
	})

	t.Run("text rules are shared", func(t *testing.T) {
		long := strings.Repeat("é", 40000) // 80000 bytes
		rec, err := s.StartCommand(t.Context(), own, db.StartCommandParams{SandboxID: sandboxID, Mode: db.CommandModeSync, Command: long})
		if err != nil {
			t.Fatalf("long command: %v", err)
		}
		if len(rec.Command) > 64*1024 || !strings.HasPrefix(long, rec.Command) || len(rec.Command) < 64*1024-1 {
			t.Fatalf("recorded command is %d bytes, want the 64 KiB prefix on a rune boundary", len(rec.Command))
		}
		for name, p := range map[string]db.StartCommandParams{
			"invalid utf-8": {SandboxID: sandboxID, Mode: db.CommandModeSync, Command: "a\xffb"},
			"nul":           {SandboxID: sandboxID, Mode: db.CommandModeSync, Command: "a\x00b"},
			"cwd nul":       {SandboxID: sandboxID, Mode: db.CommandModeSync, Command: "a", Cwd: new("/tmp\x00")},
		} {
			if _, err := s.StartCommand(t.Context(), own, p); !errors.Is(err, db.ErrInvalidCommand) {
				t.Fatalf("%s: %v, want ErrInvalidCommand", name, err)
			}
		}
	})

	t.Run("state check", func(t *testing.T) {
		genExec(t, s, `UPDATE sandboxes SET state = 'archived', stopped_at = now() WHERE id = $1`, sandboxID)
		_, err := s.StartCommand(t.Context(), own, db.StartCommandParams{SandboxID: sandboxID, Mode: db.CommandModeSync, Command: "x"})
		if !errors.Is(err, db.ErrInvalidState) {
			t.Fatalf("archived sandbox: %v, want ErrInvalidState", err)
		}
	})
}

// TestOutputAppendTwoWritersOneOffset races several writers, over two stores
// like two collectors, on one start offset: one wins and the rest are told
// what is stored.
func TestOutputAppendTwoWritersOneOffset(t *testing.T) {
	s := outputOpen(t)
	other := commandReopen(t, s)
	for round := range 5 {
		c := outputNew(t, s)
		const writers = 8
		var (
			wg      sync.WaitGroup
			results [writers]error
			stored  [writers]int64
		)
		for i := range writers {
			store := s
			if i%2 == 1 {
				store = other
			}
			wg.Go(func() {
				stored[i], results[i] = store.AppendSegment(c.ctx, db.AppendSegmentParams{
					SandboxID: c.sandbox, CommandID: c.id, Stream: db.StreamStdout,
					Start: 0, End: 10, Kind: db.SegmentData,
					Inline: bytes.Repeat([]byte{byte('a' + i)}, 10), Limits: outputUnlimited,
				})
			})
		}
		wg.Wait()
		wins := 0
		for i, err := range results {
			switch {
			case err == nil:
				wins++
				if stored[i] != 10 {
					t.Fatalf("round %d: winner stored = %d, want 10", round, stored[i])
				}
			case errors.Is(err, db.ErrOutputOffset):
				if stored[i] != 10 {
					t.Fatalf("round %d: loser was told stored = %d, want 10", round, stored[i])
				}
			default:
				t.Fatalf("round %d: writer %d: %v", round, i, err)
			}
		}
		if wins != 1 {
			t.Fatalf("round %d: %d writers won, want 1", round, wins)
		}
		if n := outputRows(t, s, c.id); n != 1 {
			t.Fatalf("round %d: %d segments, want 1", round, n)
		}
		if out, errOut := outputStored(t, s, c.id); out != 10 || errOut != 0 {
			t.Fatalf("round %d: stored = %d/%d, want 10/0", round, out, errOut)
		}
	}
}

// TestOutputAppendOffsetsAndReads walks data and gaps on both streams and
// reads them back, and checks every way a segment can miss the stored offset.
func TestOutputAppendOffsetsAndReads(t *testing.T) {
	s := outputOpen(t)
	c := outputNew(t, s)
	c.data(db.StreamStdout, 10)
	c.gap(db.StreamStdout, 20, db.GapNode)
	c.data(db.StreamStdout, 5)
	c.data(db.StreamStderr, 7)
	c.gap(db.StreamStderr, 3, db.GapBudget)

	if out, errOut := outputStored(t, s, c.id); out != 35 || errOut != 10 {
		t.Fatalf("stored = %d/%d, want 35/10", out, errOut)
	}

	for name, start := range map[string]int64{"gap ahead": 100, "overlap": 30, "before": 0} {
		stored, err := s.AppendSegment(t.Context(), db.AppendSegmentParams{
			SandboxID: c.sandbox, CommandID: c.id, Stream: db.StreamStdout,
			Start: start, End: start + 5, Kind: db.SegmentData,
			Inline: []byte("zzzzz"), Limits: outputUnlimited,
		})
		if !errors.Is(err, db.ErrOutputOffset) || stored != 35 {
			t.Fatalf("%s: stored=%d err=%v, want 35 and ErrOutputOffset", name, stored, err)
		}
	}
	if n := outputRows(t, s, c.id); n != 5 {
		t.Fatalf("segments = %d, want 5", n)
	}

	segs, err := s.SegmentsFrom(t.Context(), c.own, c.sandbox, c.id, db.StreamStdout, 0, 0, 0)
	if err != nil || len(segs) != 3 {
		t.Fatalf("stdout from 0: %d segments, %v", len(segs), err)
	}
	want := []struct {
		start, end int64
		kind       db.SegmentKind
		reason     db.GapReason
	}{{0, 10, db.SegmentData, ""}, {10, 30, db.SegmentGap, db.GapNode}, {30, 35, db.SegmentData, ""}}
	for i, w := range want {
		g := segs[i]
		if g.Start != w.start || g.End != w.end || g.Kind != w.kind || g.GapReason != w.reason ||
			g.CommandID != c.id || g.SandboxID != c.sandbox || g.OwnerID != c.own || g.Stream != db.StreamStdout {
			t.Fatalf("segment %d = %+v, want %+v", i, g, w)
		}
		if w.kind == db.SegmentData && (g.EncodedBytes != w.end-w.start || len(g.Inline) != int(w.end-w.start) || g.Spooled || g.ObjectKey != "") {
			t.Fatalf("data segment %d = %+v", i, g)
		}
		if w.kind == db.SegmentGap && (g.EncodedBytes != 0 || g.Inline != nil || g.ObjectKey != "") {
			t.Fatalf("gap segment %d = %+v", i, g)
		}
	}
	// From an offset: the segment that holds it first, none that end at it.
	for offset, first := range map[int64]int64{5: 0, 10: 10, 29: 10, 30: 30, 34: 30} {
		got, err := s.SegmentsFrom(t.Context(), c.own, c.sandbox, c.id, db.StreamStdout, offset, 0, 0)
		if err != nil || len(got) == 0 || got[0].Start != first {
			t.Fatalf("from %d: %+v %v, want first start %d", offset, got, err, first)
		}
	}
	if got, err := s.SegmentsFrom(t.Context(), c.own, c.sandbox, c.id, db.StreamStdout, 35, 0, 0); err != nil || len(got) != 0 {
		t.Fatalf("from the end: %+v %v, want none", got, err)
	}
	if got, err := s.SegmentsFrom(t.Context(), c.own, c.sandbox, c.id, db.StreamStdout, 0, 0, 2); err != nil || len(got) != 2 {
		t.Fatalf("limit 2: %d %v", len(got), err)
	}
	// before bounds the starts: a 1-byte read gets one segment, and a bound at
	// or below the offset is no bound.
	for _, tc := range []struct {
		offset, before int64
		want           int
	}{{0, 1, 1}, {0, 10, 1}, {0, 11, 2}, {5, 6, 1}, {10, 11, 1}, {10, 30, 1}, {30, 31, 1}, {0, 0, 3}, {10, 10, 2}, {10, 3, 2}} {
		got, err := s.SegmentsFrom(t.Context(), c.own, c.sandbox, c.id, db.StreamStdout, tc.offset, tc.before, 0)
		if err != nil || len(got) != tc.want {
			t.Fatalf("from %d before %d: %d segments, %v; want %d", tc.offset, tc.before, len(got), err, tc.want)
		}
	}
	if got, err := s.SegmentsFrom(t.Context(), c.own, c.sandbox, c.id, db.StreamStderr, 0, 0, 0); err != nil || len(got) != 2 || got[1].GapReason != db.GapBudget {
		t.Fatalf("stderr: %+v %v", got, err)
	}

	// Owner scope: foreign, unknown and deleted answer ErrNotFound.
	if _, err := s.SegmentsFrom(t.Context(), owner(t, s), c.sandbox, c.id, db.StreamStdout, 0, 0, 0); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("foreign owner: %v", err)
	}
	if _, err := s.SegmentsFrom(t.Context(), c.own, c.sandbox, "cmd_unknown", db.StreamStdout, 0, 0, 0); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("unknown command: %v", err)
	}
	if _, err := s.SegmentsFrom(t.Context(), c.own, c.sandbox, c.id, 3, 0, 0, 0); !errors.Is(err, db.ErrInvalidOutput) {
		t.Fatalf("bad stream: %v", err)
	}
	if _, _, err := s.AcceptSandboxDeletion(t.Context(), c.own, c.sandbox, db.DeletionExplicit); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SegmentsFrom(t.Context(), c.own, c.sandbox, c.id, db.StreamStdout, 0, 0, 0); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("deleted sandbox: %v", err)
	}
	if _, err := s.CommandByID(t.Context(), c.own, c.sandbox, c.id); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("CommandByID after deletion: %v", err)
	}
}

// TestOutputAppendRefusals covers what AppendSegment refuses outright and what
// it rejects as malformed.
func TestOutputAppendRefusals(t *testing.T) {
	s := outputOpen(t)
	own := owner(t, s)
	sandboxA := commandSandboxFor(t, s, own)
	sandboxB := commandSandboxFor(t, s, own)
	captured := outputStart(t, s, own, sandboxA, true)
	plain := outputStart(t, s, own, sandboxA, false)

	seg := func(sandbox, command string) db.AppendSegmentParams {
		return db.AppendSegmentParams{
			SandboxID: sandbox, CommandID: command, Stream: db.StreamStdout,
			Start: 0, End: 3, Kind: db.SegmentData, Inline: []byte("abc"), Limits: outputUnlimited,
		}
	}
	refused := map[string]db.AppendSegmentParams{
		"unknown command":       seg(sandboxA, "cmd_unknownxxxx"),
		"not captured":          seg(sandboxA, plain.id),
		"another sandbox":       seg(sandboxB, captured.id),
		"unknown sandbox":       seg("bx_unknown1", captured.id),
		"command of no sandbox": seg("", captured.id),
	}
	for name, p := range refused {
		_, err := s.AppendSegment(t.Context(), p)
		want := db.ErrOutputRefused
		if name == "command of no sandbox" {
			want = db.ErrInvalidOutput
		}
		if !errors.Is(err, want) {
			t.Fatalf("%s: %v, want %v", name, err, want)
		}
	}
	if n := count(t, s, `SELECT count(*) FROM command_output_segments`); n != 0 {
		t.Fatalf("refused appends left %d segments", n)
	}

	// Deleted sandbox.
	if _, _, err := s.AcceptSandboxDeletion(t.Context(), own, sandboxA, db.DeletionExplicit); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AppendSegment(t.Context(), seg(sandboxA, captured.id)); !errors.Is(err, db.ErrOutputRefused) {
		t.Fatalf("deleted sandbox: %v, want ErrOutputRefused", err)
	}

	// Malformed segments.
	live := outputStart(t, s, own, sandboxB, true)
	bad := map[string]func(*db.AppendSegmentParams){
		"empty range":           func(p *db.AppendSegmentParams) { p.End = p.Start },
		"negative start":        func(p *db.AppendSegmentParams) { p.Start, p.End = -1, 2 },
		"bad stream":            func(p *db.AppendSegmentParams) { p.Stream = 0 },
		"bad kind":              func(p *db.AppendSegmentParams) { p.Kind = "blob" },
		"data without payload":  func(p *db.AppendSegmentParams) { p.Inline = nil },
		"data with both":        func(p *db.AppendSegmentParams) { p.ObjectKey = "logs/o/s/c/1-0-x"; p.EncodedBytes = 3 },
		"data with a reason":    func(p *db.AppendSegmentParams) { p.GapReason = db.GapNode },
		"inline size lies":      func(p *db.AppendSegmentParams) { p.EncodedBytes = 99 },
		"spooled object":        func(p *db.AppendSegmentParams) { p.Inline, p.ObjectKey, p.EncodedBytes, p.Spooled = nil, "k", 3, true },
		"gap without a reason":  func(p *db.AppendSegmentParams) { p.Kind, p.Inline = db.SegmentGap, nil },
		"gap with a bad reason": func(p *db.AppendSegmentParams) { p.Kind, p.Inline, p.GapReason = db.SegmentGap, nil, "because" },
		"gap with data":         func(p *db.AppendSegmentParams) { p.Kind, p.GapReason = db.SegmentGap, db.GapLost },
	}
	for name, mutate := range bad {
		p := seg(sandboxB, live.id)
		mutate(&p)
		if _, err := s.AppendSegment(t.Context(), p); !errors.Is(err, db.ErrInvalidOutput) {
			t.Fatalf("%s: %v, want ErrInvalidOutput", name, err)
		}
	}
	if n := outputRows(t, s, live.id); n != 0 {
		t.Fatalf("malformed appends left %d segments", n)
	}
	// An object segment is valid and costs its size.
	if _, err := s.AppendSegment(t.Context(), db.AppendSegmentParams{
		SandboxID: sandboxB, CommandID: live.id, Stream: db.StreamStderr, Start: 0, End: 1 << 20,
		Kind: db.SegmentData, ObjectKey: "logs/o/s/c/2-0-abc", EncodedBytes: 4096, Limits: outputUnlimited,
	}); err != nil {
		t.Fatalf("object segment: %v", err)
	}
	segs, err := s.SegmentsFrom(t.Context(), own, sandboxB, live.id, db.StreamStderr, 0, 0, 0)
	if err != nil || len(segs) != 1 || segs[0].ObjectKey != "logs/o/s/c/2-0-abc" || segs[0].Inline != nil || segs[0].EncodedBytes != 4096 {
		t.Fatalf("object segment read back: %+v %v", segs, err)
	}
}

// TestOutputAppendSerializesWithDeletion proves the sandbox lock is the fence:
// an append waits for a deletion in progress and is refused once it committed,
// and a deletion waits for an append in progress. Appends against a deletion
// that is not held back are in TestOutputAppendersAgainstAccepts.
func TestOutputAppendSerializesWithDeletion(t *testing.T) {
	t.Run("append waits for the deletion", func(t *testing.T) {
		s := outputOpen(t)
		c := outputNew(t, s)
		tx, err := s.Pool().Begin(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		committed := false
		defer func() {
			if !committed {
				_ = tx.Rollback(context.WithoutCancel(t.Context()))
			}
		}()
		var locked int
		if err := tx.QueryRow(t.Context(), `SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE`, c.sandbox).Scan(&locked); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() {
			_, err := c.add(db.StreamStdout, 4, outputUnlimited, false)
			done <- err
		}()
		outputWaitForLock(t, s, "FROM sandboxes", "FOR NO KEY UPDATE")
		select {
		case err := <-done:
			t.Fatalf("append passed a locked sandbox: %v", err)
		default:
		}
		if _, err := tx.Exec(t.Context(), `UPDATE sandboxes SET deleted_at = now() WHERE id = $1`, c.sandbox); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(t.Context()); err != nil {
			t.Fatal(err)
		}
		committed = true
		select {
		case err := <-done:
			if !errors.Is(err, db.ErrOutputRefused) {
				t.Fatalf("append after the committed deletion: %v, want ErrOutputRefused", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("append did not finish after the deletion committed")
		}
		if n := outputRows(t, s, c.id); n != 0 {
			t.Fatalf("segments after a fenced append = %d, want 0", n)
		}
	})

	t.Run("deletion waits for the append", func(t *testing.T) {
		s := outputOpen(t)
		c := outputNew(t, s)
		tx, err := s.Pool().Begin(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		committed := false
		defer func() {
			if !committed {
				_ = tx.Rollback(context.WithoutCancel(t.Context()))
			}
		}()
		// What an append in progress holds.
		var locked int
		if err := tx.QueryRow(t.Context(), `SELECT 1 FROM sandboxes WHERE id = $1 FOR NO KEY UPDATE`, c.sandbox).Scan(&locked); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() {
			_, _, err := s.AcceptSandboxDeletion(t.Context(), c.own, c.sandbox, db.DeletionExplicit)
			done <- err
		}()
		outputWaitForLock(t, s, "FROM sandboxes", "FOR UPDATE")
		select {
		case err := <-done:
			t.Fatalf("deletion passed an append in progress: %v", err)
		default:
		}
		if err := tx.Commit(t.Context()); err != nil {
			t.Fatal(err)
		}
		committed = true
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("deletion: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("deletion did not finish")
		}
	})
}

// TestOutputBudget checks the hourly budget at its edges, in database time.
func TestOutputBudget(t *testing.T) {
	s := outputOpen(t)
	c := outputNew(t, s)
	lim := db.OutputLimits{HourlyBudget: 100}

	if _, err := c.add(db.StreamStdout, 60, lim, false); err != nil {
		t.Fatal(err)
	}
	if _, err := c.add(db.StreamStdout, 40, lim, false); err != nil {
		t.Fatalf("up to the budget exactly: %v", err)
	}
	stored, err := c.add(db.StreamStdout, 1, lim, false)
	if !errors.Is(err, db.ErrOutputBudget) {
		t.Fatalf("one byte over: stored=%d err=%v, want ErrOutputBudget", stored, err)
	}
	if n := outputRows(t, s, c.id); n != 2 {
		t.Fatalf("a refused append wrote a segment: %d rows", n)
	}
	if out, _ := outputStored(t, s, c.id); out != 100 {
		t.Fatalf("stored = %d after a refusal, want 100", out)
	}
	var used int64
	if err := s.Pool().QueryRow(t.Context(), `SELECT encoded_bytes FROM output_usage WHERE owner_id = $1`, c.own).Scan(&used); err != nil || used != 100 {
		t.Fatalf("usage = %d %v, want 100", used, err)
	}

	// The caller appends a gap, which costs nothing, and goes on later.
	c.gap(db.StreamStdout, 7, db.GapBudget)
	if err := s.Pool().QueryRow(t.Context(), `SELECT encoded_bytes FROM output_usage WHERE owner_id = $1`, c.own).Scan(&used); err != nil || used != 100 {
		t.Fatalf("usage after a gap = %d %v, want 100", used, err)
	}

	// Another account has its own budget; zero allows nothing; negative none.
	o := outputNew(t, s)
	if _, err := o.add(db.StreamStdout, 100, lim, false); err != nil {
		t.Fatalf("other account: %v", err)
	}
	if _, err := o.add(db.StreamStdout, 1, db.OutputLimits{HourlyBudget: 0}, false); !errors.Is(err, db.ErrOutputBudget) {
		t.Fatalf("zero budget: %v", err)
	}
	if _, err := o.add(db.StreamStdout, 1000, db.OutputLimits{HourlyBudget: -1}, false); err != nil {
		t.Fatalf("no budget: %v", err)
	}

	// A new hour has a new budget.
	genExec(t, s, `UPDATE output_usage SET hour = hour - interval '1 hour' WHERE owner_id = $1`, c.own)
	if _, err := c.add(db.StreamStdout, 100, lim, false); err != nil {
		t.Fatalf("next hour: %v", err)
	}
	if n := count(t, s, `SELECT count(*) FROM output_usage WHERE owner_id = $1`, c.own); n != 2 {
		t.Fatalf("usage rows = %d, want one per hour", n)
	}
	pruned, err := s.PruneOutputUsage(t.Context(), time.Now().Truncate(time.Hour))
	if err != nil || pruned != 1 {
		t.Fatalf("prune: %d %v, want the one old hour", pruned, err)
	}
}

// TestOutputBudgetConcurrent races writers of one account on many commands
// against a budget with room for exactly five of them.
func TestOutputBudgetConcurrent(t *testing.T) {
	s := outputOpen(t)
	own := owner(t, s)
	sandboxID := commandSandboxFor(t, s, own)
	const writers = 16
	cmds := make([]*outputCmd, writers)
	for i := range cmds {
		cmds[i] = outputStart(t, s, own, sandboxID, true)
	}
	var (
		wg      sync.WaitGroup
		results [writers]error
	)
	for i := range writers {
		wg.Go(func() {
			_, results[i] = cmds[i].add(db.StreamStdout, 20, db.OutputLimits{HourlyBudget: 100}, false)
		})
	}
	wg.Wait()
	ok := 0
	for i, err := range results {
		switch {
		case err == nil:
			ok++
		case errors.Is(err, db.ErrOutputBudget):
		default:
			t.Fatalf("writer %d: %v", i, err)
		}
	}
	if ok != 5 {
		t.Fatalf("%d appends passed a budget of five, want 5", ok)
	}
	var used int64
	if err := s.Pool().QueryRow(t.Context(), `SELECT encoded_bytes FROM output_usage WHERE owner_id = $1`, own).Scan(&used); err != nil || used != 100 {
		t.Fatalf("usage = %d %v, want 100", used, err)
	}
}
