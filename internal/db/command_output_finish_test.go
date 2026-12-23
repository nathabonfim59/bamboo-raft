package db_test

// FinishOutput, FinalizeCommand and the history reader of the output store.

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// outputExited is a final observation: exited with code, totals as given.
func outputExited(code int32, stdout, stderr int64) db.CommandObservation {
	return db.CommandObservation{
		Status: db.CommandExited, ExitCode: new(code),
		StdoutBytes: stdout, StderrBytes: stderr,
	}
}

// outputFinish is FinishOutput for c.
func outputFinish(c *outputCmd, nodeStatus string, obs db.CommandObservation) (db.CommandRecord, error) {
	return c.s.FinishOutput(c.ctx, db.FinishOutputParams{
		SandboxID: c.sandbox, CommandID: c.id, NodeStatus: nodeStatus, Observation: obs,
	})
}

// TestOutputFinishNeedsEveryByte: the end is refused while bytes are missing,
// accepted once they are stored, idempotent, and closes the stream for appends.
func TestOutputFinishNeedsEveryByte(t *testing.T) {
	s := outputOpen(t)
	c := outputNew(t, s)
	c.data(db.StreamStdout, 10)

	rec, err := outputFinish(c, "exited", outputExited(0, 20, 0))
	if !errors.Is(err, db.ErrOutputOffset) {
		t.Fatalf("finish with missing bytes: %v, want ErrOutputOffset", err)
	}
	if rec.StoredStdout != 10 || rec.OutputCompleteAt != nil || rec.NodeStatus != "" || rec.Status != db.CommandStarting {
		t.Fatalf("a refused finish changed the row: %+v", rec)
	}
	// Bytes of the other stream count too.
	c.data(db.StreamStdout, 10)
	if _, err := outputFinish(c, "exited", outputExited(0, 20, 5)); !errors.Is(err, db.ErrOutputOffset) {
		t.Fatalf("finish with missing stderr: %v, want ErrOutputOffset", err)
	}
	// More stored than the node says it wrote is no end either.
	if _, err := outputFinish(c, "exited", outputExited(0, 15, 0)); !errors.Is(err, db.ErrOutputOffset) {
		t.Fatalf("finish with too many bytes stored: %v, want ErrOutputOffset", err)
	}
	c.data(db.StreamStderr, 5)

	obs := outputExited(0, 20, 5)
	obs.OutputTruncated = true
	rec, err = outputFinish(c, "exited", obs)
	if err != nil {
		t.Fatalf("finish: %v", err)
	}
	if rec.Status != db.CommandExited || rec.ExitCode == nil || *rec.ExitCode != 0 || rec.NodeStatus != "exited" ||
		rec.OutputCompleteAt == nil || rec.FinishedAt == nil || rec.StdoutBytes != 20 || rec.StderrBytes != 5 ||
		!rec.OutputTruncated || rec.StoredStdout != 20 || rec.StoredStderr != 5 {
		t.Fatalf("finished row = %+v", rec)
	}

	// Idempotent: the same call, and a different one, change nothing.
	again, err := outputFinish(c, "exited", obs)
	if err != nil || !again.OutputCompleteAt.Equal(*rec.OutputCompleteAt) || again.UpdatedAt != rec.UpdatedAt {
		t.Fatalf("second finish: %+v %v", again, err)
	}
	other, err := outputFinish(c, "lost", db.CommandObservation{Status: db.CommandLost, StdoutBytes: 99})
	if err != nil || other.NodeStatus != "exited" || other.Status != db.CommandExited || other.StdoutBytes != 20 {
		t.Fatalf("finish after finish: %+v %v", other, err)
	}

	// Complete output takes no more segments, even one at the end.
	stored, err := c.s.AppendSegment(t.Context(), db.AppendSegmentParams{
		SandboxID: c.sandbox, CommandID: c.id, Stream: db.StreamStdout,
		Start: 20, End: 25, Kind: db.SegmentData, Inline: []byte("extra"), Limits: outputUnlimited,
	})
	if !errors.Is(err, db.ErrOutputOffset) || stored != 20 {
		t.Fatalf("append after finish: stored=%d err=%v, want 20 and ErrOutputOffset", stored, err)
	}
}

// TestOutputFinishRefusalsAndValidation covers the cases FinishOutput refuses.
func TestOutputFinishRefusalsAndValidation(t *testing.T) {
	s := outputOpen(t)
	own := owner(t, s)
	sandboxID := commandSandboxFor(t, s, own)
	plain := outputStart(t, s, own, sandboxID, false)
	c := outputStart(t, s, own, sandboxID, true)

	if _, err := outputFinish(plain, "exited", outputExited(0, 0, 0)); !errors.Is(err, db.ErrOutputRefused) {
		t.Fatalf("not captured: %v", err)
	}
	ghost := *c
	ghost.id = "cmd_unknownxxxx"
	if _, err := outputFinish(&ghost, "exited", outputExited(0, 0, 0)); !errors.Is(err, db.ErrOutputRefused) {
		t.Fatalf("unknown command: %v", err)
	}
	if _, err := outputFinish(c, "bogus", outputExited(0, 0, 0)); !errors.Is(err, db.ErrInvalidOutput) {
		t.Fatalf("bad node status: %v", err)
	}
	if _, err := outputFinish(c, "exited", db.CommandObservation{Status: db.CommandRunning}); !errors.Is(err, db.ErrInvalidCommandStatus) {
		t.Fatalf("running is no end: %v", err)
	}
	if _, err := outputFinish(c, "exited", db.CommandObservation{Status: db.CommandExited, StdoutBytes: -1}); !errors.Is(err, db.ErrInvalidCommand) {
		t.Fatalf("negative total: %v", err)
	}
	// Zero bytes is a complete output.
	rec, err := outputFinish(c, "stopped", db.CommandObservation{Status: db.CommandLost, OutputTruncated: true})
	if err != nil || rec.NodeStatus != "stopped" || rec.Status != db.CommandLost || rec.FinishedAt != nil || !rec.OutputTruncated || rec.OutputCompleteAt == nil {
		t.Fatalf("empty output finish: %+v %v", rec, err)
	}
	// A deleted sandbox refuses it.
	d := outputStart(t, s, own, sandboxID, true)
	if _, _, err := s.AcceptSandboxDeletion(t.Context(), own, sandboxID, db.DeletionExplicit); err != nil {
		t.Fatal(err)
	}
	if _, err := outputFinish(d, "exited", outputExited(0, 0, 0)); !errors.Is(err, db.ErrOutputRefused) {
		t.Fatalf("deleted sandbox: %v", err)
	}
}

// TestOutputFinalizeAndFinishOrder: the first final status wins whichever of
// FinalizeCommand and FinishOutput comes first, counts and truncation merge.
func TestOutputFinalizeAndFinishOrder(t *testing.T) {
	s := outputOpen(t)

	t.Run("finalize first", func(t *testing.T) {
		c := outputNew(t, s)
		c.data(db.StreamStdout, 4)
		fin, err := s.FinalizeCommand(t.Context(), c.own, c.sandbox, c.id, outputExited(3, 4, 0))
		if err != nil || fin.Status != db.CommandExited || fin.ExitCode == nil || *fin.ExitCode != 3 || fin.NodeStatus != "" || fin.OutputCompleteAt != nil {
			t.Fatalf("finalize: %+v %v", fin, err)
		}
		rec, err := outputFinish(c, "stopped", db.CommandObservation{Status: db.CommandLost, StdoutBytes: 4, OutputTruncated: true})
		if err != nil {
			t.Fatal(err)
		}
		if rec.Status != db.CommandExited || *rec.ExitCode != 3 || rec.NodeStatus != "stopped" || !rec.OutputTruncated ||
			rec.OutputCompleteAt == nil || !rec.FinishedAt.Equal(*fin.FinishedAt) {
			t.Fatalf("after finish: %+v", rec)
		}
	})

	t.Run("finish first", func(t *testing.T) {
		c := outputNew(t, s)
		rec, err := outputFinish(c, "lost", db.CommandObservation{Status: db.CommandLost, OutputTruncated: true})
		if err != nil {
			t.Fatal(err)
		}
		fin, err := s.FinalizeCommand(t.Context(), c.own, c.sandbox, c.id, outputExited(0, 7, 0))
		if err != nil {
			t.Fatal(err)
		}
		if fin.Status != db.CommandLost || fin.ExitCode != nil || fin.NodeStatus != "lost" || fin.StdoutBytes != 7 ||
			!fin.OutputTruncated || fin.OutputCompleteAt == nil || fin.FinishedAt != nil || rec.FinishedAt != nil {
			t.Fatalf("finalize after finish: %+v", fin)
		}
	})

	t.Run("running then final, by command id", func(t *testing.T) {
		c := outputNew(t, s)
		run, err := s.FinalizeCommand(t.Context(), c.own, c.sandbox, c.id, db.CommandObservation{Status: db.CommandRunning, PID: 42})
		if err != nil || run.Status != db.CommandRunning || run.PID != 42 || run.FinishedAt != nil {
			t.Fatalf("running: %+v %v", run, err)
		}
		sig := "SIGKILL"
		fin, err := s.FinalizeCommand(t.Context(), c.own, c.sandbox, c.id, db.CommandObservation{Status: db.CommandKilled, Signal: &sig})
		if err != nil || fin.Status != db.CommandKilled || fin.Signal == nil || fin.FinishedAt == nil {
			t.Fatalf("killed: %+v %v", fin, err)
		}
		late, err := s.FinalizeCommand(t.Context(), c.own, c.sandbox, c.id, outputExited(0, 3, 0))
		if err != nil || late.Status != db.CommandKilled || late.StdoutBytes != 3 {
			t.Fatalf("late observation: %+v %v", late, err)
		}
	})

	t.Run("by detached command id", func(t *testing.T) {
		own := owner(t, s)
		sandboxID := commandSandboxFor(t, s, own)
		rec := commandAllocate(t, s, own, sandboxID, "sleep 3")
		fin, err := s.FinalizeCommand(t.Context(), own, sandboxID, rec.CommandID, outputExited(0, 0, 0))
		if err != nil || fin.Status != db.CommandExited || fin.ProcessID != rec.ProcessID {
			t.Fatalf("finalize detached: %+v %v", fin, err)
		}
		// Observing by process id sees the same row and the same sticky status.
		obs, err := s.ObserveCommand(t.Context(), own, sandboxID, rec.ProcessID, db.CommandObservation{Status: db.CommandLost})
		if err != nil || obs.Status != db.CommandExited {
			t.Fatalf("observe after finalize: %+v %v", obs, err)
		}
	})

	t.Run("scope", func(t *testing.T) {
		c := outputNew(t, s)
		other := owner(t, s)
		otherSandbox := commandSandboxFor(t, s, other)
		cases := map[string]func() error{
			"foreign owner": func() error {
				_, err := s.FinalizeCommand(t.Context(), other, c.sandbox, c.id, outputExited(0, 0, 0))
				return err
			},
			"foreign sandbox": func() error {
				_, err := s.FinalizeCommand(t.Context(), c.own, otherSandbox, c.id, outputExited(0, 0, 0))
				return err
			},
			"unknown": func() error {
				_, err := s.FinalizeCommand(t.Context(), c.own, c.sandbox, "cmd_unknownxxxx", outputExited(0, 0, 0))
				return err
			},
			"empty id": func() error {
				_, err := s.FinalizeCommand(t.Context(), c.own, c.sandbox, "", outputExited(0, 0, 0))
				return err
			},
		}
		for name, run := range cases {
			if err := run(); !errors.Is(err, db.ErrNotFound) {
				t.Fatalf("%s: %v, want ErrNotFound", name, err)
			}
		}
		if _, err := s.FinalizeCommand(t.Context(), c.own, c.sandbox, c.id, db.CommandObservation{Status: db.CommandStarting}); !errors.Is(err, db.ErrInvalidCommandStatus) {
			t.Fatalf("starting is no observation: %v", err)
		}
	})
}

// TestOutputFinalizeRacesFinish runs both in both orders at once, many times:
// the end is one final status, whichever got in first, and the row is complete.
func TestOutputFinalizeRacesFinish(t *testing.T) {
	s := outputOpen(t)
	for round := range 20 {
		c := outputNew(t, s)
		c.data(db.StreamStdout, 3)
		var (
			wg           sync.WaitGroup
			finErr       error
			finishErr    error
			finishResult db.CommandRecord
		)
		wg.Go(func() {
			_, finErr = s.FinalizeCommand(c.ctx, c.own, c.sandbox, c.id, outputExited(7, 3, 0))
		})
		wg.Go(func() {
			finishResult, finishErr = outputFinish(c, "lost", db.CommandObservation{Status: db.CommandLost, StdoutBytes: 3, OutputTruncated: true})
		})
		wg.Wait()
		if finErr != nil || finishErr != nil {
			t.Fatalf("round %d: finalize %v, finish %v", round, finErr, finishErr)
		}
		got, err := s.CommandByID(t.Context(), c.own, c.sandbox, c.id)
		if err != nil {
			t.Fatal(err)
		}
		switch got.Status {
		case db.CommandExited:
			if got.ExitCode == nil || *got.ExitCode != 7 {
				t.Fatalf("round %d: exited without its code: %+v", round, got)
			}
		case db.CommandLost:
			if got.ExitCode != nil {
				t.Fatalf("round %d: lost with a code: %+v", round, got)
			}
		default:
			t.Fatalf("round %d: status %s", round, got.Status)
		}
		if got.NodeStatus != "lost" || got.OutputCompleteAt == nil || !got.OutputTruncated || got.StdoutBytes != 3 || finishResult.CommandID == "" {
			t.Fatalf("round %d: %+v", round, got)
		}
	}
}

// outputHistoryRow starts and ends one command of the given mode and text.
func outputHistoryRow(t *testing.T, s *db.Store, c *outputCmd, mode db.CommandMode, command string) db.CommandRecord {
	t.Helper()
	rec, err := s.StartCommand(t.Context(), c.own, db.StartCommandParams{SandboxID: c.sandbox, Mode: mode, Command: command})
	if err != nil {
		t.Fatalf("start %q: %v", command, err)
	}
	fin, err := s.FinalizeCommand(t.Context(), c.own, c.sandbox, rec.CommandID, outputExited(0, 0, 0))
	if err != nil {
		t.Fatalf("finalize %q: %v", command, err)
	}
	return fin
}

// outputHistoryIDs lists every id of a history query, walking the cursors.
func outputHistoryIDs(t *testing.T, s *db.Store, c *outputCmd, p db.CommandHistoryParams) []string {
	t.Helper()
	p.SandboxID = c.sandbox
	var ids []string
	for range 100 {
		page, next, err := s.CommandHistory(t.Context(), c.own, p)
		if err != nil {
			t.Fatalf("history: %v", err)
		}
		for _, r := range page {
			ids = append(ids, r.CommandID)
		}
		if next == nil {
			return ids
		}
		p.After = next
	}
	t.Fatal("history never ended")
	return nil
}

// TestOutputCommandHistory covers modes, the escaped substring, the ordering
// with ties, the cursor while rows are added and the scope rules.
func TestOutputCommandHistory(t *testing.T) {
	s := outputOpen(t)
	c := outputNew(t, s) // its own record stays 'starting': never listed

	t.Run("modes and starting", func(t *testing.T) {
		syncRow := outputHistoryRow(t, s, c, db.CommandModeSync, "echo sync")
		streamRow := outputHistoryRow(t, s, c, db.CommandModeStream, "echo stream")
		procRow := outputHistoryRow(t, s, c, db.CommandModeProcess, "setup.sh")
		det, err := s.AllocateCommand(t.Context(), c.own, db.AllocateCommandParams{SandboxID: c.sandbox, Command: "sleep 9"})
		if err != nil {
			t.Fatal(err)
		}
		// det is still starting: not history.
		all := outputHistoryIDs(t, s, c, db.CommandHistoryParams{})
		if slices.Contains(all, c.id) || slices.Contains(all, det.CommandID) || len(all) != 3 {
			t.Fatalf("history = %v, want the three finished rows only", all)
		}
		if _, err := s.ObserveCommand(t.Context(), c.own, c.sandbox, det.ProcessID, db.CommandObservation{Status: db.CommandRunning}); err != nil {
			t.Fatal(err)
		}
		if all = outputHistoryIDs(t, s, c, db.CommandHistoryParams{}); len(all) != 4 {
			t.Fatalf("history = %d rows, want 4 with the running one", len(all))
		}
		got := outputHistoryIDs(t, s, c, db.CommandHistoryParams{Modes: []db.CommandMode{db.CommandModeProcess}})
		if !slices.Equal(got, []string{procRow.CommandID}) {
			t.Fatalf("process only = %v", got)
		}
		got = outputHistoryIDs(t, s, c, db.CommandHistoryParams{Modes: []db.CommandMode{db.CommandModeSync, db.CommandModeStream, db.CommandModeDetached}})
		want := []string{syncRow.CommandID, streamRow.CommandID, det.CommandID}
		slices.Sort(got)
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Fatalf("commands = %v, want %v", got, want)
		}
		if _, _, err := s.CommandHistory(t.Context(), c.own, db.CommandHistoryParams{SandboxID: c.sandbox, Modes: []db.CommandMode{"bogus"}}); !errors.Is(err, db.ErrInvalidCommandMode) {
			t.Fatalf("bad mode: %v", err)
		}
	})

	t.Run("q is an escaped substring", func(t *testing.T) {
		own := owner(t, s)
		q := outputStart(t, s, own, commandSandboxFor(t, s, own), true)
		rows := map[string]db.CommandRecord{}
		for _, text := range []string{"echo 100%", "echo 100x", "a_b", "aXb", `copy c:\dir`, `copy c:/dir`, "ECHO Loud", "plain"} {
			rows[text] = outputHistoryRow(t, s, q, db.CommandModeSync, text)
		}
		cases := []struct {
			q    string
			want []string
		}{
			{"100%", []string{"echo 100%"}},
			{"%", []string{"echo 100%"}},
			{"a_b", []string{"a_b"}},
			{"_", []string{"a_b"}},
			{`c:\d`, []string{`copy c:\dir`}},
			{`\`, []string{`copy c:\dir`}},
			{`\%`, nil},
			{"echo", []string{"echo 100%", "echo 100x", "ECHO Loud"}},
			{"LOUD", []string{"ECHO Loud"}},
			{"no such text", nil},
			{"", []string{"echo 100%", "echo 100x", "a_b", "aXb", `copy c:\dir`, `copy c:/dir`, "ECHO Loud", "plain"}},
		}
		for _, tc := range cases {
			got := outputHistoryIDs(t, s, q, db.CommandHistoryParams{Q: tc.q})
			var want []string
			for _, text := range tc.want {
				want = append(want, rows[text].CommandID)
			}
			slices.Sort(got)
			slices.Sort(want)
			if !slices.Equal(got, want) {
				t.Fatalf("q=%q: got %d rows, want %d (%v)", tc.q, len(got), len(want), tc.want)
			}
		}
		if _, _, err := s.CommandHistory(t.Context(), q.own, db.CommandHistoryParams{SandboxID: q.sandbox, Q: "a\x00b"}); !errors.Is(err, db.ErrInvalidCommand) {
			t.Fatalf("NUL in q: %v", err)
		}
	})

	t.Run("order, ties and a cursor that stays put", func(t *testing.T) {
		own := owner(t, s)
		h := outputStart(t, s, own, commandSandboxFor(t, s, own), true)
		var made []string
		for i := range 9 {
			made = append(made, outputHistoryRow(t, s, h, db.CommandModeSync, fmt.Sprintf("row %d", i)).CommandID)
		}
		// Nine rows with one and the same creation time: the id breaks the tie.
		genExec(t, s, `UPDATE command_records SET created_at = '2026-01-01T00:00:00Z' WHERE id = ANY ($1)`, made)

		p := db.CommandHistoryParams{SandboxID: h.sandbox, Limit: 4}
		page1, next, err := s.CommandHistory(t.Context(), h.own, p)
		if err != nil || len(page1) != 4 || next == nil {
			t.Fatalf("page 1: %d %v %v", len(page1), next, err)
		}
		// Rows arrive between the pages: newer, so before the cursor's page 1.
		added := []string{
			outputHistoryRow(t, s, h, db.CommandModeSync, "late 1").CommandID,
			outputHistoryRow(t, s, h, db.CommandModeProcess, "late 2").CommandID,
		}
		p.After = next
		page2, next, err := s.CommandHistory(t.Context(), h.own, p)
		if err != nil || len(page2) != 4 || next == nil {
			t.Fatalf("page 2: %d %v %v", len(page2), next, err)
		}
		p.After = next
		page3, next, err := s.CommandHistory(t.Context(), h.own, p)
		if err != nil || len(page3) != 1 || next != nil {
			t.Fatalf("page 3: %d %v %v", len(page3), next, err)
		}
		var walked []string
		for _, page := range [][]db.CommandRecord{page1, page2, page3} {
			for _, r := range page {
				walked = append(walked, r.CommandID)
			}
		}
		// Descending by (created_at, id), nothing twice, nothing skipped, and
		// none of the rows added after page 1.
		wantOrder := slices.Clone(made)
		slices.Sort(wantOrder)
		slices.Reverse(wantOrder)
		if !slices.Equal(walked, wantOrder) {
			t.Fatalf("walked %v, want %v", walked, wantOrder)
		}
		for _, id := range added {
			if slices.Contains(walked, id) {
				t.Fatalf("row %s added after page 1 appeared in later pages", id)
			}
		}
		// A fresh walk sees all of them, the new ones first.
		fresh := outputHistoryIDs(t, s, h, db.CommandHistoryParams{Limit: 100})
		if len(fresh) != 11 || !slices.Contains(fresh[:2], added[0]) || !slices.Contains(fresh[:2], added[1]) {
			t.Fatalf("fresh walk = %v", fresh)
		}
		// Limits clamp.
		def, _, err := s.CommandHistory(t.Context(), h.own, db.CommandHistoryParams{SandboxID: h.sandbox})
		if err != nil || len(def) != 11 {
			t.Fatalf("default limit: %d %v", len(def), err)
		}
		one, _, err := s.CommandHistory(t.Context(), h.own, db.CommandHistoryParams{SandboxID: h.sandbox, Limit: -5})
		if err != nil || len(one) != 1 {
			t.Fatalf("limit -5 clamps to 1: %d %v", len(one), err)
		}
	})

	t.Run("time order", func(t *testing.T) {
		own := owner(t, s)
		h := outputStart(t, s, own, commandSandboxFor(t, s, own), true)
		for i := range 6 {
			outputHistoryRow(t, s, h, db.CommandModeSync, fmt.Sprintf("t%d", i))
			time.Sleep(2 * time.Millisecond)
		}
		page, _, err := s.CommandHistory(t.Context(), own, db.CommandHistoryParams{SandboxID: h.sandbox})
		if err != nil || len(page) != 6 {
			t.Fatalf("%d %v", len(page), err)
		}
		for i := 1; i < len(page); i++ {
			if page[i].CreatedAt.After(page[i-1].CreatedAt) {
				t.Fatal("history is not newest first")
			}
		}
		if page[0].Command != "t5" || !strings.HasPrefix(page[5].Command, "t0") {
			t.Fatalf("first %q last %q", page[0].Command, page[5].Command)
		}
	})

	t.Run("scope", func(t *testing.T) {
		if _, _, err := s.CommandHistory(t.Context(), owner(t, s), db.CommandHistoryParams{SandboxID: c.sandbox}); !errors.Is(err, db.ErrNotFound) {
			t.Fatalf("foreign owner: %v", err)
		}
		if _, _, err := s.CommandHistory(t.Context(), c.own, db.CommandHistoryParams{SandboxID: "bx_unknown1"}); !errors.Is(err, db.ErrNotFound) {
			t.Fatalf("unknown sandbox: %v", err)
		}
		if _, err := s.CommandByID(t.Context(), owner(t, s), c.sandbox, c.id); !errors.Is(err, db.ErrNotFound) {
			t.Fatalf("CommandByID foreign owner: %v", err)
		}
		if _, err := s.CommandByID(t.Context(), c.own, c.sandbox, "cmd_unknownxxxx"); !errors.Is(err, db.ErrNotFound) {
			t.Fatalf("CommandByID unknown: %v", err)
		}
		if _, _, err := s.AcceptSandboxDeletion(t.Context(), c.own, c.sandbox, db.DeletionExplicit); err != nil {
			t.Fatal(err)
		}
		if _, _, err := s.CommandHistory(t.Context(), c.own, db.CommandHistoryParams{SandboxID: c.sandbox}); !errors.Is(err, db.ErrNotFound) {
			t.Fatalf("deleted sandbox: %v", err)
		}
	})
}
