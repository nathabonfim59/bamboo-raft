package db_test

// Real-Postgres tests of the byte bound of a command history page. Gated by
// BBRAFT_TEST_DATABASE_URL through dbtest.Open; the memory test also by
// BBRAFT_TEST_MEMORY=1 (it measures the whole process).

import (
	"os"
	"runtime"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/db/dbtest"
)

// historyBytesText is the free text of a page.
func historyBytesText(page []db.CommandRecord) int {
	n := 0
	for _, r := range page {
		n += len(r.Command) + len(r.LogPath) + len(r.ErrLogPath) + len(r.NodeStatus)
		if r.Cwd != nil {
			n += len(*r.Cwd)
		}
	}
	return n
}

// TestCommandHistoryPageBytes: a page ends at the byte bound with a cursor (one
// row at least), the walk over the pages has every row once and in order, also
// with q and mode, and a row over the bound alone is still returned.
func TestCommandHistoryPageBytes(t *testing.T) {
	s := outputOpen(t)
	c := outputNew(t, s)
	// 30 rows of 64 KiB control characters, in two modes, and 5 short ones.
	big := strings.Repeat("\x01", 64<<10-8)
	var made []db.CommandRecord
	for i := range 30 {
		mode := db.CommandModeSync
		if i%3 == 0 {
			mode = db.CommandModeStream
		}
		made = append(made, outputHistoryRow(t, s, c, mode, big+string(rune('a'+i%26))+"-big"))
	}
	for range 5 {
		made = append(made, outputHistoryRow(t, s, c, db.CommandModeSync, "short"))
	}
	slices.Reverse(made) // newest first, as the pages come

	walk := func(t *testing.T, p db.CommandHistoryParams, bound int) (ids []string, pages int) {
		t.Helper()
		p.SandboxID = c.sandbox
		p.MaxBytes = bound
		for range 200 {
			page, next, err := s.CommandHistory(t.Context(), c.own, p)
			if err != nil {
				t.Fatal(err)
			}
			if len(page) == 0 {
				t.Fatal("a page of no rows while rows are left")
			}
			limit := bound
			if limit <= 0 {
				limit = db.HistoryPageMaxBytes
			}
			if text := historyBytesText(page); len(page) > 1 && text > limit {
				t.Fatalf("page of %d rows holds %d bytes of text, over %d", len(page), text, limit)
			}
			pages++
			for _, r := range page {
				ids = append(ids, r.CommandID)
			}
			if next == nil {
				return ids, pages
			}
			p.After = next
		}
		t.Fatal("history never ended")
		return nil, 0
	}
	idsOf := func(rows []db.CommandRecord, keep func(db.CommandRecord) bool) []string {
		var out []string
		for _, r := range rows {
			if keep == nil || keep(r) {
				out = append(out, r.CommandID)
			}
		}
		return out
	}

	t.Run("default bound", func(t *testing.T) {
		ids, pages := walk(t, db.CommandHistoryParams{Limit: 100}, 0)
		if !slices.Equal(ids, idsOf(made, nil)) {
			t.Fatalf("walked %d rows, want %d in the same order", len(ids), len(made))
		}
		// 30 rows of 64 KiB are 1.9 MiB: more than one page at the default bound.
		if pages < 2 {
			t.Fatalf("%d page(s): the default bound of %d bytes did not end a page", pages, db.HistoryPageMaxBytes)
		}
		first, next, err := s.CommandHistory(t.Context(), c.own, db.CommandHistoryParams{SandboxID: c.sandbox, Limit: 100})
		if err != nil || next == nil || historyBytesText(first) > db.HistoryPageMaxBytes || len(first) < 15 {
			t.Fatalf("first page: %d rows, %d bytes, cursor %v, %v", len(first), historyBytesText(first), next, err)
		}
	})
	t.Run("exactly at the bound and one over", func(t *testing.T) {
		// Two big rows are exactly 2*len; a bound of that holds them, one byte less holds one.
		two := len(made[5].Command) + len(made[6].Command)
		for _, tc := range []struct{ bound, rows int }{{len(made[5].Command), 1}, {two, 2}, {two - 1, 1}} {
			p := db.CommandHistoryParams{SandboxID: c.sandbox, Limit: 100, MaxBytes: tc.bound, After: &db.HistoryCursor{CreatedAt: made[4].CreatedAt, ID: made[4].CommandID}}
			page, next, err := s.CommandHistory(t.Context(), c.own, p)
			if err != nil || len(page) != tc.rows || next == nil {
				t.Fatalf("bound %d: %d rows, cursor %v, %v; want %d rows and a cursor", tc.bound, len(page), next, err, tc.rows)
			}
		}
	})
	t.Run("a row over the bound alone", func(t *testing.T) {
		ids, pages := walk(t, db.CommandHistoryParams{Limit: 100}, 1000)
		if !slices.Equal(ids, idsOf(made, nil)) || pages < 30 {
			t.Fatalf("walked %d rows in %d pages, want %d rows, a page for each big one", len(ids), pages, len(made))
		}
	})
	t.Run("with mode", func(t *testing.T) {
		ids, _ := walk(t, db.CommandHistoryParams{Limit: 7, Modes: []db.CommandMode{db.CommandModeStream}}, 300<<10)
		want := idsOf(made, func(r db.CommandRecord) bool { return r.Mode == db.CommandModeStream })
		if !slices.Equal(ids, want) || len(want) != 10 {
			t.Fatalf("stream rows: walked %d, want %d", len(ids), len(want))
		}
	})
	t.Run("with q", func(t *testing.T) {
		ids, _ := walk(t, db.CommandHistoryParams{Limit: 100, Q: "-big"}, 300<<10)
		want := idsOf(made, func(r db.CommandRecord) bool { return strings.HasSuffix(r.Command, "-big") })
		if !slices.Equal(ids, want) || len(want) != 30 {
			t.Fatalf("q rows: walked %d, want %d", len(ids), len(want))
		}
	})
}

// TestCommandHistoryPeakHeap measures the peak heap of one CommandHistory call
// over 100 rows of 64 KiB of control characters (about 6.4 MiB of text). With the
// byte bound a page keeps about 1 MiB of it; before, all of it (a command is at
// most 64 KiB, so 6.4 MiB is the most a page of 100 rows can hold). It fails when
// the page holds more than 1 MiB and a row, and when the peak heap passes 4 MiB:
// the old behaviour (MaxBytes very large) holds 6.4 MiB at the end of the call,
// over both. The collector runs often (GC percent 10) so the peak is the live
// set, not garbage. It logs the numbers. It measures the whole process, so it is
// alone (dbtest.OpenAlone) and gated: BBRAFT_TEST_MEMORY=1.
func TestCommandHistoryPeakHeap(t *testing.T) {
	if os.Getenv("BBRAFT_TEST_MEMORY") != "1" {
		t.Skip("set BBRAFT_TEST_MEMORY=1 to measure the memory of a history page")
	}
	s := dbtest.OpenAlone(t, "measures the heap of the whole process")
	node(t, s, "node-a", db.Resources{VCPUs: 64, MemoryMiB: 65536, DiskGiB: 2000})
	c := outputNew(t, s)
	big := strings.Repeat("\x01", 64<<10)
	for range 100 {
		outputHistoryRow(t, s, c, db.CommandModeSync, big)
	}

	defer debug.SetGCPercent(debug.SetGCPercent(10))
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	var (
		mu      sync.Mutex
		highest = before.HeapAlloc
		stop    = make(chan struct{})
		done    = make(chan struct{})
	)
	go func() {
		defer close(done)
		var m runtime.MemStats
		for {
			runtime.ReadMemStats(&m)
			mu.Lock()
			highest = max(highest, m.HeapAlloc)
			mu.Unlock()
			select {
			case <-stop:
				return
			case <-time.After(time.Millisecond):
			}
		}
	}()
	page, next, err := s.CommandHistory(t.Context(), c.own, db.CommandHistoryParams{SandboxID: c.sandbox, Limit: 100})
	// One more sample with the page still alive: what it holds is in it.
	var end runtime.MemStats
	runtime.ReadMemStats(&end)
	close(stop)
	<-done
	if err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	peak := max(highest, end.HeapAlloc) - before.HeapAlloc
	mu.Unlock()
	text := historyBytesText(page)
	t.Logf("one page: %d rows, %d bytes of text, more: %t, peak heap +%d KiB", len(page), text, next != nil, peak>>10)
	if text > db.HistoryPageMaxBytes+64<<10 {
		t.Errorf("the page holds %d bytes of text, want at most %d", text, db.HistoryPageMaxBytes+64<<10)
	}
	if next == nil {
		t.Errorf("a page of 100 rows of 64 KiB ended with no cursor")
	}
	if peak > 4<<20 {
		t.Fatalf("peak heap +%d KiB, want at most 4 MiB", peak>>10)
	}
}
