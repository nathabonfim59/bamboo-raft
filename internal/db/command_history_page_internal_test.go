package db

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// historyPageSource serves rows like a query result and counts how many were
// asked for: what the loop does not ask for is never decoded.
type historyPageSource struct {
	rows  []CommandRecord
	asked int
}

func (s *historyPageSource) next() (CommandRecord, bool, error) {
	if s.asked >= len(s.rows) {
		return CommandRecord{}, false, nil
	}
	s.asked++
	return s.rows[s.asked-1], true, nil
}

// historyPageRows makes rows newest first whose free text is the given sizes.
func historyPageRows(sizes ...int) []CommandRecord {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	rows := make([]CommandRecord, len(sizes))
	for i, n := range sizes {
		rows[i] = CommandRecord{
			CommandID: fmt.Sprintf("cmd_%04d", i),
			CreatedAt: base.Add(-time.Duration(i) * time.Second),
			Command:   strings.Repeat("\x01", n),
		}
	}
	return rows
}

// TestCollectHistoryPage: a page ends at the row limit or when the next row would
// pass the byte bound, at exactly and one over each, keeps at least one row,
// and asks for one row beyond what it keeps and no more.
func TestCollectHistoryPage(t *testing.T) {
	for _, tc := range []struct {
		name     string
		sizes    []int
		limit    int
		maxBytes int
		kept     int
		cursor   bool // another row follows
		asked    int
	}{
		{"no rows", nil, 20, 100, 0, false, 0},
		{"all fit", []int{10, 10, 10}, 20, 100, 3, false, 3},
		{"exactly at the bound", []int{50, 50}, 20, 100, 2, false, 2},
		{"exactly at the bound, one more follows", []int{50, 50, 1}, 20, 100, 2, true, 3},
		{"one byte over the bound", []int{50, 51}, 20, 100, 1, true, 2},
		{"first row over the bound is kept alone", []int{500, 1}, 20, 100, 1, true, 2},
		{"only row over the bound", []int{500}, 20, 100, 1, false, 1},
		{"stops at the row that passes, the rest is not asked", []int{30, 30, 30, 30, 30, 30, 30}, 20, 100, 3, true, 4},
		{"row limit before the bound", []int{1, 1, 1, 1}, 2, 1000, 2, true, 3},
		{"row limit with no row after it", []int{1, 1}, 2, 1000, 2, false, 2},
		{"a small row after a big one is not skipped to", []int{60, 60, 1}, 20, 100, 1, true, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := &historyPageSource{rows: historyPageRows(tc.sizes...)}
			page, cursor, err := collectHistoryPage(src.next, tc.limit, tc.maxBytes)
			if err != nil {
				t.Fatal(err)
			}
			if len(page) != tc.kept || (cursor != nil) != tc.cursor || src.asked != tc.asked {
				t.Fatalf("kept %d, cursor %t, rows asked for %d; want %d, %t, %d",
					len(page), cursor != nil, src.asked, tc.kept, tc.cursor, tc.asked)
			}
			if cursor != nil {
				last := page[len(page)-1]
				if cursor.ID != last.CommandID || !cursor.CreatedAt.Equal(last.CreatedAt) {
					t.Errorf("cursor %+v is not the last kept row %s", cursor, last.CommandID)
				}
			}
		})
	}
}

// TestCollectHistoryPageErrors: an error from the source ends the page with it.
func TestCollectHistoryPageErrors(t *testing.T) {
	calls := 0
	_, _, err := collectHistoryPage(func() (CommandRecord, bool, error) {
		calls++
		if calls == 3 {
			return CommandRecord{}, false, errHistoryPageTest
		}
		return CommandRecord{Command: "x"}, true, nil
	}, 20, 100)
	if err != errHistoryPageTest {
		t.Fatalf("err = %v", err)
	}
}

var errHistoryPageTest = fmt.Errorf("source failed")

// TestHistoryPagesWalk follows the cursors over a result like the query does
// (rows after the cursor, newest first): every row comes once, in order, with
// no page over the bound unless it is one row.
func TestHistoryPagesWalk(t *testing.T) {
	const bound = 1000
	var sizes []int
	for i := range 200 {
		// Sizes from 0 to 1500, so some rows are over the bound alone.
		sizes = append(sizes, (i*397)%1501)
	}
	all := historyPageRows(sizes...)
	for _, limit := range []int{1, 7, 20, 100} {
		t.Run(fmt.Sprintf("limit %d", limit), func(t *testing.T) {
			var walked []string
			var after *HistoryCursor
			for page := range 1000 {
				var rest []CommandRecord
				for _, r := range all {
					if after == nil || r.CreatedAt.Before(after.CreatedAt) {
						rest = append(rest, r)
					}
				}
				src := &historyPageSource{rows: rest}
				got, next, err := collectHistoryPage(src.next, limit, bound)
				if err != nil || len(got) == 0 && len(rest) > 0 {
					t.Fatalf("page %d: %d rows, %v", page, len(got), err)
				}
				text := 0
				for _, r := range got {
					walked = append(walked, r.CommandID)
					text += historyTextBytes(&r)
				}
				if len(got) > 1 && text > bound {
					t.Fatalf("page %d holds %d bytes of text in %d rows, over %d", page, text, len(got), bound)
				}
				if next == nil {
					break
				}
				after = next
			}
			if len(walked) != len(all) {
				t.Fatalf("walked %d rows, want %d", len(walked), len(all))
			}
			for i, id := range walked {
				if id != all[i].CommandID {
					t.Fatalf("row %d is %s, want %s (skipped or doubled)", i, id, all[i].CommandID)
				}
			}
		})
	}
}
