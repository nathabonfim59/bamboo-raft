package cmdlog_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/cmdlog"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

func TestSweepVerdict(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	ago := func(d time.Duration) *time.Time { return new(now.Add(-d)) }
	p := cmdlog.SweepParams{Now: now, Margin: 5 * time.Minute, MaxTimeout: 2 * time.Hour, CapturedGrace: 24 * time.Hour}

	tests := []struct {
		name          string
		c             db.SweepCommand
		lose          bool
		truncatedWant bool
	}{
		{"uncaptured sync, VM alive, young",
			db.SweepCommand{Mode: db.CommandModeSync, CreatedAt: now.Add(-time.Hour)}, false, true},
		{"uncaptured sync, VM alive, at timeout plus margin",
			db.SweepCommand{Mode: db.CommandModeSync, CreatedAt: now.Add(-2*time.Hour - 5*time.Minute)}, true, true},
		{"uncaptured sync, VM alive, just before",
			db.SweepCommand{Mode: db.CommandModeSync, CreatedAt: now.Add(-2*time.Hour - 5*time.Minute + time.Second)}, false, true},
		{"uncaptured stream and process follow the same rule",
			db.SweepCommand{Mode: db.CommandModeProcess, CreatedAt: now.Add(-3 * time.Hour)}, true, true},
		{"detached has no timeout",
			db.SweepCommand{Mode: db.CommandModeDetached, CreatedAt: now.Add(-1000 * time.Hour)}, false, true},
		{"captured, VM alive: the node's to finish",
			db.SweepCommand{Mode: db.CommandModeSync, Captured: true, CreatedAt: now.Add(-1000 * time.Hour)}, false, false},
		{"uncaptured, VM gone for the margin",
			db.SweepCommand{Mode: db.CommandModeSync, CreatedAt: now.Add(-time.Hour), GoneSince: ago(5 * time.Minute)}, true, true},
		{"uncaptured, VM gone shortly",
			db.SweepCommand{Mode: db.CommandModeSync, CreatedAt: now.Add(-time.Hour), GoneSince: ago(4 * time.Minute)}, false, true},
		{"uncaptured detached, VM gone",
			db.SweepCommand{Mode: db.CommandModeDetached, CreatedAt: now.Add(-time.Hour), GoneSince: ago(time.Hour)}, true, true},
		{"captured, VM gone 24 h",
			db.SweepCommand{Mode: db.CommandModeSync, Captured: true, CreatedAt: now.Add(-48 * time.Hour), GoneSince: ago(24 * time.Hour)}, true, false},
		{"captured, VM gone 23 h 59 min",
			db.SweepCommand{Mode: db.CommandModeSync, Captured: true, CreatedAt: now.Add(-48 * time.Hour), GoneSince: ago(24*time.Hour - time.Minute)}, false, false},
		{"captured detached, VM gone a week",
			db.SweepCommand{Mode: db.CommandModeDetached, Captured: true, CreatedAt: now.Add(-200 * time.Hour), GoneSince: ago(168 * time.Hour)}, true, false},
		{"the VM gone wins over age for a captured row",
			db.SweepCommand{Mode: db.CommandModeSync, Captured: true, CreatedAt: now.Add(-1000 * time.Hour), GoneSince: ago(time.Hour)}, false, false},
		// Suspended commands (memory snapshot row) and the margin after an erase.
		{"suspended, VM gone 30 days (uncaptured)",
			db.SweepCommand{Mode: db.CommandModeSync, CreatedAt: now.Add(-800 * time.Hour), GoneSince: ago(720 * time.Hour), Suspended: true}, false, true},
		{"suspended, captured, VM gone 30 days",
			db.SweepCommand{Mode: db.CommandModeDetached, Captured: true, CreatedAt: now.Add(-800 * time.Hour), GoneSince: ago(720 * time.Hour), Suspended: true}, false, false},
		{"erased 4 min ago, VM gone long before: margin counts from the erase",
			db.SweepCommand{Mode: db.CommandModeSync, CreatedAt: now.Add(-800 * time.Hour), GoneSince: ago(720 * time.Hour), ErasedAt: ago(4 * time.Minute)}, false, true},
		{"erased 5 min ago: lost",
			db.SweepCommand{Mode: db.CommandModeSync, CreatedAt: now.Add(-800 * time.Hour), GoneSince: ago(720 * time.Hour), ErasedAt: ago(5 * time.Minute)}, true, true},
		{"captured, erased 23 h ago: the long grace counts from the erase",
			db.SweepCommand{Mode: db.CommandModeDetached, Captured: true, CreatedAt: now.Add(-800 * time.Hour), GoneSince: ago(720 * time.Hour), ErasedAt: ago(23 * time.Hour)}, false, false},
		{"erase before the VM went away does not delay the margin",
			db.SweepCommand{Mode: db.CommandModeSync, CreatedAt: now.Add(-time.Hour), GoneSince: ago(10 * time.Minute), ErasedAt: ago(30 * time.Minute)}, true, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			lose, truncated := cmdlog.SweepVerdict(tt.c, p)
			if lose != tt.lose || truncated != tt.truncatedWant {
				t.Errorf("verdict = lose %v truncated %v, want %v %v", lose, truncated, tt.lose, tt.truncatedWant)
			}
		})
	}

	t.Run("zero parameters use the defaults", func(t *testing.T) {
		c := db.SweepCommand{Mode: db.CommandModeSync, Captured: true, CreatedAt: now.Add(-100 * time.Hour), GoneSince: ago(25 * time.Hour)}
		if lose, _ := cmdlog.SweepVerdict(c, cmdlog.SweepParams{Now: now}); !lose {
			t.Error("a captured row whose VM is gone 25 h is not lost with the defaults")
		}
		c.GoneSince = ago(23 * time.Hour)
		if lose, _ := cmdlog.SweepVerdict(c, cmdlog.SweepParams{Now: now}); lose {
			t.Error("a captured row whose VM is gone 23 h is lost with the defaults")
		}
	})
}

// sweepFake is a SweepStore over a fixed list of rows.
type sweepFake struct {
	rows       []db.SweepCommand
	lost       []string
	truncated  map[string]bool
	listErr    error
	loseErr    error
	alreadyEnd map[string]bool
	cutoffs    []time.Time
	pages      int
}

func (f *sweepFake) OpenCommandsForSweep(_ context.Context, createdBefore time.Time, afterID string, limit int) ([]db.SweepCommand, error) {
	f.pages++
	f.cutoffs = append(f.cutoffs, createdBefore)
	if f.listErr != nil {
		return nil, f.listErr
	}
	var out []db.SweepCommand
	for _, r := range f.rows {
		if r.CommandID > afterID && !r.CreatedAt.After(createdBefore) {
			out = append(out, r)
			if len(out) == limit {
				break
			}
		}
	}
	return out, nil
}

func (f *sweepFake) LoseCommand(_ context.Context, _, commandID string, truncated bool) (bool, error) {
	if f.loseErr != nil {
		return false, f.loseErr
	}
	if f.alreadyEnd[commandID] {
		return false, nil
	}
	f.lost = append(f.lost, commandID)
	if f.truncated == nil {
		f.truncated = map[string]bool{}
	}
	f.truncated[commandID] = truncated
	return true, nil
}

func TestSweepOnce(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	old := now.Add(-time.Hour) // inside the 2 h timeout: only the gone VM loses a row
	mk := func(i int, c db.SweepCommand) db.SweepCommand {
		c.CommandID = fmt.Sprintf("cmd_%03d", i)
		if c.CreatedAt.IsZero() {
			c.CreatedAt = old
		}
		return c
	}
	gone := new(now.Add(-time.Hour))
	var rows []db.SweepCommand
	// 25 rows, every third one is lost.
	for i := range 25 {
		c := db.SweepCommand{Mode: db.CommandModeSync}
		if i%3 == 0 {
			c.GoneSince = gone
		}
		rows = append(rows, mk(i, c))
	}
	// A row younger than the margin is not even listed.
	rows = append(rows, mk(99, db.SweepCommand{Mode: db.CommandModeSync, GoneSince: gone, CreatedAt: now.Add(-time.Minute)}))

	t.Run("walks every page", func(t *testing.T) {
		f := &sweepFake{rows: slices.Clone(rows)}
		res, err := cmdlog.SweepOnce(t.Context(), f, cmdlog.SweepParams{Now: now, Batch: 4})
		if err != nil {
			t.Fatal(err)
		}
		if res.Examined != 25 || res.Lost != 9 || len(f.lost) != 9 {
			t.Errorf("result = %+v, lost %v, want 25 examined and 9 lost", res, f.lost)
		}
		if f.pages < 7 {
			t.Errorf("pages = %d, want a page per Batch", f.pages)
		}
		if want := now.Add(-cmdlog.DefaultSweepMargin); !f.cutoffs[0].Equal(want) {
			t.Errorf("age filter = %v, want now minus the margin %v", f.cutoffs[0], want)
		}
		for id, truncated := range f.truncated {
			if !truncated {
				t.Errorf("%s lost without outputTruncated although it has no journal", id)
			}
		}
	})

	t.Run("a row that ended meanwhile is not counted", func(t *testing.T) {
		f := &sweepFake{rows: slices.Clone(rows), alreadyEnd: map[string]bool{"cmd_000": true}}
		res, err := cmdlog.SweepOnce(t.Context(), f, cmdlog.SweepParams{Now: now})
		if err != nil || res.Lost != 8 {
			t.Errorf("result = %+v, %v, want 8 lost", res, err)
		}
	})

	t.Run("store errors stop it with what was done", func(t *testing.T) {
		boom := errors.New("db: down")
		f := &sweepFake{rows: slices.Clone(rows), loseErr: boom}
		res, err := cmdlog.SweepOnce(t.Context(), f, cmdlog.SweepParams{Now: now})
		if !errors.Is(err, boom) || res.Lost != 0 || res.Examined != 1 {
			t.Errorf("lose error: %+v, %v", res, err)
		}
		f = &sweepFake{rows: slices.Clone(rows), listErr: boom}
		if _, err := cmdlog.SweepOnce(t.Context(), f, cmdlog.SweepParams{Now: now}); !errors.Is(err, boom) {
			t.Errorf("list error: %v", err)
		}
	})

	t.Run("a cancelled context stops it", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		f := &sweepFake{rows: slices.Clone(rows)}
		if _, err := cmdlog.SweepOnce(ctx, f, cmdlog.SweepParams{Now: now}); !errors.Is(err, context.Canceled) {
			t.Errorf("error = %v, want context.Canceled", err)
		}
		if f.pages != 0 {
			t.Errorf("listed %d pages under a cancelled context", f.pages)
		}
	})

	t.Run("an empty store", func(t *testing.T) {
		res, err := cmdlog.SweepOnce(t.Context(), &sweepFake{}, cmdlog.SweepParams{Now: now})
		if err != nil || res != (cmdlog.SweepResult{}) {
			t.Errorf("result = %+v, %v", res, err)
		}
	})
}
