package db_test

// Real-Postgres test of command ends a hostile guest reports. Gated by
// BBRAFT_TEST_DATABASE_URL through dbtest.Open; helpers are those of
// command_output_test.go.

import (
	"math"
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// TestCommandEndUntrusted: a signal or a time a row can't hold does not keep a
// command from getting its end, whoever records it.
func TestCommandEndUntrusted(t *testing.T) {
	s := outputOpen(t)
	ends := []struct {
		name string
		end  func(c *outputCmd, obs db.CommandObservation) (db.CommandRecord, error)
	}{
		{"FinishOutput", func(c *outputCmd, obs db.CommandObservation) (db.CommandRecord, error) {
			return outputFinish(c, "exited", obs)
		}},
		{"FinalizeCommand", func(c *outputCmd, obs db.CommandObservation) (db.CommandRecord, error) {
			return s.FinalizeCommand(c.ctx, c.own, c.sandbox, c.id, obs)
		}},
	}
	for _, tc := range []struct {
		name string
		obs  db.CommandObservation
	}{
		{"signal with NUL", db.CommandObservation{Signal: new("SIG\x00KILL")}},
		{"signal of 1000 bytes", db.CommandObservation{Signal: new(strings.Repeat("S", 1000))}},
		// timestamptz refuses this one.
		{"times out of range", db.CommandObservation{StartedAt: new(time.UnixMilli(1e16)), FinishedAt: new(time.UnixMilli(1e16))}},
		// The driver's microseconds wrap, so the row would silently say 1969.
		{"largest times", db.CommandObservation{StartedAt: new(time.UnixMilli(math.MaxInt64)), FinishedAt: new(time.UnixMilli(math.MaxInt64))}},
	} {
		for _, end := range ends {
			t.Run(end.name+"/"+tc.name, func(t *testing.T) {
				c := outputNew(t, s)
				before, err := s.CommandByID(c.ctx, c.own, c.sandbox, c.id)
				if err != nil {
					t.Fatal(err)
				}
				obs := tc.obs
				obs.Status = db.CommandKilled
				if _, err := end.end(c, obs); err != nil {
					t.Fatalf("the end was refused: %v", err)
				}
				rec, err := s.CommandByID(c.ctx, c.own, c.sandbox, c.id)
				if err != nil {
					t.Fatal(err)
				}
				if rec.Status != db.CommandKilled || rec.Signal != nil {
					t.Errorf("status %s, has a signal: %t", rec.Status, rec.Signal != nil)
				}
				if !rec.StartedAt.Equal(before.StartedAt) {
					t.Errorf("started %s, want %s", rec.StartedAt, before.StartedAt)
				}
				if rec.FinishedAt == nil || time.Since(*rec.FinishedAt).Abs() > time.Hour {
					t.Errorf("finished %v, want about now", rec.FinishedAt)
				}
				if done := rec.OutputCompleteAt != nil; done != (end.name == "FinishOutput") {
					t.Errorf("output complete: %t", done)
				}
			})
		}
	}
}
