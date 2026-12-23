package db_test

// Real-Postgres tests of the log sink's records (migration 00035): the ship
// decision of an append, the shipped-until bound, the event shipper and the
// sink step of a deletion. Gated by BBRAFT_TEST_DATABASE_URL through
// dbtest.Open. Helpers carry the sink prefix.

import (
	"bytes"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// sinkWindow is the append's window in these tests.
const sinkWindow = 2 * time.Minute

// sinkAppend appends n bytes of data with the sink asked.
func sinkAppend(t *testing.T, c *outputCmd, n int) db.AppendResult {
	t.Helper()
	res, err := c.s.AppendSegmentShip(c.ctx, db.AppendSegmentParams{
		SandboxID: c.sandbox, CommandID: c.id, Stream: db.StreamStdout,
		Start: c.next[db.StreamStdout], End: c.next[db.StreamStdout] + int64(n),
		Kind: db.SegmentData, Inline: bytes.Repeat([]byte{'s'}, n), Limits: outputUnlimited,
		SinkWindow: sinkWindow,
	})
	if err != nil {
		t.Fatalf("append: %v", err)
	}
	c.next[db.StreamStdout] = res.Stored
	return res
}

// sinkBoundOf reads a sandbox's bound and retention straight from the row.
func sinkBoundOf(t *testing.T, s *db.Store, sandbox string) (until *time.Time, retentionUS *int64) {
	t.Helper()
	if err := s.Pool().QueryRow(t.Context(), `SELECT sink_output_until, sink_retention_us FROM sandboxes WHERE id = $1`,
		sandbox).Scan(&until, &retentionUS); err != nil {
		t.Fatal(err)
	}
	return until, retentionUS
}

// sinkDBNow is the database's time.
func sinkDBNow(t *testing.T, s *db.Store) time.Time {
	t.Helper()
	var now time.Time
	if err := s.Pool().QueryRow(t.Context(), `SELECT now()`).Scan(&now); err != nil {
		t.Fatal(err)
	}
	return now
}

// TestAppendShipDecision: an append ships output of a sandbox with monitoring
// on whose account has no zero data retention, and then only; a gap and an append without a window never ship and write nothing.
func TestAppendShipDecision(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(t *testing.T, s *db.Store, c *outputCmd)
		ship  bool
	}{
		{"shipped", func(*testing.T, *db.Store, *outputCmd) {}, true},
		{"sandbox monitoring off", func(t *testing.T, s *db.Store, c *outputCmd) {
			if _, err := s.Pool().Exec(t.Context(), `UPDATE sandboxes SET monitoring = false WHERE id = $1`, c.sandbox); err != nil {
				t.Fatal(err)
			}
		}, false},
		{"zero data retention", func(t *testing.T, s *db.Store, c *outputCmd) {
			zdrSet(t, s, c.own, db.RetentionZDR, true)
		}, false},
		{"account monitoring off: existing sandboxes keep theirs", func(t *testing.T, s *db.Store, c *outputCmd) {
			zdrSet(t, s, c.own, db.RetentionMonitoringOff, true)
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := outputOpen(t)
			s.SetSinkRetention(3 * time.Hour)
			c := outputNew(t, s)
			tc.setup(t, s, c)
			before := sinkDBNow(t, s)
			res := sinkAppend(t, c, 10)
			if res.Stored != 10 || res.Sink.Ship != tc.ship {
				t.Fatalf("append = %+v, want ship %v", res, tc.ship)
			}
			until, ret := sinkBoundOf(t, s, c.sandbox)
			if !tc.ship {
				if until != nil || ret != nil {
					t.Fatalf("a bound was written for output that is not shipped: %v %v", until, ret)
				}
				return
			}
			if res.Sink.Owner != c.own || res.Sink.Mode != db.CommandModeSync {
				t.Errorf("decision %+v", res.Sink)
			}
			if until == nil || until.Before(before.Add(sinkWindow)) || ret == nil || *ret != (3*time.Hour).Microseconds() {
				t.Fatalf("bound %v retention %v, want at least %s and 3 h", until, ret, before.Add(sinkWindow))
			}
		})
	}
	t.Run("gap and no window", func(t *testing.T) {
		s := outputOpen(t)
		c := outputNew(t, s)
		c.gap(db.StreamStdout, 5, db.GapNode)
		c.data(db.StreamStdout, 5) // AppendSegment: no window
		res, err := s.AppendSegmentShip(c.ctx, db.AppendSegmentParams{
			SandboxID: c.sandbox, CommandID: c.id, Stream: db.StreamStdout, Start: 10, End: 20,
			Kind: db.SegmentGap, GapReason: db.GapNode, SinkWindow: sinkWindow,
		})
		if err != nil || res.Sink.Ship {
			t.Fatalf("gap with a window = %+v, %v", res, err)
		}
		if until, _ := sinkBoundOf(t, s, c.sandbox); until != nil {
			t.Fatalf("bound %v", until)
		}
	})
}

// TestAppendShipAfterZDRCommit: an append after the commit that turned zero
// data retention on is never shipped, although the append reads the setting
// without a lock: READ COMMITTED reads it as of the statement.
func TestAppendShipAfterZDRCommit(t *testing.T) {
	s := outputOpen(t)
	c := outputNew(t, s)
	if res := sinkAppend(t, c, 4); !res.Sink.Ship {
		t.Fatalf("before: %+v", res)
	}
	zdrSet(t, s, c.own, db.RetentionZDR, true)
	for range 3 {
		if res := sinkAppend(t, c, 4); res.Sink.Ship {
			t.Fatalf("an append after the enable commit ships: %+v", res)
		}
	}
	zdrSet(t, s, c.own, db.RetentionZDR, false)
	if res := sinkAppend(t, c, 4); !res.Sink.Ship {
		t.Fatalf("after turning it off: %+v", res)
	}
}

// TestAppendShipBoundWrites: the bound is written at most once per half window
// (a busy sandbox does not write its row per segment), never moves back, and
// is never earlier than a commit it covers plus half a window.
func TestAppendShipBoundWrites(t *testing.T) {
	s := outputOpen(t)
	c := outputNew(t, s)
	sinkAppend(t, c, 1)
	first, _ := sinkBoundOf(t, s, c.sandbox)
	for range 20 {
		commit := sinkDBNow(t, s)
		sinkAppend(t, c, 1)
		got, _ := sinkBoundOf(t, s, c.sandbox)
		if !got.Equal(*first) {
			t.Fatalf("the bound was written again within half a window: %s then %s", first, got)
		}
		if got.Before(commit.Add(sinkWindow / 2)) {
			t.Fatalf("bound %s is less than half a window after a commit at %s", got, commit)
		}
	}
	// Half a window later (moved back by hand) the next append writes again.
	if _, err := s.Pool().Exec(t.Context(), `UPDATE sandboxes SET sink_output_until = now() + interval '59 seconds' WHERE id = $1`, c.sandbox); err != nil {
		t.Fatal(err)
	}
	commit := sinkDBNow(t, s)
	sinkAppend(t, c, 1)
	if got, _ := sinkBoundOf(t, s, c.sandbox); got.Before(commit.Add(sinkWindow)) {
		t.Fatalf("bound %s after a stale one, want at least %s", got, commit.Add(sinkWindow))
	}
	// A bound further ahead (the tracker's) is never moved back.
	if _, err := s.Pool().Exec(t.Context(), `UPDATE sandboxes SET sink_output_until = now() + interval '1 hour' WHERE id = $1`, c.sandbox); err != nil {
		t.Fatal(err)
	}
	ahead, _ := sinkBoundOf(t, s, c.sandbox)
	sinkAppend(t, c, 1)
	if got, _ := sinkBoundOf(t, s, c.sandbox); !got.Equal(*ahead) {
		t.Fatalf("the bound moved from %s to %s", ahead, got)
	}
}

// TestExtendSinkOutput: the tracker's write moves existing bounds forward,
// deleted sandboxes included, and never creates or moves one back.
func TestExtendSinkOutput(t *testing.T) {
	s := outputOpen(t)
	shipped := outputNew(t, s)
	sinkAppend(t, shipped, 1)
	never := outputNew(t, s)
	before, _ := sinkBoundOf(t, s, shipped.sandbox)
	if _, _, err := s.AcceptSandboxDeletion(t.Context(), shipped.own, shipped.sandbox, db.DeletionExplicit); err != nil {
		t.Fatal(err)
	}
	later := before.Add(time.Hour)
	if err := s.ExtendSinkOutput(t.Context(), []string{never.sandbox, shipped.sandbox, shipped.sandbox}, later); err != nil {
		t.Fatal(err)
	}
	if got, _ := sinkBoundOf(t, s, shipped.sandbox); !got.Equal(later) {
		t.Fatalf("deleted sandbox's bound %v, want %s", got, later)
	}
	if got, _ := sinkBoundOf(t, s, never.sandbox); got != nil {
		t.Fatalf("a bound was created: %v", got)
	}
	if err := s.ExtendSinkOutput(t.Context(), []string{shipped.sandbox}, *before); err != nil {
		t.Fatal(err)
	}
	if got, _ := sinkBoundOf(t, s, shipped.sandbox); !got.Equal(later) {
		t.Fatalf("the bound moved back to %v", got)
	}
}

// sinkEvent inserts an event with data and returns its id.
func sinkEvent(t *testing.T, s *db.Store, own uuid.UUID, sandbox, data string, age time.Duration) int64 {
	t.Helper()
	var id int64
	if err := s.Pool().QueryRow(t.Context(), `
		INSERT INTO sandbox_events (sandbox_id, owner_id, type, data, created_at)
		VALUES ($1, $2, 'sandbox.ready', $3, now() - $4 * interval '1 microsecond') RETURNING id`,
		sandbox, own, data, age.Microseconds()).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}

// TestShipSandboxEvents: the shipper returns the events of a live sandbox
// with monitoring on and an account without zero data retention, marks every
// event it looked at (the others too) and never returns one twice; an event
// older than the replay age is marked and not returned.
func TestShipSandboxEvents(t *testing.T) {
	s := outputOpen(t)
	ok := outputNew(t, s)
	deleted := outputNew(t, s)
	quiet := outputNew(t, s)
	zdr := outputNew(t, s)
	if _, err := s.Pool().Exec(t.Context(), `UPDATE sandboxes SET monitoring = false WHERE id = $1`, quiet.sandbox); err != nil {
		t.Fatal(err)
	}
	zdrSet(t, s, zdr.own, db.RetentionZDR, true)
	// Earlier events (the create, ...) are not part of this test.
	if _, err := s.Pool().Exec(t.Context(), `UPDATE sandbox_events SET sink_shipped_at = now()`); err != nil {
		t.Fatal(err)
	}
	want := sinkEvent(t, s, ok.own, ok.sandbox, `{"note": "plantedShippable"}`, 0)
	sinkEvent(t, s, ok.own, ok.sandbox, `{"note": "plantedTooOld42"}`, 2*time.Hour)
	sinkEvent(t, s, deleted.own, deleted.sandbox, `{"note": "plantedDeleted42"}`, 0)
	sinkEvent(t, s, quiet.own, quiet.sandbox, `{"note": "plantedMonitoringOff42"}`, 0)
	sinkEvent(t, s, zdr.own, zdr.sandbox, `{"note": "plantedZDR42"}`, 0)
	if _, _, err := s.AcceptSandboxDeletion(t.Context(), deleted.own, deleted.sandbox, db.DeletionExplicit); err != nil {
		t.Fatal(err)
	}
	// The deletion wrote an event of its own: it is of a deleted sandbox too.
	var shipped []db.SandboxEvent
	marked := 0
	for {
		res, err := s.ShipSandboxEvents(t.Context(), 2, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		if res.Marked == 0 {
			break
		}
		marked += res.Marked
		shipped = append(shipped, res.Events...)
	}
	if marked != 6 {
		t.Errorf("%d events marked, want 6", marked)
	}
	if len(shipped) != 1 || shipped[0].ID != want || !strings.Contains(shipped[0].Data, "plantedShippable") ||
		shipped[0].SandboxID != ok.sandbox || shipped[0].OwnerID != ok.own {
		t.Fatalf("shipped %+v, want only event %d", shipped, want)
	}
	if n := count(t, s, `SELECT count(*) FROM sandbox_events WHERE sink_shipped_at IS NULL`); n != 0 {
		t.Fatalf("%d events left unmarked", n)
	}
}

// TestShipSandboxEventsRace: two shippers at once never return one event twice
// and together return every one.
func TestShipSandboxEventsRace(t *testing.T) {
	s := outputOpen(t)
	c := outputNew(t, s)
	if _, err := s.Pool().Exec(t.Context(), `UPDATE sandbox_events SET sink_shipped_at = now()`); err != nil {
		t.Fatal(err)
	}
	const n = 300
	if _, err := s.Pool().Exec(t.Context(), `
		INSERT INTO sandbox_events (sandbox_id, owner_id, type, data)
		SELECT $1, $2, 'sandbox.ready', '{}' FROM generate_series(1, $3)`, c.sandbox, c.own, n); err != nil {
		t.Fatal(err)
	}
	var (
		mu  sync.Mutex
		got []int64
		wg  sync.WaitGroup
	)
	errs := make(chan error, 2)
	for range 2 {
		wg.Go(func() {
			for {
				res, err := s.ShipSandboxEvents(t.Context(), 7, time.Hour)
				if err != nil {
					errs <- err
					return
				}
				if res.Marked == 0 {
					return
				}
				mu.Lock()
				for _, e := range res.Events {
					got = append(got, e.ID)
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	slices.Sort(got)
	if len(got) != n || len(slices.Compact(slices.Clone(got))) != n {
		t.Fatalf("%d events shipped (%d distinct), want %d once each", len(got), len(slices.Compact(slices.Clone(got))), n)
	}
}

// sinkStep reads the sink step of an operation; ok is false without one.
func sinkStep(t *testing.T, s *db.Store, opID string) (notBefore time.Time, retentionUS int64, ok bool) {
	t.Helper()
	err := s.Pool().QueryRow(t.Context(), `
		SELECT not_before, sink_retention_us FROM deletion_steps WHERE operation_id = $1 AND step = 'sink'`,
		opID).Scan(&notBefore, &retentionUS)
	if err != nil {
		return time.Time{}, 0, false
	}
	return notBefore, retentionUS, true
}

// TestSinkDeletionStep: a deletion of a sandbox with shipped output gets a
// sink step that may start at the bound plus the larger of the recorded and
// the accepting retention plus the margin, and its operation's expected time
// says so; without shipped output there is none; a zero data retention stop
// gets one too.
func TestSinkDeletionStep(t *testing.T) {
	t.Run("shipped output", func(t *testing.T) {
		s := outputOpen(t)
		s.SetSinkRetention(time.Hour)
		c := outputNew(t, s)
		sinkAppend(t, c, 3)
		until, _ := sinkBoundOf(t, s, c.sandbox)
		// The accepting process knows a longer retention than the shipper.
		s.SetSinkRetention(5 * time.Hour)
		op, _, err := s.AcceptSandboxDeletion(t.Context(), c.own, c.sandbox, db.DeletionExplicit)
		if err != nil {
			t.Fatal(err)
		}
		nb, ret, ok := sinkStep(t, s, op.ID)
		want := until.Add(5*time.Hour + db.SinkAgeMargin)
		if !ok || !nb.Equal(want) || ret != (5*time.Hour).Microseconds() {
			t.Fatalf("sink step %v %v %d, want not_before %s and 5 h", ok, nb, ret, want)
		}
		if op.ExpectedBy == nil || op.ExpectedBy.Before(want) {
			t.Fatalf("expected by %v, want at least %s", op.ExpectedBy, want)
		}
		steps, err := s.DeletionSteps(t.Context(), c.own, op.ID)
		if err != nil {
			t.Fatal(err)
		}
		kinds := []db.DeletionStepKind{}
		for _, st := range steps {
			kinds = append(kinds, st.Kind)
			// No worker claims it for hours: it waits for time, not "due"
			// (the next to run), from the start.
			if st.Kind == db.StepSink && st.Wait != db.WaitTime {
				t.Errorf("the new sink step waits %q, want %q", st.Wait, db.WaitTime)
			}
		}
		if !slices.Contains(kinds, db.StepSink) {
			t.Fatalf("listed steps %v have no sink", kinds)
		}
		// A later, shorter setting does not shorten it; the step keeps its own.
		s.SetSinkRetention(time.Minute)
		age, err := s.SinkStep(t.Context(), op)
		if err != nil || age.Retention != 5*time.Hour || age.Until == nil || !age.AgedAt.Equal(want) {
			t.Fatalf("SinkStep = %+v, %v", age, err)
		}
	})
	t.Run("recorded retention wins over a shorter accepting one", func(t *testing.T) {
		s := outputOpen(t)
		s.SetSinkRetention(4 * time.Hour)
		c := outputNew(t, s)
		sinkAppend(t, c, 3)
		s.SetSinkRetention(0) // an api process without -logs.loki-retention
		op, _, err := s.AcceptSandboxDeletion(t.Context(), c.own, c.sandbox, db.DeletionExplicit)
		if err != nil {
			t.Fatal(err)
		}
		if _, ret, ok := sinkStep(t, s, op.ID); !ok || ret != (4*time.Hour).Microseconds() {
			t.Fatalf("sink step %v retention %d, want 4 h", ok, ret)
		}
	})
	t.Run("no shipped output", func(t *testing.T) {
		s := outputOpen(t)
		s.SetSinkRetention(time.Hour)
		c := outputNew(t, s)
		c.data(db.StreamStdout, 3)
		op, _, err := s.AcceptSandboxDeletion(t.Context(), c.own, c.sandbox, db.DeletionExplicit)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, ok := sinkStep(t, s, op.ID); ok {
			t.Fatal("a sink step without shipped output")
		}
		if _, err := s.SinkStep(t.Context(), op); !errors.Is(err, db.ErrNotFound) {
			t.Fatalf("SinkStep without a step: %v", err)
		}
	})
	t.Run("zero data retention stop", func(t *testing.T) {
		s, own := genStore(t)
		s.SetSinkRetention(time.Hour)
		sbx := genSandbox(t, s, own, db.StateReady)
		if _, err := s.Pool().Exec(t.Context(), `
			UPDATE sandboxes SET sink_output_until = now(), sink_retention_us = 0 WHERE id = $1`, sbx.ID); err != nil {
			t.Fatal(err)
		}
		until, _ := sinkBoundOf(t, s, sbx.ID)
		zdrSet(t, s, own, db.RetentionZDR, true)
		kdStop(t, s, own, sbx, "", false, db.FinalizeStopParams{NoFinalGeneration: true})
		opID := zdrDeleted(t, s, own, sbx.ID)
		nb, ret, ok := sinkStep(t, s, opID)
		if !ok || ret != time.Hour.Microseconds() || !nb.Equal(until.Add(time.Hour+db.SinkAgeMargin)) {
			t.Fatalf("zdr stop: sink step %v %v %d", ok, nb, ret)
		}
	})
}

// TestSinkStepRereadsTheBound: the proof reads the bound as it is now, so a
// bound the tracker moved after the acceptance moves the step's end too.
func TestSinkStepRereadsTheBound(t *testing.T) {
	s := outputOpen(t)
	s.SetSinkRetention(time.Hour)
	c := outputNew(t, s)
	sinkAppend(t, c, 3)
	op, _, err := s.AcceptSandboxDeletion(t.Context(), c.own, c.sandbox, db.DeletionExplicit)
	if err != nil {
		t.Fatal(err)
	}
	first, err := s.SinkStep(t.Context(), op)
	if err != nil {
		t.Fatal(err)
	}
	later := first.Until.Add(3 * time.Hour)
	if err := s.ExtendSinkOutput(t.Context(), []string{c.sandbox}, later); err != nil {
		t.Fatal(err)
	}
	second, err := s.SinkStep(t.Context(), op)
	if err != nil || !second.AgedAt.Equal(later.Add(time.Hour+db.SinkAgeMargin)) {
		t.Fatalf("after the bound moved: %+v %v", second, err)
	}
}

// sinkMigrationVersion is the version of the sink migration.
func sinkMigrationVersion(t *testing.T) int64 {
	t.Helper()
	return hydrMigrationVersion(t, "_phase4_sink.sql")
}

// TestSinkMigrationUpDownUp: the Down refuses while a sink step is open or a
// live sandbox has shipped output, and is clean and reversible otherwise; an
// Up marks every event as shipped (no replay).
func TestSinkMigrationUpDownUp(t *testing.T) {
	columns := `
		SELECT count(*) FROM information_schema.columns
		WHERE table_schema = current_schema()
		  AND ((table_name = 'sandbox_events' AND column_name = 'sink_shipped_at')
		    OR (table_name = 'sandboxes' AND column_name IN ('sink_output_until', 'sink_retention_us'))
		    OR (table_name = 'deletion_steps' AND column_name = 'sink_retention_us'))`
	t.Run("refuses a live sandbox with shipped output", func(t *testing.T) {
		s := outputOpen(t)
		c := outputNew(t, s)
		sinkAppend(t, c, 1)
		_, err := phase1Provider(t, s).DownTo(t.Context(), sinkMigrationVersion(t)-1)
		if err == nil || !strings.Contains(err.Error(), "cannot roll back the log sink") {
			t.Fatalf("down: %v, want the refusal", err)
		}
		if n := count(t, s, columns); n != 4 {
			t.Fatalf("%d columns after a refused down, want 4", n)
		}
		if err := s.Migrate(t.Context()); err != nil {
			t.Fatalf("up after a refused down: %v", err)
		}
	})
	t.Run("refuses an open sink step", func(t *testing.T) {
		s := outputOpen(t)
		c := outputNew(t, s)
		sinkAppend(t, c, 1)
		if _, _, err := s.AcceptSandboxDeletion(t.Context(), c.own, c.sandbox, db.DeletionExplicit); err != nil {
			t.Fatal(err)
		}
		if _, err := phase1Provider(t, s).DownTo(t.Context(), sinkMigrationVersion(t)-1); err == nil {
			t.Fatal("down with an open sink step was accepted")
		}
		if err := s.Migrate(t.Context()); err != nil {
			t.Fatalf("up after a refused down: %v", err)
		}
	})
	t.Run("clean down and up", func(t *testing.T) {
		s := outputOpen(t)
		c := outputNew(t, s)
		if _, err := phase1Provider(t, s).DownTo(t.Context(), sinkMigrationVersion(t)-1); err != nil {
			t.Fatalf("down: %v", err)
		}
		if n := count(t, s, columns); n != 0 {
			t.Fatalf("%d columns survived the down", n)
		}
		// An event written while the migration is down (plain SQL only).
		if _, err := s.Pool().Exec(t.Context(), `
			INSERT INTO sandbox_events (sandbox_id, owner_id, type) VALUES ($1, $2, 'sandbox.ready')`, c.sandbox, c.own); err != nil {
			t.Fatal(err)
		}
		if err := s.Migrate(t.Context()); err != nil {
			t.Fatalf("up again: %v", err)
		}
		if n := count(t, s, columns); n != 4 {
			t.Fatalf("%d columns after the up, want 4", n)
		}
		if n := count(t, s, `SELECT count(*) FROM sandbox_events WHERE sink_shipped_at IS NULL`); n != 0 {
			t.Fatalf("%d events would be replayed", n)
		}
		// New events are unmarked again: the default is gone.
		sinkEvent(t, s, c.own, c.sandbox, `{}`, 0)
		if n := count(t, s, `SELECT count(*) FROM sandbox_events WHERE sink_shipped_at IS NULL`); n != 1 {
			t.Fatalf("%d new events unmarked, want 1", n)
		}
	})
}

// TestSinkMigrationUpgradePopulated upgrades a database that holds what a
// server at version 23 holds: the fixture's events are marked shipped, no
// sandbox has a bound, and the store reads what was there.
func TestSinkMigrationUpgradePopulated(t *testing.T) {
	s := dbtestOpen(t)
	fx := populate00023(t, s)
	before := populatedCounts(t, s)
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("upgrade: %v", err)
	}
	after := populatedCounts(t, s)
	for _, table := range populatedTables {
		if before[table] != after[table] {
			t.Errorf("%s: %d rows before, %d after", table, before[table], after[table])
		}
	}
	if n := count(t, s, `SELECT count(*) FROM sandboxes WHERE sink_output_until IS NOT NULL OR sink_retention_us IS NOT NULL`); n != 0 {
		t.Fatalf("%d sandboxes have a bound after the upgrade", n)
	}
	res, err := s.ShipSandboxEvents(t.Context(), 100, time.Hour)
	if err != nil || res.Marked != 0 {
		t.Fatalf("the upgrade would replay events: %+v %v", res, err)
	}
	fx.verifyThroughStore(t, s)
}
