package db

// The optional log sink (migration 00035): a Loki-compatible store that gets
// a copy of lifecycle events and, when asked, of command output. The store
// is never the authority and has no delete, so two things are recorded here:
// which events were shipped (each once), and per sandbox an upper bound of
// the last time its output was delivered, from which a deletion's sink step
// knows when the copy has aged out.

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// SinkAgeMargin is what a sink step adds to the shipped-until bound and the
// store's retention. The store drops whole files once their newest row is
// older than its retention: a row can outlive it by the span of one file (an
// hour), and the objects go after a delete delay and a compactor interval
// (about 11 minutes with the defaults).
const SinkAgeMargin = 2 * time.Hour

// SetSinkRetention sets the log sink's retention this process knows
// (-logs.loki-retention); 0 when none is configured. A deletion this process
// accepts waits for at least this retention after the sandbox's shipped
// output, and an append that ships output records it on the sandbox.
func (s *Store) SetSinkRetention(d time.Duration) { s.sinkRetention.Store(int64(max(d, 0))) }

// SinkRetention returns what [Store.SetSinkRetention] set.
func (s *Store) SinkRetention() time.Duration { return time.Duration(s.sinkRetention.Load()) }

// SinkShip is the sink decision of one appended segment.
type SinkShip struct {
	// Ship: the data may be copied to the sink, and the sandbox's
	// shipped-until bound covers the push that follows the commit.
	Ship bool
	// Owner and Mode of the command, for the entries' metadata and kind.
	Owner uuid.UUID
	Mode  CommandMode
}

// AppendResult is what [Store.AppendSegmentShip] returns.
type AppendResult struct {
	// Stored is the stream's stored offset, as AppendSegment returns it.
	Stored int64
	// Sink is the sink decision; zero unless SinkWindow was set.
	Sink SinkShip
}

// appendSinkTx decides, inside the append's transaction, whether the stored
// data may be copied to the sink, and records the bound when it may.
//
// The decision is exact. The sandbox row is locked by the append (FOR NO KEY
// UPDATE), so monitoring and deletion are read as they are. The creator's
// retention row is read without a lock: its FOR SHARE must be a transaction's
// first lock (migration 00034), and the append already holds the sandbox. It is
// still exact: READ COMMITTED reads the setting as of this statement, so data
// appended after zero data retention was turned on (that change committed) is
// never shipped; data appended before it is, as it was before the switch, and
// the stop that then deletes the sandbox gets a sink step for it.
//
// The bound (sink_output_until) is written ahead: now + window, only when
// the stored bound is less than half a window ahead, so a busy sandbox writes
// its row about once per half window, and the push after the commit happens
// well before the bound. A deletion takes the sandbox row FOR UPDATE, so it is
// serialized with this transaction: it reads the bound, or the append finds
// the sandbox deleted and stores nothing. A delivery that is late (the store
// is down) is covered by the sink tracker ([Store.ExtendSinkOutput]), and the
// sink step re-reads the bound when it runs.
func (s *Store) appendSinkTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, p AppendSegmentParams) (SinkShip, error) {
	var (
		monitoring, restricted bool
		mode                   CommandMode
	)
	err := tx.QueryRow(ctx, `
		SELECT s.monitoring,
		       r.owner_id IS NULL OR r.zdr_enabled_at IS NOT NULL,
		       c.mode
		FROM sandboxes s
		JOIN command_records c ON c.id = $2 AND c.sandbox_id = s.id
		LEFT JOIN account_retention r ON r.owner_id = `+retentionAccount("s")+`
		WHERE s.id = $1`, p.SandboxID, p.CommandID).Scan(&monitoring, &restricted, &mode)
	if err != nil {
		return SinkShip{}, fmtError("read sink decision", err)
	}
	if !monitoring || restricted {
		return SinkShip{}, nil
	}
	retention := s.SinkRetention()
	if _, err := tx.Exec(ctx, `
		UPDATE sandboxes SET
			sink_output_until = GREATEST(sink_output_until, now() + $2 * interval '1 microsecond'),
			sink_retention_us = GREATEST(sink_retention_us, $3)
		WHERE id = $1
		  AND (sink_output_until IS NULL
		       OR sink_output_until < now() + $2 * interval '1 microsecond' / 2
		       OR sink_retention_us IS NULL OR sink_retention_us < $3)`,
		p.SandboxID, p.SinkWindow.Microseconds(), retention.Microseconds()); err != nil {
		return SinkShip{}, fmtError("record sink bound", err)
	}
	return SinkShip{Ship: true, Owner: owner, Mode: mode}, nil
}

// ExtendSinkOutput moves the shipped-until bound of the sandboxes to at least
// until, for those that have one (deleted ones included: their sink step
// re-reads it). The sink tracker calls it while output of them may still be
// delivered. The rows are updated in id order, so two processes cannot
// deadlock; the wait for a row is bounded by [txLockTimeout].
func (s *Store) ExtendSinkOutput(ctx context.Context, sandboxIDs []string, until time.Time) error {
	if len(sandboxIDs) == 0 {
		return nil
	}
	ids := slices.Sorted(slices.Values(sandboxIDs))
	ids = slices.Compact(ids)
	return s.runTx(ctx, "extend sink bound", func(ctx context.Context, tx pgx.Tx) error {
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			WITH locked AS (
				SELECT id FROM sandboxes
				WHERE id = ANY ($1::text[]) AND sink_output_until IS NOT NULL AND sink_output_until < $2
				ORDER BY id
				FOR NO KEY UPDATE)
			UPDATE sandboxes s SET sink_output_until = $2
			FROM locked WHERE s.id = locked.id`, ids, until); err != nil {
			return fmtError("extend sink bound", err)
		}
		return nil
	})
}

// SinkOutputBound is a sandbox's shipped-until bound and recorded retention.
type SinkOutputBound struct {
	// Until is nil when no output was shipped.
	Until     *time.Time
	Retention time.Duration
}

// SinkOutput returns the sandbox's bound, deleted or not. [ErrNotFound] when
// the sandbox does not exist.
func (s *Store) SinkOutput(ctx context.Context, owner uuid.UUID, sandboxID string) (SinkOutputBound, error) {
	var (
		b  SinkOutputBound
		us *int64
	)
	err := s.pool.QueryRow(ctx, `
		SELECT sink_output_until, sink_retention_us FROM sandboxes WHERE id = $1 AND owner_id = $2`,
		sandboxID, owner).Scan(&b.Until, &us)
	if err != nil {
		return SinkOutputBound{}, errNoRows("read sink bound", err)
	}
	if us != nil {
		b.Retention = time.Duration(*us) * time.Microsecond
	}
	return b, nil
}

// insertSinkDeletionStepTx adds the sink step of a sandbox deletion when output
// of the sandbox was shipped: it may start at the bound plus the retention
// plus [SinkAgeMargin]. The retention is the larger of the one recorded on the
// sandbox and retention (the accepting process's setting), and the step keeps
// it, so a later change of the setting cannot shorten it. It waits for time from
// the start: no worker claims it before then, so it never reads as due. No
// shipped output: no step.
func insertSinkDeletionStepTx(ctx context.Context, tx pgx.Tx, op DeletionOperation, retention time.Duration) error {
	if _, err := tx.Exec(ctx, `
		INSERT INTO deletion_steps (operation_id, owner_id, step, target, wait, not_before, expected_by, sink_retention_us)
		SELECT $1, $2, 'sink', '', 'time', b.at, b.at, b.retention
		FROM sandboxes s
		CROSS JOIN LATERAL (SELECT GREATEST(COALESCE(s.sink_retention_us, 0), $4::bigint) AS retention) r
		CROSS JOIN LATERAL (SELECT s.sink_output_until + r.retention * interval '1 microsecond'
		                           + $5 * interval '1 microsecond' AS at, r.retention) b
		WHERE s.id = $3 AND s.sink_output_until IS NOT NULL
		ON CONFLICT DO NOTHING`,
		op.ID, op.OwnerID, op.TargetID, max(retention, 0).Microseconds(), SinkAgeMargin.Microseconds()); err != nil {
		return fmtError("insert sink deletion step", err)
	}
	return nil
}

// SinkStepAge is what a sink step's proof reads.
type SinkStepAge struct {
	// Until is the sandbox's shipped-until bound now (it may have moved since
	// the deletion was accepted: a delivery was pending).
	Until *time.Time
	// Retention is the step's retention.
	Retention time.Duration
	// AgedAt is when the copy has aged out: Until + Retention +
	// [SinkAgeMargin]; zero without a bound.
	AgedAt time.Time
	// Now is the database's time.
	Now time.Time
}

// SinkStep reads what the sink step of a sandbox deletion needs: the
// sandbox's bound as it is now, and the retention the step keeps.
func (s *Store) SinkStep(ctx context.Context, op DeletionOperation) (SinkStepAge, error) {
	if op.Kind != DeletionSandbox {
		return SinkStepAge{}, errors.New("db: a sink step belongs to a sandbox deletion")
	}
	var (
		a  SinkStepAge
		us *int64
	)
	err := s.pool.QueryRow(ctx, `
		SELECT s.sink_output_until, d.sink_retention_us, now()
		FROM deletion_steps d
		JOIN sandboxes s ON s.id = $2 AND s.owner_id = d.owner_id
		WHERE d.operation_id = $1 AND d.step = 'sink' AND d.target = ''`,
		op.ID, op.TargetID).Scan(&a.Until, &us, &a.Now)
	if err != nil {
		return SinkStepAge{}, errNoRows("read sink step", err)
	}
	if us != nil {
		a.Retention = time.Duration(*us) * time.Microsecond
	}
	if a.Until != nil {
		a.AgedAt = a.Until.Add(a.Retention + SinkAgeMargin)
	}
	return a, nil
}

// ShipEventsResult counts what one [Store.ShipSandboxEvents] call did.
type ShipEventsResult struct {
	// Marked is the number of events looked at (and marked).
	Marked int
	// Events are the ones to push, oldest first.
	Events []SandboxEvent
}

// ShipSandboxEvents marks up to limit of the oldest events the sink has not
// looked at and returns those to push, in one transaction. Two shippers never
// take the same event (FOR UPDATE SKIP LOCKED). An event is marked and not
// returned when its sandbox is deleted or has monitoring off, or its creator
// has zero data retention, and when it is older than replayAge
// (an install that ran without a sink does not replay what it kept). The
// caller pushes after the commit: an event is shipped at most once, and one
// whose push a crash cut is lost.
func (s *Store) ShipSandboxEvents(ctx context.Context, limit int, replayAge time.Duration) (ShipEventsResult, error) {
	var res ShipEventsResult
	err := s.runTx(ctx, "ship sandbox events", func(ctx context.Context, tx pgx.Tx) error {
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		res = ShipEventsResult{}
		rows, err := tx.Query(ctx, `
			WITH claimed AS (
				SELECT id FROM sandbox_events
				WHERE sink_shipped_at IS NULL
				ORDER BY id
				LIMIT $1
				FOR UPDATE SKIP LOCKED),
			marked AS (
				UPDATE sandbox_events e SET sink_shipped_at = now()
				FROM claimed WHERE e.id = claimed.id
				RETURNING e.id, e.sandbox_id, e.owner_id, e.type, e.data::text, e.created_at)
			SELECT m.id, m.sandbox_id, m.owner_id, m.type, m.data, m.created_at,
			       s.deleted_at IS NULL AND s.monitoring
			         AND r.owner_id IS NOT NULL AND r.zdr_enabled_at IS NULL
			         AND m.created_at >= now() - $2 * interval '1 microsecond'
			FROM marked m
			JOIN sandboxes s ON s.id = m.sandbox_id
			LEFT JOIN account_retention r ON r.owner_id = `+retentionAccount("s")+`
			ORDER BY m.id`, limit, max(replayAge, 0).Microseconds())
		if err != nil {
			return fmtError("ship sandbox events", err)
		}
		type row struct {
			ev SandboxEvent
			ok bool
		}
		got, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (row, error) {
			var x row
			err := r.Scan(&x.ev.ID, &x.ev.SandboxID, &x.ev.OwnerID, &x.ev.Type, &x.ev.Data, &x.ev.CreatedAt, &x.ok)
			return x, err
		})
		if err != nil {
			return fmtError("ship sandbox events", err)
		}
		res.Marked = len(got)
		for _, x := range got {
			if x.ok {
				res.Events = append(res.Events, x.ev)
			}
		}
		return nil
	})
	if err != nil {
		return ShipEventsResult{}, err
	}
	return res, nil
}
