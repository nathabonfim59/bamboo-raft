package db

// Retention of command records and their stored output: the logs role's
// hourly sweep deletes finished records, with their segment rows, once they
// are older than the configured retention. Stored objects are not deleted
// here: once their rows are gone, the collector's own sweep deletes them (they
// have no row, and are older than a day).

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// Defaults of [RetentionParams].
const (
	// DefaultRetentionBatch is the most commands one transaction deletes.
	DefaultRetentionBatch = 200
	// OutputUsageKeep is how long a row of output_usage is kept. The budget
	// only reads the current hour; two days leave room for a look back.
	OutputUsageKeep = 48 * time.Hour
)

// RetentionParams are the limits of [Store.DeleteExpiredCommands].
type RetentionParams struct {
	// Now is the time the ages are counted to; zero is the clock's now.
	Now time.Time
	// CommandAge is how long a finished record of the modes sync, stream and
	// detached is kept. It must be positive: there is no "for ever".
	CommandAge time.Duration
	// ProcessAge is the same for mode process. It must be positive.
	ProcessAge time.Duration
	// Batch is the most commands one transaction deletes; zero is
	// [DefaultRetentionBatch].
	Batch int
}

// RetentionResult counts what one [Store.DeleteExpiredCommands] deleted.
type RetentionResult struct {
	// Commands is the number of command_records rows deleted.
	Commands int
	// Segments is the number of command_output_segments rows deleted with them.
	Segments int
}

// The selections of the sweep, one per way a record can be old enough. Their
// WHERE parts repeat the predicates of the partial indexes of migration 00024
// literally, so that the planner can use them (a test checks it).
//
// $1 is the cutoff of mode process, $2 the cutoff of the other modes; the
// lost query also has $3, the later of the two (a coarse bound for its index),
// and its batch is $4, the finished query's $3.
const (
	// By finish time: command_records_retention_idx (mode, finished_at).
	expiredFinishedSQL = `
		SELECT id FROM command_records
		WHERE finished_at IS NOT NULL
		  AND status NOT IN ('starting', 'running')
		  AND ((mode = 'process' AND finished_at < $1)
		    OR (mode IN ('sync', 'stream', 'detached') AND finished_at < $2))
		LIMIT $3
		FOR UPDATE SKIP LOCKED`
	// A lost record that has no finish time counts from its last update:
	// command_records_lost_idx.
	expiredLostSQL = `
		SELECT id FROM command_records
		WHERE status = 'lost' AND finished_at IS NULL
		  AND updated_at < $3
		  AND ((mode = 'process' AND updated_at < $1)
		    OR (mode IN ('sync', 'stream', 'detached') AND updated_at < $2))
		LIMIT $4
		FOR UPDATE SKIP LOCKED`
)

// DeleteExpiredCommands deletes finished command records older than their
// retention, with their segment rows, in transactions of at most p.Batch
// commands, until none is left or ctx ends. A record counts from finished_at,
// or from updated_at when it is lost without a finish time. A record that is
// open (starting or running) is never deleted, whatever its age. A command
// whose row another transaction holds (an append, a finish, a deletion) is
// left for the next sweep. The spooled bytes of the deleted segments are
// released by the output_spool trigger. The wait for a lock is bounded by
// [txLockTimeout]: SQLSTATE 55P03 (see [IsLockTimeout]) ends the sweep with
// what it had deleted so far, which the result still counts.
//
// It is safe to run from several servers at once, but the role runs it under
// [OutputRetention] so that one does.
func (s *Store) DeleteExpiredCommands(ctx context.Context, p RetentionParams) (RetentionResult, error) {
	if p.CommandAge <= 0 || p.ProcessAge <= 0 {
		return RetentionResult{}, fmt.Errorf("db: retention ages must be positive")
	}
	if p.Now.IsZero() {
		p.Now = time.Now()
	}
	if p.Batch <= 0 {
		p.Batch = DefaultRetentionBatch
	}
	process, others := p.Now.Add(-p.ProcessAge), p.Now.Add(-p.CommandAge)
	later := process
	if others.After(later) {
		later = others
	}
	var total RetentionResult
	for _, q := range []struct {
		sql  string
		args []any
	}{
		{expiredFinishedSQL, []any{process, others, p.Batch}},
		{expiredLostSQL, []any{process, others, later, p.Batch}},
	} {
		for {
			if err := ctx.Err(); err != nil {
				return total, err
			}
			got, err := s.deleteExpiredBatch(ctx, q.sql, q.args)
			total.Commands += got.Commands
			total.Segments += got.Segments
			if err != nil {
				return total, err
			}
			if got.Commands < p.Batch {
				break
			}
		}
	}
	return total, nil
}

// deleteExpiredBatch deletes one batch chosen by query in one transaction. A
// batch of fewer than the limit means the query is drained, locked rows
// aside.
func (s *Store) deleteExpiredBatch(ctx context.Context, query string, args []any) (RetentionResult, error) {
	var res RetentionResult
	err := s.runTx(ctx, "delete expired commands", func(ctx context.Context, tx pgx.Tx) error {
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, query, args...)
		if err != nil {
			return fmtError("select expired commands", err)
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return fmtError("select expired commands", err)
		}
		if len(ids) == 0 {
			return nil
		}
		// Segments first: they reference the records.
		tag, err := tx.Exec(ctx, `DELETE FROM command_output_segments WHERE command_id = ANY ($1)`, ids)
		if err != nil {
			return fmtError("delete expired segments", err)
		}
		res.Segments = int(tag.RowsAffected())
		tag, err = tx.Exec(ctx, `DELETE FROM command_records WHERE id = ANY ($1)`, ids)
		if err != nil {
			return fmtError("delete expired commands", err)
		}
		res.Commands = int(tag.RowsAffected())
		return nil
	})
	if err != nil {
		return RetentionResult{}, err
	}
	return res, nil
}
