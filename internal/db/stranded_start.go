package db

import (
	"context"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// startJobKinds are the jobs that carry a sandbox from its admission to ready.
const startJobKinds = `('sandbox.provision', 'sandbox.resume', 'sandbox.fork')`

// strandedStart matches a sandbox s that is being started although its last start
// job, j, is done. Every transaction that ends such a job without moving the row on
// queues the next one itself. An older job can still be queued or running: the one
// of a resume before, which was running when the sandbox was stopped. Its
// generation is stale, so it never moves this start on and nothing waits for it.
const strandedStart = `s.deleted_at IS NULL AND s.state IN ('provisioning', 'provisioned', 'cloning')
	AND j.state = 'done' AND j.id = (
		SELECT id FROM jobs WHERE sandbox_id = s.id AND kind IN ` + startJobKinds + `
		ORDER BY created_at DESC, id DESC LIMIT 1)`

// RequeueStrandedStarts queues the last job of at most limit stranded starts again,
// as it was, and returns their sandboxes. A start is stranded when its sandbox is
// still starting and its job is done: a server of a build that does not know the
// state provisioned as part of a start completes such a job without doing
// anything. A start whose job failed is not one; [Store.FailedJobs] lists it.
func (s *Store) RequeueStrandedStarts(ctx context.Context, limit int) ([]string, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT s.id, j.id FROM sandboxes s JOIN jobs j ON j.sandbox_id = s.id AND j.owner_id = s.owner_id
		WHERE `+strandedStart+` ORDER BY s.id LIMIT $1`, limit)
	if err != nil {
		return nil, fmtError("list stranded starts", err)
	}
	type start struct {
		sandbox string
		job     uuid.UUID
	}
	found, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (start, error) {
		var st start
		return st, row.Scan(&st.sandbox, &st.job)
	})
	if err != nil {
		return nil, fmtError("list stranded starts", err)
	}
	var out []string
	for _, st := range found {
		queued, err := s.requeueStart(ctx, st.sandbox, st.job)
		if err != nil {
			return out, err
		}
		if queued {
			out = append(out, st.sandbox)
		}
	}
	return out, nil
}

// requeueStart queues a copy of a stranded start's job, unless the start went on
// since it was listed.
func (s *Store) requeueStart(ctx context.Context, sandboxID string, jobID uuid.UUID) (queued bool, _ error) {
	err := s.runTx(ctx, "requeue start", func(ctx context.Context, tx pgx.Tx) error {
		queued = false
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		// The row first: whoever ends or begins a start holds it.
		if _, err := tx.Exec(ctx, `SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE`, sandboxID); err != nil {
			return fmtError("requeue start lock", err)
		}
		rows, err := tx.Query(ctx, `SELECT `+jobCols+` FROM jobs WHERE id IN (
			SELECT j.id FROM sandboxes s JOIN jobs j ON j.sandbox_id = s.id AND j.owner_id = s.owner_id
			WHERE s.id = $1 AND j.id = $2 AND `+strandedStart+`)`, sandboxID, jobID)
		if err != nil {
			return fmtError("requeue start read", err)
		}
		last, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Job, error) { return scanJob(row) })
		if err != nil {
			return fmtError("requeue start read", err)
		}
		if len(last) == 0 {
			return nil
		}
		j := last[0]
		_, err = enqueueJobTx(ctx, tx, JobInput{
			Kind: j.Kind, OwnerID: j.OwnerID, SandboxID: j.SandboxID, SnapshotID: j.SnapshotID,
			Payload: j.Payload, MaxAttempts: j.MaxAttempts, SourceGenerationID: j.SourceGenerationID,
		})
		queued = err == nil
		return err
	})
	return queued, err
}
