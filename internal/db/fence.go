package db

// Self-fence. A node cut off from the server for its self_fence_seconds
// stops every running VM and marks it fenced (VM.fenced_at_unix_ms). When
// the sandbox did not move meanwhile, VM reconciliation enqueues one
// [JobUnfence] per fence and the job starts the VM again on the same node.

import (
	"context"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// EnqueueUnfenceJob enqueues one [JobUnfence] for an owner-scoped sandbox
// unless one already answers this fence. Under the same advisory lock as
// [Store.EnqueueJobIfAbsent] it writes nothing while a queued or running
// unfence job targets the sandbox, and nothing when any earlier unfence job
// carried the same p.FencedAtUnixMs: there is at most one job per fence,
// whatever its outcome. added reports a new job; spent reports that a
// finished job already answered this fence (it could not restart the VM).
func (s *Store) EnqueueUnfenceJob(ctx context.Context, owner uuid.UUID, sandboxID string, p UnfencePayload) (added, spent bool, err error) {
	if owner == uuid.Nil() {
		return false, false, ErrNoOwner
	}
	payload, err := marshalJobPayload(p)
	if err != nil {
		return false, false, err
	}
	in := JobInput{Kind: JobUnfence, OwnerID: owner, SandboxID: &sandboxID, Payload: payload}
	err = s.runTx(ctx, "enqueue unfence job", func(ctx context.Context, tx pgx.Tx) error {
		if err := lockJobDedupeTx(ctx, tx, in); err != nil {
			return err
		}
		active, err := activeJobTx(ctx, tx, in)
		if err != nil || active {
			return err
		}
		if err := tx.QueryRow(ctx, `
			SELECT EXISTS (
				SELECT 1 FROM jobs
				WHERE owner_id = $1 AND sandbox_id = $2 AND kind = $3
				  AND (payload->>'FencedAtUnixMs')::bigint = $4)`,
			owner, sandboxID, JobUnfence, p.FencedAtUnixMs).Scan(&spent); err != nil {
			return fmtError("check unfence job", err)
		}
		if spent {
			return nil
		}
		if _, err := enqueueJobTx(ctx, tx, in); err != nil {
			return err
		}
		added = true
		return nil
	})
	if err != nil {
		return false, false, err
	}
	return added, spent, nil
}

// RecordUnfenceEvent appends one unfence outcome event for a live
// owner-scoped sandbox only while jobID is still running under worker and
// token with a live [JobUnfence] lease. A lost claim answers
// [ErrJobNotLeased] and writes nothing; a missing, foreign or deleted
// sandbox answers [ErrNotFound].
func (s *Store) RecordUnfenceEvent(ctx context.Context, jobID uuid.UUID, worker string, token uuid.UUID, owner uuid.UUID, sandboxID string, e EventInput) error {
	return s.recordJobEvent(ctx, "record unfence event", JobUnfence, jobID, worker, token, owner, sandboxID, e)
}
