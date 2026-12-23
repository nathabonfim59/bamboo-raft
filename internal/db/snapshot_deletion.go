package db

// Snapshot deletions (DELETE /snapshots/{id}, DELETE /sandboxes/{id}/snapshots)
// and the collector's steps of every deletion (snapshots, caches). An
// accepted snapshot deletion hides the generation at once (deleted_at); its
// data goes in a collector round once nothing reads it, and the deletion's
// steps prove that with the rounds' records (gc_rounds.go).
//
// Lock order: the sandbox row, then its generation rows, then the operation.
// Every transaction here that waits for a row lock sets the lock timeout
// first: SQLSTATE 55P03 means nothing was written, try again.

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"uuid"
)

const (
	// cachesAfterRound is the time the caches step is expected to take after
	// the round that proved the snapshots step.
	cachesAfterRound = 10 * time.Minute
)

// insertGCDeletionStepsTx adds the collector's steps to an operation just
// accepted: snapshots (a completed round proves its generations gone) and
// caches (every node dropped their chunks). They are expected one grace and
// one interval after the request.
func insertGCDeletionStepsTx(ctx context.Context, tx pgx.Tx, op DeletionOperation) error {
	set, ok, err := gcPublishedSettings(ctx, tx)
	if err != nil {
		return err
	}
	if !ok {
		set = GCSettings{Grace: DefaultGCGrace, Interval: DefaultGCInterval}
	}
	round := op.RequestedAt.Add(set.Grace + set.Interval)
	if err := InsertDeletionStepTx(ctx, tx, op, StepSnapshots, "", round); err != nil {
		return err
	}
	return InsertDeletionStepTx(ctx, tx, op, StepCaches, "", round.Add(cachesAfterRound))
}

// AcceptSnapshotDeletion accepts the irreversible deletion of one of the
// owner's snapshots (a completed generation): see [AcceptSnapshotDeletionTx].
func (s *Store) AcceptSnapshotDeletion(ctx context.Context, owner, generationID uuid.UUID, reason DeletionReason) (DeletionOperation, error) {
	var op DeletionOperation
	err := s.runTx(ctx, "accept snapshot deletion", func(ctx context.Context, tx pgx.Tx) error {
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		var err error
		op, err = AcceptSnapshotDeletionTx(ctx, tx, owner, generationID, reason)
		return err
	})
	if err != nil {
		return DeletionOperation{}, err
	}
	return op, nil
}

// AcceptSnapshotDeletionTx accepts the deletion of the owner's generation
// inside the caller's transaction, which has set the lock timeout. In order
// it locks the generation's sandbox (live, the owner's), then the generation
// (waiting for a fork or a save that holds it), and then:
//
//   - a generation deleted before answers its operation, whatever its status
//     (a repeated request);
//   - a generation that is not completed, or purged, answers [ErrNotFound],
//     as an unknown or foreign one does;
//   - otherwise it writes a pending operation of kind snapshot, hides the
//     generation (deleted_at), clears the sandbox's good_generation_id if it
//     names it (a later repair then has no good generation to fall back to)
//     and adds the snapshots and caches steps.
//
// Forks and saved snapshots made from the generation keep the data they
// read; the newest generation of a sandbox whose disk is on a node stays
// stored until a newer one completes (the collector's rule 6).
func AcceptSnapshotDeletionTx(ctx context.Context, tx pgx.Tx, owner, generationID uuid.UUID, reason DeletionReason) (DeletionOperation, error) {
	if owner == uuid.Nil() || generationID == uuid.Nil() {
		return DeletionOperation{}, ErrNotFound
	}
	if !validDeletionReason(reason) {
		return DeletionOperation{}, errors.New("db: unknown deletion reason")
	}
	var sandboxID string
	err := tx.QueryRow(ctx, `SELECT sandbox_id FROM snapshots WHERE id = $1 AND owner_id = $2`,
		generationID, owner).Scan(&sandboxID)
	if err != nil {
		return DeletionOperation{}, errNoRows("snapshot deletion generation", err)
	}
	if err := lockLiveSandboxTx(ctx, tx, owner, sandboxID); err != nil {
		return DeletionOperation{}, err
	}
	return acceptSnapshotDeletionLockedTx(ctx, tx, owner, sandboxID, generationID, reason)
}

// AcceptSandboxSnapshotsDeletion accepts the deletion of every snapshot of
// one of the owner's live sandboxes in one transaction: one operation per
// completed generation still visible, newest first. Generations deleted
// before are not repeated. The sandbox and its saved snapshots stay. A
// missing, foreign or deleted sandbox answers [ErrNotFound]; a sandbox
// without snapshots answers an empty list.
func (s *Store) AcceptSandboxSnapshotsDeletion(ctx context.Context, owner uuid.UUID, sandboxID string, reason DeletionReason) ([]DeletionOperation, error) {
	if !validDeletionReason(reason) {
		return nil, errors.New("db: unknown deletion reason")
	}
	var ops []DeletionOperation
	err := s.runTx(ctx, "accept sandbox snapshots deletion", func(ctx context.Context, tx pgx.Tx) error {
		ops = nil
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		if err := lockLiveSandboxTx(ctx, tx, owner, sandboxID); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `
			SELECT id FROM snapshots
			WHERE sandbox_id = $1 AND owner_id = $2
			  AND status = 'completed' AND purged_at IS NULL AND deleted_at IS NULL
			ORDER BY cut_at DESC, generation DESC, id DESC`, sandboxID, owner)
		if err != nil {
			return fmtError("list snapshots to delete", err)
		}
		gens, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
		if err != nil {
			return fmtError("list snapshots to delete", err)
		}
		for _, id := range gens {
			op, err := acceptSnapshotDeletionLockedTx(ctx, tx, owner, sandboxID, id, reason)
			if err != nil {
				return err
			}
			ops = append(ops, op)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return ops, nil
}

func validDeletionReason(r DeletionReason) bool {
	switch r {
	case DeletionExplicit, DeletionZDR, DeletionAccount:
		return true
	}
	return false
}

// lockLiveSandboxTx locks the owner's live sandbox row against a deletion,
// stop or resume of it ([ErrNotFound] for a missing, foreign or deleted one).
func lockLiveSandboxTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID string) error {
	var id string
	err := tx.QueryRow(ctx, `
		SELECT id FROM sandboxes WHERE id = $1 AND owner_id = $2 AND deleted_at IS NULL
		FOR NO KEY UPDATE`, sandboxID, owner).Scan(&id)
	if err != nil {
		return errNoRows("snapshot deletion sandbox", err)
	}
	return nil
}

// acceptSnapshotDeletionLockedTx is [AcceptSnapshotDeletionTx] once the
// sandbox row is locked.
func acceptSnapshotDeletionLockedTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID string, generationID uuid.UUID, reason DeletionReason) (DeletionOperation, error) {
	var (
		status   GenerationStatus
		purged   *time.Time
		existing *string
	)
	err := tx.QueryRow(ctx, `
		SELECT status, purged_at, deletion_operation_id FROM snapshots
		WHERE id = $1 AND owner_id = $2 AND sandbox_id = $3
		FOR UPDATE`, generationID, owner, sandboxID).Scan(&status, &purged, &existing)
	if err != nil {
		return DeletionOperation{}, errNoRows("lock snapshot to delete", err)
	}
	if existing != nil {
		row := tx.QueryRow(ctx, `SELECT `+deletionCols+` FROM deletion_operations WHERE id = $1 AND owner_id = $2`,
			*existing, owner)
		op, err := scanDeletion(row)
		if err != nil {
			return DeletionOperation{}, errNoRows("snapshot deletion operation", err)
		}
		return op, nil
	}
	if status != GenerationCompleted || purged != nil {
		return DeletionOperation{}, ErrNotFound
	}
	id, err := newDeletionID()
	if err != nil {
		return DeletionOperation{}, err
	}
	op := DeletionOperation{
		ID:       id,
		OwnerID:  owner,
		Kind:     DeletionSnapshot,
		TargetID: generationID.String(),
		Reason:   reason,
		Status:   DeletionPending,
	}
	if err := tx.QueryRow(ctx, `
		INSERT INTO deletion_operations (id, owner_id, kind, target_id, reason, status, requested_at)
		VALUES ($1, $2, $3, $4, $5, $6, now())
		RETURNING requested_at`,
		op.ID, owner, op.Kind, op.TargetID, op.Reason, op.Status).Scan(&op.RequestedAt); err != nil {
		return DeletionOperation{}, fmtError("insert snapshot deletion operation", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE snapshots SET deleted_at = now(), deletion_operation_id = $2 WHERE id = $1`,
		generationID, op.ID); err != nil {
		return DeletionOperation{}, fmtError("hide snapshot", err)
	}
	// The owner chose to drop it: a later repair has no good generation.
	if _, err := tx.Exec(ctx, `
		UPDATE sandboxes SET good_generation_id = NULL, updated_at = now()
		WHERE id = $1 AND good_generation_id = $2`, sandboxID, generationID); err != nil {
		return DeletionOperation{}, fmtError("clear good generation", err)
	}
	if err := insertGCDeletionStepsTx(ctx, tx, op); err != nil {
		return DeletionOperation{}, err
	}
	row := tx.QueryRow(ctx, `SELECT `+deletionCols+` FROM deletion_operations WHERE id = $1`, op.ID)
	if op, err = scanDeletion(row); err != nil {
		return DeletionOperation{}, fmtError("read snapshot deletion operation", err)
	}
	return op, nil
}

// --- the proof's view of a deletion's generations ------------------------------

// Why a deleted generation is still stored ([DeletionGCTarget.KeptBy]).
const (
	// KeptPending: an attempt that may still be writing.
	KeptPending = "pending"
	// KeptAttempt: an attempt newer than its chain's latest completed
	// generation, whose manifest the next attempt may build on.
	KeptAttempt = "attempt"
	// KeptForkSource: a fork or a restore still reads it.
	KeptForkSource = "forkSource"
	// KeptSaved: a saved snapshot is made from it.
	KeptSaved = "saved"
	// KeptJob: a queued or running job restores from it.
	KeptJob = "job"
	// KeptNewest: its sandbox's disk is on a node, whose next snapshot
	// reuses its chunks; it goes once a newer generation completes.
	KeptNewest = "newest"
	// KeptOther: live under another rule (its sandbox's own chain).
	KeptOther = "other"
)

// DeletionGCTarget is one generation a deletion must see gone: the
// generation of a snapshot deletion, or any generation of a deleted sandbox.
type DeletionGCTarget struct {
	ID          uuid.UUID
	ManifestKey string
	Status      GenerationStatus
	DeadlineAt  time.Time
	PurgedAt    *time.Time
	// Live is true while the collector keeps it; KeptBy says why (the Kept
	// constants).
	Live   bool
	KeptBy string
	// Sweep is what the round that deleted its manifest found in it; nil if
	// no completed round recorded it.
	Sweep *GCGenerationSweep
}

// DeletionGCTargets returns the generations op must see gone, oldest first,
// and the database's time now. Liveness is evaluated now with the
// collector's rules; a deleted generation never lives by the history window.
func (s *Store) DeletionGCTargets(ctx context.Context, op DeletionOperation) ([]DeletionGCTarget, time.Time, error) {
	var where string
	switch op.Kind {
	case DeletionSandbox:
		where = `g.sandbox_id = $2`
	case DeletionSnapshot:
		where = `g.id::text = $2`
	default:
		return nil, time.Time{}, errors.New("db: unknown deletion kind")
	}
	// $1 is the history cutoff gcLiveSQL needs, given as +infinity: no
	// generation lives by the history window here. That rule only keeps
	// generations of live sandboxes that their owner did not delete, which
	// are never targets, so the proof reads no server clock: liveness is
	// evaluated with the database's now().
	rows, err := s.pool.Query(ctx, `
		SELECT g.id, g.manifest_key, g.status, g.deadline_at, g.purged_at,
			g.id IN (`+gcLiveSQL+`),
			g.status = 'pending',
			`+gcSavedSQL+`,
			`+gcJobSQL+`,
			`+gcForkSourceSQL+`,
			`+gcHeldNewestSQL+`,
			`+gcAttemptSQL+`,
			w.chunks, w.chunks_shared, w.chunks_young,
			now()
		FROM snapshots g
		LEFT JOIN gc_generation_sweeps w ON w.generation_id = g.id
		WHERE g.owner_id = $3 AND `+where+`
		ORDER BY g.chain_id, g.generation, g.id`,
		pgtype.Timestamptz{InfinityModifier: pgtype.Infinity, Valid: true}, op.TargetID, op.OwnerID)
	if err != nil {
		return nil, time.Time{}, fmtError("deletion gc targets", err)
	}
	defer rows.Close()
	var (
		out []DeletionGCTarget
		now time.Time
	)
	for rows.Next() {
		var (
			t                                          DeletionGCTarget
			pending, saved, job, fork, newest, attempt bool
			chunks, shared, young                      *int64
		)
		if err := rows.Scan(&t.ID, &t.ManifestKey, &t.Status, &t.DeadlineAt, &t.PurgedAt, &t.Live,
			&pending, &saved, &job, &fork, &newest, &attempt, &chunks, &shared, &young, &now); err != nil {
			return nil, time.Time{}, fmtError("deletion gc targets scan", err)
		}
		if t.Live {
			switch {
			case pending:
				t.KeptBy = KeptPending
			case saved:
				t.KeptBy = KeptSaved
			case job:
				t.KeptBy = KeptJob
			case fork:
				t.KeptBy = KeptForkSource
			case newest:
				t.KeptBy = KeptNewest
			case attempt:
				t.KeptBy = KeptAttempt
			default:
				t.KeptBy = KeptOther
			}
		}
		if chunks != nil && shared != nil && young != nil {
			t.Sweep = &GCGenerationSweep{GenerationID: t.ID, Chunks: *chunks, ChunksShared: *shared, ChunksYoung: *young}
		}
		out = append(out, t)
	}
	if err := rows.Err(); err != nil {
		return nil, time.Time{}, fmtError("deletion gc targets", err)
	}
	if now.IsZero() {
		if err := s.pool.QueryRow(ctx, `SELECT now()`).Scan(&now); err != nil {
			return nil, time.Time{}, fmtError("deletion gc clock", err)
		}
	}
	return out, now, nil
}

// DeletionStepEvidence returns the evidence of one done step of op; ok is
// false while the step is not done.
func (s *Store) DeletionStepEvidence(ctx context.Context, key DeletionStepKey) (evidence []byte, ok bool, err error) {
	err = s.pool.QueryRow(ctx, `
		SELECT evidence FROM deletion_steps
		WHERE operation_id = $1 AND step = $2 AND target = $3 AND status = 'done'`,
		key.OperationID, string(key.Kind), key.Target).Scan(&evidence)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmtError("deletion step evidence", err)
	}
	return evidence, true, nil
}
