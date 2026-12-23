package db

// Internal stops. The server stops a sandbox itself when its VM failed or is
// off on a connected node: the disk on that node may be the only copy of what
// the user wrote, so the sandbox is archived with it instead of being failed
// and deleted. An internal stop is an ordinary stop operation with a reason:
// error_reason holds it from the acceptance on, through archiving into
// archived. Every other way into archiving writes an empty error_reason, so on
// an archiving row a non-empty one says the stop is the server's and the disk
// must be kept, also with snapshots off.

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// InternalStopParams identifies the sandbox an internal stop archives.
type InternalStopParams struct {
	Owner     uuid.UUID
	SandboxID string
	// ExpectedVersion is the row version the caller read under the sandbox
	// guard before it looked at the VM. It is required.
	ExpectedVersion int64
	// Reason is the fixed, safe reason kept in error_reason and recorded on
	// the stop's events. It is required.
	Reason string
}

// AcceptInternalStop atomically accepts a stop the server decided itself for
// a sandbox whose VM exists on its node but failed or is off. It has the
// effects of [Store.AcceptSandboxStop], and the sandbox keeps p.Reason in
// error_reason. The chain's newest completed generation becomes the good one
// the collector keeps (see [Store.RecordGoodGeneration]).
//
// The sandbox must be ready, idle or running, or be an error row that was
// ready before (see [Store.SandboxWasReady]): such a row still has its disk.
// Its reservation is usually gone, so its disk is reserved again here, without
// a capacity check because the node already holds those bytes; a stop
// operation a previous missing-disk outcome left failing is superseded.
//
// A deleted or foreign sandbox answers [ErrNotFound]; another version
// [ErrConflict]; a sandbox without a node [ErrNodeUnavailable]; any other
// state [ErrInvalidState]. A sandbox row that stays locked ends the call with a
// lock timeout (see [IsLockTimeout]); nothing is written then, and the caller
// may try again.
func (s *Store) AcceptInternalStop(ctx context.Context, p InternalStopParams) (StopOperation, Sandbox, error) {
	if p.Owner == uuid.Nil() {
		return StopOperation{}, Sandbox{}, ErrNoOwner
	}
	if p.ExpectedVersion <= 0 || p.Reason == "" {
		return StopOperation{}, Sandbox{}, errors.New("db: an internal stop needs a version and a reason")
	}
	var (
		op  StopOperation
		sbx Sandbox
	)
	err := s.runTx(ctx, "accept internal stop", func(ctx context.Context, tx pgx.Tx) error {
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		var err error
		sbx, err = sandboxRowForUpdateTx(ctx, tx, p.Owner, p.SandboxID)
		if err != nil {
			return err
		}
		if sbx.Version != p.ExpectedVersion {
			return ErrConflict
		}
		switch {
		case readyishState(sbx.State):
		case sbx.State == StateError:
			ready, err := sandboxWasReady(ctx, tx, p.Owner, p.SandboxID)
			if err != nil {
				return err
			}
			if !ready {
				return ErrInvalidState
			}
		default:
			return ErrInvalidState
		}
		if derefString(sbx.NodeID) == "" {
			return ErrNodeUnavailable
		}
		if sbx.State == StateError {
			if sbx, err = reviveErrorRowTx(ctx, tx, sbx); err != nil {
				return err
			}
		}
		op, sbx, _, err = startStopTx(ctx, tx, sbx, false, p.Reason)
		if err != nil {
			return err
		}
		return recordGoodGenerationTx(ctx, tx, sbx)
	})
	if err != nil {
		return StopOperation{}, Sandbox{}, err
	}
	return op, sbx, nil
}

// RecordGoodGeneration remembers the newest completed generation of the
// sandbox's chain as its good one: the sandbox's VM failed, so a generation
// cut from now on may hold a damaged file system, and the collector keeps the
// good one until the sandbox is ready again. One that is recorded already
// stays, because nobody has booted the disk since. Without a completed
// generation nothing is recorded. The row version does not change. A deleted
// or foreign sandbox answers [ErrNotFound].
func (s *Store) RecordGoodGeneration(ctx context.Context, owner uuid.UUID, sandboxID string) error {
	if owner == uuid.Nil() {
		return ErrNoOwner
	}
	return s.runTx(ctx, "record good generation", func(ctx context.Context, tx pgx.Tx) error {
		sbx, err := sandboxRowForUpdateTx(ctx, tx, owner, sandboxID)
		if err != nil {
			return err
		}
		return recordGoodGenerationTx(ctx, tx, sbx)
	})
}

// recordGoodGenerationTx is [Store.RecordGoodGeneration] for the locked
// sandbox sbx. The generation is locked FOR SHARE, so the collector either
// purged it before or sees the reference.
func recordGoodGenerationTx(ctx context.Context, tx pgx.Tx, sbx Sandbox) error {
	if _, err := tx.Exec(ctx, `
		WITH good AS (
			SELECT id FROM snapshots
			WHERE chain_id = $2 AND sandbox_id = $1
			  AND status = 'completed' AND purged_at IS NULL AND deleted_at IS NULL
			ORDER BY generation DESC LIMIT 1
			FOR SHARE)
		UPDATE sandboxes SET good_generation_id = (SELECT id FROM good)
		WHERE id = $1 AND good_generation_id IS NULL`, sbx.ID, sbx.ChainID); err != nil {
		return fmtError("record good generation", err)
	}
	return nil
}

// reviveErrorRowTx prepares a locked error row for an internal stop: it ends
// the stop operation a missing-disk outcome left failing (only one may be
// active), reserves the disk again when its reservation was released and
// records which node has it: a row that was in error when disk_node_id was
// introduced (migration 00007) never got one.
//
// The node's total_disk_gib is its reported free disk plus the reservations
// held at that report ([Store.UpsertNodeInfo]), and the reported free disk
// already excludes this disk. Both sides therefore move together: the room
// left for placement does not change now, and grows when the disk is released.
func reviveErrorRowTx(ctx context.Context, tx pgx.Tx, sbx Sandbox) (Sandbox, error) {
	stale, err := activeStopTx(ctx, tx, sbx.OwnerID, sbx.ID)
	switch {
	case errors.Is(err, ErrNotFound):
	case err != nil:
		return Sandbox{}, err
	default:
		if _, err := supersedeStopTx(ctx, tx, sbx.OwnerID, stale); err != nil {
			return Sandbox{}, err
		}
	}
	if missing := missingResources(sbx.Desired, sbx.Reserved).DiskGiB; missing > 0 {
		if _, err := tx.Exec(ctx, `
			UPDATE nodes SET
				reserved_disk_gib = reserved_disk_gib + $2,
				total_disk_gib = total_disk_gib + $2,
				updated_at = now()
			WHERE id = $1`, *sbx.NodeID, missing); err != nil {
			return Sandbox{}, fmtError("reserve kept disk", err)
		}
	}
	out, err := scanSandbox(tx.QueryRow(ctx, `
		UPDATE sandboxes SET reserved_disk_gib = GREATEST(reserved_disk_gib, $2),
			disk_node_id = node_id, updated_at = now()
		WHERE id = $1
		RETURNING `+sandboxCols, sbx.ID, sbx.Desired.DiskGiB))
	if err != nil {
		return Sandbox{}, fmtError("record kept disk", err)
	}
	return out, nil
}

// SandboxWasReady reports whether the sandbox ever had a disk a user may have
// written to: it is or was ready, or was archived, or a resume advanced its
// lifecycle generation. Its VM must then never be deleted as a failed first
// boot. A generation above zero does not strictly prove a READY VM (a stop
// may race the first boot); counting it errs towards keeping the disk. Deleted
// sandboxes are answered too; an unknown or foreign one is [ErrNotFound].
//
// An error row that was never resumed (generation zero) is known to have been
// ready only by its old state.* rows in sandbox_events. A retention of events
// must keep those, or the server deletes such a sandbox's disk.
func (s *Store) SandboxWasReady(ctx context.Context, owner uuid.UUID, sandboxID string) (bool, error) {
	return sandboxWasReady(ctx, s.pool, owner, sandboxID)
}

func sandboxWasReady(ctx context.Context, q rowQuerier, owner uuid.UUID, sandboxID string) (bool, error) {
	var ready bool
	err := q.QueryRow(ctx, `
		SELECT s.state IN ('ready', 'idle', 'running', 'archived')
		    OR s.lifecycle_generation > 0
		    OR EXISTS (SELECT 1 FROM sandbox_events e
		        WHERE e.sandbox_id = s.id
		          AND e.type IN ('state.ready', 'state.idle', 'state.running', 'state.archived'))
		FROM sandboxes s WHERE s.id = $1 AND s.owner_id = $2`,
		sandboxID, owner).Scan(&ready)
	if err != nil {
		return false, errNoRows("sandbox was ready", err)
	}
	return ready, nil
}
