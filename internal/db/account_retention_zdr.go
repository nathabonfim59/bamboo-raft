package db

// Zero data retention (ZDR) of an account: a sandbox that stops is deleted, and
// a saved snapshot is not kept. This file is the part that deletes.
//
// Every transaction that ends a stop (a sandbox archived, or failed to error)
// holds the account's retention row first ([holdRetentionTx]) and ends with
// [acceptZDRDeletionIfOnTx]: a change of the setting waits for it, and when the
// setting is on the sandbox is deleted in the same transaction, with reason zdr and the steps of any deletion. An archived sandbox
// of such an account is never visible, resumable or forkable, not even for one
// round of the sweep: a sandbox that a lost node left archived keeps
// generations that a resume would restore. The deletion marks the sandbox with
// deleted_at, which is what the collector, the samples and the other writers of
// a sandbox's data check under the sandbox's row lock: nothing is written
// after it. The sweep below (the lifecycle role's) only pages through what
// enabling ZDR found, and is the backstop for a writer that forgot the call.

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// acceptZDRDeletionIfOnTx deletes sbx, which the caller has locked and has just
// stopped (archived, or failed to error), when its account has zero data
// retention on. It returns the sandbox as the caller should return it:
// unchanged when the setting is off, the deleted row when it was on.
//
// The caller took the account's retention row first, with [holdRetentionTx], so
// the plain read here cannot change before the transaction ends: this read, and
// the enabling's paging that follows its commit, order the stop either before
// the setting (the paging finds the archived sandbox) or after it (this deletes).
//
// requireOn is for a stop whose worker skipped the final generation because it
// saw the setting on: if it is off now the stop is not finalized
// ([ErrRetentionChanged]) and runs again.
//
// Call it as the last write of every transaction that writes a stop's
// outcome (TestEveryStopWriterChecksZeroDataRetention lists them).
func (s *Store) acceptZDRDeletionIfOnTx(ctx context.Context, tx pgx.Tx, sbx Sandbox, requireOn bool) (Sandbox, error) {
	r, err := readRetentionTx(ctx, tx, sbx.OwnerID)
	if err != nil {
		return Sandbox{}, err
	}
	if !r.ZDR() {
		if requireOn {
			return Sandbox{}, ErrRetentionChanged
		}
		return sbx, nil
	}
	_, deleted, err := s.acceptSandboxDeletionLockedTx(ctx, tx, sbx, DeletionZDR)
	if err != nil {
		return Sandbox{}, err
	}
	return deleted, nil
}

// AcceptZDRDeletion deletes one archived sandbox of an account with zero data
// retention on, for the sweep and for enabling ZDR. It reports whether it
// accepted a deletion: false, with no error, when the sandbox is not archived
// any more (it was resumed, deleted or never archived) or the account turned
// ZDR off meanwhile.
func (s *Store) AcceptZDRDeletion(ctx context.Context, owner uuid.UUID, sandboxID string) (DeletionOperation, bool, error) {
	var (
		op       DeletionOperation
		accepted bool
	)
	err := s.runTx(ctx, "accept zdr deletion", func(ctx context.Context, tx pgx.Tx) error {
		r, err := lockRetentionTx(ctx, tx, owner)
		if err != nil {
			return err
		}
		if !r.ZDR() {
			return nil
		}
		sbx, err := scanSandbox(tx.QueryRow(ctx, `
			SELECT `+sandboxCols+` FROM sandboxes
			WHERE id = $1 AND owner_id = $2 AND state = 'archived' AND deleted_at IS NULL
			FOR UPDATE`, sandboxID, owner))
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmtError("lock archived sandbox for zdr", err)
		}
		op, _, err = s.acceptSandboxDeletionLockedTx(ctx, tx, sbx, DeletionZDR)
		accepted = err == nil
		return err
	})
	if err != nil {
		return DeletionOperation{}, false, err
	}
	return op, accepted, nil
}

// savedNameDeletable selects the saved_snapshots rows whose name
// [Store.AcceptSnapshotDelete] accepts to delete: a live row that is the name's
// current one (it answers not found for a name without one, such as a failed
// older save). The listing and the count of zero data retention use exactly it,
// so a name that the delete refuses is never listed again and again.
const savedNameDeletable = `deleted_at IS NULL AND is_current`

// ArchivedPage is one page of archived sandboxes (or saved snapshot names) of
// accounts, in the order of the cursor.
type ArchivedPage struct {
	Owner uuid.UUID
	// ID is a sandbox id, or a saved snapshot name.
	ID string
}

// ZDRArchivedSandboxes lists up to limit archived, live sandboxes of the
// accounts that have zero data retention on, after the cursor (zero values
// start), ordered by account and id. owner restricts it to one account when it
// is not the zero value.
func (s *Store) ZDRArchivedSandboxes(ctx context.Context, owner uuid.UUID, after ArchivedPage, limit int) ([]ArchivedPage, error) {
	return s.zdrPage(ctx, "list archived sandboxes of zdr accounts", `
		SELECT s.owner_id, s.id FROM sandboxes s
		JOIN account_retention r ON r.owner_id = s.owner_id AND r.zdr_enabled_at IS NOT NULL
		WHERE s.state = 'archived' AND s.deleted_at IS NULL
		  AND ($1::uuid IS NULL OR s.owner_id = $1)
		  AND (s.owner_id, s.id) > ($2::uuid, $3::text)
		ORDER BY s.owner_id, s.id LIMIT $4`, owner, after, limit)
}

// ZDRSavedSnapshotNames lists up to limit names of live saved snapshots of the
// accounts that have zero data retention on, like [Store.ZDRArchivedSandboxes].
func (s *Store) ZDRSavedSnapshotNames(ctx context.Context, owner uuid.UUID, after ArchivedPage, limit int) ([]ArchivedPage, error) {
	return s.zdrPage(ctx, "list saved snapshots of zdr accounts", `
		SELECT v.owner_id, v.name FROM (
			SELECT DISTINCT owner_id, name FROM saved_snapshots WHERE `+savedNameDeletable+`
		) v
		JOIN account_retention r ON r.owner_id = v.owner_id AND r.zdr_enabled_at IS NOT NULL
		WHERE ($1::uuid IS NULL OR v.owner_id = $1)
		  AND (v.owner_id, v.name) > ($2::uuid, $3::text)
		ORDER BY v.owner_id, v.name LIMIT $4`, owner, after, limit)
}

func (s *Store) zdrPage(ctx context.Context, op, query string, owner uuid.UUID, after ArchivedPage, limit int) ([]ArchivedPage, error) {
	var ownerArg any
	if owner != uuid.Nil() {
		ownerArg = owner
	}
	rows, err := s.pool.Query(ctx, query, ownerArg, after.Owner, after.ID, limit)
	if err != nil {
		return nil, fmtError(op, err)
	}
	page, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (ArchivedPage, error) {
		var p ArchivedPage
		return p, row.Scan(&p.Owner, &p.ID)
	})
	if err != nil {
		return nil, fmtError(op, err)
	}
	return page, nil
}

// RetentionImpact is what turning zero data retention on deletes now.
type RetentionImpact struct {
	// ArchivedSandboxes is the number of stopped sandboxes of the account
	// (including those whose data expired).
	ArchivedSandboxes int64
	// SavedSnapshots is the number of saved snapshot names with a live
	// generation.
	SavedSnapshots int64
}

// RetentionImpact counts what enabling zero data retention would delete.
func (s *Store) RetentionImpact(ctx context.Context, owner uuid.UUID) (RetentionImpact, error) {
	if owner == uuid.Nil() {
		return RetentionImpact{}, ErrNoOwner
	}
	var out RetentionImpact
	err := s.pool.QueryRow(ctx, `
		SELECT
			(SELECT count(*) FROM sandboxes WHERE owner_id = $1 AND state = 'archived' AND deleted_at IS NULL),
			(SELECT count(DISTINCT name) FROM saved_snapshots WHERE owner_id = $1 AND `+savedNameDeletable+`)`,
		owner).Scan(&out.ArchivedSandboxes, &out.SavedSnapshots)
	if err != nil {
		return RetentionImpact{}, fmtError("count retention impact", err)
	}
	return out, nil
}

// ZDRCursor is the position in the operations listing: the request time and id
// of the last operation of the previous page.
type ZDRCursor struct {
	RequestedAt time.Time
	ID          string
}

// ZDROperations lists the deletion operations that zero data retention accepted
// for owner, newest first, up to limit after the cursor (nil starts). It reports
// the cursor of a next page when there is one.
func (s *Store) ZDROperations(ctx context.Context, owner uuid.UUID, after *ZDRCursor, limit int) ([]DeletionOperation, *ZDRCursor, error) {
	if owner == uuid.Nil() {
		return nil, nil, ErrNoOwner
	}
	var (
		afterAt any
		afterID any
	)
	if after != nil {
		afterAt, afterID = after.RequestedAt, after.ID
	}
	rows, err := s.pool.Query(ctx, `
		SELECT `+deletionCols+` FROM deletion_operations
		WHERE owner_id = $1 AND reason = 'zdr'
		  AND ($2::timestamptz IS NULL OR (requested_at, id) < ($2::timestamptz, $3::text))
		ORDER BY requested_at DESC, id DESC LIMIT $4`, owner, afterAt, afterID, limit+1)
	if err != nil {
		return nil, nil, fmtError("list zdr operations", err)
	}
	ops, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (DeletionOperation, error) { return scanDeletion(row) })
	if err != nil {
		return nil, nil, fmtError("list zdr operations", err)
	}
	var next *ZDRCursor
	if len(ops) > limit {
		ops = ops[:limit]
		last := ops[len(ops)-1]
		next = &ZDRCursor{RequestedAt: last.RequestedAt, ID: last.ID}
	}
	return ops, next, nil
}

// ZDRQueue is what one [Store.QueueZDR] pass did.
type ZDRQueue struct {
	// Sandboxes is the number of archived sandboxes whose deletion it accepted.
	Sandboxes int
	// Snapshots is the number of saved snapshot names it deleted.
	Snapshots int
	// Busy is what it left for the next pass: a sandbox or snapshot whose lock
	// timed out or whose save is still running, and everything past the budget.
	Busy int
	// More is true when the pass stopped at its budget with pages left.
	More bool
}

// zdrQueuePage is how many rows of one kind a page reads.
const zdrQueuePage = 100

// QueueZDR deletes what an account with zero data retention on must not keep:
// its archived sandboxes (reason zdr) and its saved snapshots. owner is one
// account (enabling ZDR), or the zero value for every account that has it on
// (the sweep). It stops after budget items; More says there are more. A
// sandbox or snapshot that cannot be taken now (a lock timeout, a save that is
// still running) counts as Busy and is left for the next pass; an error that
// is not that stops the pass.
//
// A save that was running when ZDR was turned on completes later, and the
// next pass deletes it.
func (s *Store) QueueZDR(ctx context.Context, owner uuid.UUID, budget int) (ZDRQueue, error) {
	var out ZDRQueue
	remaining := budget
	var after ArchivedPage
	for remaining > 0 {
		n := min(zdrQueuePage, remaining)
		page, err := s.ZDRArchivedSandboxes(ctx, owner, after, n)
		if err != nil {
			return out, err
		}
		for _, item := range page {
			after = item
			remaining--
			_, accepted, err := s.AcceptZDRDeletion(ctx, item.Owner, item.ID)
			switch {
			case err == nil && accepted:
				out.Sandboxes++
			case err == nil:
				// Not archived any more, or ZDR turned off: nothing to do.
			case IsLockTimeout(err):
				out.Busy++
			default:
				return out, err
			}
		}
		if len(page) < n {
			break
		}
	}
	after = ArchivedPage{}
	for remaining > 0 {
		n := min(zdrQueuePage, remaining)
		page, err := s.ZDRSavedSnapshotNames(ctx, owner, after, n)
		if err != nil {
			return out, err
		}
		for _, item := range page {
			after = item
			remaining--
			_, err := s.AcceptSnapshotDelete(ctx, AcceptSnapshotDeleteParams{Owner: item.Owner, Name: item.ID})
			switch {
			case err == nil:
				out.Snapshots++
			case errors.Is(err, ErrNotFound):
			case errors.Is(err, ErrSnapshotSaveInProgress), IsLockTimeout(err):
				out.Busy++
			default:
				return out, err
			}
		}
		if len(page) < n {
			break
		}
	}
	out.More = remaining <= 0
	return out, nil
}
