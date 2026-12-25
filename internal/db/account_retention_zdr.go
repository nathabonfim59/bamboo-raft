package db

// Zero data retention (ZDR) of an account: a sandbox that stops is deleted, and
// a saved snapshot is not kept. It covers what the person made, in their own
// wallet and in the orgs they are a member of now ([zdrCovered]), and nothing
// that a teammate made. This file is the part that deletes.
//
// Every transaction that ends a stop (a sandbox archived, or failed to error)
// holds the retention row that applies first ([holdRetentionTx]) and ends with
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
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// acceptZDRDeletionIfOnTx deletes sbx, which the caller has locked and has just
// stopped (archived, or failed to error), when its creator has zero data
// retention on and is still a member of the org it is in. It returns the sandbox as the caller should return it:
// unchanged when the setting is off, the deleted row when it was on.
//
// The caller took the retention row first, with [holdRetentionTx], so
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
	r, err := readSandboxRetentionTx(ctx, tx, sbx.ID)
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

// AcceptZDRDeletion deletes one archived sandbox of the wallet owner whose
// creator has zero data retention on, for the sweep and for enabling ZDR. It
// reports whether it accepted a deletion: false, with no error, when the sandbox
// is not archived any more (it was resumed, deleted or never archived), or the
// creator turned ZDR off or left the org meanwhile.
func (s *Store) AcceptZDRDeletion(ctx context.Context, owner uuid.UUID, sandboxID string) (DeletionOperation, bool, error) {
	var (
		op       DeletionOperation
		accepted bool
	)
	err := s.runTx(ctx, "accept zdr deletion", func(ctx context.Context, tx pgx.Tx) error {
		r, err := lockRetentionTx(ctx, tx, owner, sandboxID)
		if err != nil {
			return err
		}
		if !r.ZDR() {
			return nil
		}
		sbx, err := scanSandbox(tx.QueryRow(ctx, `
			SELECT `+sandboxCols+` FROM sandboxes s
			WHERE id = $1 AND owner_id = $2 AND state = 'archived' AND deleted_at IS NULL
			  AND `+zdrCovered("s")+`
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

// AcceptZDRSnapshotDeletion deletes the saved snapshot name of item, which
// [Store.ZDRSavedSnapshotNames] listed. It reports false, with no error, when that
// is no longer so: the name is gone or a teammate saved under it, or the person
// turned zero data retention off or left the org. The settings and the membership
// are read under locks that a change of them waits for, taken before the
// snapshot's as [Store.RemoveMember] takes them.
func (s *Store) AcceptZDRSnapshotDeletion(ctx context.Context, item ArchivedPage) (bool, error) {
	accepted := false
	err := s.runTx(ctx, "accept zdr snapshot deletion", func(ctx context.Context, tx pgx.Tx) error {
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		r, err := scanRetention(tx.QueryRow(ctx,
			`SELECT `+retentionCols+` FROM account_retention WHERE owner_id = $1 FOR SHARE`, item.CreatedBy))
		if err != nil {
			return errNoRows("lock account retention", err)
		}
		if !r.ZDR() {
			return nil
		}
		if item.Owner != item.CreatedBy {
			tag, err := tx.Exec(ctx,
				`SELECT 1 FROM org_members WHERE org_id = $1 AND account_id = $2 FOR KEY SHARE`, item.Owner, item.CreatedBy)
			if err != nil {
				return fmtError("lock membership for zdr", err)
			}
			if tag.RowsAffected() == 0 {
				return nil
			}
		}
		_, err = s.acceptSnapshotDeleteTx(ctx, tx, AcceptSnapshotDeleteParams{Owner: item.Owner, Name: item.ID, CreatedBy: item.CreatedBy}, nil)
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		accepted = err == nil
		return err
	})
	if err != nil {
		return false, err
	}
	return accepted, nil
}

// savedNameDeletable selects the saved_snapshots rows whose name
// [Store.AcceptSnapshotDelete] accepts to delete: a live row that is the name's
// current one (it answers not found for a name without one, such as a failed
// older save). The listing and the count of zero data retention use exactly it,
// so a name that the delete refuses is never listed again and again.
const savedNameDeletable = `deleted_at IS NULL AND is_current`

// zdrCovered selects the rows of alias (sandboxes or saved snapshots) that the
// creator's zero data retention covers: those of the creator's own wallet and of
// an org the creator is a member of now. What a person made in an org they left
// stays the org's.
func zdrCovered(alias string) string {
	return `(` + alias + `.owner_id = ` + alias + `.created_by OR EXISTS (
		SELECT 1 FROM org_members om WHERE om.org_id = ` + alias + `.owner_id AND om.account_id = ` + alias + `.created_by))`
}

// ArchivedPage is one archived sandbox (or saved snapshot name) of a page, and
// the cursor of the page after it.
type ArchivedPage struct {
	// Owner is the wallet, a person's own or an org's.
	Owner uuid.UUID
	// ID is a sandbox id, or a saved snapshot name.
	ID string
	// CreatedBy is the person who made it, whose setting applies. It is not
	// part of the cursor's order.
	CreatedBy uuid.UUID
}

// ZDRArchivedSandboxes lists up to limit archived, live sandboxes whose creator
// has zero data retention on, after the cursor (zero values start), ordered by
// wallet and id, in the wallets [zdrCovered] names. person restricts it to the
// sandboxes one person made when it is not the zero value.
func (s *Store) ZDRArchivedSandboxes(ctx context.Context, person uuid.UUID, after ArchivedPage, limit int) ([]ArchivedPage, error) {
	return s.zdrPage(ctx, "list archived sandboxes of zdr accounts", `
		SELECT s.owner_id, s.id, s.created_by FROM sandboxes s
		JOIN account_retention r ON r.owner_id = s.created_by AND r.zdr_enabled_at IS NOT NULL
		WHERE s.state = 'archived' AND s.deleted_at IS NULL
		  AND `+zdrCovered("s")+`
		  AND ($1::uuid IS NULL OR s.created_by = $1)
		  AND (s.owner_id, s.id) > ($2::uuid, $3::text)
		ORDER BY s.owner_id, s.id LIMIT $4`, person, after, limit)
}

// ZDRSavedSnapshotNames lists up to limit names of live saved snapshots whose
// saver has zero data retention on, like [Store.ZDRArchivedSandboxes].
func (s *Store) ZDRSavedSnapshotNames(ctx context.Context, person uuid.UUID, after ArchivedPage, limit int) ([]ArchivedPage, error) {
	return s.zdrPage(ctx, "list saved snapshots of zdr accounts", `
		SELECT v.owner_id, v.name, v.created_by FROM (
			SELECT DISTINCT owner_id, name, created_by FROM saved_snapshots WHERE `+savedNameDeletable+`
		) v
		JOIN account_retention r ON r.owner_id = v.created_by AND r.zdr_enabled_at IS NOT NULL
		WHERE ($1::uuid IS NULL OR v.created_by = $1)
		  AND `+zdrCovered("v")+`
		  AND (v.owner_id, v.name) > ($2::uuid, $3::text)
		ORDER BY v.owner_id, v.name LIMIT $4`, person, after, limit)
}

func (s *Store) zdrPage(ctx context.Context, op, query string, person uuid.UUID, after ArchivedPage, limit int) ([]ArchivedPage, error) {
	var personArg any
	if person != uuid.Nil() {
		personArg = person
	}
	rows, err := s.pool.Query(ctx, query, personArg, after.Owner, after.ID, limit)
	if err != nil {
		return nil, fmtError(op, err)
	}
	page, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (ArchivedPage, error) {
		var p ArchivedPage
		err := row.Scan(&p.Owner, &p.ID, &p.CreatedBy)
		return p, err
	})
	if err != nil {
		return nil, fmtError(op, err)
	}
	return page, nil
}

// RetentionImpact is what turning zero data retention on deletes now.
type RetentionImpact struct {
	// ArchivedSandboxes is the number of stopped sandboxes the person made, in
	// their own wallet and in the orgs they are a member of (including those
	// whose data expired).
	ArchivedSandboxes int64
	// SavedSnapshots is the number of saved snapshot names with a live
	// generation that the person saved in those wallets.
	SavedSnapshots int64
}

// RetentionImpact counts what enabling zero data retention would delete.
func (s *Store) RetentionImpact(ctx context.Context, person uuid.UUID) (RetentionImpact, error) {
	if person == uuid.Nil() {
		return RetentionImpact{}, ErrNoOwner
	}
	var out RetentionImpact
	err := s.pool.QueryRow(ctx, `
		SELECT
			(SELECT count(*) FROM sandboxes s
			 WHERE created_by = $1 AND state = 'archived' AND deleted_at IS NULL AND `+zdrCovered("s")+`),
			(SELECT count(DISTINCT (owner_id, name)) FROM saved_snapshots v
			 WHERE created_by = $1 AND `+savedNameDeletable+` AND `+zdrCovered("v")+`)`,
		person).Scan(&out.ArchivedSandboxes, &out.SavedSnapshots)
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
// for person's sandboxes, newest first, up to limit after the cursor (nil
// starts): those of their own wallet, and those they made in an org they are
// still a member of. It reports the cursor of a next page when there is one.
// scope keeps the deletions of the sandboxes the caller's key reaches; every one
// of them deletes a sandbox.
func (s *Store) ZDROperations(ctx context.Context, person uuid.UUID, scope SandboxScope, after *ZDRCursor, limit int) ([]DeletionOperation, *ZDRCursor, error) {
	if person == uuid.Nil() {
		return nil, nil, ErrNoOwner
	}
	var (
		afterAt any
		afterID any
	)
	if after != nil {
		afterAt, afterID = after.RequestedAt, after.ID
	}
	args := []any{person, afterAt, afterID, limit + 1}
	reached := ""
	for _, condition := range scope.conditions("s.", func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}) {
		reached += ` AND ` + condition
	}
	if reached != "" {
		reached = ` AND target_id IN (SELECT s.id FROM sandboxes s WHERE s.created_by = $1` + reached + `)`
	}
	rows, err := s.pool.Query(ctx, `
		SELECT `+deletionCols+` FROM deletion_operations
		WHERE reason = 'zdr'
		  AND (owner_id = $1
		       OR owner_id IN (SELECT org_id FROM org_members WHERE account_id = $1)
		          AND target_id IN (SELECT m.id FROM sandboxes m WHERE m.created_by = $1))
		  AND ($2::timestamptz IS NULL OR (requested_at, id) < ($2::timestamptz, $3::text))`+reached+`
		ORDER BY requested_at DESC, id DESC LIMIT $4`, args...)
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

// QueueZDR deletes what a person with zero data retention on must not keep: the
// archived sandboxes they made (reason zdr) and the snapshots they saved, in the
// wallets [zdrCovered] names. person is one account (enabling ZDR), or the zero
// value for every account that has it on (the sweep). It stops after budget
// items; More says there are more. A sandbox or snapshot that cannot be taken
// now (a lock timeout, a save that is still running) counts as Busy and is left
// for the next pass; an error that is not that stops the pass.
//
// A save that was running when ZDR was turned on completes later, and the
// next pass deletes it.
func (s *Store) QueueZDR(ctx context.Context, person uuid.UUID, budget int) (ZDRQueue, error) {
	var out ZDRQueue
	remaining := budget
	var after ArchivedPage
	for remaining > 0 {
		n := min(zdrQueuePage, remaining)
		page, err := s.ZDRArchivedSandboxes(ctx, person, after, n)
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
				// Not archived any more, ZDR turned off, or the org left:
				// nothing to do.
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
		page, err := s.ZDRSavedSnapshotNames(ctx, person, after, n)
		if err != nil {
			return out, err
		}
		for _, item := range page {
			after = item
			remaining--
			accepted, err := s.AcceptZDRSnapshotDeletion(ctx, item)
			switch {
			case err == nil && accepted:
				out.Snapshots++
			case err == nil:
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
