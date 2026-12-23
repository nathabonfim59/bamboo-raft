package db

// Deletion steps (migration 00032). An accepted deletion is a list of steps;
// each is done only with evidence, written after the check that proves it,
// and the operation is completed in the transaction that finishes its last
// step. Runners claim a due step with a lease token and present the token on
// every write, so a runner that lost its lease changes nothing.
//
// Lock order: the operation row, then its step rows, then the sandbox row.
// Every transaction here that waits for a row lock sets the lock timeout
// first: SQLSTATE 55P03 means nothing was written, try again.

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// DeletionStepKind names one step of a deletion.
type DeletionStepKind string

// The steps of a deletion (docs/data-retention.md, "what a delete erases").
const (
	// StepNode: EraseSandbox on one node that held the sandbox (target is
	// the node id).
	StepNode DeletionStepKind = "node"
	// StepMemory: the sandbox's memory snapshot row (and with it the key) is
	// erased; done when no row is left. It comes before the node step: the key
	// goes first, then the file.
	StepMemory DeletionStepKind = "memory"
	// StepOutput: the sandbox's command output segments, rows and objects.
	StepOutput DeletionStepKind = "output"
	// StepRecords: command records, events, webhook deliveries, samples and
	// setup rows; the sandbox row stays as a tombstone.
	StepRecords DeletionStepKind = "records"
	// StepSink: the copy in the optional log sink can only age out.
	StepSink DeletionStepKind = "sink"
	// StepSnapshots and StepCaches belong to the garbage collector's proof.
	StepSnapshots DeletionStepKind = "snapshots"
	StepCaches    DeletionStepKind = "caches"
)

// DeletionStepWait is why a pending step is not done yet.
type DeletionStepWait string

// Reasons a pending step waits. They are fixed words: no node or driver text
// ever reaches the row.
const (
	WaitDue        DeletionStepWait = "due"
	WaitTime       DeletionStepWait = "time"
	WaitDependency DeletionStepWait = "dependency"
	WaitOffline    DeletionStepWait = "offline"
	WaitUpgrade    DeletionStepWait = "upgrade"
	WaitFailed     DeletionStepWait = "failed"
)

// ErrStepLeaseLost means the caller no longer holds the step: its lease
// expired and another runner may have it, or the step is done. The caller
// stops working on it; nothing was written.
var ErrStepLeaseLost = errors.New("db: deletion step lease lost")

// DeletionStepKey names one step row.
type DeletionStepKey struct {
	OperationID string
	Kind        DeletionStepKind
	Target      string
}

// DeletionStep is one step row as owners and runners see it.
type DeletionStep struct {
	DeletionStepKey
	OwnerID uuid.UUID
	Done    bool
	// Wait is why a pending step waits; empty once it is done.
	Wait DeletionStepWait
	// Evidence is the JSON object written with the proof; nil until done.
	Evidence      []byte
	Attempts      int
	NextAttemptAt time.Time
	NotBefore     *time.Time
	ExpectedBy    *time.Time
	CreatedAt     time.Time
	UpdatedAt     time.Time
	DoneAt        *time.Time
}

// ClaimedDeletionStep is a step a runner holds, with its operation.
type ClaimedDeletionStep struct {
	DeletionStep
	Token          uuid.UUID
	LeaseExpiresAt time.Time
	Operation      DeletionOperation
}

const deletionStepCols = `operation_id, owner_id, step, target, status, wait, evidence, attempts,
	next_attempt_at, not_before, expected_by, created_at, updated_at, done_at`

func scanDeletionStep(row scanner) (DeletionStep, error) {
	var (
		st     DeletionStep
		status string
		wait   *string
	)
	err := row.Scan(&st.OperationID, &st.OwnerID, &st.Kind, &st.Target, &status, &wait, &st.Evidence,
		&st.Attempts, &st.NextAttemptAt, &st.NotBefore, &st.ExpectedBy, &st.CreatedAt, &st.UpdatedAt, &st.DoneAt)
	st.Done = status == "done"
	if wait != nil {
		st.Wait = DeletionStepWait(*wait)
	}
	return st, err
}

// insertSandboxDeletionStepsTx writes the steps of a sandbox deletion that
// was just accepted: one node step per node that ever held the sandbox (every
// registered node that is not forgotten as well when the sandbox's placements
// are incomplete), a memory step (done at once when the sandbox has no
// snapshot row), then output and records, and sink when output of the
// sandbox was shipped to the log sink (insertSinkDeletionStepTx, with
// sinkRetention, the accepting process's setting). Their expected times are the
// acceptance (node) and the end of the output's quiet window. The garbage
// collector's steps are added by its own code.
func insertSandboxDeletionStepsTx(ctx context.Context, tx pgx.Tx, op DeletionOperation, quiet, sinkRetention time.Duration) error {
	if _, err := tx.Exec(ctx, `
		INSERT INTO deletion_steps (operation_id, owner_id, step, target, expected_by)
		SELECT $1, $2, 'node', n.node_id, $4::timestamptz
		FROM (
			SELECT node_id FROM sandbox_placements WHERE sandbox_id = $3
			UNION
			SELECT n.id FROM nodes n, sandboxes s
			WHERE s.id = $3 AND NOT s.placements_complete AND n.forgotten_at IS NULL
		) AS n (node_id)
		ON CONFLICT DO NOTHING`,
		op.ID, op.OwnerID, op.TargetID, op.RequestedAt); err != nil {
		return fmtError("insert node deletion steps", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO deletion_steps (operation_id, owner_id, step, target, expected_by)
		VALUES ($1, $2, 'memory', '', $3)
		ON CONFLICT DO NOTHING`,
		op.ID, op.OwnerID, op.RequestedAt); err != nil {
		return fmtError("insert memory deletion step", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO deletion_steps (operation_id, owner_id, step, target, expected_by)
		SELECT $1, $2, k.step, '', $3::timestamptz + $4 * interval '1 microsecond'
		FROM (VALUES ('output'), ('records')) AS k (step)
		ON CONFLICT DO NOTHING`,
		op.ID, op.OwnerID, op.RequestedAt, quiet.Microseconds()); err != nil {
		return fmtError("insert deletion steps", err)
	}
	if err := insertSinkDeletionStepTx(ctx, tx, op, sinkRetention); err != nil {
		return err
	}
	return refreshDeletionExpectedTx(ctx, tx, op.ID)
}

// DeletionQuiet is how long after a sandbox's deletion fence (deleted_at) the
// proving listing of its output may start. The collector makes a PUT try only
// after a read that found the sandbox not deleted, bounded to 5 s, so a try
// begins at most 5 s after the fence and gives up 20 s (its PUT deadline)
// later; the rest of the collector's lease TTL (30 s) is the slack for a store
// that commits an upload after the client gave up. The lifecycle role uses it
// unless a test shortens it.
const DeletionQuiet = 50 * time.Second

// InsertDeletionStepTx adds a step to an operation inside the caller's
// transaction: the hook through which the garbage collector's steps join a
// deletion. A step that exists is left alone.
func InsertDeletionStepTx(ctx context.Context, tx pgx.Tx, op DeletionOperation, kind DeletionStepKind, target string, expectedBy time.Time) error {
	if _, err := tx.Exec(ctx, `
		INSERT INTO deletion_steps (operation_id, owner_id, step, target, expected_by)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT DO NOTHING`, op.ID, op.OwnerID, string(kind), target, expectedBy); err != nil {
		return fmtError("insert deletion step", err)
	}
	return refreshDeletionExpectedTx(ctx, tx, op.ID)
}

// refreshDeletionExpectedTx sets the operation's expected time to the latest
// of its steps'.
func refreshDeletionExpectedTx(ctx context.Context, tx pgx.Tx, opID string) error {
	if _, err := tx.Exec(ctx, `
		UPDATE deletion_operations SET
			expected_by = (SELECT max(GREATEST(expected_by, not_before)) FROM deletion_steps WHERE operation_id = $1),
			updated_at = now()
		WHERE id = $1`, opID); err != nil {
		return fmtError("deletion expected time", err)
	}
	return nil
}

// ClaimDeletionStep takes the oldest due step of one of kinds for holder until
// now + lease: a pending step whose next attempt and not_before have come and
// that no live lease holds. The operation is read as it is; it becomes
// processing when the first outcome is recorded. [ErrNotFound] means nothing
// is due.
func (s *Store) ClaimDeletionStep(ctx context.Context, holder string, lease time.Duration, kinds []DeletionStepKind) (ClaimedDeletionStep, error) {
	return s.claimDeletionStep(ctx, holder, lease, kinds, nil)
}

// ClaimDeletionStepByKey claims one named step under the same rules as
// [Store.ClaimDeletionStep], but whether or not it is due yet: the deletion
// job uses it to try the sandbox's own node at once. [ErrNotFound] means the
// step is done, held by a live lease or missing.
func (s *Store) ClaimDeletionStepByKey(ctx context.Context, holder string, lease time.Duration, key DeletionStepKey) (ClaimedDeletionStep, error) {
	return s.claimDeletionStep(ctx, holder, lease, nil, &key)
}

func (s *Store) claimDeletionStep(ctx context.Context, holder string, lease time.Duration, kinds []DeletionStepKind, key *DeletionStepKey) (ClaimedDeletionStep, error) {
	if holder == "" || lease <= 0 {
		return ClaimedDeletionStep{}, errors.New("db: claim deletion step: holder and lease are required")
	}
	names := make([]string, len(kinds))
	for i, k := range kinds {
		names[i] = string(k)
	}
	var keyOp, keyKind, keyTarget *string
	if key != nil {
		keyOp, keyKind, keyTarget = &key.OperationID, new(string(key.Kind)), &key.Target
	}
	var claimed ClaimedDeletionStep
	err := s.runTx(ctx, "claim deletion step", func(ctx context.Context, tx pgx.Tx) error {
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		token := uuid.NewV7()
		row := tx.QueryRow(ctx, `
			WITH due AS (
				SELECT operation_id, step, target FROM deletion_steps
				WHERE status = 'pending'
				  AND (lease_expires_at IS NULL OR lease_expires_at <= now())
				  AND (
				    ($5::text IS NULL
				      AND next_attempt_at <= now() AND (not_before IS NULL OR not_before <= now())
				      AND step = ANY ($4::text[]))
				    OR (operation_id = $5 AND step = $6 AND target = $7))
				ORDER BY next_attempt_at, operation_id, step, target
				LIMIT 1
				FOR UPDATE SKIP LOCKED)
			UPDATE deletion_steps d SET
				lease_owner = $1, lease_token = $2,
				lease_expires_at = now() + $3 * interval '1 microsecond', updated_at = now()
			FROM due
			WHERE d.operation_id = due.operation_id AND d.step = due.step AND d.target = due.target
			RETURNING `+prefixCols("d.", deletionStepCols)+`, d.lease_expires_at`,
			holder, token, lease.Microseconds(), names, keyOp, keyKind, keyTarget)
		var st DeletionStep
		var expires time.Time
		st, err := scanDeletionStepWith(row, &expires)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return fmtError("claim deletion step", err)
		}
		// Read without a lock: locks go operation first, then steps
		// (SettleDeletionStep), and this transaction already holds a step.
		// The operation becomes processing when the first outcome is
		// recorded.
		row = tx.QueryRow(ctx, `SELECT `+deletionCols+` FROM deletion_operations WHERE id = $1`, st.OperationID)
		op, err := scanDeletion(row)
		if err != nil {
			return fmtError("claim deletion step operation", err)
		}
		claimed = ClaimedDeletionStep{DeletionStep: st, Token: token, LeaseExpiresAt: expires, Operation: op}
		return nil
	})
	if err != nil {
		return ClaimedDeletionStep{}, err
	}
	return claimed, nil
}

func scanDeletionStepWith(row scanner, expires *time.Time) (DeletionStep, error) {
	var (
		st     DeletionStep
		status string
		wait   *string
	)
	err := row.Scan(&st.OperationID, &st.OwnerID, &st.Kind, &st.Target, &status, &wait, &st.Evidence,
		&st.Attempts, &st.NextAttemptAt, &st.NotBefore, &st.ExpectedBy, &st.CreatedAt, &st.UpdatedAt, &st.DoneAt,
		expires)
	st.Done = status == "done"
	if wait != nil {
		st.Wait = DeletionStepWait(*wait)
	}
	return st, err
}

// prefixCols puts prefix before every name of a comma-separated column list.
func prefixCols(prefix, cols string) string {
	out := make([]byte, 0, len(cols)+16*len(prefix))
	start := true
	for i := range len(cols) {
		c := cols[i]
		if start && c != ' ' && c != '\t' && c != '\n' {
			out = append(out, prefix...)
			start = false
		}
		out = append(out, c)
		if c == ',' {
			start = true
		}
	}
	return string(out)
}

// RenewDeletionStep extends the caller's lease to now + lease.
// [ErrStepLeaseLost] means the caller no longer holds the step.
func (s *Store) RenewDeletionStep(ctx context.Context, key DeletionStepKey, token uuid.UUID, lease time.Duration) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE deletion_steps SET lease_expires_at = now() + $5 * interval '1 microsecond', updated_at = now()
		WHERE operation_id = $1 AND step = $2 AND target = $3 AND lease_token = $4
		  AND status = 'pending' AND lease_expires_at > now()`,
		key.OperationID, string(key.Kind), key.Target, token, lease.Microseconds())
	if err != nil {
		return fmtError("renew deletion step", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrStepLeaseLost
	}
	return nil
}

// StepOutcome is what a runner reports for the step it holds.
type StepOutcome struct {
	// Evidence, when not nil, finishes the step: it is encoded as a JSON
	// object and must hold counts, times and kinds only. Its "at" member is
	// set to the database time the step is done (its done_at).
	Evidence any
	// Otherwise the step waits: Wait says why, Delay when it is due again
	// (from database time), NotBefore, when set, the earliest time its proof
	// may start.
	Wait      DeletionStepWait
	Delay     time.Duration
	NotBefore *time.Time
	// Release returns the sandbox's reservation in the same transaction,
	// once: the sandbox's own node proved its erase, is forgotten, or (a node
	// without EraseSandbox) deleted the VM.
	Release bool
}

// StepResult is the state after [Store.SettleDeletionStep].
type StepResult struct {
	Operation DeletionOperation
	// Released: this call returned the reservation (the caller releases the
	// restore pin next).
	Released bool
}

// SettleDeletionStep records the outcome of one attempt of a step the caller
// holds through token, in one transaction: the step is done with its evidence
// or waits again, the attempt is counted, the reservation is released when
// asked, and the operation's status, stage and expected time follow. The
// transaction that finishes the last open step completes the operation (and
// releases the reservation if nothing did yet). [ErrStepLeaseLost] means
// nothing was written.
func (s *Store) SettleDeletionStep(ctx context.Context, key DeletionStepKey, token uuid.UUID, out StepOutcome) (StepResult, error) {
	var evidence []byte
	if out.Evidence != nil {
		b, err := jsonMarshal(out.Evidence)
		if err != nil {
			return StepResult{}, err
		}
		if len(b) == 0 || b[0] != '{' {
			return StepResult{}, errors.New("db: deletion evidence must be a JSON object")
		}
		evidence = b
	} else if out.Wait == "" {
		return StepResult{}, errors.New("db: a deletion step that is not done needs a reason to wait")
	}
	var res StepResult
	err := s.runTx(ctx, "settle deletion step", func(ctx context.Context, tx pgx.Tx) error {
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		op, err := lockDeletionTx(ctx, tx, key.OperationID)
		if err != nil {
			return err
		}
		var tag interface{ RowsAffected() int64 }
		if evidence != nil {
			tag, err = tx.Exec(ctx, `
				UPDATE deletion_steps SET status = 'done', wait = NULL,
					evidence = $5::jsonb || jsonb_build_object('at', now()),
					attempts = attempts + 1, done_at = now(), updated_at = now(),
					lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL
				WHERE operation_id = $1 AND step = $2 AND target = $3 AND lease_token = $4
				  AND status = 'pending' AND lease_expires_at > now()`,
				key.OperationID, string(key.Kind), key.Target, token, evidence)
		} else {
			tag, err = tx.Exec(ctx, `
				UPDATE deletion_steps SET wait = $5, attempts = attempts + 1,
					next_attempt_at = now() + $6 * interval '1 microsecond',
					not_before = COALESCE($7, not_before), updated_at = now(),
					lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL
				WHERE operation_id = $1 AND step = $2 AND target = $3 AND lease_token = $4
				  AND status = 'pending' AND lease_expires_at > now()`,
				key.OperationID, string(key.Kind), key.Target, token, string(out.Wait),
				max(out.Delay, 0).Microseconds(), out.NotBefore)
		}
		if err != nil {
			return fmtError("settle deletion step", err)
		}
		if tag.RowsAffected() == 0 {
			return ErrStepLeaseLost
		}
		if evidence != nil {
			// A step done may be what another waits for: it is due now.
			if _, err := tx.Exec(ctx, `
				UPDATE deletion_steps SET next_attempt_at = now(), updated_at = now()
				WHERE operation_id = $1 AND status = 'pending' AND wait = 'dependency'
				  AND next_attempt_at > now()`, op.ID); err != nil {
				return fmtError("wake deletion steps", err)
			}
		}
		if _, err := tx.Exec(ctx, `
			UPDATE deletion_operations SET attempt_count = attempt_count + 1 WHERE id = $1`, op.ID); err != nil {
			return fmtError("count deletion attempt", err)
		}
		if out.Release {
			released, err := s.releaseDeletionTx(ctx, tx, op)
			if err != nil {
				return err
			}
			res.Released = released
		}
		if err := refreshDeletionExpectedTx(ctx, tx, op.ID); err != nil {
			return err
		}
		op, released, err := s.refreshDeletionStatusTx(ctx, tx, op.ID)
		if err != nil {
			return err
		}
		res.Operation, res.Released = op, res.Released || released
		return nil
	})
	if err != nil {
		return StepResult{}, err
	}
	return res, nil
}

// lockDeletionTx locks one operation row.
func lockDeletionTx(ctx context.Context, tx pgx.Tx, opID string) (DeletionOperation, error) {
	row := tx.QueryRow(ctx, `SELECT `+deletionCols+` FROM deletion_operations WHERE id = $1 FOR UPDATE`, opID)
	op, err := scanDeletion(row)
	if err != nil {
		return DeletionOperation{}, errNoRows("lock deletion operation", err)
	}
	return op, nil
}

// releaseDeletionTx returns a sandbox deletion's reservation once and records
// when. It reports whether this call released it.
// The sandbox row always exists (it stays as a tombstone); a missing one has
// nothing to return.
func (s *Store) releaseDeletionTx(ctx context.Context, tx pgx.Tx, op DeletionOperation) (bool, error) {
	if op.Kind != DeletionSandbox || op.ReleasedAt != nil {
		return false, nil
	}
	if err := s.releaseSandboxReservationTx(ctx, tx, op.OwnerID, op.TargetID); err != nil && !errors.Is(err, ErrNotFound) {
		return false, err
	}
	if _, err := tx.Exec(ctx, `
		UPDATE deletion_operations SET released_at = now(), updated_at = now() WHERE id = $1`, op.ID); err != nil {
		return false, fmtError("record deletion release", err)
	}
	return true, nil
}

// refreshDeletionStatusTx derives the operation's status and stage from its
// steps (operation row locked by the caller):
//
//   - no open step: completed, stage completed, the reservation released if
//     nothing released it yet;
//   - an open step waits because its last attempt failed, its node is away or
//     too old: stage retrying, and status blocked once the expected time has
//     passed;
//   - every open step waits for time: stage waiting_for_uploads;
//   - otherwise: removing.
//
// It reports whether it released the reservation.
func (s *Store) refreshDeletionStatusTx(ctx context.Context, tx pgx.Tx, opID string) (DeletionOperation, bool, error) {
	var open, troubled, timed int
	var late bool
	err := tx.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE d.status = 'pending'),
		       count(*) FILTER (WHERE d.status = 'pending' AND d.wait IN ('failed', 'offline', 'upgrade')),
		       count(*) FILTER (WHERE d.status = 'pending' AND (d.wait = 'time' OR d.not_before > now())),
		       COALESCE(bool_or(o.expected_by < now()), false)
		FROM deletion_steps d JOIN deletion_operations o ON o.id = d.operation_id
		WHERE d.operation_id = $1`, opID).Scan(&open, &troubled, &timed, &late)
	if err != nil {
		return DeletionOperation{}, false, fmtError("read deletion steps", err)
	}
	released := false
	if open == 0 {
		op, err := lockDeletionTx(ctx, tx, opID)
		if err != nil {
			return DeletionOperation{}, false, err
		}
		if released, err = s.releaseDeletionTx(ctx, tx, op); err != nil {
			return DeletionOperation{}, false, err
		}
		row := tx.QueryRow(ctx, `
			UPDATE deletion_operations SET status = 'completed', stage = 'completed',
				completed_at = COALESCE(completed_at, now()), updated_at = now()
			WHERE id = $1 RETURNING `+deletionCols, opID)
		op, err = scanDeletion(row)
		if err != nil {
			return DeletionOperation{}, false, fmtError("complete deletion", err)
		}
		return op, released, nil
	}
	status, stage := DeletionProcessing, StageRemoving
	switch {
	case troubled > 0:
		stage = StageRetrying
		if late {
			status = DeletionBlocked
		}
	case timed == open:
		stage = StageWaitingUploads
	}
	row := tx.QueryRow(ctx, `
		UPDATE deletion_operations SET status = $2, stage = $3, updated_at = now()
		WHERE id = $1 RETURNING `+deletionCols, opID, string(status), string(stage))
	op, err := scanDeletion(row)
	if err != nil {
		return DeletionOperation{}, false, fmtError("deletion status", err)
	}
	return op, released, nil
}

// DeletionSteps returns the steps of one owner's operation, in step order;
// the steps of one kind that target nodes in the order the sandbox first used
// those nodes (the placement's first_at, then the node id; a node without a
// placement last), so the order is the same on every read, also after a node
// is forgotten. An unknown or
// foreign operation answers [ErrNotFound]; an operation completed before
// steps existed has none.
func (s *Store) DeletionSteps(ctx context.Context, owner uuid.UUID, opID string) ([]DeletionStep, error) {
	if _, err := s.DeletionOperation(ctx, owner, opID); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `
		SELECT `+prefixCols("d.", deletionStepCols)+`
		FROM deletion_steps d
		JOIN deletion_operations o ON o.id = d.operation_id
		LEFT JOIN sandbox_placements p
		       ON d.target <> '' AND o.kind = 'sandbox' AND p.sandbox_id = o.target_id AND p.node_id = d.target
		WHERE d.operation_id = $1 AND d.owner_id = $2
		ORDER BY array_position(ARRAY['memory', 'node', 'output', 'records', 'sink', 'snapshots', 'caches'], d.step),
		         p.first_at NULLS LAST, d.target`,
		opID, owner)
	if err != nil {
		return nil, fmtError("list deletion steps", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (DeletionStep, error) { return scanDeletionStep(row) })
	if err != nil {
		return nil, fmtError("list deletion steps", err)
	}
	return out, nil
}

// DeletionStepOpen reports whether the step exists and is not done yet.
func (s *Store) DeletionStepOpen(ctx context.Context, key DeletionStepKey) (bool, error) {
	var open bool
	err := s.pool.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM deletion_steps
		               WHERE operation_id = $1 AND step = $2 AND target = $3 AND status = 'pending')`,
		key.OperationID, string(key.Kind), key.Target).Scan(&open)
	if err != nil {
		return false, fmtError("deletion step open", err)
	}
	return open, nil
}

// DeletionClock returns the deletion fence of a sandbox (its deleted_at) and
// the database's time now, read together. [ErrNotFound] when the sandbox is
// missing or not deleted.
func (s *Store) DeletionClock(ctx context.Context, owner uuid.UUID, sandboxID string) (fence, now time.Time, err error) {
	err = s.pool.QueryRow(ctx, `
		SELECT deleted_at, now() FROM sandboxes
		WHERE id = $1 AND owner_id = $2 AND deleted_at IS NOT NULL`, sandboxID, owner).Scan(&fence, &now)
	if err != nil {
		return time.Time{}, time.Time{}, errNoRows("deletion clock", err)
	}
	return fence, now, nil
}
