package db

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// MemoryState is where a memory snapshot's row is in its life.
type MemoryState string

const (
	// MemoryPending: the suspend was accepted and the key made, the node has
	// not confirmed the file yet.
	MemoryPending MemoryState = "pending"
	// MemoryKept: the node holds the file; a resume may use it once.
	MemoryKept MemoryState = "kept"
	// MemoryResuming: a resume job has taken the snapshot and is starting the
	// VM from it.
	MemoryResuming MemoryState = "resuming"
)

// Reasons the sandbox's memory columns name for where a refusal happened.
const (
	MemoryDuringSuspend = "suspend"
	MemoryDuringResume  = "resume"
	MemoryDuringNode    = "node"
	MemoryDuringErase   = "erase"
)

// MemorySnapshot is a snapshot's row without its sealed key: the key never
// leaves [Store.OpenMemoryKey].
type MemorySnapshot struct {
	MemoryID             string
	OwnerID              uuid.UUID
	SandboxID            string
	NodeID               string
	NodeKeyID            string
	State                MemoryState
	SizeBytes            *int64
	CreatedAt            time.Time
	KeptAt               *time.Time
	ExpiresAt            time.Time
	EnvironmentID        *uuid.UUID
	EnvironmentVersionID *uuid.UUID
	GitAccess            bool
	StopOperationID      string
	// SuspendSentAt is when the stop job committed to sending this id and
	// key in a SuspendVM ([Store.MarkMemorySent]); nil when never. A key
	// seals one file: a retry after a send renews both
	// ([Store.RenewMemoryKey]) unless the node kept or stopped it.
	SuspendSentAt *time.Time
	// StoppedBy is the person who suspended the sandbox; nil when not recorded.
	StoppedBy *uuid.UUID
}

// MemoryInsert is what a suspend accepted by the server writes: the row is
// made with a fresh key and state [MemoryPending].
type MemoryInsert struct {
	Owner                uuid.UUID
	SandboxID            string
	NodeID               string
	NodeKeyID            string
	EnvironmentID        *uuid.UUID
	EnvironmentVersionID *uuid.UUID
	GitAccess            bool
	StopOperationID      string
	ExpiresAt            time.Time
	// CreatedAt, when set, is the row's created_at (a renewed key keeps its
	// suspend's); zero is the database's now().
	CreatedAt time.Time
	// StoppedBy is the person who suspends, nil when nobody is known.
	StoppedBy *uuid.UUID
}

// ErrMemoryKeyUnusable means a snapshot's sealed key does not open to a key
// (another install key, a row moved, a damaged value): no retry changes
// that, so the snapshot can't be used.
var ErrMemoryKeyUnusable = errors.New("db: memory key unusable")

// memoryKeySize is the size of a memory snapshot key (AES-256).
const memoryKeySize = 32

// memoryAAD builds the additional data binding a sealed memory key to its
// owner, sandbox and memory id: a key row copied to another snapshot does not
// open. It reuses the encoding of [aad] and adds the memory id.
func memoryAAD(owner uuid.UUID, sandboxID, memoryID string) []byte {
	base := aad(owner, sandboxID, "memory_key") // ends in the closing brace
	return fmt.Appendf(base[:len(base)-1], `,"memory":%q}`, memoryID)
}

// insertMemoryTx makes the row of a new memory snapshot in the caller's
// transaction, with a random key sealed under the install data key, and
// returns the memory id. The plain key is cleared before it returns and is
// never part of an error. A second snapshot for the same sandbox fails with
// [ErrConflict].
func (s *Store) insertMemoryTx(ctx context.Context, tx pgx.Tx, in MemoryInsert) (string, error) {
	if s.env.gcm == nil {
		return "", errStoreNotMigrated
	}
	memoryID := uuid.NewV7().String()
	key := make([]byte, memoryKeySize)
	defer clear(key)
	if _, err := rand.Read(key); err != nil {
		return "", errors.New("db: memory key generation failed")
	}
	sealed, err := s.env.seal(key, memoryAAD(in.Owner, in.SandboxID, memoryID))
	if err != nil {
		return "", fmt.Errorf("db: seal memory key %s: %w", memoryID, err)
	}
	var stopOp *string
	if in.StopOperationID != "" {
		stopOp = &in.StopOperationID
	}
	var createdAt *time.Time
	if !in.CreatedAt.IsZero() {
		createdAt = &in.CreatedAt
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO memory_snapshots (memory_id, owner_id, sandbox_id, node_id, key_sealed,
			node_key_id, state, expires_at, environment_id, environment_version_id,
			git_access, stop_operation_id, created_at, stopped_by)
		VALUES ($1, $2, $3, $4, $5, $6, 'pending', $7, $8, $9, $10, $11, COALESCE($12::timestamptz, now()), $13)`,
		memoryID, in.Owner, in.SandboxID, in.NodeID, sealed, in.NodeKeyID, in.ExpiresAt,
		in.EnvironmentID, in.EnvironmentVersionID, in.GitAccess, stopOp, createdAt, in.StoppedBy)
	if isUniqueViolation(err, "") {
		return "", ErrConflict
	}
	if err != nil {
		return "", fmtError("insert memory snapshot "+memoryID, err)
	}
	return memoryID, nil
}

// OpenMemoryKey returns the plain key of a snapshot, opened with the binding
// of its owner, sandbox and memory id. It is the only place a key leaves the
// store: the caller seals it to the node's key, then clears it, and never logs
// or formats it. A missing row is [ErrNotFound]; a row that does not open
// (wrong owner, sandbox, memory id or install key) is [ErrMemoryKeyUnusable],
// with nothing but the memory id added.
func (s *Store) OpenMemoryKey(ctx context.Context, owner uuid.UUID, sandboxID, memoryID string) ([]byte, error) {
	if s.env.gcm == nil {
		return nil, errStoreNotMigrated
	}
	var sealed []byte
	err := s.pool.QueryRow(ctx, `
		SELECT key_sealed FROM memory_snapshots
		WHERE memory_id = $1 AND owner_id = $2 AND sandbox_id = $3`,
		memoryID, owner, sandboxID).Scan(&sealed)
	if err != nil {
		return nil, errNoRows("open memory key", err)
	}
	key, err := s.env.open(sealed, memoryAAD(owner, sandboxID, memoryID))
	if err != nil {
		return nil, fmt.Errorf("%w: %s does not open", ErrMemoryKeyUnusable, memoryID)
	}
	if len(key) != memoryKeySize {
		clear(key)
		return nil, fmt.Errorf("%w: %s has the wrong size", ErrMemoryKeyUnusable, memoryID)
	}
	return key, nil
}

// memoryCols are the columns of a [MemorySnapshot]; key_sealed is not one.
const memoryCols = `memory_id, owner_id, sandbox_id, node_id, node_key_id, state, size_bytes,
	created_at, kept_at, expires_at, environment_id, environment_version_id, git_access,
	COALESCE(stop_operation_id, ''), suspend_sent_at, stopped_by`

func scanMemory(row scanner) (MemorySnapshot, error) {
	var m MemorySnapshot
	err := row.Scan(&m.MemoryID, &m.OwnerID, &m.SandboxID, &m.NodeID, &m.NodeKeyID, &m.State,
		&m.SizeBytes, &m.CreatedAt, &m.KeptAt, &m.ExpiresAt, &m.EnvironmentID,
		&m.EnvironmentVersionID, &m.GitAccess, &m.StopOperationID, &m.SuspendSentAt, &m.StoppedBy)
	return m, err
}

// MemoryOf returns the owner's memory snapshot of a sandbox, without its key;
// false when there is none.
func (s *Store) MemoryOf(ctx context.Context, owner uuid.UUID, sandboxID string) (MemorySnapshot, bool, error) {
	m, err := scanMemory(s.pool.QueryRow(ctx, `
		SELECT `+memoryCols+` FROM memory_snapshots WHERE owner_id = $1 AND sandbox_id = $2`,
		owner, sandboxID))
	if errors.Is(err, pgx.ErrNoRows) {
		return MemorySnapshot{}, false, nil
	}
	if err != nil {
		return MemorySnapshot{}, false, fmtError("memory of sandbox", err)
	}
	return m, true, nil
}

// MarkMemoryKept records that the node holds the snapshot's file: pending →
// kept, with its size. [ErrConflict] when the row is gone (erased meanwhile)
// or in another state.
func (s *Store) MarkMemoryKept(ctx context.Context, memoryID string, sizeBytes int64, keptAt time.Time) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE memory_snapshots SET state = 'kept', size_bytes = $2, kept_at = $3
		WHERE memory_id = $1 AND state = 'pending'`,
		memoryID, sizeBytes, keptAt)
	if err != nil {
		return fmtError("mark memory kept "+memoryID, err)
	}
	if tag.RowsAffected() == 0 {
		return ErrConflict
	}
	return nil
}

// recordMemoryOutcomeTx sets the sandbox's memory columns in the caller's
// transaction: restoredFrom ("memory" or "disk"; empty keeps the old value)
// and the refusal (refused is a short reason, during is one of the
// MemoryDuring values; an empty refused clears the refusal).
func recordMemoryOutcomeTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID, restoredFrom, refused, during string) error {
	return updateMemoryOutcomeTx(ctx, tx, owner, sandboxID, restoredFrom, refused, during, false)
}

// updateMemoryOutcomeTx is the one statement behind [recordMemoryOutcomeTx];
// keepRefusal leaves the refusal columns as they are (refused and during are
// then ignored), for a record that only says how a boot began.
func updateMemoryOutcomeTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID, restoredFrom, refused, during string, keepRefusal bool) error {
	_, err := tx.Exec(ctx, `
		UPDATE sandboxes SET
			memory_restored_from = COALESCE(NULLIF($3, ''), memory_restored_from),
			memory_restored_at = CASE WHEN $3 = '' THEN memory_restored_at ELSE now() END,
			memory_refused = CASE WHEN $6 THEN memory_refused ELSE NULLIF($4, '') END,
			memory_refused_during = CASE WHEN $6 THEN memory_refused_during
				WHEN $4 = '' THEN NULL ELSE NULLIF($5, '') END,
			memory_refused_at = CASE WHEN $6 THEN memory_refused_at
				WHEN $4 = '' THEN NULL ELSE now() END
		WHERE id = $2 AND owner_id = $1`,
		owner, sandboxID, restoredFrom, refused, during, keepRefusal)
	if err != nil {
		return fmtError("record memory outcome", err)
	}
	return nil
}

// MemorySelector says which snapshot rows an erase takes. Every set field
// narrows it; the constructors set one. An empty selector matches nothing
// (it is refused), so a forgotten field can never erase everything.
type MemorySelector struct {
	owner         *uuid.UUID
	creator       *uuid.UUID
	sandboxID     string
	environmentID *uuid.UUID
	gitOwner      *uuid.UUID
	nodeID        string
	memoryID      string
	expiredBefore *time.Time
	// otherKeyThan, with nodeID: rows made under a node key id other than
	// this one (empty: every row of the node).
	otherKeyThan *string
	keptOnly     bool
	stale        bool
}

// MemoryOfSandbox selects the snapshot of one sandbox.
func MemoryOfSandbox(owner uuid.UUID, sandboxID string) MemorySelector {
	return MemorySelector{owner: &owner, sandboxID: sandboxID}
}

// MemoryOfCreator selects every snapshot of the sandboxes a person made, in their
// own wallet and in the orgs they are a member of now ([zdrCovered]).
func MemoryOfCreator(person uuid.UUID) MemorySelector { return MemorySelector{creator: &person} }

// MemoryOfEnvironment selects the snapshots of sandboxes pinned to any version
// of an environment.
func MemoryOfEnvironment(environmentID uuid.UUID) MemorySelector {
	return MemorySelector{environmentID: &environmentID}
}

// MemoryOfOwnerWithGitAccess selects the snapshots that were made while a git
// credential of the account may have been in force: those in its wallet, and those
// of sandboxes in other wallets that are pinned to an environment of the account.
func MemoryOfOwnerWithGitAccess(owner uuid.UUID) MemorySelector {
	return MemorySelector{gitOwner: &owner}
}

// MemoryOfNode selects the snapshots kept on one node.
func MemoryOfNode(nodeID string) MemorySelector { return MemorySelector{nodeID: nodeID} }

// MemoryByID selects one snapshot by its memory id.
func MemoryByID(memoryID string) MemorySelector { return MemorySelector{memoryID: memoryID} }

// MemoryExpiredBefore selects the snapshots whose expiry is at or before t.
func MemoryExpiredBefore(t time.Time) MemorySelector { return MemorySelector{expiredBefore: &t} }

// MemoryOfNodeOtherKey selects the snapshots on a node that were made for a
// node key other than keyID: after the node reports keyID they can never be
// opened there. An empty keyID (the node reports no key) selects every
// snapshot of the node. An empty nodeID selects nothing.
func MemoryOfNodeOtherKey(nodeID, keyID string) MemorySelector {
	if nodeID == "" {
		return MemorySelector{}
	}
	return MemorySelector{nodeID: nodeID, otherKeyThan: &keyID}
}

// MemoryKeptByID selects one snapshot by its memory id while it is still
// kept: a row that a resume took meanwhile (resuming) is not selected.
func MemoryKeptByID(memoryID string) MemorySelector {
	if memoryID == "" {
		return MemorySelector{}
	}
	return MemorySelector{memoryID: memoryID, keptOnly: true}
}

// MemoryStale selects the rows nothing will finish any more: a pending row
// whose stop operation ended (completed or superseded, or failing with no
// stop job queued or running) without the node's confirmation, and a resuming
// row whose sandbox has no resume job queued or running.
func MemoryStale() MemorySelector { return MemorySelector{stale: true} }

// memoryStaleCond is the condition of [MemoryStale].
const memoryStaleCond = `(
	(state = 'pending' AND NOT EXISTS (
		SELECT 1 FROM stop_operations o
		WHERE o.id = memory_snapshots.stop_operation_id AND o.owner_id = memory_snapshots.owner_id
		  AND (o.status = 'pending' OR o.status = 'failing' AND EXISTS (
			SELECT 1 FROM jobs j
			WHERE j.owner_id = memory_snapshots.owner_id AND j.sandbox_id = memory_snapshots.sandbox_id
			  AND j.kind = 'sandbox.stop' AND j.state IN ('queued', 'running')))))
	OR (state = 'resuming' AND NOT EXISTS (
		SELECT 1 FROM jobs j
		WHERE j.owner_id = memory_snapshots.owner_id AND j.sandbox_id = memory_snapshots.sandbox_id
		  AND j.kind = 'sandbox.resume' AND j.state IN ('queued', 'running'))))`

// where builds the one WHERE clause every erase uses, with its arguments.
func (sel MemorySelector) where() (string, []any, error) {
	var (
		conds []string
		args  []any
	)
	add := func(cond string, v any) {
		args = append(args, v)
		conds = append(conds, strings.Replace(cond, "?", "$"+strconv.Itoa(len(args)), 1))
	}
	if sel.owner != nil {
		add("owner_id = ?", *sel.owner)
	}
	if sel.creator != nil {
		add("EXISTS (SELECT 1 FROM sandboxes s WHERE s.id = memory_snapshots.sandbox_id AND s.created_by = ? AND "+zdrCovered("s")+")", *sel.creator)
	}
	if sel.sandboxID != "" {
		add("sandbox_id = ?", sel.sandboxID)
	}
	if sel.environmentID != nil {
		add("environment_id = ?", *sel.environmentID)
	}
	if sel.gitOwner != nil {
		add("git_access AND ? IN (owner_id, (SELECT e.owner_id FROM environments e WHERE e.id = memory_snapshots.environment_id))", *sel.gitOwner)
	}
	if sel.nodeID != "" {
		add("node_id = ?", sel.nodeID)
	}
	if sel.memoryID != "" {
		add("memory_id = ?", sel.memoryID)
	}
	if sel.expiredBefore != nil {
		add("expires_at <= ?", *sel.expiredBefore)
	}
	if sel.otherKeyThan != nil && sel.nodeID != "" {
		add("node_key_id IS DISTINCT FROM NULLIF(?::text, '')", *sel.otherKeyThan)
	}
	if sel.keptOnly {
		conds = append(conds, "state = 'kept'")
	}
	if sel.stale {
		conds = append(conds, memoryStaleCond)
	}
	if len(conds) == 0 {
		return "", nil, errors.New("db: memory selector selects nothing")
	}
	return strings.Join(conds, " AND "), args, nil
}

// eraseMemoryTx is the one way a memory snapshot is erased. In the caller's
// transaction it deletes the selected rows first (the key goes, so the file on
// the node is unreadable from here on), then for each row queues a
// [JobMemoryDrop] for the node and records reason on the sandbox as a refusal
// "during erase". It returns the number of rows erased; nothing selected
// queues nothing. Callers pass a short reason from the contract's or the
// server's own list, never free text.
//
// Lock order: the sandbox row, then its memory row, then (in the caller)
// the node row, as a suspend or a resume takes them. So the sandboxes of the
// selected rows are locked first, in id order, and only rows of locked
// sandboxes are deleted: a bulk erase never waits for a sandbox while holding
// a memory row that sandbox's resume waits for. A caller that holds its
// sandbox's lock already takes it again at no cost. A row that a sandbox gets
// after the lock is left to the next erase.
func (s *Store) eraseMemoryTx(ctx context.Context, tx pgx.Tx, sel MemorySelector, reason string) (int, error) {
	where, args, err := sel.where()
	if err != nil {
		return 0, err
	}
	lockRows, err := tx.Query(ctx, `
		SELECT id FROM sandboxes
		WHERE id IN (SELECT sandbox_id FROM memory_snapshots WHERE `+where+`)
		ORDER BY id FOR UPDATE`, args...)
	if err != nil {
		return 0, fmtError("erase memory lock", err)
	}
	locked, err := pgx.CollectRows(lockRows, pgx.RowTo[string])
	if err != nil {
		return 0, fmtError("erase memory lock", err)
	}
	if len(locked) == 0 {
		return 0, nil
	}
	args = append(args, locked)
	rows, err := tx.Query(ctx, `
		DELETE FROM memory_snapshots WHERE `+where+` AND sandbox_id = ANY ($`+strconv.Itoa(len(args))+`::text[])
		RETURNING memory_id, owner_id, sandbox_id, node_id`, args...)
	if err != nil {
		return 0, fmtError("erase memory", err)
	}
	type erased struct {
		memoryID, sandboxID, nodeID string
		owner                       uuid.UUID
	}
	gone, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (erased, error) {
		var e erased
		err := row.Scan(&e.memoryID, &e.owner, &e.sandboxID, &e.nodeID)
		return e, err
	})
	if err != nil {
		return 0, fmtError("erase memory", err)
	}
	for _, e := range gone {
		if err := enqueueMemoryDropTx(ctx, tx, e.owner, e.sandboxID, e.nodeID, e.memoryID); err != nil {
			return 0, err
		}
		if err := recordMemoryOutcomeTx(ctx, tx, e.owner, e.sandboxID, "", reason, MemoryDuringErase); err != nil {
			return 0, err
		}
	}
	return len(gone), nil
}

// enqueueMemoryDropTx queues the [JobMemoryDrop] that asks nodeID to delete
// the file of memoryID, in the caller's transaction.
func enqueueMemoryDropTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID, nodeID, memoryID string) error {
	payload, err := marshalJobPayload(MemoryDropPayload{NodeID: nodeID, MemoryID: memoryID})
	if err != nil {
		return fmtError("erase memory payload", err)
	}
	_, err = enqueueJobTx(ctx, tx, JobInput{
		Kind: JobMemoryDrop, OwnerID: owner, SandboxID: &sandboxID, Payload: payload,
	})
	return err
}

// EnqueueMemoryDrop queues, in a transaction of its own, a [JobMemoryDrop]
// for a file whose row is gone already: a suspend whose node kept the file
// after the row was erased (the erase's own drop job ran before the file
// existed). It touches no row and no key.
func (s *Store) EnqueueMemoryDrop(ctx context.Context, owner uuid.UUID, sandboxID, nodeID, memoryID string) error {
	if owner == uuid.Nil() {
		return ErrNoOwner
	}
	if sandboxID == "" || nodeID == "" || memoryID == "" {
		return errors.New("db: memory drop needs a sandbox, a node and a memory id")
	}
	return s.runTx(ctx, "enqueue memory drop", func(ctx context.Context, tx pgx.Tx) error {
		return enqueueMemoryDropTx(ctx, tx, owner, sandboxID, nodeID, memoryID)
	})
}

// EraseMemory erases the selected snapshots in a transaction of its own; see
// [Store.eraseMemoryTx]. It returns how many rows were erased.
func (s *Store) EraseMemory(ctx context.Context, sel MemorySelector, reason string) (int, error) {
	var n int
	err := s.runTx(ctx, "erase memory", func(ctx context.Context, tx pgx.Tx) error {
		var err error
		n, err = s.eraseMemoryTx(ctx, tx, sel, reason)
		return err
	})
	if err != nil {
		return 0, err
	}
	return n, nil
}

// KeptMemoryOnNode lists the kept snapshots on a node, without their keys,
// for the reconcile against the node's VM list.
func (s *Store) KeptMemoryOnNode(ctx context.Context, nodeID string) ([]MemorySnapshot, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT `+memoryCols+` FROM memory_snapshots
		WHERE node_id = $1 AND state = 'kept' ORDER BY memory_id`, nodeID)
	if err != nil {
		return nil, fmtError("kept memory on node", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (MemorySnapshot, error) { return scanMemory(row) })
	if err != nil {
		return nil, fmtError("kept memory on node", err)
	}
	return out, nil
}
