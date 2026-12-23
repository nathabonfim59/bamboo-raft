package db

// Lazy restore: the hydration state. A restore admission sets
// hydration_pending and the restore source; the READY move clears it when
// the VM was hydrated at READY (an eager restore), and otherwise the lifecycle
// role's hydration watcher lists the pending rows, asks their nodes and
// records each disk that became fully local with [Store.MarkHydrated].

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// HydrationCandidate is one ready-ish sandbox whose restore is pending: the
// node it runs on and the restore it waits for.
type HydrationCandidate struct {
	Owner     uuid.UUID
	SandboxID string
	NodeID    string
	// LifecycleGeneration is the boot attempt the VM belongs to; a resume or
	// a move bumps it, so a stale observation cannot mark a newer restore.
	LifecycleGeneration int64
	// SourceGenerationID and ManifestKey name the restore source: the VM
	// must report this manifest as its from_manifest.
	SourceGenerationID uuid.UUID
	ManifestKey        string
}

// HydrationCandidates lists every sandbox in ready, idle or running whose
// restore is pending, with its restore source's manifest key, ordered by node
// and sandbox id. Rows without a restore source are not listed (admission
// always records one).
func (s *Store) HydrationCandidates(ctx context.Context) ([]HydrationCandidate, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT s.owner_id, s.id, s.node_id, s.lifecycle_generation, g.id, g.manifest_key
		FROM sandboxes s
		JOIN snapshots g ON g.id = s.restore_source_generation_id
		WHERE s.hydration_pending AND s.deleted_at IS NULL AND s.node_id IS NOT NULL
		  AND s.state IN ('ready', 'idle', 'running')
		ORDER BY s.node_id, s.id`)
	if err != nil {
		return nil, fmtError("hydration candidates", err)
	}
	defer rows.Close()
	var out []HydrationCandidate
	for rows.Next() {
		var c HydrationCandidate
		if err := rows.Scan(&c.Owner, &c.SandboxID, &c.NodeID, &c.LifecycleGeneration,
			&c.SourceGenerationID, &c.ManifestKey); err != nil {
			return nil, fmtError("hydration candidates scan", err)
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmtError("hydration candidates", err)
	}
	return out, nil
}

// MarkHydratedParams identifies the restore a node reported hydrated: the
// candidate the watcher observed and the VM's hydrated_at.
type MarkHydratedParams struct {
	Owner               uuid.UUID
	SandboxID           string
	NodeID              string
	LifecycleGeneration int64
	SourceGenerationID  uuid.UUID
	// HydratedAt is the VM's hydrated_at_unix_ms; it must be set.
	HydratedAt time.Time
}

// MarkHydrated records that a pending restore's disk is fully local, in one
// transaction: only while the sandbox is not deleted, still pending, on
// NodeID, at LifecycleGeneration and with SourceGenerationID as its restore
// source, it sets hydrated_at to HydratedAt, clears hydration_pending and
// writes an [EventSandboxHydrated] event. It does not bump version, so it
// never makes a concurrent stop or resume lose its optimistic lock. marked is
// false, with no error and no write, when the row no longer matches (already
// marked, moved, resumed again or deleted): it is idempotent.
func (s *Store) MarkHydrated(ctx context.Context, p MarkHydratedParams) (marked bool, err error) {
	if p.Owner == uuid.Nil() {
		return false, ErrNoOwner
	}
	if p.SandboxID == "" || p.NodeID == "" || p.SourceGenerationID == uuid.Nil() || p.HydratedAt.IsZero() {
		return false, errors.New("db: mark hydrated needs a sandbox, node, restore source and time")
	}
	err = s.runTx(ctx, "mark hydrated", func(ctx context.Context, tx pgx.Tx) error {
		sbx, err := scanSandbox(tx.QueryRow(ctx, `
			UPDATE sandboxes SET hydration_pending = false, hydrated_at = $6, updated_at = now()
			WHERE id = $1 AND owner_id = $2 AND deleted_at IS NULL AND hydration_pending
			  AND node_id = $3 AND lifecycle_generation = $4 AND restore_source_generation_id = $5
			RETURNING `+sandboxCols,
			p.SandboxID, p.Owner, p.NodeID, p.LifecycleGeneration, p.SourceGenerationID, p.HydratedAt))
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmtError("mark hydrated", err)
		}
		marked = true
		return insertEventTx(ctx, tx, sbx, EventInput{Type: EventSandboxHydrated})
	})
	if err != nil {
		return false, err
	}
	return marked, nil
}
