package db

// Sandbox health. A node probes each of its running VMs and the lifecycle
// role's health watcher records what it says with [Store.MarkDegraded] and
// [Store.MarkRecovered], each with its event.
//
// Health describes one boot, like a raw port publication. The trigger
// sandboxes_clear_health (migration 00021, function bbraft_clear_health, the
// companion of bbraft_clear_raw_ports) forgets it in the transaction that ends
// the boot: a move out of ready, idle and running, a new lifecycle generation,
// a move to another node or an accepted deletion. That records no event. A
// recover keeps the boot, so the sandbox stays degraded until its node reports
// it healthy again.

import (
	"context"
	"encoding/json/v2"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// The health events. The webhook fan-out reads their data.
const (
	// EventSandboxDegraded is recorded when a running sandbox becomes
	// degraded. Its data is {"state": "...", "reason": "..."}: the sandbox's
	// state at that moment, and a reason that is null when the node gave none.
	EventSandboxDegraded = "sandbox.degraded"
	// EventSandboxRecovered is recorded when a degraded sandbox is healthy
	// again. Its data is {"state": "..."}.
	EventSandboxRecovered = "sandbox.recovered"
)

// Degradation is why and since when a running sandbox is degraded: its machine
// is alive but the platform cannot fully reach its guest agent.
type Degradation struct {
	// Reason is empty when the node gave none.
	Reason string
	Since  time.Time
}

// HealthTarget is one running sandbox whose health the watcher follows.
type HealthTarget struct {
	Owner     uuid.UUID
	SandboxID string
	// LifecycleGeneration is the boot attempt the VM belongs to; a resume or
	// a move bumps it, so a stale observation cannot mark a newer boot.
	LifecycleGeneration int64
	Degraded            bool
}

// HealthTargets lists the sandboxes in ready, idle or running on nodeID,
// ordered by id.
func (s *Store) HealthTargets(ctx context.Context, nodeID string) ([]HealthTarget, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT owner_id, id, lifecycle_generation, health IS NOT NULL
		FROM sandboxes
		WHERE node_id = $1 AND deleted_at IS NULL AND state IN ('ready', 'idle', 'running')
		ORDER BY id`, nodeID)
	if err != nil {
		return nil, fmtError("health targets", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (HealthTarget, error) {
		var t HealthTarget
		err := row.Scan(&t.Owner, &t.SandboxID, &t.LifecycleGeneration, &t.Degraded)
		return t, err
	})
	if err != nil {
		return nil, fmtError("health targets", err)
	}
	return out, nil
}

// HealthFence names the boot a node's health report is about. A health write
// applies only while the sandbox is not deleted, is ready, idle or running, is
// on NodeID and is at LifecycleGeneration.
type HealthFence struct {
	Owner               uuid.UUID
	SandboxID           string
	NodeID              string
	LifecycleGeneration int64
}

func (f HealthFence) validate() error {
	if f.Owner == uuid.Nil() {
		return ErrNoOwner
	}
	if f.SandboxID == "" || f.NodeID == "" {
		return errors.New("db: a health write needs a sandbox and a node")
	}
	return nil
}

// MarkDegraded makes a healthy sandbox degraded and records an
// [EventSandboxDegraded] event, in one transaction. A zero since means now.
// marked is false, with no error and no write, when the sandbox is already
// degraded or no longer matches the fence. It does not bump version, so it
// never makes a concurrent stop or resume lose its optimistic lock.
func (s *Store) MarkDegraded(ctx context.Context, f HealthFence, reason string, since time.Time) (marked bool, err error) {
	if err := f.validate(); err != nil {
		return false, err
	}
	var storedReason *string
	if reason != "" {
		storedReason = &reason
	}
	var storedSince *time.Time
	if !since.IsZero() {
		storedSince = &since
	}
	err = s.runTx(ctx, "mark degraded", func(ctx context.Context, tx pgx.Tx) error {
		marked = false
		sbx, err := scanSandbox(tx.QueryRow(ctx, `
			UPDATE sandboxes SET health = 'degraded', health_reason = $5,
				degraded_since = COALESCE($6::timestamptz, now()), updated_at = now()
			WHERE id = $1 AND owner_id = $2 AND deleted_at IS NULL AND health IS NULL
			  AND node_id = $3 AND lifecycle_generation = $4 AND state IN ('ready', 'idle', 'running')
			RETURNING `+sandboxCols,
			f.SandboxID, f.Owner, f.NodeID, f.LifecycleGeneration, storedReason, storedSince))
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmtError("mark degraded", err)
		}
		marked = true
		data, err := json.Marshal(struct {
			State  SandboxState `json:"state"`
			Reason *string      `json:"reason"`
		}{sbx.State, storedReason})
		if err != nil {
			return fmtError("mark degraded event", err)
		}
		return insertEventTx(ctx, tx, sbx, EventInput{Type: EventSandboxDegraded, Data: string(data)})
	})
	if err != nil {
		return false, err
	}
	return marked, nil
}

// MarkRecovered makes a degraded sandbox healthy and records an
// [EventSandboxRecovered] event, in one transaction. marked is false, with no
// error and no write, when the sandbox is not degraded or no longer matches
// the fence. It does not bump version.
func (s *Store) MarkRecovered(ctx context.Context, f HealthFence) (marked bool, err error) {
	if err := f.validate(); err != nil {
		return false, err
	}
	err = s.runTx(ctx, "mark recovered", func(ctx context.Context, tx pgx.Tx) error {
		marked = false
		sbx, err := scanSandbox(tx.QueryRow(ctx, `
			UPDATE sandboxes SET health = NULL, health_reason = NULL, degraded_since = NULL, updated_at = now()
			WHERE id = $1 AND owner_id = $2 AND deleted_at IS NULL AND health IS NOT NULL
			  AND node_id = $3 AND lifecycle_generation = $4 AND state IN ('ready', 'idle', 'running')
			RETURNING `+sandboxCols,
			f.SandboxID, f.Owner, f.NodeID, f.LifecycleGeneration))
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmtError("mark recovered", err)
		}
		marked = true
		data, err := json.Marshal(struct {
			State SandboxState `json:"state"`
		}{sbx.State})
		if err != nil {
			return fmtError("mark recovered event", err)
		}
		return insertEventTx(ctx, tx, sbx, EventInput{Type: EventSandboxRecovered, Data: string(data)})
	})
	if err != nil {
		return false, err
	}
	return marked, nil
}
