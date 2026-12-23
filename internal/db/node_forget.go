package db

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

// ErrNodeForgotten means the node was declared destroyed: its link is
// refused for good.
var ErrNodeForgotten = errors.New("db: node forgotten")

// ErrNodeLinked means the node may still be connected, so it can't be
// forgotten: its link opened or its inventory was seen recently.
var ErrNodeLinked = errors.New("db: node still linked")

// LinkNode records that nodeID is opening its link and refuses a forgotten
// node with [ErrNodeForgotten]. A node never registered passes (its first
// inventory creates the row). The node steps of deletions that wait for the
// node become due. The row lock orders it against [Store.ForgetNode]:
// either the link is recorded first and the forget is refused, or the forget
// is first and the link is refused.
func (s *Store) LinkNode(ctx context.Context, nodeID string) error {
	return s.runTx(ctx, "link node", func(ctx context.Context, tx pgx.Tx) error {
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		var forgotten *time.Time
		err := tx.QueryRow(ctx, `SELECT forgotten_at FROM nodes WHERE id = $1 FOR UPDATE`, nodeID).Scan(&forgotten)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmtError("link node", err)
		}
		if forgotten != nil {
			return ErrNodeForgotten
		}
		if _, err := tx.Exec(ctx, `UPDATE nodes SET linked_at = now() WHERE id = $1`, nodeID); err != nil {
			return fmtError("link node", err)
		}
		// The node is back: the deletion steps that wait for it are due now.
		if _, err := tx.Exec(ctx, `
			UPDATE deletion_steps SET next_attempt_at = now(), updated_at = now()
			WHERE step = 'node' AND target = $1 AND status = 'pending' AND next_attempt_at > now()`, nodeID); err != nil {
			return fmtError("link node", err)
		}
		return nil
	})
}

// ForgetNode declares nodeID destroyed and returns when, in database time. It
// is refused with [ErrNodeLinked] while the node may be connected: it opened
// its link or its inventory saw it connected within freshWithin, or it was up
// within lostAfter (the node-loss grace; zero leaves only freshWithin).
// Forgetting a forgotten node returns the first time. [ErrNotFound] for a node
// never registered.
//
// From then on the node's link is refused ([Store.LinkNode]) and every node
// step of a deletion that waits for it ends with evidence of kind forgotten.
func (s *Store) ForgetNode(ctx context.Context, nodeID string, freshWithin, lostAfter time.Duration) (time.Time, error) {
	var at time.Time
	err := s.runTx(ctx, "forget node", func(ctx context.Context, tx pgx.Tx) error {
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		// The memory snapshots on it go with it. Erased before the node's
		// row is locked (lock order: sandbox, memory row, node); a refused
		// forget rolls the erase back.
		if _, err := s.eraseMemoryTx(ctx, tx, MemoryOfNode(nodeID), MemoryRefusedNodeGone); err != nil {
			return err
		}
		var (
			forgotten *time.Time
			recent    bool
		)
		err := tx.QueryRow(ctx, `
			SELECT forgotten_at,
				last_seen_at > now() - $2 * interval '1 microsecond'
				OR COALESCE(linked_at > now() - $2 * interval '1 microsecond', false)
				OR last_up_at > now() - $3 * interval '1 microsecond'
			FROM nodes WHERE id = $1 FOR UPDATE`,
			nodeID, freshWithin.Microseconds(), max(lostAfter, freshWithin).Microseconds()).Scan(&forgotten, &recent)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return fmtError("forget node", err)
		}
		if forgotten != nil {
			at = *forgotten
			return nil
		}
		if recent {
			return ErrNodeLinked
		}
		if err := tx.QueryRow(ctx, `
			UPDATE nodes SET forgotten_at = now(), updated_at = now() WHERE id = $1
			RETURNING forgotten_at`, nodeID).Scan(&at); err != nil {
			return err
		}
		// Its warm pool VMs went with it: their rows and reservations go too.
		_, err = dropNodePoolVMsTx(ctx, tx, nodeID)
		return err
	})
	if err != nil {
		return time.Time{}, err
	}
	return at, nil
}
