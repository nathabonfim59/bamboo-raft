package db

// Collector leases. One collector at a time follows a node's CollectOutput
// stream; the lease says which. All times are database time, so clock skew
// between servers cannot extend or shorten a lease. A lease row stays after it
// ends (ReleaseCollector only ends it), which is how the time of the last
// lease is known.

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"uuid"
)

// Errors reported by the collector leases.
var (
	// ErrLeaseHeld means another collector holds an unexpired lease on the
	// node.
	ErrLeaseHeld = errors.New("db: collector lease held")

	// ErrLeaseLost means the token no longer holds the lease: it expired
	// (even if nobody took it over) or another collector took it.
	ErrLeaseLost = errors.New("db: collector lease lost")
)

// CollectorLease is a granted lease on one node's output stream.
type CollectorLease struct {
	NodeID string
	Holder string
	// Token proves the lease on Renew and Release; it changes with every
	// acquisition.
	Token     uuid.UUID
	ExpiresAt time.Time
}

// ttlSeconds converts a lease length to the seconds the SQL adds to now().
func ttlSeconds(ttl time.Duration) (float64, error) {
	if ttl <= 0 {
		return 0, fmt.Errorf("db: collector lease ttl %v is not positive", ttl)
	}
	return ttl.Seconds(), nil
}

// AcquireCollector takes the lease on a node for holder for ttl. It succeeds
// when nobody holds an unexpired lease; otherwise [ErrLeaseHeld], also for the
// same holder (a holder that wants to keep its lease renews it). An unknown
// node answers [ErrNotFound]. The expiry is database time plus ttl.
func (s *Store) AcquireCollector(ctx context.Context, nodeID, holder string, ttl time.Duration) (CollectorLease, error) {
	secs, err := ttlSeconds(ttl)
	if err != nil {
		return CollectorLease{}, err
	}
	lease := CollectorLease{NodeID: nodeID, Holder: holder, Token: uuid.NewV7()}
	err = s.pool.QueryRow(ctx, `
		INSERT INTO node_collectors (node_id, holder, token, expires_at)
		VALUES ($1, $2, $3, now() + $4 * interval '1 second')
		ON CONFLICT (node_id) DO UPDATE
			SET holder = EXCLUDED.holder, token = EXCLUDED.token,
			    expires_at = EXCLUDED.expires_at
			WHERE node_collectors.expires_at <= now()
		RETURNING expires_at`, nodeID, holder, lease.Token, secs).Scan(&lease.ExpiresAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return CollectorLease{}, ErrLeaseHeld
	}
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == "23503" {
		return CollectorLease{}, ErrNotFound
	}
	if err != nil {
		return CollectorLease{}, fmtError("acquire collector lease", err)
	}
	return lease, nil
}

// RenewCollector extends the lease of token to now plus ttl and returns the
// new expiry. A lease that has expired is not renewed, even when nobody took
// it over: the collector has to acquire it again and learn from the answer
// whether it still may. [ErrLeaseLost] says it may not renew.
func (s *Store) RenewCollector(ctx context.Context, nodeID string, token uuid.UUID, ttl time.Duration) (time.Time, error) {
	secs, err := ttlSeconds(ttl)
	if err != nil {
		return time.Time{}, err
	}
	var expires time.Time
	err = s.pool.QueryRow(ctx, `
		UPDATE node_collectors
		SET expires_at = now() + $3 * interval '1 second'
		WHERE node_id = $1 AND token = $2 AND expires_at > now()
		RETURNING expires_at`, nodeID, token, secs).Scan(&expires)
	if errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, ErrLeaseLost
	}
	if err != nil {
		return time.Time{}, fmtError("renew collector lease", err)
	}
	return expires, nil
}

// ReleaseCollector ends the lease of token now, so another collector may take
// it at once. It is idempotent and silent when the token no longer holds the
// lease. The row stays, with the end time.
func (s *Store) ReleaseCollector(ctx context.Context, nodeID string, token uuid.UUID) error {
	if _, err := s.pool.Exec(ctx, `
		UPDATE node_collectors SET expires_at = least(expires_at, now())
		WHERE node_id = $1 AND token = $2`, nodeID, token); err != nil {
		return fmtError("release collector lease", err)
	}
	return nil
}

// CollectorGap is a node that should have a collector and has not for a while.
type CollectorGap struct {
	NodeID string
	// Since is when the node last had a live lease, or when its features
	// first said command_output if it never had one (the later of the two).
	Since time.Time
}

// CollectorGaps lists the nodes whose reported features contain
// command_output, that are connected now, and that have had no live lease for
// longer than olderThan, oldest gap first. A node that never had a lease
// counts from when its features gained command_output.
//
// "Connected now" is the placement rule of [Store.NodesWithCapacity]: the
// node's last_seen_at is within freshWithin (callers pass the scheduler's
// DefaultFreshWithin, so there is one constant). A node that is down has no
// collector and that is not this warning. The result is the data of the
// health warning; the call never changes anything.
func (s *Store) CollectorGaps(ctx context.Context, olderThan, freshWithin time.Duration) ([]CollectorGap, error) {
	secs := max(olderThan, 0).Seconds()
	cutoff := time.Now().Add(-freshWithin)
	rows, err := s.pool.Query(ctx, `
		SELECT n.id, greatest(c.expires_at, n.command_output_since) AS since
		FROM nodes n
		LEFT JOIN node_collectors c ON c.node_id = n.id
		WHERE 'command_output' = ANY (n.features)
		  AND n.last_seen_at >= $2
		  AND greatest(c.expires_at, n.command_output_since) < now() - $1 * interval '1 second'
		ORDER BY since, n.id`, secs, cutoff)
	if err != nil {
		return nil, fmtError("read collector gaps", err)
	}
	defer rows.Close()
	var out []CollectorGap
	for rows.Next() {
		var g CollectorGap
		if err := rows.Scan(&g.NodeID, &g.Since); err != nil {
			return nil, fmtError("scan collector gap", err)
		}
		out = append(out, g)
	}
	if err := rows.Err(); err != nil {
		return nil, fmtError("read collector gaps", err)
	}
	return out, nil
}
