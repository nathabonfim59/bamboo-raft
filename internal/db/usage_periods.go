package db

// Usage periods. The trigger sandboxes_usage (migration 00077) opens a row when
// a sandbox comes up and closes it when it goes down, in the statement that
// changes the state. This file reads the rows, caps the period of a sandbox
// whose node was lost and deletes the closed rows past their retention. It knows
// no price: callers turn seconds by machine type into what they report.

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
)

// UsageMeter is what usage periods measured inside a window.
type UsageMeter struct {
	// Seconds is the up time inside the window, by machine type.
	Seconds map[string]float64
	// Open counts the periods still running, inside the window or not.
	Open int
}

// usageMeterColumns are the columns [collectUsageMeters] reads after the key,
// for the periods p and the window $2 to $3.
const usageMeterColumns = `p.machine_type,
	sum(GREATEST(0, EXTRACT(EPOCH FROM LEAST(COALESCE(p.ended_at, $3::timestamptz), $3::timestamptz)
		- GREATEST(p.started_at, $2::timestamptz))))::float8,
	(count(*) FILTER (WHERE p.ended_at IS NULL))::integer`

// usageMeterWhere keeps the periods that reach the window from $2 on.
const usageMeterWhere = `(p.ended_at IS NULL OR p.ended_at > $2::timestamptz)`

// collectUsageMeters sums rows of (key, [usageMeterColumns]) into a meter a key.
func collectUsageMeters[K comparable](rows pgx.Rows) (map[K]UsageMeter, error) {
	out := map[K]UsageMeter{}
	var (
		key         K
		machineType string
		seconds     float64
		open        int
	)
	_, err := pgx.ForEachRow(rows, []any{&key, &machineType, &seconds, &open}, func() error {
		m := out[key]
		if m.Seconds == nil {
			m.Seconds = map[string]float64{}
		}
		m.Seconds[machineType] += seconds
		m.Open += open
		out[key] = m
		return nil
	})
	return out, err
}

// sandboxUsageQuery reads the meters of the sandboxes $4 of the wallet $1.
const sandboxUsageQuery = `
	SELECT p.sandbox_id, ` + usageMeterColumns + `
	FROM sandbox_usage_periods p
	WHERE p.owner_id = $1 AND p.sandbox_id = ANY ($4::text[]) AND ` + usageMeterWhere + `
	GROUP BY p.sandbox_id, p.machine_type`

// SandboxUsage returns the meters of owner's sandboxes sandboxIDs from since to
// until. A sandbox without a period there has no entry. A since older than the
// retention of periods reads less than was used: a window the caller chose goes
// through [Store.KeptSandboxUsage].
func (s *Store) SandboxUsage(ctx context.Context, owner uuid.UUID, sandboxIDs []string, since, until time.Time) (map[string]UsageMeter, error) {
	if owner == uuid.Nil() {
		return nil, ErrNoOwner
	}
	if len(sandboxIDs) == 0 {
		return map[string]UsageMeter{}, nil
	}
	rows, err := s.pool.Query(ctx, sandboxUsageQuery, owner, since, until, sandboxIDs)
	if err != nil {
		return nil, fmtError("read sandbox usage", err)
	}
	out, err := collectUsageMeters[string](rows)
	if err != nil {
		return nil, fmtError("read sandbox usage", err)
	}
	return out, nil
}

// KeptSandboxUsage is [Store.SandboxUsage] of one sandbox, for a window that may
// reach back past the retention of periods: since is raised to the moment from
// which the periods are complete, and to no later than until. It returns the
// since it measured from.
func (s *Store) KeptSandboxUsage(ctx context.Context, owner uuid.UUID, sandboxID string, since, until time.Time) (UsageMeter, time.Time, error) {
	if owner == uuid.Nil() {
		return UsageMeter{}, since, ErrNoOwner
	}
	var meters map[string]UsageMeter
	from, err := s.keptUsage(ctx, since, until, func(ctx context.Context, tx pgx.Tx, from time.Time) error {
		rows, err := tx.Query(ctx, sandboxUsageQuery, owner, from, until, []string{sandboxID})
		if err != nil {
			return fmtError("read sandbox usage", err)
		}
		if meters, err = collectUsageMeters[string](rows); err != nil {
			return fmtError("read sandbox usage", err)
		}
		return nil
	})
	if err != nil {
		return UsageMeter{}, since, err
	}
	return meters[sandboxID], from, nil
}

// keptUsage calls read with since raised to the stored cutoff of the retention
// of periods, and to no later than until, and returns that since. The cutoff and
// what read reads come from one snapshot, so a deletion committed in between
// changes neither.
func (s *Store) keptUsage(ctx context.Context, since, until time.Time, read func(ctx context.Context, tx pgx.Tx, since time.Time) error) (time.Time, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return since, fmt.Errorf("db: read kept usage: begin: %w", err)
	}
	defer tx.Rollback(context.WithoutCancel(ctx)) //nolint:errcheck // it only read
	var pruned time.Time
	switch err := tx.QueryRow(ctx, `SELECT pruned_before FROM usage_retention`).Scan(&pruned); {
	case errors.Is(err, pgx.ErrNoRows): // nothing was ever pruned
	case err != nil:
		return since, fmtError("read the usage cutoff", err)
	case pruned.After(since):
		since = pruned.UTC()
		if since.After(until) {
			since = until
		}
	}
	return since, read(ctx, tx, since)
}

// PruneUsagePeriods deletes the closed usage periods that ended before cutoff,
// in transactions of at most batch periods ([DefaultRetentionBatch] for 0),
// until none is left or ctx ends, and returns how many went. Each transaction
// also moves the stored cutoff to cutoff, never back, so no reader sees a
// deletion without it. A period still open is never deleted. The wait for a lock
// is bounded by [txLockTimeout].
//
// It is safe to run from several servers at once, but the logs role runs it
// under [OutputRetention] so that one does.
func (s *Store) PruneUsagePeriods(ctx context.Context, cutoff time.Time, batch int) (int64, error) {
	if batch <= 0 {
		batch = DefaultRetentionBatch
	}
	var total int64
	for {
		if err := ctx.Err(); err != nil {
			return total, err
		}
		var deleted int64
		err := s.runTx(ctx, "prune usage periods", func(ctx context.Context, tx pgx.Tx) error {
			if err := setLockTimeoutTx(ctx, tx); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `
				INSERT INTO usage_retention AS r (pruned_before) VALUES ($1)
				ON CONFLICT (one) DO UPDATE SET pruned_before = GREATEST(r.pruned_before, EXCLUDED.pruned_before)`,
				cutoff); err != nil {
				return fmtError("move the usage cutoff", err)
			}
			tag, err := tx.Exec(ctx, `
				DELETE FROM sandbox_usage_periods WHERE id IN (
					SELECT id FROM sandbox_usage_periods WHERE ended_at < $1
					LIMIT $2 FOR UPDATE SKIP LOCKED)`, cutoff, batch)
			if err != nil {
				return fmtError("delete expired usage periods", err)
			}
			deleted = tag.RowsAffected()
			return nil
		})
		if err != nil {
			return total, err
		}
		total += deleted
		if deleted < int64(batch) {
			return total, nil
		}
	}
}

// DeletedSandboxUsage returns one meter of all of owner's deleted sandboxes from
// since to until.
func (s *Store) DeletedSandboxUsage(ctx context.Context, owner uuid.UUID, since, until time.Time) (UsageMeter, error) {
	if owner == uuid.Nil() {
		return UsageMeter{}, ErrNoOwner
	}
	rows, err := s.pool.Query(ctx, `
		SELECT p.owner_id, `+usageMeterColumns+`
		FROM sandbox_usage_periods p
		WHERE p.owner_id = $1 AND `+usageMeterWhere+`
			AND NOT EXISTS (SELECT 1 FROM sandboxes s
				WHERE s.id = p.sandbox_id AND s.owner_id = p.owner_id AND s.deleted_at IS NULL)
		GROUP BY p.owner_id, p.machine_type`, owner, since, until)
	if err != nil {
		return UsageMeter{}, fmtError("read deleted sandbox usage", err)
	}
	out, err := collectUsageMeters[uuid.UUID](rows)
	if err != nil {
		return UsageMeter{}, fmtError("read deleted sandbox usage", err)
	}
	return out[owner], nil
}

// APIKeyMeters returns the meters of person's keys keyIDs from since to until:
// the sandboxes each key created, in every wallet. Only the time while the
// person was the sandbox's creator counts, because a sandbox reassigned to a
// teammate keeps the key that created it. A key without a period there has no
// entry.
func (s *Store) APIKeyMeters(ctx context.Context, person uuid.UUID, keyIDs []uuid.UUID, since, until time.Time) (map[uuid.UUID]UsageMeter, error) {
	if person == uuid.Nil() {
		return nil, ErrNoOwner
	}
	if len(keyIDs) == 0 {
		return map[uuid.UUID]UsageMeter{}, nil
	}
	rows, err := s.pool.Query(ctx, `
		SELECT p.api_key_id, `+usageMeterColumns+`
		FROM sandbox_usage_periods p
		JOIN api_keys k ON k.id = p.api_key_id AND k.account_id = p.created_by
		WHERE k.account_id = $1 AND p.api_key_id = ANY ($4::text[]::uuid[]) AND `+usageMeterWhere+`
		GROUP BY p.api_key_id, p.machine_type`, person, since, until, uuidTexts(keyIDs))
	if err != nil {
		return nil, fmtError("read api key usage periods", err)
	}
	out, err := collectUsageMeters[uuid.UUID](rows)
	if err != nil {
		return nil, fmtError("read api key usage periods", err)
	}
	return out, nil
}

// MemberUsage is the machine time of the sandboxes one person made in an org.
type MemberUsage struct {
	ID uuid.UUID
	// Name is the member's name. Of a former member nothing but ID is read.
	Name   string
	Former bool
	Meter  UsageMeter
}

// OrgUsage returns, from since to until, the meters of org's sandboxes by the
// person who was their creator while each ran, deleted sandboxes included.
// actor must be a member ([ErrNotOrgMember]). An owner or an admin gets every
// member, oldest first, then by id each person who left and has a period there;
// a plain member gets only their own entry. since is raised as
// [Store.KeptSandboxUsage] raises it, and the since measured from is returned.
func (s *Store) OrgUsage(ctx context.Context, actor, org uuid.UUID, since, until time.Time) ([]MemberUsage, time.Time, error) {
	members, err := s.OrgMembers(ctx, actor, org)
	if err != nil {
		return nil, since, err
	}
	self := slices.IndexFunc(members, func(m Member) bool { return m.ID == actor })
	if self < 0 {
		return nil, since, ErrNotOrgMember
	}
	everyone := members[self].Role.Manages()
	if !everyone {
		members = members[self : self+1]
	}
	var meters map[uuid.UUID]UsageMeter
	from, err := s.keptUsage(ctx, since, until, func(ctx context.Context, tx pgx.Tx, from time.Time) error {
		rows, err := tx.Query(ctx, `
			SELECT p.created_by, `+usageMeterColumns+`
			FROM sandbox_usage_periods p
			WHERE p.owner_id = $1 AND p.started_at < $3::timestamptz AND `+usageMeterWhere+`
				AND ($4::boolean OR p.created_by = $5)
			GROUP BY p.created_by, p.machine_type`, org, from, until, everyone, actor)
		if err != nil {
			return fmtError("read org usage", err)
		}
		if meters, err = collectUsageMeters[uuid.UUID](rows); err != nil {
			return fmtError("read org usage", err)
		}
		return nil
	})
	if err != nil {
		return nil, since, err
	}
	out := make([]MemberUsage, 0, len(members))
	for _, m := range members {
		out = append(out, MemberUsage{ID: m.ID, Name: m.Name, Meter: meters[m.ID]})
		delete(meters, m.ID)
	}
	for _, id := range slices.SortedFunc(maps.Keys(meters), uuid.UUID.Compare) {
		out = append(out, MemberUsage{ID: id, Former: true, Meter: meters[id]})
	}
	return out, from, nil
}

// capLostUsageTx ends the latest usage period of a sandbox when its lost node was
// last up, if it ended later: the outage is not billed. It runs after the state
// change that closed the period. last_up_at is the node's last connected
// observation; last_seen_at is reset to the epoch when a node goes stale.
func capLostUsageTx(ctx context.Context, tx pgx.Tx, sbx Sandbox, node string) error {
	if _, err := tx.Exec(ctx, `
		UPDATE sandbox_usage_periods p SET ended_at = GREATEST(p.started_at, n.last_up_at)
		FROM nodes n
		WHERE n.id = $3 AND p.ended_at > n.last_up_at
			AND p.id = (SELECT max(id) FROM sandbox_usage_periods WHERE owner_id = $1 AND sandbox_id = $2)`,
		sbx.OwnerID, sbx.ID, node); err != nil {
		return fmtError("cap usage of a lost sandbox", err)
	}
	return nil
}
