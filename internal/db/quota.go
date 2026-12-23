package db

// Account quotas. Every transaction that accepts a sandbox start (a create,
// resume or fork) or a new saved snapshot name first locks the owner's account
// row with [Store.lockQuotaTx], does its own work, and then asks whether the
// profile allows it. A refusal rolls the whole transaction back, so only
// accepted work is ever counted.

import (
	"context"
	"math"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/quota"
)

// startKind is what started a sandbox, as sandbox_starts.kind stores it.
type startKind string

// The kinds of sandbox start.
const (
	startCreate startKind = "create"
	startResume startKind = "resume"
	startFork   startKind = "fork"
)

// startRetention is how long a start is kept: the longest quota window.
const startRetention = 24 * time.Hour

// activeStates are the states of a sandbox that holds, or is about to hold, a
// running machine: what the active sandbox cap counts. A sandbox being stopped
// (archiving) is no longer counted.
var activeStates = []string{
	string(StateInit), string(StateProvisioning), string(StateProvisioned),
	string(StateCloning), string(StateReady), string(StateIdle), string(StateRunning),
}

// ActiveSandboxStates returns the states the active sandbox cap counts.
func ActiveSandboxStates() []string { return slices.Clone(activeStates) }

// SetQuotas installs the account quota profiles the store enforces. Without
// them every account is unlimited. Call it before the store serves requests.
func (s *Store) SetQuotas(profiles *quota.Profiles) { s.quotas.Store(profiles) }

// accountQuota is the profile that applies to one account inside a
// transaction.
type accountQuota struct {
	owner   uuid.UUID
	profile quota.Profile
}

// quotaProfile reads the profile of owner's account. lock is appended to the
// SELECT.
func (s *Store) quotaProfile(ctx context.Context, q rowQuerier, owner uuid.UUID, lock string) (quota.Profile, error) {
	profiles := s.quotas.Load()
	if profiles == nil {
		return quota.Profile{Name: quota.UnlimitedName, Unlimited: true}, nil
	}
	var name *string
	if err := q.QueryRow(ctx, `SELECT quota_profile FROM accounts WHERE id = $1`+lock, owner).Scan(&name); err != nil {
		return quota.Profile{}, errNoRows("read account quota profile", err)
	}
	profile, err := profiles.Resolve(name)
	if err != nil {
		return quota.Profile{}, fmtError("account quota", err)
	}
	return profile, nil
}

// lockQuotaTx resolves owner's profile and, when it limits anything, locks the
// account row for the rest of the transaction, so the admissions of one account
// run one at a time and each counts what the earlier ones committed. The lock
// is FOR NO KEY UPDATE: it conflicts with itself, but not with the key share
// lock that inserting any row referencing the account takes, so a transaction
// that holds a sandbox lock and then writes a job or an event cannot deadlock
// against an admission.
//
// Call it before locking any sandbox, snapshot or node row. An unlimited
// account takes no lock.
func (s *Store) lockQuotaTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID) (accountQuota, error) {
	profile, err := s.quotaProfile(ctx, tx, owner, "")
	if err != nil || profile.Unlimited {
		return accountQuota{owner: owner, profile: profile}, err
	}
	// Read again under the lock: the account may have changed profile.
	profile, err = s.quotaProfile(ctx, tx, owner, " FOR NO KEY UPDATE")
	return accountQuota{owner: owner, profile: profile}, err
}

// admitStartsTx decides whether the account may start the given sandboxes,
// which the transaction has already written, and records one start for each.
// It returns a *[quota.Refusal] when the profile does not allow them all.
func admitStartsTx(ctx context.Context, tx pgx.Tx, account accountQuota, kind startKind, sandboxes ...Sandbox) error {
	if account.profile.Unlimited {
		return nil
	}
	ids := make([]string, len(sandboxes))
	starts := make([]quota.Start, len(sandboxes))
	for i, sbx := range sandboxes {
		ids[i] = sbx.ID
		starts[i] = quota.Start{MachineType: sbx.MachineType, TTLSeconds: sbx.TTLSeconds}
		// A legacy caller gives an absolute deadline instead of a duration.
		if sbx.TTLSeconds == nil && sbx.ExpiresAt != nil {
			starts[i].TTLSeconds = new(int(math.Ceil(sbx.ExpiresAt.Sub(sbx.CreatedAt).Seconds())))
		}
	}
	// The sandboxes being started are left out of the active count: the
	// decision adds them itself.
	usage, err := quotaUsage(ctx, tx, account, ids)
	if err != nil {
		return err
	}
	if err := usage.Admit(starts); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		DELETE FROM sandbox_starts
		WHERE owner_id = $1 AND at <= clock_timestamp() - make_interval(secs => $2::float8)`,
		account.owner, startRetention.Seconds()); err != nil {
		return fmtError("prune sandbox starts", err)
	}
	// clock_timestamp, not now(): a transaction that waited for the account
	// lock must not date its start before the ones it waited for.
	if _, err := tx.Exec(ctx, `
		INSERT INTO sandbox_starts (owner_id, at, sandbox_id, kind)
		SELECT $1, clock_timestamp(), id, $3 FROM unnest($2::text[]) AS id`,
		account.owner, ids, string(kind)); err != nil {
		return fmtError("record sandbox starts", err)
	}
	return nil
}

// usageQuerier is satisfied by *pgxpool.Pool and pgx.Tx.
type usageQuerier interface {
	rowQuerier
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// quotaUsage counts what the account uses now, leaving the sandboxes in
// excluding out of the active count.
func quotaUsage(ctx context.Context, q usageQuerier, account accountQuota, excluding []string) (quota.Usage, error) {
	usage := quota.Usage{Profile: account.profile}
	if excluding == nil {
		excluding = []string{}
	}
	if err := q.QueryRow(ctx, `
		SELECT count(*) FROM sandboxes
		WHERE owner_id = $1 AND deleted_at IS NULL AND state = ANY($2::text[])
		  AND NOT id = ANY($3::text[])`,
		account.owner, activeStates, excluding).Scan(&usage.Active); err != nil {
		return quota.Usage{}, fmtError("count active sandboxes", err)
	}
	lookback := account.profile.Lookback()
	if lookback == 0 {
		return usage, nil
	}
	rows, err := q.Query(ctx, `
		SELECT EXTRACT(EPOCH FROM clock_timestamp() - at)::float8 FROM sandbox_starts
		WHERE owner_id = $1 AND at > clock_timestamp() - make_interval(secs => $2::float8)`,
		account.owner, lookback.Seconds())
	if err != nil {
		return quota.Usage{}, fmtError("read sandbox starts", err)
	}
	ages, err := pgx.CollectRows(rows, pgx.RowTo[float64])
	if err != nil {
		return quota.Usage{}, fmtError("read sandbox starts", err)
	}
	for _, seconds := range ages {
		usage.StartAges = append(usage.StartAges, time.Duration(seconds*float64(time.Second)))
	}
	return usage, nil
}

// QuotaUsage reports the profile of owner's account and what it uses of it
// now.
func (s *Store) QuotaUsage(ctx context.Context, owner uuid.UUID) (quota.Usage, error) {
	if owner == uuid.Nil() {
		return quota.Usage{}, ErrNoOwner
	}
	profile, err := s.quotaProfile(ctx, s.pool, owner, "")
	if err != nil {
		return quota.Usage{}, err
	}
	return quotaUsage(ctx, s.pool, accountQuota{owner: owner, profile: profile}, nil)
}

// admitSnapshotNameTx decides whether the account may save a snapshot under
// name. Replacing one of its saved names adds nothing; a new name counts
// against the cap together with every name that is saved or being saved. It
// returns a *[quota.Refusal] at the cap.
func admitSnapshotNameTx(ctx context.Context, tx pgx.Tx, account accountQuota, name string) error {
	if account.profile.Unlimited || account.profile.MaxSnapshots == nil {
		return nil
	}
	var others int
	var exists bool
	if err := tx.QueryRow(ctx, `
		SELECT count(DISTINCT name) FILTER (WHERE name <> $2),
		       COALESCE(bool_or(name = $2), false)
		FROM saved_snapshots
		WHERE owner_id = $1 AND deleted_at IS NULL AND retired_at IS NULL
		  AND status IN ($3, $4)`,
		account.owner, name, SnapshotSaving, SnapshotReady).Scan(&others, &exists); err != nil {
		return fmtError("count saved snapshots", err)
	}
	if exists {
		return nil
	}
	return account.profile.AdmitSnapshot(others)
}

// checkTTLQuota refuses an auto-stop the account's profile does not allow.
func (s *Store) checkTTLQuota(ctx context.Context, owner uuid.UUID, ttlSeconds *int) error {
	profile, err := s.quotaProfile(ctx, s.pool, owner, "")
	if err != nil {
		return err
	}
	return profile.CheckTTL(ttlSeconds)
}
