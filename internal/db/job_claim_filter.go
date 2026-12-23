package db

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// ClaimFilter narrows what [Store.ClaimJobFiltered] may take.
type ClaimFilter struct {
	// Only, when not empty, lists the only kinds that may be claimed. Among them
	// the job of the account with the fewest running ones goes first, so one
	// account's many jobs do not hold every claimer while another waits.
	Only []JobKind
	// Except lists kinds that are never claimed.
	Except []JobKind
	// PerOwnerMax, with Only, is how many of those kinds one account may have
	// running at once; zero is no limit. The check is not atomic across claimers:
	// the overshoot is at most the number of claimers.
	PerOwnerMax int
	// NotOf and NotOfKinds: a job of one of NotOfKinds whose account is in NotOf
	// is not claimed. It stays queued and uses up no attempt. The lifecycle role
	// uses it for the starts of an account that already has its share of starts
	// cloning in this process.
	NotOf      []uuid.UUID
	NotOfKinds []JobKind
}

// ClaimJobFiltered atomically takes the next runnable job that the filter allows,
// for worker with a fresh lease token; the runnable rules are those of
// [Store.ClaimJob], which is this with an empty filter. An empty queue answers
// [ErrNoJobs].
//
// The statement is put together from fixed pieces: one where-clause and one
// ordering per field of the filter, each adding its own arguments. A new field of
// the filter adds a piece here and nothing else. Without Only the ordering is
// plainly run_after, id, as the index on those columns wants.
func (s *Store) ClaimJobFiltered(ctx context.Context, worker string, lease time.Duration, f ClaimFilter) (Job, error) {
	if worker == "" {
		return Job{}, errors.New("db: claim requires a non-empty worker id")
	}
	if lease <= 0 {
		return Job{}, errors.New("db: claim requires a positive lease")
	}
	args := []any{worker, secondsOf(lease), uuid.NewV7()}
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	var where string
	order := "j.run_after, j.id"
	if len(f.Only) > 0 {
		only := arg(kindsToStrings(f.Only))
		where += " AND j.kind = ANY (" + only + "::text[])"
		running := `(SELECT count(*) FROM jobs r
			WHERE r.state = 'running' AND r.leased_until >= now() AND r.owner_id = j.owner_id
			  AND r.kind = ANY (` + only + `::text[]))`
		if f.PerOwnerMax > 0 {
			where += " AND " + running + " < " + arg(f.PerOwnerMax) + "::int"
		}
		order = running + ", " + order
	}
	if len(f.Except) > 0 {
		where += " AND NOT j.kind = ANY (" + arg(kindsToStrings(f.Except)) + "::text[])"
	}
	if len(f.NotOf) > 0 && len(f.NotOfKinds) > 0 {
		where += " AND NOT (j.kind = ANY (" + arg(kindsToStrings(f.NotOfKinds)) + "::text[])" +
			" AND j.owner_id = ANY (" + arg(uuidTexts(f.NotOf)) + "::text[]::uuid[]))"
	}
	row := s.pool.QueryRow(ctx, `
		UPDATE jobs SET
			state = 'running',
			attempts = attempts + 1,
			leased_by = $1,
			leased_until = now() + make_interval(secs => $2::float8),
			lease_token = $3,
			updated_at = now()
		WHERE id = (
			SELECT j.id FROM jobs j
			WHERE j.attempts < j.max_attempts
			  AND (
				(j.state = 'queued' AND j.run_after <= now())
				OR (j.state = 'running' AND j.leased_until < now())
			  )`+where+`
			ORDER BY `+order+`
			FOR UPDATE OF j SKIP LOCKED
			LIMIT 1
		)
		RETURNING `+jobCols, args...)
	j, err := scanJob(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return Job{}, ErrNoJobs
	}
	if err != nil {
		return Job{}, fmtError("claim job", err)
	}
	return j, nil
}
