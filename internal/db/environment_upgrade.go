package db

// Moving sandboxes to a newer version of their environment: POST
// /environments/{id}/upgrade and the push of POST /secrets.
//
// # The pin tells the truth
//
// A sandbox's pin (environment_version_id, shown as environmentVersion) names the
// version in force in a running sandbox. For a running one it moves only in the
// statement of [Store.RecordEnvironment] that records the node's confirmation
// ([EnvironmentRecord].PinTo). Before the call, [Store.BeginUpgrade] commits a new
// revision and the mark env_applying_version_id: a call may have put that
// version in force although the pin names another. Without the mark a lost answer
// would leave the VM and the row at the same revision and nothing would look at
// them. Any later record clears it, so does every new boot.
//
// A stopped sandbox (archived) has nothing in force: its pin moves in one
// statement, after the merged limits were checked, and the next resume applies
// the new version and scrubs by the disk record.
//
// # Time
//
// Every time that decides something is the database's (clock_timestamp), never a
// worker's or the API process's: a job may not begin an upgrade after NotAfter,
// and may not record one after the end of its budget, so a request that answered
// with a count is not contradicted by a worker that was frozen.
//
// # One job per sandbox, target and boot
//
// A request that finds a queued or running job for a sandbox it would queue joins
// it ([Store.AcceptEnvironmentUpgrade]): the job's waiters grow by one and its
// NotAfterMs becomes the later of the two. Each request releases its own share at
// its start deadline ([Store.WithdrawUpgradeJobs]); only the last release cancels
// a job nobody has begun. A request that dies never releases, and the job ends at
// its NotAfterMs as before. An account has at most [MaxLiveEnvironmentJobs] live
// jobs. Migration 00031 holds the index and the column.
//
// # What may be stored
//
// Job payloads hold ids, a version id and a time. Events hold a fixed reason and a
// version number. No variable, path or content.

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// EventEnvironmentUpgradeFailed is recorded for a sandbox that an upgrade or a push
// did not move. Its data is {"reason": one of the Upgrade reasons, "version": n}.
const EventEnvironmentUpgradeFailed = "sandbox.environment_upgrade_failed"

// The fixed reasons of EventEnvironmentUpgradeFailed. They are the only text
// about it.
const (
	// UpgradeReasonTooLarge: the version and the sandbox's own env are over the
	// limits together.
	UpgradeReasonTooLarge = "environment_too_large"
	// UpgradeReasonUnsupported: the node cannot apply environments.
	UpgradeReasonUnsupported = "environment_unsupported"
	// UpgradeReasonFailed: the node refused the set; the old one is back.
	UpgradeReasonFailed = "environment_failed"
	// UpgradeReasonScrubFailed: the node could not scrub; the old one is back.
	UpgradeReasonScrubFailed = "scrub_failed"
	// UpgradeReasonUnavailable: the node, the guest or the sandbox's lock did not
	// answer in time.
	UpgradeReasonUnavailable = "unavailable"
	// UpgradeReasonBusy: the sandbox is starting or stopping.
	UpgradeReasonBusy = "busy"
)

var (
	// ErrUpgradeStale means there is nothing to move: the sandbox has no pin, or
	// the target is not newer than the pin or of another environment.
	ErrUpgradeStale = errors.New("db: the sandbox is not older than the target")
	// ErrUpgradeExpired means the upgrade's time ran out: it may not begin, or may
	// not be recorded.
	ErrUpgradeExpired = errors.New("db: the upgrade's time ran out")
	// ErrUnknownAgent means a selected sandbox id is not a live sandbox of the
	// account. Another account's id and an unknown one are the same.
	ErrUnknownAgent = errors.New("db: unknown sandbox in the selection")
)

// UpgradeTarget is the version one running sandbox is moved to.
type UpgradeTarget struct {
	Version uuid.UUID
	// NotAfter is the database time from which the upgrade may not begin. Zero: no
	// limit.
	NotAfter time.Time
	// Budget is how long after its begin the outcome may still be recorded.
	Budget time.Duration
}

// BeginUpgrade is [Store.BeginEnvironment] for the target version: the plan, the
// disk record and the scrub are the target's, the row's mark names it, and the
// pin stays. The merged limits are checked before anything is written: a
// *[environments.ValidationError] changes nothing. [ErrUpgradeStale] means there
// is nothing to move, [ErrUpgradeExpired] that NotAfter passed.
func (s *Store) BeginUpgrade(ctx context.Context, claim JobClaim, owner uuid.UUID, sandboxID string, generation int64, up UpgradeTarget) (EnvironmentPlan, error) {
	if err := s.CheckUpgradeFits(ctx, owner, sandboxID, up.Version); err != nil {
		return EnvironmentPlan{}, err
	}
	return s.beginEnvironment(ctx, claim, owner, sandboxID, generation, &up)
}

// upgradeAllowedTx checks, under the row's lock, that the sandbox may be moved to
// the target now.
func upgradeAllowedTx(ctx context.Context, tx pgx.Tx, sbx Sandbox, up UpgradeTarget) error {
	if sbx.NoEnv || sbx.EnvironmentVersionID == nil {
		return ErrUpgradeStale
	}
	if !up.NotAfter.IsZero() {
		var live bool
		if err := tx.QueryRow(ctx, `SELECT clock_timestamp() < $1`, up.NotAfter).Scan(&live); err != nil {
			return fmtError("check upgrade time", err)
		}
		if !live {
			return ErrUpgradeExpired
		}
	}
	var newer bool
	err := tx.QueryRow(ctx, `
		SELECT t.number > p.number FROM environment_versions p, environment_versions t
		WHERE p.id = $1 AND t.id = $2 AND p.owner_id = $3 AND t.owner_id = $3
		  AND t.environment_id = p.environment_id`,
		*sbx.EnvironmentVersionID, up.Version, sbx.OwnerID).Scan(&newer)
	if errors.Is(err, pgx.ErrNoRows) || err == nil && !newer {
		return ErrUpgradeStale
	}
	if err != nil {
		return fmtError("compare versions", err)
	}
	return nil
}

// movePinTx moves the locked sandbox's pin to the version of an upgrade's record.
func movePinTx(ctx context.Context, tx pgx.Tx, sbx Sandbox, r EnvironmentRecord) error {
	if !readyishState(sbx.State) || sbx.EnvApplyingVersionID == nil || *sbx.EnvApplyingVersionID != *r.PinTo {
		return ErrConflict
	}
	var live bool
	if err := tx.QueryRow(ctx, `SELECT clock_timestamp() < $1`, r.EndsAt).Scan(&live); err != nil {
		return fmtError("check upgrade time", err)
	}
	if !live {
		return ErrUpgradeExpired
	}
	tag, err := tx.Exec(ctx, `
		UPDATE sandboxes s SET environment_version_id = $2
		WHERE s.id = $1 AND EXISTS (
			SELECT 1 FROM environment_versions p, environment_versions t
			WHERE p.id = s.environment_version_id AND t.id = $2 AND t.owner_id = s.owner_id
			  AND t.environment_id = p.environment_id AND t.number > p.number)`,
		sbx.ID, *r.PinTo)
	if err != nil {
		return fmtError("move pin", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrConflict
	}
	return nil
}

// CheckUpgradeFits reports, as a *[environments.ValidationError], whether the
// target version's variables and the sandbox's own env are over the limits of the
// node contract together. It reads and decrypts, so call it outside a
// transaction.
func (s *Store) CheckUpgradeFits(ctx context.Context, owner uuid.UUID, sandboxID string, version uuid.UUID) error {
	vars, err := s.versionVariables(ctx, owner, version)
	if err != nil || len(vars) == 0 {
		return err
	}
	var sealed []byte
	err = s.pool.QueryRow(ctx, `SELECT env_sealed FROM sandboxes WHERE id = $1 AND owner_id = $2 AND deleted_at IS NULL`,
		sandboxID, owner).Scan(&sealed)
	if err != nil {
		return errNoRows("read sandbox env", err)
	}
	own, err := s.sealedSandboxEnv(sealed, owner, sandboxID)
	if err != nil {
		return err
	}
	_, err = environments.MergeVariables(vars, own)
	return err
}

// versionVariables returns the variables a version passes: none when it has no
// variables, without opening anything.
func (s *Store) versionVariables(ctx context.Context, owner, version uuid.UUID) (map[string]string, error) {
	v, cfg, err := s.EnvironmentVersionConfig(ctx, owner, version)
	if err != nil {
		return nil, err
	}
	if v.EnvBytes == 0 {
		return nil, nil
	}
	return cfg.Variables()
}

// UpgradeRequest says which sandboxes of the account move to which version.
type UpgradeRequest struct {
	Owner       uuid.UUID
	Environment uuid.UUID
	// Version is the version to move to; the zero id means the environment's
	// latest, read in the accept transaction.
	Version uuid.UUID
	// AgentIDs restricts the selection when AgentIDsGiven; an empty list then
	// selects nothing.
	AgentIDs      []string
	AgentIDsGiven bool
	// LiveOnly selects running sandboxes only: the push of a saved configuration
	// leaves the stopped ones on their version.
	LiveOnly bool
	// StartWithin is how long a job may wait before it begins; after it the job is
	// a repair, not an upgrade.
	StartWithin time.Duration
	// MaxAttempts of the jobs; at most three are useful.
	MaxAttempts int
}

// UpgradeAccepted is what an accepted upgrade did at once and what is left to
// the jobs.
type UpgradeAccepted struct {
	Target EnvironmentVersion
	// Selected are the ids of every sandbox the request chose, whatever became of
	// it.
	Selected []string
	// JobIDs are the jobs of the running ones, in no order.
	JobIDs []uuid.UUID
	// Moved is how many stopped sandboxes moved; Failed how many were left (not
	// running, or over the limits with their own env).
	Moved, Failed int
	// NotAfter is the database time at which the jobs stop beginning.
	NotAfter time.Time
}

// MaxLiveEnvironmentJobs is how many queued and running sandbox.environment jobs
// one account may have. A request that would queue more leaves the sandboxes it
// has no room for as failed with [UpgradeReasonUnavailable] (and their event):
// the queue of an account never grows without bound, whatever its requests do.
const MaxLiveEnvironmentJobs = 2000

// stateLists for the selection.
var (
	upgradeLiveStates = []SandboxState{StateReady, StateIdle, StateRunning}
	upgradeBusyStates = []SandboxState{StateInit, StateProvisioning, StateProvisioned, StateCloning, StateArchiving}
)

// upgradeScope is the account's own sandboxes of one environment that are not
// noEnv, with the version each is pinned to (p). It takes $1 (owner) and $2
// (environment). upgradeSelect narrows it to what a request moves, the count of a
// push reads all of it: one text for "whose sandboxes".
const upgradeScope = `
	FROM sandboxes s
	JOIN environment_versions p ON p.id = s.environment_version_id AND p.owner_id = s.owner_id
	WHERE s.owner_id = $1 AND s.deleted_at IS NULL AND NOT s.no_env
	  AND p.environment_id = $2`

const upgradeSelect = upgradeScope + `
	  AND p.number < $3
	  AND ($4::text[] IS NULL OR s.id = ANY ($4::text[]))`

// AcceptEnvironmentUpgrade moves the stopped sandboxes of the selection and
// queues one sandbox.environment job for each running one, in one transaction.
// The selection is the account's own sandboxes, not noEnv, pinned to an older
// version of the environment; others are never touched. A selected id that is not
// a live sandbox of the account is [ErrUnknownAgent] and nothing is written; an
// environment that is not the account's, or is deleted, is [ErrNotFound]. A lock
// wait that runs out is a [IsLockTimeout] error and nothing is written.
func (s *Store) AcceptEnvironmentUpgrade(ctx context.Context, req UpgradeRequest) (UpgradeAccepted, error) {
	if req.Owner == uuid.Nil() {
		return UpgradeAccepted{}, ErrNoOwner
	}
	env, err := s.Environment(ctx, req.Owner, req.Environment)
	if err != nil {
		return UpgradeAccepted{}, err
	}
	target, err := s.targetVersion(ctx, req, env)
	if err != nil {
		return UpgradeAccepted{}, err
	}
	out := UpgradeAccepted{Target: target}
	var ids []string
	if req.AgentIDsGiven {
		if ids, err = s.checkAgents(ctx, req.Owner, req.AgentIDs); err != nil {
			return UpgradeAccepted{}, err
		}
		if len(ids) == 0 {
			return out, nil
		}
	}
	var vars map[string]string
	if !req.LiveOnly {
		if vars, err = s.versionVariables(ctx, req.Owner, target.ID); err != nil {
			return UpgradeAccepted{}, err
		}
	}
	err = s.runTx(ctx, "accept environment upgrade", func(ctx context.Context, tx pgx.Tx) error {
		out = UpgradeAccepted{Target: target}
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		// One read of the selection, so that no sandbox falls between two reads
		// that see it in different states.
		candidates, err := selectUpgradeTx(ctx, tx, req.Owner, env.ID, target, ids)
		if err != nil {
			return err
		}
		var failed []upgradeFailure
		if !req.LiveOnly {
			var archived []string
			for _, c := range candidates {
				if c.state == StateArchived {
					archived = append(archived, c.id)
				}
			}
			moved, over, gone, err := s.moveStoppedTx(ctx, tx, req.Owner, target, vars, archived)
			if err != nil {
				return err
			}
			out.Moved = len(moved)
			out.Selected = append(out.Selected, moved...)
			for _, id := range over {
				failed = append(failed, upgradeFailure{id, UpgradeReasonTooLarge})
			}
			for _, id := range gone {
				failed = append(failed, upgradeFailure{id, UpgradeReasonBusy}) // not stopped any more
			}
		}
		if err := queueLiveTx(ctx, tx, req, target, candidates, &out, &failed); err != nil {
			return err
		}
		out.Failed = len(failed)
		for _, f := range failed {
			out.Selected = append(out.Selected, f.id)
		}
		return insertUpgradeFailuresTx(ctx, tx, req.Owner, target.Number, failed)
	})
	if err != nil {
		return UpgradeAccepted{}, err
	}
	return out, nil
}

// targetVersion resolves the version of a request: its own, or the latest one.
func (s *Store) targetVersion(ctx context.Context, req UpgradeRequest, env Environment) (EnvironmentVersion, error) {
	if req.Version == uuid.Nil() {
		return latestVersionTx(ctx, s.pool, env.ID)
	}
	v, err := s.EnvironmentVersion(ctx, req.Owner, req.Version)
	if err != nil {
		return EnvironmentVersion{}, err
	}
	if v.EnvironmentID != env.ID {
		return EnvironmentVersion{}, ErrNotFound
	}
	return v, nil
}

// checkAgents returns the distinct ids, or [ErrUnknownAgent] when one is not a
// live sandbox of the account. One statement; a foreign id and an unknown one
// are alike.
func (s *Store) checkAgents(ctx context.Context, owner uuid.UUID, in []string) ([]string, error) {
	ids := slices.Clone(in)
	slices.Sort(ids)
	ids = slices.Compact(ids)
	if len(ids) == 0 {
		return ids, nil
	}
	var n int
	if err := s.pool.QueryRow(ctx, `
		SELECT count(*) FROM sandboxes WHERE owner_id = $1 AND deleted_at IS NULL AND id = ANY ($2::text[])`,
		owner, ids).Scan(&n); err != nil {
		return nil, fmtError("check selected sandboxes", err)
	}
	if n != len(ids) {
		return nil, ErrUnknownAgent
	}
	return ids, nil
}

type upgradeFailure struct{ id, reason string }

// upgradeCandidate is one sandbox of a selection as one read saw it.
type upgradeCandidate struct {
	id         string
	state      SandboxState
	node       *string
	generation int64
}

// selectUpgradeTx reads the selection once: the account's sandboxes of the
// environment that are older than the target and not noEnv, in a state a request
// can do something about (stopped, running, or on its way).
func selectUpgradeTx(ctx context.Context, tx pgx.Tx, owner, environment uuid.UUID, target EnvironmentVersion, ids []string) ([]upgradeCandidate, error) {
	states := append(slices.Clone(upgradeLiveStates), upgradeBusyStates...)
	states = append(states, StateArchived)
	rows, err := tx.Query(ctx, `SELECT s.id, s.state, s.node_id, s.lifecycle_generation `+upgradeSelect+`
		AND s.state = ANY ($5::text[]) ORDER BY s.id`, owner, environment, target.Number, ids, statesToStrings(states))
	if err != nil {
		return nil, fmtError("read selected sandboxes", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (upgradeCandidate, error) {
		var c upgradeCandidate
		return c, row.Scan(&c.id, &c.state, &c.node, &c.generation)
	})
	if err != nil {
		return nil, fmtError("read selected sandboxes", err)
	}
	return out, nil
}

// moveStoppedTx locks the given sandboxes in id order and moves the pin of those
// that are archived still, if the target's variables and the sandbox's own env fit
// together. over are those left because of the limits; gone are those that were
// not archived any more when the lock was had: they are on their way somewhere and
// the request counts them as failed (busy). A row that is deleted, noEnv or not
// older than the target any more when the lock is had is in none of the three lists
// and in no count either: it is not part of this request any more, which is right.
func (s *Store) moveStoppedTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, target EnvironmentVersion, vars map[string]string, ids []string) (moved, over, gone []string, err error) {
	if len(ids) == 0 {
		return nil, nil, nil, nil
	}
	rows, err := tx.Query(ctx, `
		SELECT s.id, s.state, s.env_sealed
		FROM sandboxes s
		JOIN environment_versions p ON p.id = s.environment_version_id AND p.owner_id = s.owner_id
		WHERE s.id = ANY ($1::text[]) AND s.owner_id = $2 AND s.deleted_at IS NULL AND NOT s.no_env
		  AND p.environment_id = $3 AND p.number < $4
		ORDER BY s.id FOR UPDATE OF s`, ids, owner, target.EnvironmentID, target.Number)
	if err != nil {
		return nil, nil, nil, fmtError("read stopped sandboxes", err)
	}
	type candidate struct {
		id     string
		state  SandboxState
		sealed []byte
	}
	candidates, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (candidate, error) {
		var c candidate
		return c, row.Scan(&c.id, &c.state, &c.sealed)
	})
	if err != nil {
		return nil, nil, nil, fmtError("read stopped sandboxes", err)
	}
	for _, c := range candidates {
		if c.state != StateArchived {
			gone = append(gone, c.id)
			continue
		}
		if len(vars) > 0 && c.sealed != nil {
			own, err := s.sealedSandboxEnv(c.sealed, owner, c.id)
			if err != nil {
				return nil, nil, nil, err
			}
			if _, err := environments.MergeVariables(vars, own); err != nil {
				if _, ok := errors.AsType[*environments.ValidationError](err); ok {
					over = append(over, c.id)
					continue
				}
				return nil, nil, nil, err
			}
		}
		moved = append(moved, c.id)
	}
	if len(moved) == 0 {
		return nil, over, gone, nil
	}
	if _, err := tx.Exec(ctx, `
		UPDATE sandboxes SET environment_version_id = $2, env_applying_version_id = NULL
		WHERE id = ANY ($1::text[]) AND state = 'archived'`, moved, target.ID); err != nil {
		return nil, nil, nil, fmtError("move stopped pins", err)
	}
	// Their RAM had the old version: an upgrade of a stopped sandbox erases it.
	for _, id := range moved {
		if _, err := s.eraseMemoryTx(ctx, tx, MemoryOfSandbox(owner, id), MemoryRefusedEnvironment); err != nil {
			return nil, nil, nil, err
		}
	}
	return moved, over, gone, nil
}

// MoveStoppedPin moves the pin of one sandbox that was running when its upgrade
// was accepted and has stopped since. moved is false when it is no longer
// archived, no longer older than the target, or over the limits (over).
func (s *Store) MoveStoppedPin(ctx context.Context, owner uuid.UUID, sandboxID string, version uuid.UUID) (moved, over bool, err error) {
	target, err := s.EnvironmentVersion(ctx, owner, version)
	if err != nil {
		return false, false, err
	}
	vars, err := s.versionVariables(ctx, owner, version)
	if err != nil {
		return false, false, err
	}
	err = s.runTx(ctx, "move stopped pin", func(ctx context.Context, tx pgx.Tx) error {
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		done, tooBig, _, err := s.moveStoppedTx(ctx, tx, owner, target, vars, []string{sandboxID})
		moved, over = len(done) == 1, len(tooBig) == 1
		return err
	})
	return moved, over, err
}

// queueLiveTx queues a job for every running sandbox of the selection, and notes
// the busy ones as failures.
func queueLiveTx(ctx context.Context, tx pgx.Tx, req UpgradeRequest, target EnvironmentVersion, selected []upgradeCandidate, out *UpgradeAccepted, failed *[]upgradeFailure) error {
	var candidates []upgradeCandidate
	for _, c := range selected {
		if c.state != StateArchived {
			candidates = append(candidates, c)
		}
	}
	var notAfter time.Time
	if err := tx.QueryRow(ctx, `SELECT clock_timestamp() + make_interval(secs => $1::float8)`,
		secondsOf(req.StartWithin)).Scan(&notAfter); err != nil {
		return fmtError("read the database time", err)
	}
	out.NotAfter = notAfter
	type liveJob struct {
		sandbox, payload string
		generation       int64
	}
	var jobs []liveJob
	for _, c := range candidates {
		if !readyishState(c.state) || c.node == nil {
			*failed = append(*failed, upgradeFailure{c.id, UpgradeReasonBusy})
			continue
		}
		payload, err := marshalJobPayload(EnvironmentPayload{
			NodeID: *c.node, Generation: c.generation, Target: &target.ID, NotAfterMs: notAfter.UnixMilli(),
		})
		if err != nil {
			return fmtError("encode job payload", err)
		}
		jobs = append(jobs, liveJob{sandbox: c.id, payload: payload, generation: c.generation})
	}
	if len(jobs) == 0 {
		return nil
	}
	// Requests of one account queue one after the other from here: the room that
	// the cap leaves is read and used without another request spending it between.
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended(current_schema() || ':environment-jobs:' || $1::text, 0))`,
		req.Owner.String()); err != nil {
		return fmtError("lock environment jobs", err)
	}
	// A sandbox that has a live job for this target and boot is joined, not
	// queued again: it costs no room.
	ids, generations := make([]string, len(jobs)), make([]string, len(jobs))
	for i, j := range jobs {
		ids[i], generations[i] = j.sandbox, strconv.FormatInt(j.generation, 10)
	}
	rows, err := tx.Query(ctx, `
		SELECT j.sandbox_id FROM jobs j
		JOIN unnest($1::text[], $2::text[]) AS u(sandbox, generation)
		  ON j.sandbox_id = u.sandbox AND j.payload->>'Generation' = u.generation
		WHERE j.kind = $3 AND j.state IN ('queued', 'running') AND j.payload->>'Target' = $4`,
		ids, generations, JobEnvironment, target.ID.String())
	if err != nil {
		return fmtError("read live environment jobs", err)
	}
	joined, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return fmtError("read live environment jobs", err)
	}
	var live int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM jobs
		WHERE owner_id = $1 AND kind = $2 AND state IN ('queued', 'running')`, req.Owner, JobEnvironment).Scan(&live); err != nil {
		return fmtError("count live environment jobs", err)
	}
	room := max(MaxLiveEnvironmentJobs-live, 0)
	var jobSandboxes, payloads, jobIDs []string
	for _, j := range jobs {
		if !slices.Contains(joined, j.sandbox) {
			if room == 0 {
				// The queue of the account is full: this one is not queued, and says so.
				*failed = append(*failed, upgradeFailure{j.sandbox, UpgradeReasonUnavailable})
				continue
			}
			room--
		}
		out.Selected = append(out.Selected, j.sandbox)
		jobIDs, jobSandboxes, payloads = append(jobIDs, uuid.NewV7().String()), append(jobSandboxes, j.sandbox), append(payloads, j.payload)
	}
	if len(jobIDs) == 0 {
		return nil
	}
	attempts := req.MaxAttempts
	if attempts <= 0 {
		attempts = 3
	}
	// ON CONFLICT is the join: the row that is there gets one more waiter and the
	// later of the two deadlines. In the order of the sandbox ids, so that two
	// requests never wait for each other's rows in opposite orders.
	rows, err = tx.Query(ctx, `
		INSERT INTO jobs (id, kind, owner_id, sandbox_id, payload, max_attempts)
		SELECT u.job::uuid, $1, $2, u.sandbox, u.payload::jsonb, $3
		FROM unnest($4::text[], $5::text[], $6::text[]) AS u(job, sandbox, payload)
		ORDER BY u.sandbox
		ON CONFLICT (sandbox_id, (payload->>'Target'), (payload->>'Generation'))
		WHERE kind = 'sandbox.environment' AND state IN ('queued', 'running') AND payload->>'Target' IS NOT NULL
		DO UPDATE SET waiters = jobs.waiters + 1, updated_at = now(),
			payload = jobs.payload || jsonb_build_object('NotAfterMs', GREATEST(
				COALESCE((jobs.payload->>'NotAfterMs')::bigint, 0), (EXCLUDED.payload->>'NotAfterMs')::bigint))
		RETURNING id`,
		JobEnvironment, req.Owner, attempts, jobIDs, jobSandboxes, payloads)
	if err != nil {
		return fmtError("enqueue upgrade jobs", err)
	}
	out.JobIDs, err = pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	if err != nil {
		return fmtError("enqueue upgrade jobs", err)
	}
	if _, err := tx.Exec(ctx, `SELECT pg_notify($1, $2)`, JobsChannel, string(JobEnvironment)); err != nil {
		return fmtError("enqueue upgrade jobs notify", err)
	}
	return nil
}

// insertUpgradeFailuresTx writes the failure event of every sandbox the accept
// left, in one statement.
func insertUpgradeFailuresTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, version int, failed []upgradeFailure) error {
	if len(failed) == 0 {
		return nil
	}
	ids := make([]string, len(failed))
	reasons := make([]string, len(failed))
	for i, f := range failed {
		ids[i], reasons[i] = f.id, f.reason
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO sandbox_events (sandbox_id, owner_id, type, data)
		SELECT u.id, $1, $2, jsonb_build_object('reason', u.reason, 'version', $3::int)
		FROM unnest($4::text[], $5::text[]) AS u(id, reason)`,
		owner, EventEnvironmentUpgradeFailed, version, ids, reasons); err != nil {
		return fmtError("insert upgrade events", err)
	}
	return nil
}

// UpgradeJobsPending counts how many of the jobs are still queued, and how many
// are running. One statement for any number of jobs.
func (s *Store) UpgradeJobsPending(ctx context.Context, jobs []uuid.UUID) (queued, running int, err error) {
	if len(jobs) == 0 {
		return 0, 0, nil
	}
	err = s.pool.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE state = 'queued'), count(*) FILTER (WHERE state = 'running')
		FROM jobs WHERE id = ANY ($1::text[]::uuid[])`, uuidTexts(jobs)).Scan(&queued, &running)
	if err != nil {
		return 0, 0, fmtError("count upgrade jobs", err)
	}
	return queued, running, nil
}

// WithdrawUpgradeJobs releases the caller's share of each of the jobs, once. A job
// that no worker has begun and that has no share left is cancelled, and its sandbox
// gets the failure event (reason [UpgradeReasonUnavailable]: no worker had room in
// time); a job another request still waits for stays queued and is run for it. It
// returns how many jobs were cancelled. One statement. A running job is left to
// finish within its budget. The jobs are those the caller's accept returned, each
// of them once: the caller must not release them twice.
func (s *Store) WithdrawUpgradeJobs(ctx context.Context, jobs []uuid.UUID) (int64, error) {
	if len(jobs) == 0 {
		return 0, nil
	}
	var n int64
	// One UPDATE both takes the share and cancels: a job cannot change twice in a
	// statement, and the state is decided on the row as it is when its lock is got
	// (a worker that began it meanwhile makes it a running job, which is not cancelled).
	err := s.pool.QueryRow(ctx, `
		WITH c AS (
			UPDATE jobs SET waiters = waiters - 1, updated_at = now(),
				state = CASE WHEN waiters <= 1 AND state = 'queued' THEN 'cancelled' ELSE state END
			WHERE id = ANY ($1::text[]::uuid[]) AND state IN ('queued', 'running') AND waiters > 0
			RETURNING sandbox_id, owner_id, payload, state
		), e AS (
			INSERT INTO sandbox_events (sandbox_id, owner_id, type, data)
			SELECT c.sandbox_id, c.owner_id, $2, jsonb_build_object('reason', $3::text, 'version', v.number)
			FROM c
			JOIN environment_versions v ON v.id = (c.payload->>'Target')::uuid AND v.owner_id = c.owner_id
			JOIN sandboxes s ON s.id = c.sandbox_id AND s.owner_id = c.owner_id AND s.deleted_at IS NULL
			WHERE c.state = 'cancelled'
			RETURNING 1
		)
		SELECT count(*) FILTER (WHERE state = 'cancelled') FROM c`,
		uuidTexts(jobs), EventEnvironmentUpgradeFailed, UpgradeReasonUnavailable).Scan(&n)
	if err != nil {
		return 0, fmtError("withdraw upgrade jobs", err)
	}
	return n, nil
}

// PushCounts is what a push of one version reached, read from the rows.
type PushCounts struct {
	// Updated are the running sandboxes on the version or newer.
	Updated int
	// Failed are the other running sandboxes and those on their way up: not on
	// the version yet.
	Failed int
}

// PushOutcome counts, with one plain read (no lock, no transaction), the account's
// running and starting or stopping sandboxes of the environment: those on the
// target's version or newer and running are Updated, every other one is Failed.
// Stopped sandboxes are not counted (a push leaves them to the upgrade). It uses the
// same sandboxes and states as [Store.AcceptEnvironmentUpgrade], so that a push whose
// flow failed can still say what it left behind.
func (s *Store) PushOutcome(ctx context.Context, owner, environment uuid.UUID, target EnvironmentVersion) (PushCounts, error) {
	var c PushCounts
	states := append(slices.Clone(upgradeLiveStates), upgradeBusyStates...)
	err := s.pool.QueryRow(ctx, `
		SELECT
			count(*) FILTER (WHERE p.number >= $4 AND s.state = ANY ($5::text[])),
			count(*) FILTER (WHERE NOT (p.number >= $4 AND s.state = ANY ($5::text[])))`+upgradeScope+`
		  AND s.state = ANY ($3::text[])`,
		owner, environment, statesToStrings(states), target.Number, statesToStrings(upgradeLiveStates)).Scan(&c.Updated, &c.Failed)
	if err != nil {
		return PushCounts{}, fmtError("count push outcome", err)
	}
	return c, nil
}

// UpgradeCounts is the outcome of a request, by the rows.
type UpgradeCounts struct {
	Live, Stopped, Failed int
}

// UpgradeOutcome counts the selected sandboxes by what they are now: pinned to
// the target or newer, running (Live) or stopped (Stopped); every other one is
// Failed. A sandbox deleted since is not counted. One statement.
func (s *Store) UpgradeOutcome(ctx context.Context, owner uuid.UUID, ids []string, target EnvironmentVersion) (UpgradeCounts, error) {
	var c UpgradeCounts
	if len(ids) == 0 {
		return c, nil
	}
	err := s.pool.QueryRow(ctx, `
		SELECT
			count(*) FILTER (WHERE p.number >= $3 AND s.state = ANY ($4::text[])),
			count(*) FILTER (WHERE p.number >= $3 AND s.state = 'archived'),
			count(*) FILTER (WHERE NOT (p.number >= $3 AND (s.state = 'archived' OR s.state = ANY ($4::text[]))))
		FROM sandboxes s
		LEFT JOIN environment_versions p ON p.id = s.environment_version_id AND p.owner_id = s.owner_id
		WHERE s.owner_id = $1 AND s.deleted_at IS NULL AND s.id = ANY ($2::text[])`,
		owner, ids, target.Number, statesToStrings(upgradeLiveStates)).Scan(&c.Live, &c.Stopped, &c.Failed)
	if err != nil {
		return UpgradeCounts{}, fmtError("count upgrade outcome", err)
	}
	return c, nil
}

// AppendUpgradeFailure records [EventEnvironmentUpgradeFailed] for a live sandbox
// of the account: the fixed reason and the number of the version it did not get.
func (s *Store) AppendUpgradeFailure(ctx context.Context, owner uuid.UUID, sandboxID string, version uuid.UUID, reason string) error {
	tag, err := s.pool.Exec(ctx, `
		INSERT INTO sandbox_events (sandbox_id, owner_id, type, data)
		SELECT s.id, s.owner_id, $3, jsonb_build_object('reason', $4::text, 'version', v.number)
		FROM sandboxes s, environment_versions v
		WHERE s.id = $1 AND s.owner_id = $2 AND s.deleted_at IS NULL AND v.id = $5 AND v.owner_id = $2`,
		sandboxID, owner, EventEnvironmentUpgradeFailed, reason, version)
	if err != nil {
		return fmtError("append upgrade failure", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}
