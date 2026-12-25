package db

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// JobKind names one durable work type.
type JobKind string

const (
	// JobProvision boots a sandbox VM on its reserved node.
	JobProvision JobKind = "sandbox.provision"
	// JobStop archives a sandbox: last snapshot, StopVM, then the durable
	// stop operation completes. The disk stays on its node.
	JobStop JobKind = "sandbox.stop"
	// JobResume starts a previously stopped sandbox again on the same
	// node whose disk it retained.
	JobResume JobKind = "sandbox.resume"
	// JobDeleteVM removes a sandbox's VM after an accepted deletion.
	JobDeleteVM JobKind = "sandbox.delete"
	// JobSaveSnapshot saves a sandbox into a named snapshot artifact.
	JobSaveSnapshot JobKind = "snapshot.save"
	// JobDeleteSnapshot removes one retired or deleted snapshot artifact
	// from its recorded node. DeleteSnapshot is idempotent.
	JobDeleteSnapshot JobKind = "snapshot.delete"

	// JobSnapshot takes one generation of a sandbox into the object store.
	JobSnapshot JobKind = "sandbox.snapshot"
	// JobRecover power-cycles an unresponsive sandbox VM via ResetVM.
	JobRecover JobKind = "sandbox.recover"
	// JobUnfence starts again, with StartVM, the VM of a ready-ish sandbox
	// that its node's self-fence stopped while the sandbox stayed on that
	// node. The sandbox state never changes.
	JobUnfence JobKind = "sandbox.unfence"

	// JobFork takes the source generation of a fork and hands the fork
	// sandbox to its provision job. The API cannot cut a generation (that
	// needs the source's guard and a node call), so the fork is this job.
	JobFork JobKind = "sandbox.fork"

	// JobEnvironment puts the environment of a ready-ish sandbox in force again
	// in a VM that lost it, and opens an ingress that was left held. The sandbox
	// state does not change.
	JobEnvironment JobKind = "sandbox.environment"

	// JobMemoryDrop asks a node to delete the file of one memory snapshot. The
	// key row is already gone when the job is queued: the file is unreadable
	// either way, and this only gives its disk space back.
	JobMemoryDrop JobKind = "sandbox.memory_drop"

	// JobAccess makes who can get into a running sandbox what it should be now:
	// it removes the SSH keys of people who may not use it any more, and takes
	// back or gives again its raw ports when its account is suspended or not. It
	// has no payload: the rows say what is due.
	JobAccess JobKind = "sandbox.access"
)

// JobState is the queue lifecycle of one job.
type JobState string

const (
	JobQueued    JobState = "queued"
	JobRunning   JobState = "running"
	JobDone      JobState = "done"
	JobFailed    JobState = "failed"
	JobCancelled JobState = "cancelled"
)

// DefaultMaxAttempts bounds retries before a job fails terminally.
const DefaultMaxAttempts = 5

// JobsChannel is the LISTEN/NOTIFY channel used to wake workers.
const JobsChannel = "bbraft_jobs"

// Job is one queue row. Payload carries the typed payload of its Kind.
// LeaseToken fences the current claim: CompleteJob, RetryJob and
// RenewJobLease must present it while the lease is still live, so a stale
// attempt can never finish work that was reclaimed elsewhere.
type Job struct {
	ID          uuid.UUID
	Kind        JobKind
	OwnerID     uuid.UUID
	SandboxID   *string
	SnapshotID  *uuid.UUID // saved snapshot generation, when the job belongs to one
	Payload     string     // JSON object
	State       JobState
	Attempts    int
	MaxAttempts int
	RunAfter    time.Time
	LeasedBy    string
	LeasedUntil *time.Time
	LeaseToken  uuid.UUID // zero unless running
	LastError   string
	CreatedAt   time.Time
	UpdatedAt   time.Time

	// SourceGenerationID is the object-store generation a restore, fork or
	// resume job reads from; the chunk collector keeps it while the job is
	// queued or running.
	SourceGenerationID *uuid.UUID
}

// ProvisionPayload is the payload of [JobProvision].
type ProvisionPayload struct {
	NodeID    string
	Resources Resources
	// FromSnapshot is the immutable artifact id a restore boots from. Empty
	// for a normal create. The job handler must still validate it against
	// the canonical sandbox row.
	FromSnapshot string
	// FromManifest is the object-store generation manifest the boot restores
	// the disk from (CreateVM from_manifest); empty otherwise. Like
	// FromSnapshot it must match the canonical row. Image is that
	// generation's image, which tells a node without an object store apart
	// from a node missing the image when CreateVM answers
	// FAILED_PRECONDITION.
	FromManifest string
	Image        string
	// Generation is the sandbox lifecycle generation this boot belongs to.
	// The initial create writes 0; a resume increments it. A provision
	// worker must never complete a boot for a different generation.
	Generation int64
	// FromPool: the create took the pool VM of the sandbox's id on NodeID
	// (its row is taken): the job assigns it instead of creating a VM, and
	// falls back to an ordinary CreateVM when it can't.
	FromPool bool `json:",omitzero"`
	// YieldPool lists the pool VMs on NodeID the create gave up for room
	// (their rows are deleting): the job deletes each whose row is still
	// there before its CreateVM, because the node counts them in its own
	// admission.
	YieldPool []string `json:",omitempty"`
}

// StopPayload is the payload of [JobStop]. Force is only a hint captured at
// acceptance: a later force escalation updates the canonical StopOperation,
// which workers must reread instead of trusting this field. OperationID
// binds the job to the operation that owns the archiving state.
type StopPayload struct {
	OperationID string
	NodeID      string
	VMID        string
	Force       bool
}

// ResumePayload is the payload of [JobResume]. Generation binds the attempt
// to the accepted resume: the worker may only finalize while the sandbox
// still carries this lifecycle generation, so a stale resume can never move
// a later attempt.
type ResumePayload struct {
	NodeID      string
	VMID        string
	MachineType string
	Resources   Resources
	FromStopID  string
	Generation  int64

	// Resume on another node. FromManifest, when not empty, makes
	// this a cross-node resume: the node restores the disk with CreateVM
	// from_manifest (the chain's last completed generation) instead of
	// starting a kept disk with StartVM. Image is that generation's image.
	// EvictNode is the node whose local copy of the disk this resume
	// orphaned (an open vm_evictions row); the job deletes it after READY.
	FromManifest string
	Image        string
	EvictNode    string

	// Started is set by [Store.MarkResumeStarted] before the first StartVM of
	// this resume that can boot the disk: a VM found FAILED later failed in
	// that boot. Without it (also a job of an older server) the VM failed
	// before this resume. A cross-node resume does not use it.
	Started bool

	// MemoryID names the kept memory snapshot this resume took (its row is
	// resuming); empty boots the disk. Only the attempt that sets Started
	// sends it to the node (single use).
	MemoryID string
}

// DeleteVMPayload is the payload of [JobDeleteVM].
type DeleteVMPayload struct {
	NodeID      string
	VMID        string
	Resources   Resources
	OperationID string
}

// SaveSnapshotPayload is the payload of [JobSaveSnapshot]. SnapshotID is the
// immutable saved_snapshots row of this generation; NodeID, VMID, ArtifactID
// and Generation are a duplicate copy the handler validates against the row.
type SaveSnapshotPayload struct {
	SnapshotID uuid.UUID
	NodeID     string
	VMID       string
	ArtifactID string
	Generation int64
}

// DeleteSnapshotPayload is the payload of [JobDeleteSnapshot]. The handler
// resolves the canonical row by SnapshotID and only deletes on its recorded
// node; the copied fields exist so a stale payload cannot redirect cleanup.
type DeleteSnapshotPayload struct {
	SnapshotID uuid.UUID
	NodeID     string
	ArtifactID string
}

// RecoverPayload is the payload of [JobRecover]. NodeID and Generation capture
// the sandbox boot that recovery was accepted for, so the worker skips if the
// sandbox moved nodes or restarted before the job ran.
type RecoverPayload struct {
	NodeID     string
	Generation int64
}

// UnfencePayload is the payload of [JobUnfence]. NodeID and Generation
// capture the boot whose VM was fenced, so the worker skips if the sandbox
// moved or restarted before the job ran; FencedAtUnixMs is the fence
// (VM.fenced_at_unix_ms) the job answers, at most one job per value.
type UnfencePayload struct {
	NodeID         string
	Generation     int64
	FencedAtUnixMs int64
}

// EnvironmentPayload is the payload of [JobEnvironment]. NodeID and Generation
// capture the boot that lost its environment. It holds no content.
//
// Target and NotAfterMs make the job an upgrade: it moves the sandbox to that
// version of its environment, but only while the database time is before
// NotAfterMs (milliseconds since the epoch). Without a target, or after that
// time, the job is a repair of the pin's set. A build before the fields ignores
// them and repairs.
//
// Credentials makes a job without a target apply the pin's set again even
// when the VM has it: an AI credential profile the sandbox uses changed
// (credential_delivery.go).
type EnvironmentPayload struct {
	NodeID      string
	Generation  int64
	Target      *uuid.UUID `json:",omitzero"`
	NotAfterMs  int64      `json:",omitzero"`
	Credentials bool       `json:",omitzero"`
}

// ForkPayload is the payload of [JobFork]. SourceID is the sandbox whose chain
// the fork reads; NodeID is the node the fork sandbox reserved. The worker
// resolves the generation under the source's guard and then presents it to
// [Store.StartFork], which validates both fields against the canonical rows.
type ForkPayload struct {
	SourceID string
	NodeID   string
}

// MemoryDropPayload is the payload of [JobMemoryDrop]. It holds no key: the
// snapshot's row, and with it the key, was deleted before the job was queued.
type MemoryDropPayload struct {
	NodeID   string
	MemoryID string
}

// JobInput describes a job to enqueue inside a Store operation.
type JobInput struct {
	Kind        JobKind
	OwnerID     uuid.UUID
	SandboxID   *string
	SnapshotID  *uuid.UUID
	Payload     string // JSON object from one of the payload types
	MaxAttempts int    // <= 0 means DefaultMaxAttempts

	// SourceGenerationID records the generation the job reads from.
	SourceGenerationID *uuid.UUID
}

const jobCols = `id, kind, owner_id, sandbox_id, snapshot_id, payload, state, attempts, max_attempts,
	run_after, leased_by, leased_until, lease_token, last_error, created_at, updated_at,
	source_generation_id`

func scanJob(row scanner) (Job, error) {
	var (
		j       Job
		payload []byte
		token   *uuid.UUID
	)
	err := row.Scan(&j.ID, &j.Kind, &j.OwnerID, &j.SandboxID, &j.SnapshotID, &payload, &j.State,
		&j.Attempts, &j.MaxAttempts, &j.RunAfter, &j.LeasedBy, &j.LeasedUntil, &token,
		&j.LastError, &j.CreatedAt, &j.UpdatedAt, &j.SourceGenerationID)
	if err == nil {
		j.Payload = string(payload)
		if token != nil {
			j.LeaseToken = *token
		}
	}
	return j, err
}

// marshalJobPayload encodes one typed payload for a JobInput.
func marshalJobPayload(v any) (string, error) {
	b, err := jsonMarshal(v)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// EnqueueJob writes one queued job and notifies a worker. Use this for jobs
// born outside other Store operations; operations that already hold a
// transaction enqueue internally.
func (s *Store) EnqueueJob(ctx context.Context, in JobInput) (Job, error) {
	var job Job
	err := s.runTx(ctx, "enqueue job", func(ctx context.Context, tx pgx.Tx) error {
		var err error
		job, err = enqueueJobTx(ctx, tx, in)
		return err
	})
	if err != nil {
		return Job{}, err
	}
	return job, nil
}

// LatestSandboxJob returns the most recent owner-scoped job of kind for a
// sandbox, including its payload and state. Stop acceptance during initial
// provisioning must leave the boot job available for the worker to inspect,
// so this is how a stop/resume worker finds the canonical provision attempt
// instead of trusting a job payload. Unknown or absent rows answer
// [ErrNotFound].
func (s *Store) LatestSandboxJob(ctx context.Context, owner uuid.UUID, sandboxID string, kind JobKind) (Job, error) {
	job, err := latestJob(ctx, s.pool, owner, sandboxID, kind)
	if err != nil {
		return Job{}, err
	}
	if job.ID == uuid.Nil() {
		return Job{}, ErrNotFound
	}
	return job, nil
}

// enqueueJobTx inserts the job and sends the wake-up notification in the
// caller's transaction, so a rolled-back enqueue never wakes anybody.
func enqueueJobTx(ctx context.Context, tx pgx.Tx, in JobInput) (Job, error) {
	if in.Payload == "" {
		in.Payload = "{}"
	}
	if in.MaxAttempts <= 0 {
		in.MaxAttempts = DefaultMaxAttempts
	}
	row := tx.QueryRow(ctx, `
		INSERT INTO jobs (id, kind, owner_id, sandbox_id, snapshot_id, payload, max_attempts,
			source_generation_id)
		VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7, $8)
		RETURNING `+jobCols,
		uuid.NewV7(), in.Kind, in.OwnerID, in.SandboxID, in.SnapshotID, in.Payload, in.MaxAttempts,
		in.SourceGenerationID)
	j, err := scanJob(row)
	if err != nil {
		return Job{}, fmtError("enqueue job", err)
	}
	if _, err := tx.Exec(ctx, `SELECT pg_notify($1, $2)`, JobsChannel, string(in.Kind)); err != nil {
		return Job{}, fmtError("enqueue job notify", err)
	}
	return j, nil
}

// ClaimJob atomically takes the next runnable job for worker with a fresh
// lease token. A job is runnable when it is queued, due and has attempts
// left, or when its lease expired (worker crash) and attempts remain;
// claiming always increments attempts. An empty queue answers [ErrNoJobs].
// worker must be non-empty and lease positive.
func (s *Store) ClaimJob(ctx context.Context, worker string, lease time.Duration) (Job, error) {
	return s.ClaimJobFiltered(ctx, worker, lease, ClaimFilter{})
}

// fenced guards a mutation of a running job: the caller must present the
// claim's lease token, the worker id, and the lease must still be live.
const jobFence = `state = 'running' AND leased_by = $2 AND lease_token = $3 AND leased_until > now()`

// RenewJobLease extends the lease of a job this worker still holds; the
// lease must be positive. [ErrJobNotLeased] means the lease lapsed and the
// job was reclaimed or finished elsewhere.
func (s *Store) RenewJobLease(ctx context.Context, jobID uuid.UUID, worker string, token uuid.UUID, lease time.Duration) error {
	if lease <= 0 {
		return errors.New("db: renew requires a positive lease")
	}
	tag, err := s.pool.Exec(ctx, `
		UPDATE jobs SET leased_until = now() + make_interval(secs => $4::float8), updated_at = now()
		WHERE id = $1 AND `+jobFence,
		jobID, worker, token, secondsOf(lease))
	if err != nil {
		return fmtError("renew job lease", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrJobNotLeased
	}
	return nil
}

// MarkResumeStarted records in the payload of a running [JobResume] that the
// worker is about to boot the kept disk (see [ResumePayload].Started).
// [ErrJobNotLeased] means the claim is no longer live, or is not a resume.
func (s *Store) MarkResumeStarted(ctx context.Context, jobID uuid.UUID, worker string, token uuid.UUID) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE jobs SET payload = payload || '{"Started": true}'::jsonb, updated_at = now()
		WHERE id = $1 AND kind = 'sandbox.resume' AND `+jobFence,
		jobID, worker, token)
	if err != nil {
		return fmtError("mark resume started", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrJobNotLeased
	}
	return nil
}

// CompleteJob marks a job done. [ErrJobNotLeased] means the lease lapsed and
// another worker redelivered it; the side effects must already be
// idempotent, so the caller logs and moves on.
func (s *Store) CompleteJob(ctx context.Context, jobID uuid.UUID, worker string, token uuid.UUID) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE jobs SET state = 'done', leased_by = '', leased_until = NULL, lease_token = NULL,
			updated_at = now()
		WHERE id = $1 AND `+jobFence,
		jobID, worker, token)
	if err != nil {
		return fmtError("complete job", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrJobNotLeased
	}
	return nil
}

// RetryJob requeues a failed attempt with backoff, or fails the job
// terminally once attempts reached MaxAttempts. cause is a safe, non-secret
// reason string stored on the row. Only the current fenced claim can retry.
func (s *Store) RetryJob(ctx context.Context, jobID uuid.UUID, worker string, token uuid.UUID, backoff time.Duration, cause string) error {
	if backoff < 0 {
		return errors.New("db: retry backoff must not be negative")
	}
	return s.runTx(ctx, "retry job", func(ctx context.Context, tx pgx.Tx) error {
		var state JobState
		err := tx.QueryRow(ctx, `
			UPDATE jobs SET
				state = CASE WHEN attempts >= max_attempts THEN 'failed' ELSE 'queued' END,
				run_after = now() + make_interval(secs => $4::float8),
				last_error = $5,
				leased_by = '',
				leased_until = NULL,
				lease_token = NULL,
				updated_at = now()
			WHERE id = $1 AND `+jobFence+`
			RETURNING state`,
			jobID, worker, token, secondsOf(backoff), cause).Scan(&state)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrJobNotLeased
		}
		if err != nil {
			return fmtError("retry job", err)
		}
		if state == JobQueued {
			// Wake a worker for the retried run; terminal failures
			// notify nobody.
			if _, err := tx.Exec(ctx, `SELECT pg_notify($1, 'retry')`, JobsChannel); err != nil {
				return fmtError("retry job notify", err)
			}
		}
		return nil
	})
}

// CancelSandboxJobs cancels every still-queued job of the given kinds for an
// owner's sandbox. Running jobs are left alone: their effects are idempotent
// and their completion is guarded by state checks. The owner predicate is
// part of the write, so a foreign sandbox id cancels nothing. Returns the
// number cancelled.
func (s *Store) CancelSandboxJobs(ctx context.Context, owner uuid.UUID, sandboxID string, kinds ...JobKind) (int64, error) {
	if len(kinds) == 0 {
		return 0, nil
	}
	tag, err := s.pool.Exec(ctx, `
		UPDATE jobs SET state = 'cancelled', updated_at = now()
		WHERE owner_id = $1 AND sandbox_id = $2 AND state = 'queued' AND kind = ANY($3::text[])`,
		owner, sandboxID, kindsToStrings(kinds))
	if err != nil {
		return 0, fmtError("cancel sandbox jobs", err)
	}
	return tag.RowsAffected(), nil
}

// FailStaleJobs terminally fails running jobs whose lease expired with no
// attempts left, so a crashed worker cannot strand work forever. Returns the
// number failed. The reaper calls this periodically; after it runs,
// FailedJobs reports the jobs whose target sandbox may be stuck mid-state.
func (s *Store) FailStaleJobs(ctx context.Context) (int64, error) {
	tag, err := s.pool.Exec(ctx, `
		UPDATE jobs SET state = 'failed', last_error = 'lease expired', updated_at = now()
		WHERE state = 'running' AND leased_until < now() AND attempts >= max_attempts`)
	if err != nil {
		return 0, fmtError("fail stale jobs", err)
	}
	return tag.RowsAffected(), nil
}

// FailedJobCursor is the keyset position after the last failed job of a
// page: the job's update time at PostgreSQL microsecond precision plus its
// id as tie-break.
type FailedJobCursor struct {
	UpdatedAt time.Time
	ID        uuid.UUID
}

// FailedJobs walks terminally failed jobs in (updated_at, id) order after
// the given cursor, oldest first, and returns the cursor for the next page
// (nil at the end). Lifecycle reconciles failures by walking pages to
// completion and recording which ones it handled: the store keeps no
// acknowledgement state, and an oldest-first keyset walk cannot starve an
// unreconciled failure behind newer ones. Re-running a walk re-reads rows by
// design. No worker ships here.
func (s *Store) FailedJobs(ctx context.Context, after *FailedJobCursor, limit int) ([]Job, *FailedJobCursor, error) {
	limit = clamp(limit, 1, 500, 100)
	where := `state = 'failed'`
	args := []any{}
	if after != nil {
		args = append(args, after.UpdatedAt.Truncate(time.Microsecond), after.ID)
		where += ` AND (updated_at, id) > ($1, $2)`
	}
	args = append(args, limit+1)
	sql := `SELECT ` + jobCols + ` FROM jobs WHERE ` + where +
		` ORDER BY updated_at, id LIMIT $` + strconv.Itoa(len(args))
	rows, err := s.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, nil, fmtError("list failed jobs", err)
	}
	defer rows.Close()
	var page []Job
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, nil, fmtError("list failed jobs scan", err)
		}
		page = append(page, j)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmtError("list failed jobs", err)
	}
	if len(page) > limit {
		last := page[limit-1]
		page = page[:limit]
		return page, &FailedJobCursor{UpdatedAt: last.UpdatedAt, ID: last.ID}, nil
	}
	return page, nil, nil
}

// secondsOf converts a duration to seconds for make_interval, keeping lease
// and backoff arithmetic on the database clock.
func secondsOf(d time.Duration) float64 { return d.Seconds() }

// kindsToStrings converts job kinds to a plain text array parameter.
func kindsToStrings(kinds []JobKind) []string {
	out := make([]string, len(kinds))
	for i, k := range kinds {
		out[i] = string(k)
	}
	return out
}

// statesToStrings converts sandbox states the same way.
func statesToStrings(states []SandboxState) []string {
	out := make([]string, len(states))
	for i, st := range states {
		out[i] = string(st)
	}
	return out
}
