package db

// Same-node resume (B1.1). A stopped sandbox keeps its disk and desired
// machine shape; resume reserves the compute again atomically on the node
// that holds the disk, bumps the lifecycle generation and enqueues one
// [JobResume]. A resume that arrives while the stop is still archiving
// supersedes that durable operation instead of reserving a second time: the
// full reservation stays until StartVM returns.

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// ResumeParams is one owner-scoped resume request. ExpectedVersion is the
// version the caller loaded; 0 skips the check. Resources and MachineType are
// either both empty (keep the stored shape) or both set (a new shape).
// SupersedeStopID must name the active stop when the sandbox is archiving; it
// is ignored for an archived sandbox.
type ResumeParams struct {
	Owner           uuid.UUID
	SandboxID       string
	ExpectedVersion int64
	MachineType     string
	Resources       Resources
	Env             EnvChange
	TTL             TTLOption
	SupersedeStopID string
	MaxAttempts     int
	// Environment changes the pinned environment; its zero value keeps it. An
	// unknown name answers [ErrUnknownEnvironment]. A sandbox that becomes
	// noEnv loses its env unless Env sets it again.
	Environment EnvironmentChoice
	// MemorySnapshots is -lifecycle.memory-snapshots: off, a kept memory
	// snapshot is erased instead of used.
	MemorySnapshots bool
	// Person is who resumes. In an organization's sandbox only the person who
	// suspended it goes on from its memory.
	Person uuid.UUID
}

// ResumeAcceptance is what one accepted resume produced. Superseded is set
// when the resume ended an in-flight stop.
type ResumeAcceptance struct {
	Sandbox    Sandbox
	Job        Job
	Superseded *StopOperation
}

// AcceptSandboxResume atomically accepts a resume for an archived sandbox:
// it re-reserves the desired vCPU/memory (plus any positive disk growth) on
// the same node under the node row lock, restores reserved_* from desired_*,
// applies the env and TTL options, moves the sandbox to provisioning with a
// fresh lifecycle generation and enqueues [JobResume]. An explicit null TTL
// disables auto-stop; an omitted TTL keeps the configured duration and resets
// the deadline. An omitted env keeps the sealed env; an explicit empty env
// replaces it with none.
//
// For a sandbox still archiving, SupersedeStopID must match the active stop:
// the stop becomes superseded, its queued job is cancelled and the existing
// full reservation is retained (running the resume on the same machine), so
// neither compute nor disk is reserved twice. The kept disk is then marked
// kept_disk_unsaved, unless that stop already saved it (see
// [Store.AcceptSandboxResumeElsewhere] for what the mark refuses): if the boot
// fails, the sandbox is archived again with writes no generation may have.
// Before the first boot has completed, there is no disk to start: while the canonical initial provision
// job is still queued or running, a resume during archiving answers
// [ErrConflict] instead of abandoning the disk creation. B1.3 maps that
// conflict to the pinned sandbox_stopping response.
//
// A deleted or foreign sandbox answers [ErrNotFound]; capacity refusal
// [ErrNoCapacity]; a missing node row [ErrNodeUnavailable]; a smaller disk
// than the retained one [ErrTypeTooSmall]; an inconsistent shape
// [ErrInvalidMachine]; another state [ErrInvalidState].
//
// The transaction waits at most [txLockTimeout] for a lock: SQLSTATE 55P03
// comes back as the ordinary wrapped error and means nothing was written, try
// again.
func (s *Store) AcceptSandboxResume(ctx context.Context, p ResumeParams) (ResumeAcceptance, error) {
	if p.Owner == uuid.Nil() {
		return ResumeAcceptance{}, ErrNoOwner
	}
	var out ResumeAcceptance
	err := s.runTx(ctx, "accept sandbox resume", func(ctx context.Context, tx pgx.Tx) error {
		// The account's retention row first (see lockRetentionTx): the
		// memory snapshot's decision reads it (resumeMemoryTx). It sets the
		// lock timeout too.
		if err := holdRetentionTx(ctx, tx, p.Owner, p.SandboxID); err != nil {
			return err
		}
		account, err := s.lockQuotaTx(ctx, tx, p.Owner)
		if err != nil {
			return err
		}
		member, err := lockCreatorCapTx(ctx, tx, p.Owner, p.SandboxID)
		if err != nil {
			return err
		}
		sbx, err := sandboxRowForUpdateTx(ctx, tx, p.Owner, p.SandboxID)
		if err != nil {
			return err
		}
		if p.ExpectedVersion != 0 && sbx.Version != p.ExpectedVersion {
			return ErrConflict
		}
		desired, machineType, err := resumeShape(sbx, p)
		if err != nil {
			return err
		}
		if sbx.NodeID == nil || *sbx.NodeID == "" {
			return ErrNodeUnavailable
		}
		nodeID := *sbx.NodeID
		if p.TTL.Set && p.TTL.Seconds != nil {
			if err := ValidateTTLSeconds(p.TTL.Seconds); err != nil {
				return err
			}
		}
		var envSealed []byte
		if p.Env.Set {
			envSealed, err = s.sealEnv(p.Env.Values, p.Owner, sbx.ID)
			if err != nil {
				return err
			}
		}

		pin, err := s.pinResumeTx(ctx, tx, sbx, p)
		if err != nil {
			return err
		}

		switch sbx.State {
		case StateArchived:
			// A requested stop with snapshots off erased the disk; only an
			// internal one left it on its node.
			if !sbx.SnapshotsEnabled && sbx.DiskNodeID == nil {
				return ErrSnapshotsDisabled
			}
			add := Resources{VCPUs: desired.VCPUs, MemoryMiB: desired.MemoryMiB}
			if desired.DiskGiB > sbx.Reserved.DiskGiB {
				add.DiskGiB = desired.DiskGiB - sbx.Reserved.DiskGiB
			}
			if add != (Resources{}) {
				if err := reserveResumeCapacityTx(ctx, tx, nodeID, add); err != nil {
					return err
				}
			}
			out.Sandbox, err = transitionResumeTx(ctx, tx, sbx, p, envSealed, desired, desired, machineType, nodeID, sbx.KeptDiskUnsaved, pin)
			if err != nil {
				return err
			}
		case StateArchiving:
			if p.SupersedeStopID == "" {
				return ErrInvalidState
			}
			// With snapshots off, a requested stop may already have erased
			// the disk; an internal one keeps it.
			if !sbx.SnapshotsEnabled && sbx.ErrorReason == "" {
				return ErrSnapshotsDisabled
			}
			// Before the first boot completed there is no disk to start:
			// superseding the stop would abandon the initial provision.
			// Refuse while its canonical provision job is still queued or
			// running; B1.3 maps this conflict to sandbox_stopping.
			if sbx.LifecycleGeneration == 0 {
				boot, err := latestProvisionStateTx(ctx, tx, p.Owner, p.SandboxID)
				if err != nil {
					return err
				}
				if boot == JobQueued || boot == JobRunning {
					return ErrConflict
				}
			}
			op, err := activeStopTx(ctx, tx, p.Owner, p.SandboxID)
			if err != nil {
				return err
			}
			if op.ID != p.SupersedeStopID {
				return ErrConflict
			}
			// The node may already have stopped the VM while DB
			// finalization was superseded. A shape change during the stop
			// returns a conflict for the API to refuse rather than
			// double-reserving.
			if p.Resources != (Resources{}) && p.Resources != sbx.Desired {
				return ErrConflict
			}
			// The full reservation is normally still held here: never add
			// a second one. An internal stop accepted from an error row
			// holds only the disk, so reserve what is missing.
			add := missingResources(sbx.Desired, sbx.Reserved)
			if add != (Resources{}) {
				if err := reserveResumeCapacityTx(ctx, tx, nodeID, add); err != nil {
					return err
				}
			}
			reserved := Resources{
				VCPUs:     sbx.Reserved.VCPUs + add.VCPUs,
				MemoryMiB: sbx.Reserved.MemoryMiB + add.MemoryMiB,
				DiskGiB:   sbx.Reserved.DiskGiB + add.DiskGiB,
			}
			unsaved, err := takenOverDiskUnsavedTx(ctx, tx, sbx, op)
			if err != nil {
				return err
			}
			superseded, err := supersedeStopTx(ctx, tx, p.Owner, op)
			if err != nil {
				return err
			}
			out.Superseded = &superseded
			out.Sandbox, err = transitionResumeTx(ctx, tx, sbx, p, envSealed, sbx.Desired, reserved, sbx.MachineType, nodeID, unsaved, pin)
			if err != nil {
				return err
			}
		default:
			return ErrInvalidState
		}
		if err := admitStartsTx(ctx, tx, account, startResume, out.Sandbox); err != nil {
			return err
		}
		if err := member.admitTx(ctx, tx, out.Sandbox); err != nil {
			return err
		}
		// A kept memory snapshot is used once, by a resume that changes
		// nothing it was taken with; any other resume erases it here.
		memoryID, err := s.resumeMemoryTx(ctx, tx, sbx, memoryResume{
			Enabled:    p.MemorySnapshots,
			ResumeNode: nodeID,
			SameShape:  out.Sandbox.MachineType == sbx.MachineType && out.Sandbox.Desired == sbx.Desired,
			ResumePin:  pinVersion(pin),
			NoEnv:      pin.noEnv,
			EnvChange:  p.Env.Set,
			Person:     p.Person,
		})
		if err != nil {
			return err
		}
		if memoryID == "" {
			// No memory snapshot: this resume boots the disk, a new boot. The
			// placeholders of the last one stop working now, not only when
			// the lifecycle begins the new boot (ai_placeholders.go).
			if err := revokeSandboxAIPlaceholdersTx(ctx, tx, p.Owner, p.SandboxID); err != nil {
				return err
			}
		}

		payload, err := marshalJobPayload(ResumePayload{
			NodeID:      nodeID,
			VMID:        out.Sandbox.ID,
			MachineType: out.Sandbox.MachineType,
			Resources:   out.Sandbox.Desired,
			FromStopID:  derefString(out.Sandbox.StopOperationID),
			Generation:  out.Sandbox.LifecycleGeneration,
			MemoryID:    memoryID,
		})
		if err != nil {
			return err
		}
		attempts := p.MaxAttempts
		out.Job, err = enqueueJobTx(ctx, tx, JobInput{
			Kind:        JobResume,
			OwnerID:     p.Owner,
			SandboxID:   &p.SandboxID,
			Payload:     payload,
			MaxAttempts: attempts,
		})
		if err != nil {
			return err
		}
		return insertEventTx(ctx, tx, out.Sandbox, EventInput{
			Type: "resume.accepted",
			Data: mustJSON(map[string]any{"generation": out.Sandbox.LifecycleGeneration}),
		})
	})
	if err != nil {
		return ResumeAcceptance{}, err
	}
	return out, nil
}

// resumeShape resolves and validates the resume's machine shape.
func resumeShape(sbx Sandbox, p ResumeParams) (Resources, string, error) {
	switch {
	case p.Resources != (Resources{}):
		if p.Resources.VCPUs == 0 || p.Resources.MemoryMiB == 0 || p.Resources.DiskGiB == 0 || p.MachineType == "" {
			return Resources{}, "", ErrInvalidMachine
		}
		if p.Resources.DiskGiB < sbx.Reserved.DiskGiB {
			return Resources{}, "", ErrTypeTooSmall
		}
		return p.Resources, p.MachineType, nil
	case p.MachineType != "" && p.MachineType != sbx.MachineType:
		return Resources{}, "", ErrInvalidMachine
	default:
		return sbx.Desired, sbx.MachineType, nil
	}
}

// missingResources is what want needs on top of have.
func missingResources(want, have Resources) Resources {
	return Resources{
		VCPUs:     max(want.VCPUs, have.VCPUs) - have.VCPUs,
		MemoryMiB: max(want.MemoryMiB, have.MemoryMiB) - have.MemoryMiB,
		DiskGiB:   max(want.DiskGiB, have.DiskGiB) - have.DiskGiB,
	}
}

// pinResumeTx decides the pin of a resume of the locked sandbox and checks that
// its variables and the env the sandbox will have fit together.
func (s *Store) pinResumeTx(ctx context.Context, tx pgx.Tx, sbx Sandbox, p ResumeParams) (environmentPin, error) {
	pin, err := pinChangeTx(ctx, tx, pinFor{wallet: sbx.OwnerID, creator: sbx.CreatedBy}, p.Environment, sbx.EnvironmentVersionID, sbx.NoEnv)
	if err != nil || !p.Env.Set && !p.Environment.chosen() {
		return pin, err // nothing changed that could break a limit
	}
	return pin, s.checkMergedEnvTx(ctx, tx, pin, func() (map[string]string, error) {
		if p.Env.Set {
			return p.Env.Values, nil
		}
		var sealed []byte
		if err := tx.QueryRow(ctx, `SELECT env_sealed FROM sandboxes WHERE id = $1`, sbx.ID).Scan(&sealed); err != nil {
			return nil, fmtError("read sandbox env", err)
		}
		return s.sealedSandboxEnv(sealed, sbx.OwnerID, sbx.ID)
	})
}

// transitionResumeTx moves an archived or archiving sandbox to provisioning
// and applies the shape, reservation, env and TTL, bumping the lifecycle
// generation. reserved is what the sandbox holds on nodeID from now on; the
// caller has already moved the node's counters to match. unsaved becomes
// kept_disk_unsaved, which only READY or a later stop's own generation clears.
// A sandbox that becomes noEnv loses the env it had. holds_creator_logins only
// ever becomes true here: what an earlier start left on the disk is still there.
func transitionResumeTx(ctx context.Context, tx pgx.Tx, sbx Sandbox, p ResumeParams, envSealed []byte, desired, reserved Resources, machineType, nodeID string, unsaved bool, pin environmentPin) (Sandbox, error) {
	var ttlSeconds any
	if p.TTL.Set && p.TTL.Seconds != nil {
		ttlSeconds = *p.TTL.Seconds
	}
	logins, err := pin.holdsLoginsTx(ctx, tx, sbx.CreatedBy)
	if err != nil {
		return Sandbox{}, err
	}
	logins = logins || p.Env.Set && len(p.Env.Values) > 0
	row := tx.QueryRow(ctx, `
		UPDATE sandboxes SET
			state = 'provisioning', version = version + 1,
			lifecycle_generation = lifecycle_generation + 1,
			machine_type = $3,
			desired_vcpus = $4, desired_memory_mib = $5, desired_disk_gib = $6,
			reserved_vcpus = $7, reserved_memory_mib = $14, reserved_disk_gib = $15,
			node_id = $8, kept_disk_unsaved = $16,
			stopped_at = NULL, error_reason = '',
			ssh_endpoint = NULL, ssh_host_key = NULL,
			environment_version_id = $17::uuid, no_env = $18,
			holds_creator_logins = holds_creator_logins OR $19,
			env_sealed = CASE WHEN $9 THEN $10 ELSE env_sealed END,
			ttl_seconds = CASE WHEN $11 THEN $12::integer ELSE ttl_seconds END,
			expires_at = CASE
				WHEN $11 THEN (
					CASE WHEN $12::integer IS NULL THEN NULL
					     ELSE now() + make_interval(secs => $12::integer) END)
				WHEN ttl_seconds IS NULL THEN NULL
				ELSE now() + make_interval(secs => ttl_seconds) END,
			updated_at = now()
		WHERE id = $1 AND owner_id = $2 AND version = $13
		  AND state IN ('archived', 'archiving') AND deleted_at IS NULL
		RETURNING `+sandboxCols,
		sbx.ID, sbx.OwnerID, machineType,
		desired.VCPUs, desired.MemoryMiB, desired.DiskGiB,
		reserved.VCPUs, nodeID,
		p.Env.Set || pin.noEnv && !sbx.NoEnv, envSealed,
		p.TTL.Set, ttlSeconds,
		sbx.Version, reserved.MemoryMiB, reserved.DiskGiB, unsaved,
		pin.versionID(), pin.noEnv, logins)
	out, err := scanSandbox(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return Sandbox{}, ErrConflict
	}
	if err != nil {
		return Sandbox{}, fmtError("accept resume transition", err)
	}
	return out, nil
}

// reserveResumeCapacityTx reserves add on the node under the same guarded
// UPDATE as create placement; a missing node row is reported separately from
// a full one so a resume with a lost node fails cleanly.
func reserveResumeCapacityTx(ctx context.Context, tx pgx.Tx, nodeID string, add Resources) error {
	tag, err := tx.Exec(ctx, `
		UPDATE nodes SET
			reserved_vcpus = reserved_vcpus + $2,
			reserved_memory_mib = reserved_memory_mib + $3,
			reserved_disk_gib = reserved_disk_gib + $4,
			updated_at = now()
		WHERE id = $1
		  AND reserved_vcpus + $2 <= total_vcpus
		  AND reserved_memory_mib + $3 <= total_memory_mib
		  AND reserved_disk_gib + $4 <= total_disk_gib`,
		nodeID, add.VCPUs, add.MemoryMiB, add.DiskGiB)
	if err != nil {
		return fmtError("resume reserve", err)
	}
	if tag.RowsAffected() == 0 {
		if err := noCapacityOrMissing(ctx, tx, nodeID); errors.Is(err, ErrNotFound) {
			return ErrNodeUnavailable
		} else {
			return err
		}
	}
	return nil
}

// takenOverDiskUnsavedTx is kept_disk_unsaved for a resume that takes over op,
// the active stop of the locked sandbox sbx: true unless op saved the disk.
//
// The proof is a completed generation of the chain cut by one of op's own jobs
// (a failed one is queued again as another job). Such a job cuts only after
// StopVM confirmed the VM off, and nothing starts the VM while op is active, so
// that generation is the disk. A newer number or time proves nothing: a
// periodic generation may complete after the stop was requested and still miss
// the last writes.
//
// A sandbox without disk_node_id was never ready since its disk was last only
// in the object store (the stop took over a restore on another node), so the
// store has all of its data and no mark is needed. Every other archiving row
// has one: since its creation, or from [Store.AcceptInternalStop].
func takenOverDiskUnsavedTx(ctx context.Context, tx pgx.Tx, sbx Sandbox, op StopOperation) (bool, error) {
	if sbx.DiskNodeID == nil && !sbx.KeptDiskUnsaved {
		return false, nil
	}
	var saved bool
	if err := tx.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM snapshots g JOIN jobs j ON j.id = g.job_id
			WHERE g.sandbox_id = $1 AND g.chain_id = $2
			  AND g.status = 'completed' AND g.purged_at IS NULL AND g.deleted_at IS NULL
			  AND j.kind = 'sandbox.stop' AND j.payload->>'OperationID' = $3)`,
		sbx.ID, sbx.ChainID, op.ID).Scan(&saved); err != nil {
		return false, fmtError("superseded stop's generation", err)
	}
	return !saved, nil
}

// supersedeStopTx ends the active stop because a resume took over the
// machine, cancels its still-queued job and returns the canonical updated
// operation.
func supersedeStopTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, op StopOperation) (StopOperation, error) {
	row := tx.QueryRow(ctx, `
		UPDATE stop_operations SET
			status = 'superseded', ended_at = now(), updated_at = now()
		WHERE id = $1 AND owner_id = $2 AND sandbox_id = $3
		  AND status IN ('pending', 'failing')
		RETURNING `+stopCols,
		op.ID, owner, op.SandboxID)
	superseded, err := scanStop(row)
	if err != nil {
		return StopOperation{}, errNoRows("supersede stop", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE jobs SET state = 'cancelled', updated_at = now()
		WHERE owner_id = $1 AND sandbox_id = $2 AND kind = 'sandbox.stop' AND state = 'queued'`,
		owner, op.SandboxID); err != nil {
		return StopOperation{}, fmtError("cancel stop jobs", err)
	}
	return superseded, nil
}

// latestProvisionStateTx returns the state of the canonical initial provision
// job, or "" when the sandbox never had one.
func latestProvisionStateTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID string) (JobState, error) {
	var state JobState
	err := tx.QueryRow(ctx, `
		SELECT state FROM jobs
		WHERE owner_id = $1 AND sandbox_id = $2 AND kind = 'sandbox.provision'
		ORDER BY created_at DESC, id DESC LIMIT 1`,
		owner, sandboxID).Scan(&state)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmtError("latest provision state", err)
	}
	return state, nil
}

// FinalizeResumeParams identifies the resume attempt one worker finalizes.
// Generation must be the generation from the [ResumePayload]; Version is the
// row version the worker loaded (0 skips the check).
type FinalizeResumeParams struct {
	Owner      uuid.UUID
	SandboxID  string
	Generation int64
	Version    int64
	// Hydrated reports that the READY VM of a cross-node resume is hydrated
	// (an eager restore); HydratedAt is when, zero meaning now(). A
	// same-node resume ignores both: it never changes the hydration state.
	Hydrated   bool
	HydratedAt time.Time
	// DiskScrubbed and LoginsWiped are as in [TransitionParams].
	DiskScrubbed bool
	LoginsWiped  bool
}

// FinalizeSandboxResume completes a resume after StartVM succeeded, fenced by
// the actual [JobResume] claim, the lifecycle generation from its payload and
// the row version. It moves a starting sandbox to ready and clears the stop
// timestamp, the good generation a failed VM left and kept_disk_unsaved: the
// disk booted. For a cross-node resume (payload FromManifest set) it also sets
// disk_node_id to the node the disk was restored on and the resume job's
// source generation as the restore source (the chunk collector keeps it; a
// job without one keeps the source admission recorded);
// with p.Hydrated it also sets hydrated_at, clears hydration_pending and
// records [EventSandboxHydrated], else the hydration watcher finishes the
// restore. A same-node resume leaves the hydration state alone: an
// unhydrated disk keeps hydrating. A stale generation, wrong state or version mismatch answers
// [ErrConflict]; a lost claim [ErrJobNotLeased]; a deleted or foreign sandbox
// [ErrNotFound].
func (s *Store) FinalizeSandboxResume(ctx context.Context, jobID uuid.UUID, worker string, token uuid.UUID, p FinalizeResumeParams) (Sandbox, error) {
	if p.Owner == uuid.Nil() {
		return Sandbox{}, ErrNoOwner
	}
	var out Sandbox
	err := s.runTx(ctx, "finalize sandbox resume", func(ctx context.Context, tx pgx.Tx) error {
		payload, err := lockJobKindFenceTx(ctx, tx, jobID, worker, token, p.Owner, p.SandboxID, JobResume)
		if err != nil {
			return err
		}
		if p.Generation <= 0 {
			return ErrConflict
		}
		claimed, err := decodeResumePayload(payload)
		if err != nil {
			return err
		}
		if claimed.Generation != p.Generation || claimed.VMID != p.SandboxID {
			return ErrInvalidJobPayload
		}
		sbx, err := sandboxRowForUpdateTx(ctx, tx, p.Owner, p.SandboxID)
		if err != nil {
			return err
		}
		if sbx.LifecycleGeneration != p.Generation {
			return ErrConflict
		}
		if !StartingState(sbx.State) {
			return ErrConflict
		}
		if p.Version != 0 && sbx.Version != p.Version {
			return ErrConflict
		}
		// A cross-node resume restored the disk on the payload's
		// node: it lives there now, hydrated or still hydrating.
		elsewhere := claimed.FromManifest != ""
		if elsewhere && derefString(sbx.NodeID) != claimed.NodeID {
			return ErrConflict
		}
		if p.DiskScrubbed {
			if err := scrubbedDiskTx(ctx, tx, p.SandboxID); err != nil {
				return err
			}
		}
		if p.LoginsWiped {
			if err := wipedLoginsTx(ctx, tx, p.SandboxID); err != nil {
				return err
			}
		}
		hydrated := elsewhere && p.Hydrated
		var hydratedAt any
		if hydrated && !p.HydratedAt.IsZero() {
			hydratedAt = p.HydratedAt
		}
		row := tx.QueryRow(ctx, `
			UPDATE sandboxes SET
				state = 'ready', version = version + 1,
				stopped_at = NULL, error_reason = '',
				disk_node_id = CASE WHEN $5 THEN node_id ELSE disk_node_id END,
				hydrated_at = CASE WHEN $7 THEN COALESCE($8::timestamptz, now()) ELSE hydrated_at END,
				hydration_pending = hydration_pending AND NOT $7,
				restore_source_generation_id = CASE WHEN $5
					THEN COALESCE((SELECT source_generation_id FROM jobs WHERE id = $6),
						restore_source_generation_id)
					ELSE restore_source_generation_id END,
				good_generation_id = NULL, kept_disk_unsaved = false,
				ssh_endpoint = NULL, ssh_host_key = NULL, updated_at = now()
			WHERE id = $1 AND owner_id = $2 AND version = $3
			  AND state IN ('provisioning', 'provisioned', 'cloning') AND lifecycle_generation = $4
			  AND deleted_at IS NULL
			RETURNING `+sandboxCols,
			p.SandboxID, p.Owner, sbx.Version, p.Generation, elsewhere, jobID, hydrated, hydratedAt)
		out, err = scanSandbox(row)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrConflict
		}
		if err != nil {
			return fmtError("finalize resume transition", err)
		}
		if err := insertStateEventTx(ctx, tx, out, sbx.State, EventInput{}); err != nil {
			return err
		}
		if hydrated {
			return insertEventTx(ctx, tx, out, EventInput{Type: EventSandboxHydrated})
		}
		return nil
	})
	if err != nil {
		return Sandbox{}, err
	}
	return out, nil
}

// decodeResumePayload decodes a claimed [JobResume] payload, failing closed
// on malformed content.
func decodeResumePayload(payload []byte) (ResumePayload, error) {
	var p ResumePayload
	if err := jsonUnmarshal(payload, &p); err != nil {
		return ResumePayload{}, ErrInvalidJobPayload
	}
	return p, nil
}
