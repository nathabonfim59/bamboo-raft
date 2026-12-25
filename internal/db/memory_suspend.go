package db

// Suspend and resume with a memory snapshot (Phase 5). A suspend is a stop
// that also asks the node to keep the guest's RAM: [Store.AcceptSandboxSuspend]
// writes the stop as every stop does, marks the operation and, when the node
// can keep memory, makes the snapshot's row with its key. A resume on the same
// node takes a kept row once ([Store.AcceptSandboxResume]); every other resume
// erases it. Every memory snapshot is used at most once: the accept moves its
// row from kept to resuming, and the resume job deletes it after StartVM.

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"
)

var (
	// ErrMemoryDisabled means the install keeps no memory snapshots
	// (-lifecycle.memory-snapshots off): a suspend is refused before anything
	// is written (409 memory_snapshots_disabled).
	ErrMemoryDisabled = errors.New("db: memory snapshots are disabled")
	// ErrMemoryNotAllowed means the sandbox may keep no memory: its account
	// has zero data retention on, or it was created with snapshots off. A
	// suspend is refused before anything is written (409 memory_not_allowed).
	ErrMemoryNotAllowed = errors.New("db: memory snapshots are not allowed for this sandbox")
)

// The server's own reasons for a memory snapshot that was not kept or not
// used; the node's come from VM.memory_refused.
const (
	// MemoryRefusedUnsupported: the node can't keep memory (no feature or no
	// key when the suspend was accepted, or SuspendVM UNIMPLEMENTED).
	MemoryRefusedUnsupported = "unsupported"
	// MemoryRefusedDisabled: the setting was off when the job ran or the
	// resume came.
	MemoryRefusedDisabled = "disabled"
	// MemoryRefusedNotAllowed: zero data retention on, or snapshots off, when
	// the job ran.
	MemoryRefusedNotAllowed = "not_allowed"
	// MemoryRefusedNoKey: the node's live key is not the one the snapshot's
	// row was made for (approval note a): no SuspendVM is sent.
	MemoryRefusedNoKey = "no_key"
	// MemoryRefusedVersion: at resume the node's live key is not the one the
	// snapshot was sealed for: no memory is sent, the disk boots.
	MemoryRefusedVersion = "version"
	// MemoryRefusedElsewhere: the resume runs on another node.
	MemoryRefusedElsewhere = "elsewhere"
	// MemoryRefusedResources: the resume changes the machine type or size.
	MemoryRefusedResources = "resources"
	// MemoryRefusedEnvironment: the resume changes the environment pin or the
	// env, or the sandbox is noEnv.
	MemoryRefusedEnvironment = "environment"
	// MemoryRefusedInterrupted: the suspend or the memory resume did not
	// finish (a resume took over an unfinished suspend, a retried resume
	// that sends no memory any more, a resume that failed).
	MemoryRefusedInterrupted = "interrupted"
	// MemoryRefusedNotKept: SuspendVM stopped the VM without keeping its RAM
	// and without saying why (it was stopped already).
	MemoryRefusedNotKept = "not_kept"
	// MemoryRefusedErased: the owner erased the snapshot through the API
	// (recorded during erase).
	MemoryRefusedErased = "erased"
	// MemoryRefusedDeleted: the sandbox was deleted (recorded during erase).
	MemoryRefusedDeleted = "deleted"
	// MemoryRefusedEnvironmentDeleted: the environment the snapshot's RAM had
	// (any version of it) was deleted (recorded during erase).
	MemoryRefusedEnvironmentDeleted = "environment_deleted"
	// MemoryRefusedGitCredentialDeleted: a git credential of the account was
	// deleted while the snapshot was made with git access (recorded during
	// erase).
	MemoryRefusedGitCredentialDeleted = "git_credential_deleted"
	// MemoryRefusedExpired: the snapshot's expiry passed (expires_at, by the
	// database's clock), found by the reaper or at the resume, or the stopped
	// sandbox's data expired or was deleted for retention. The row is erased.
	MemoryRefusedExpired = "expired"
	// MemoryRefusedEvicted: the stopped sandbox's disk was given up on its
	// node (disk pressure, rebalance, a lost node), so the RAM that belongs to
	// it goes too (recorded during erase).
	MemoryRefusedEvicted = "evicted"
	// MemoryRefusedNodeGone: the snapshot's node was forgotten (recorded
	// during erase).
	MemoryRefusedNodeGone = "node_gone"
	// MemoryRefusedNotRunning: a suspend came for a sandbox that was
	// stopping or stopped already by a stop that keeps no memory: nothing
	// runs to keep.
	MemoryRefusedNotRunning = "not_running"
	// MemoryRefusedNodeDisabled: the snapshot's node has memory snapshots
	// turned off (it reports no memory_snapshots: a budget of 0, its key
	// helper failing, or an older node), so it keeps none. The server records
	// it itself, never waiting for a reason from that node (it hides
	// VM.memory_refused); recorded during erase, suspend or resume.
	MemoryRefusedNodeDisabled = "node_disabled"
	// MemoryRefusedOtherPerson: an organization's sandbox is resumed by someone
	// other than the person who suspended it. The RAM can hold what that person
	// had open, so the disk boots.
	MemoryRefusedOtherPerson = "other_person"
	// MemoryRefusedSharing: the sandbox was shared or made private, so who may
	// use it changed (recorded during erase).
	MemoryRefusedSharing = "sharing_changed"
)

// Values of sandboxes.memory_restored_from.
const (
	MemoryRestoredMemory = "memory"
	MemoryRestoredDisk   = "disk"
)

// MemorySettings is the install's memory snapshot configuration as a suspend
// needs it.
type MemorySettings struct {
	// Enabled is -lifecycle.memory-snapshots.
	Enabled bool
	// Expiry is -lifecycle.memory-expiry: how long a kept snapshot waits.
	Expiry time.Duration
	// Retention, when positive, is the shortest time the install keeps a
	// stopped sandbox's data; a snapshot never outlives it.
	Retention time.Duration
	// Person is who suspends. The zero id is nobody: an organization's sandbox
	// then never goes on from this snapshot.
	Person uuid.UUID
}

// expiresAt is when a snapshot made at now expires.
func (m MemorySettings) expiresAt(now time.Time) time.Time {
	d := m.Expiry
	if m.Retention > 0 {
		d = min(d, m.Retention)
	}
	return now.Add(d)
}

// AcceptSandboxSuspend is [Store.AcceptSandboxStop] for a stop that keeps the
// guest's RAM: the same stop, the same job and the same answers, with
// stop_operations.memory set and, when the sandbox's node has
// [FeatureMemorySnapshots] and a memory key, the snapshot's row with a fresh
// key (state pending). A node without them gets the stop without a row; the
// job records why.
//
// Refused before anything is written: the setting off [ErrMemoryDisabled];
// zero data retention on, or a sandbox with snapshots off,
// [ErrMemoryNotAllowed].
func (s *Store) AcceptSandboxSuspend(ctx context.Context, owner uuid.UUID, sandboxID string, force bool, mem MemorySettings) (StopOperation, Sandbox, Job, bool, error) {
	return s.acceptSandboxStop(ctx, owner, sandboxID, 0, nil, force, &mem)
}

// memoryAllowedTx refuses a suspend of the locked sandbox that may keep no
// memory. The caller's transaction began with holdRetentionTx.
func memoryAllowedTx(ctx context.Context, tx pgx.Tx, sbx Sandbox) error {
	if !sbx.SnapshotsEnabled {
		return ErrMemoryNotAllowed
	}
	// Under the hold the accept took first (see lockRetentionTx): a ZDR
	// change waits for this suspend, or this suspend sees it.
	retention, err := readSandboxRetentionTx(ctx, tx, sbx.ID)
	if err != nil {
		return err
	}
	if retention.ZDR() {
		return ErrMemoryNotAllowed
	}
	return nil
}

// startSuspendTx marks the stop op of the locked sandbox sbx a suspend and
// makes the snapshot's row when the sandbox's node can keep memory; when it
// can't, it records the refusal unsupported, during suspend.
func (s *Store) startSuspendTx(ctx context.Context, tx pgx.Tx, sbx Sandbox, op StopOperation, mem MemorySettings) (StopOperation, error) {
	out, err := scanStop(tx.QueryRow(ctx, `
		UPDATE stop_operations SET memory = true, updated_at = now()
		WHERE id = $1 AND owner_id = $2
		RETURNING `+stopCols, op.ID, sbx.OwnerID))
	if err != nil {
		return StopOperation{}, fmtError("mark suspend", err)
	}
	// A row the sandbox still has belongs to a memory resume that has not
	// consumed it yet (resuming until ConsumeMemory, while the sandbox is
	// already in a starting state): that resume is overtaken, so the row is
	// erased (key gone, drop job queued) with interrupted during resume before
	// this suspend makes its own. Without this the insert below would hit the
	// one-row-per-sandbox rule and roll the whole stop back.
	old, held, err := lockedMemoryTx(ctx, tx, sbx.OwnerID, sbx.ID)
	if err != nil {
		return StopOperation{}, err
	}
	if held {
		if err := s.refuseMemoryTx(ctx, tx, sbx.OwnerID, sbx.ID, old.MemoryID, MemoryRefusedInterrupted, MemoryDuringResume); err != nil {
			return StopOperation{}, err
		}
	}
	// Which refusal the sandbox shows: this suspend's own (unsupported) wins
	// over the erase above, being the newer fact; otherwise the erase's record
	// stays and is not cleared. Only without either is the refusal of an
	// earlier suspend or resume cleared, as history. A node that can't keep
	// memory is known here, so its refusal is recorded here once: a retried
	// job could not tell it from a row it erased itself.
	nodeID := derefString(sbx.NodeID)
	var node Node
	if nodeID != "" {
		node, err = scanNode(tx.QueryRow(ctx, `SELECT `+nodeCols+` FROM nodes WHERE id = $1`, nodeID))
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return StopOperation{}, fmtError("suspend node", err)
		}
	}
	if !node.Has(FeatureMemorySnapshots) || node.MemoryKeyID == "" {
		// The job only stops the VM.
		return out, recordMemoryOutcomeTx(ctx, tx, sbx.OwnerID, sbx.ID, "", MemoryRefusedUnsupported, MemoryDuringSuspend)
	}
	if !held {
		if err := recordMemoryOutcomeTx(ctx, tx, sbx.OwnerID, sbx.ID, "", "", ""); err != nil {
			return StopOperation{}, err
		}
	}
	in := MemoryInsert{
		Owner: sbx.OwnerID, SandboxID: sbx.ID, NodeID: nodeID, NodeKeyID: node.MemoryKeyID,
		StopOperationID: op.ID, EnvironmentVersionID: sbx.EnvironmentVersionID,
	}
	if mem.Person != uuid.Nil() {
		in.StoppedBy = &mem.Person
	}
	if sbx.EnvironmentVersionID != nil {
		v, err := sandboxVersion(ctx, tx, sbx.OwnerID, sbx.ID, *sbx.EnvironmentVersionID)
		if err != nil {
			return StopOperation{}, err
		}
		in.EnvironmentID = &v.EnvironmentID
		// The guest may hold a git credential in its RAM when its helper was
		// on, or when it cloned repositories.
		in.GitAccess = v.RepositoryCount > 0 || v.PassGithub && !v.SafeForThirdParties
	}
	var now time.Time
	if err := tx.QueryRow(ctx, `SELECT now()`).Scan(&now); err != nil {
		return StopOperation{}, fmtError("suspend time", err)
	}
	in.ExpiresAt = mem.expiresAt(now)
	if _, err := s.insertMemoryTx(ctx, tx, in); err != nil {
		return StopOperation{}, err
	}
	return out, nil
}

// refuseMemoryTx records that a memory snapshot was not kept or not used:
// with a memoryID the row is erased ([Store.eraseMemoryTx]: the key goes, the
// node is asked to drop the file), then the refusal is recorded with during
// (one of the MemoryDuring values) instead of erase.
func (s *Store) refuseMemoryTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID, memoryID, reason, during string) error {
	if memoryID != "" {
		sel := MemorySelector{owner: &owner, sandboxID: sandboxID, memoryID: memoryID}
		if _, err := s.eraseMemoryTx(ctx, tx, sel, reason); err != nil {
			return err
		}
	}
	return recordMemoryOutcomeTx(ctx, tx, owner, sandboxID, "", reason, during)
}

// RecordMemoryRefusal is [Store.refuseMemoryTx] in a transaction of its own:
// the suspend or resume job's record of a snapshot it could not keep or use.
// An empty memoryID records the reason only (there is no row).
func (s *Store) RecordMemoryRefusal(ctx context.Context, owner uuid.UUID, sandboxID, memoryID, reason, during string) error {
	return s.runTx(ctx, "record memory refusal", func(ctx context.Context, tx pgx.Tx) error {
		return s.refuseMemoryTx(ctx, tx, owner, sandboxID, memoryID, reason, during)
	})
}

// MarkMemorySent records, before the stop job sends a SuspendVM with the
// snapshot's id and key, that they may reach the node: pending row only.
// [ErrNotFound] when there is no such row (erased meanwhile: the job's retry
// finds no row and only stops the VM). A key seals one file, so a retry that
// finds the mark never sends the same id and key again without asking the
// node first (see [Store.RenewMemoryKey]).
func (s *Store) MarkMemorySent(ctx context.Context, memoryID string) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE memory_snapshots SET suspend_sent_at = now()
		WHERE memory_id = $1 AND state = 'pending'`, memoryID)
	if err != nil {
		return fmtError("mark memory sent "+memoryID, err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// RenewMemoryKey replaces the pending snapshot oldMemoryID of a sandbox, whose
// id and key may have reached its node in a SuspendVM that did not stop the
// VM, by a row with a new memory id and a new key, in one transaction: the
// old row is deleted, a [JobMemoryDrop] is queued for oldMemoryID on its node
// (a delayed SuspendVM of the old id may still write a file; a drop of an id
// the VM does not hold changes nothing), and the new row keeps every other
// column (node, node key id, created_at, expiry, environment, git access,
// stop operation) with suspend_sent_at unset. No refusal is recorded: the
// suspend goes on with the new row, which it returns. [ErrNotFound] when the
// sandbox has no pending row with that id.
//
// Lock order: the sandbox row, then its memory row, as the other memory
// writers ([Store.eraseMemoryTx], the suspend and resume accepts).
func (s *Store) RenewMemoryKey(ctx context.Context, owner uuid.UUID, sandboxID, oldMemoryID string) (MemorySnapshot, error) {
	var out MemorySnapshot
	err := s.runTx(ctx, "renew memory key", func(ctx context.Context, tx pgx.Tx) error {
		var id string
		err := tx.QueryRow(ctx, `SELECT id FROM sandboxes WHERE id = $1 AND owner_id = $2 FOR UPDATE`,
			sandboxID, owner).Scan(&id)
		if err != nil {
			return errNoRows("renew memory key: lock sandbox", err)
		}
		old, ok, err := lockedMemoryTx(ctx, tx, owner, sandboxID)
		if err != nil {
			return err
		}
		if !ok || old.MemoryID != oldMemoryID || old.State != MemoryPending {
			return ErrNotFound
		}
		if _, err := tx.Exec(ctx, `DELETE FROM memory_snapshots WHERE memory_id = $1`, old.MemoryID); err != nil {
			return fmtError("renew memory key: delete "+old.MemoryID, err)
		}
		if err := enqueueMemoryDropTx(ctx, tx, owner, sandboxID, old.NodeID, old.MemoryID); err != nil {
			return err
		}
		memoryID, err := s.insertMemoryTx(ctx, tx, MemoryInsert{
			Owner: owner, SandboxID: sandboxID, NodeID: old.NodeID, NodeKeyID: old.NodeKeyID,
			EnvironmentID: old.EnvironmentID, EnvironmentVersionID: old.EnvironmentVersionID,
			GitAccess: old.GitAccess, StopOperationID: old.StopOperationID,
			ExpiresAt: old.ExpiresAt, CreatedAt: old.CreatedAt, StoppedBy: old.StoppedBy,
		})
		if err != nil {
			return err
		}
		out, err = scanMemory(tx.QueryRow(ctx, `
			SELECT `+memoryCols+` FROM memory_snapshots WHERE memory_id = $1`, memoryID))
		if err != nil {
			return fmtError("renew memory key: read "+memoryID, err)
		}
		return nil
	})
	if err != nil {
		return MemorySnapshot{}, err
	}
	return out, nil
}

// ConsumeMemory ends a memory resume after StartVM returned the READY VM, in
// one transaction: the snapshot's row is deleted (a plain delete: the node
// erased the file at that StartVM, whatever it booted, so no drop job), and
// the sandbox records restoredFrom ([MemoryRestoredMemory] or
// [MemoryRestoredDisk]) and refused, during resume; an empty refused clears
// the refusal (a resume without a snapshot uses [Store.RecordResumeFromDisk]
// instead, which keeps it). A row that is gone already (a repeat) changes nothing else.
func (s *Store) ConsumeMemory(ctx context.Context, owner uuid.UUID, sandboxID, memoryID, restoredFrom, refused string) error {
	return s.runTx(ctx, "consume memory", func(ctx context.Context, tx pgx.Tx) error {
		var suspendedAt *time.Time
		err := tx.QueryRow(ctx, `
			DELETE FROM memory_snapshots WHERE memory_id = $1 AND owner_id = $2 AND sandbox_id = $3
			RETURNING created_at`,
			memoryID, owner, sandboxID).Scan(&suspendedAt)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return fmtError("consume memory", err)
		}
		if err := recordMemoryOutcomeTx(ctx, tx, owner, sandboxID, restoredFrom, refused, MemoryDuringResume); err != nil {
			return err
		}
		if restoredFrom != MemoryRestoredMemory || suspendedAt == nil {
			return nil
		}
		// The suspend whose memory was restored: the command sweep tells a
		// command that lives on from one that died at an earlier stop.
		if _, err := tx.Exec(ctx, `
			UPDATE sandboxes SET memory_suspended_at = $3 WHERE id = $2 AND owner_id = $1`,
			owner, sandboxID, *suspendedAt); err != nil {
			return fmtError("record memory suspend time", err)
		}
		return nil
	})
}

// RecordResumeFromDisk is for a resume that carried no memory id (a plain one,
// or one the server refused memory for at accept time): it records that the
// resume reached READY from its disk, so [MemoryRestoredDisk] replaces what
// an earlier resume left. The refusal is kept as it is: a plain resume neither
// makes nor clears one, and the one recorded at accept time or at suspend
// still says why the last snapshot was not kept or not used. A repeat records the same again.
func (s *Store) RecordResumeFromDisk(ctx context.Context, owner uuid.UUID, sandboxID string) error {
	return s.runTx(ctx, "record resume from disk", func(ctx context.Context, tx pgx.Tx) error {
		return updateMemoryOutcomeTx(ctx, tx, owner, sandboxID, MemoryRestoredDisk, "", "", true)
	})
}

// memoryResume is what decides whether a resume may use a memory snapshot.
type memoryResume struct {
	State      MemoryState
	Enabled    bool   // the setting
	NotAllowed bool   // zero data retention on, or the sandbox has snapshots off
	Expired    bool   // the row's expires_at is at or before the database's now()
	RowNode    string // where the snapshot is
	ResumeNode string // where the resume boots
	SameShape  bool   // same machine type and resources
	RowPin     *uuid.UUID
	ResumePin  *uuid.UUID
	NoEnv      bool // the resume's sandbox is noEnv
	EnvChange  bool // the resume sets the env
	// Person is who resumes, and OtherPerson that an organization's sandbox was
	// suspended by somebody else.
	Person      uuid.UUID
	OtherPerson bool
}

// memoryUsable decides whether a resume uses its sandbox's snapshot; when not,
// reason says why (the row is erased with it).
func memoryUsable(in memoryResume) (bool, string) {
	switch {
	case in.State != MemoryKept:
		return false, MemoryRefusedInterrupted
	case !in.Enabled:
		return false, MemoryRefusedDisabled
	case in.NotAllowed:
		return false, MemoryRefusedNotAllowed
	case in.OtherPerson:
		return false, MemoryRefusedOtherPerson
	case in.Expired:
		return false, MemoryRefusedExpired
	case in.RowNode != in.ResumeNode:
		return false, MemoryRefusedElsewhere
	case !in.SameShape:
		return false, MemoryRefusedResources
	case in.NoEnv || in.EnvChange || !sameVersion(in.RowPin, in.ResumePin):
		return false, MemoryRefusedEnvironment
	}
	return true, ""
}

// lockedMemoryTx reads the locked sandbox's snapshot row, locked too; false
// when it has none.
func lockedMemoryTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID string) (MemorySnapshot, bool, error) {
	m, err := scanMemory(tx.QueryRow(ctx, `
		SELECT `+memoryCols+` FROM memory_snapshots WHERE owner_id = $1 AND sandbox_id = $2 FOR UPDATE`,
		owner, sandboxID))
	if errors.Is(err, pgx.ErrNoRows) {
		return MemorySnapshot{}, false, nil
	}
	if err != nil {
		return MemorySnapshot{}, false, fmtError("lock memory snapshot", err)
	}
	return m, true, nil
}

// resumeMemoryTx decides, in a resume's accept transaction, what becomes of
// the locked sandbox sbx's snapshot: a usable one is taken (kept → resuming,
// once) and its id returned; any other is erased with its reason, during
// resume. in carries what the resume decides; the row's own fields, its
// expiry and whether the sandbox may keep memory now are read here. The
// caller's transaction began with holdRetentionTx.
func (s *Store) resumeMemoryTx(ctx context.Context, tx pgx.Tx, sbx Sandbox, in memoryResume) (string, error) {
	m, ok, err := lockedMemoryTx(ctx, tx, sbx.OwnerID, sbx.ID)
	if err != nil || !ok {
		return "", err
	}
	in.State, in.RowNode, in.RowPin = m.State, m.NodeID, m.EnvironmentVersionID
	in.OtherPerson = sbx.Visibility != "" && (m.StoppedBy == nil || *m.StoppedBy != in.Person)
	// The database's clock, as the expiry was set by it: a resume between
	// the expiry and the reaper's tick finds the snapshot expired too.
	if err := tx.QueryRow(ctx, `SELECT expires_at <= now() FROM memory_snapshots WHERE memory_id = $1`,
		m.MemoryID).Scan(&in.Expired); err != nil {
		return "", fmtError("memory snapshot expiry", err)
	}
	// Zero data retention turned on, or snapshots off, since the suspend:
	// read again, under the hold the accept took first (see lockRetentionTx).
	retention, err := readSandboxRetentionTx(ctx, tx, sbx.ID)
	if err != nil {
		return "", err
	}
	in.NotAllowed = retention.ZDR() || !sbx.SnapshotsEnabled
	// memoryUsable's state case is the one rule that a snapshot is taken
	// once: the row is locked and read above, so only a kept row gets here.
	use, reason := memoryUsable(in)
	if !use {
		return "", s.refuseMemoryTx(ctx, tx, sbx.OwnerID, sbx.ID, m.MemoryID, reason, MemoryDuringResume)
	}
	tag, err := tx.Exec(ctx, `
		UPDATE memory_snapshots SET state = 'resuming' WHERE memory_id = $1`, m.MemoryID)
	if err != nil {
		return "", fmtError("take memory snapshot", err)
	}
	if n := tag.RowsAffected(); n != 1 {
		// The row is locked by this transaction: anything but one row is a
		// bug, never a lost race.
		return "", fmt.Errorf("db: take memory snapshot %s: %d rows changed, want 1", m.MemoryID, n)
	}
	return m.MemoryID, nil
}

// pinVersion is the version id of a resume's pin, nil without one.
func pinVersion(p environmentPin) *uuid.UUID {
	if p.version == nil {
		return nil
	}
	return &p.version.ID
}
