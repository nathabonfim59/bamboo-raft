package db

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// SandboxState values are the API Sandbox.state enum. Phase
// 0.5 uses Provisioning, Ready, Error and Cancelled; the rest exist so the
// column constraint covers the full wire enum.
type SandboxState string

const (
	StateInit         SandboxState = "init"
	StateProvisioning SandboxState = "provisioning"
	StateProvisioned  SandboxState = "provisioned"
	StateCloning      SandboxState = "cloning"
	StateReady        SandboxState = "ready"
	StateIdle         SandboxState = "idle"
	StateRunning      SandboxState = "running"
	StateArchiving    SandboxState = "archiving"
	StateArchived     SandboxState = "archived"
	StateError        SandboxState = "error"
	StateCancelled    SandboxState = "cancelled"
)

// ActiveStates returns the states in which a sandbox still holds a machine
// or is booting one; TTL expiry applies to these. A fresh slice every call:
// no package-level mutable state.
func ActiveStates() []SandboxState {
	return []SandboxState{
		StateProvisioning, StateProvisioned, StateCloning, StateReady, StateIdle, StateRunning,
	}
}

// StartingState reports whether a sandbox in the state is being started: it has
// or gets a machine, and nobody is let in yet.
func StartingState(state SandboxState) bool {
	switch state {
	case StateInit, StateProvisioning, StateProvisioned, StateCloning:
		return true
	default:
		return false
	}
}

// SandboxVisibility is who in an org wallet can use a sandbox. The empty value
// is a personal sandbox, which has no visibility setting.
type SandboxVisibility string

// The sandbox visibility values stored in sandboxes.visibility.
const (
	// VisibilityPrivate lets the creator use the sandbox and other members view it.
	VisibilityPrivate SandboxVisibility = "private"
	// VisibilityShared lets every org member use the sandbox unless it still
	// holds creator logins.
	VisibilityShared SandboxVisibility = "shared"
)

// Sandbox is one sandbox row. Plaintext env is not part of the row: it is
// sealed at rest (env_sealed) and leaves the package only for a node
// ([Store.DecryptSandboxEnvForNode]) or as names without values
// ([Store.SandboxVariableNames]), so no ordinary read, log line or error can
// leak it.
type Sandbox struct {
	ID          string
	OwnerID     uuid.UUID
	State       SandboxState
	MachineType string
	Name        string
	Labels      map[string]string
	NodeID      *string
	Reserved    Resources
	// Desired is the machine shape the sandbox was created, resumed or
	// resized to. It survives a stop, when only the compute part of
	// Reserved is released, and is what a same-node resume reserves again.
	Desired Resources
	// TTLSeconds is the configured auto-stop duration, independent of the
	// absolute deadline in ExpiresAt. A resume resets ExpiresAt from it.
	TTLSeconds *int
	// Subdomain is the sandbox's globally unique public label, or nil
	// before one is assigned.
	Subdomain *string
	// StoppedAt is when the sandbox reached archived, nil while running.
	StoppedAt *time.Time
	// StopOperationID points at the latest durable stop request, kept even
	// after that stop ends.
	StopOperationID *string
	// LifecycleGeneration identifies the current boot attempt. Each
	// accepted resume increments it; resume and provision workers may only
	// act for the generation in their payload.
	LifecycleGeneration int64
	Version             int64
	ExpiresAt           *time.Time
	ErrorReason         string
	// SnapshotID pins the immutable saved-snapshot generation a restore was
	// accepted from. SnapshotPin stays true until the restore is confirmed
	// ready or its reservation is released after a confirmed DeleteVM.
	SnapshotID     *uuid.UUID
	SnapshotPin    bool
	FromSnapshotID string
	// FromManifestKey is the object-store generation manifest the first boot
	// restores the disk from; empty for a fresh disk or a node-local restore.
	FromManifestKey string
	// ChainID names the sandbox's current snapshot chain. Resume and
	// recovery continue it; a fork or create starts a new one.
	ChainID uuid.UUID
	// SnapshotsEnabled is false for sandboxes created with snapshots off: the
	// worker never uploads their disk.
	SnapshotsEnabled bool
	// Monitoring is false for sandboxes created (or forked) with monitoring
	// off: no command or process output, process list or sample is kept for
	// them, and their history, processes and metrics reads answer 409.
	Monitoring bool
	// NextSnapshotAt is when the snapshot worker should take the next
	// generation; nil means due now.
	NextSnapshotAt *time.Time
	// DiskNodeID is the node holding the disk locally; nil means the disk only
	// exists in the object store.
	DiskNodeID *string
	// HydratedAt, DataExpiredAt and LastRecoverAt record disk hydration from
	// the object store, expiry of the stored data and the last recovery.
	// HydratedAt is nil while a restore is pending and for a sandbox that
	// never restored.
	HydratedAt, DataExpiredAt, LastRecoverAt *time.Time
	// HydrationPending is true from the admission of a restore from the
	// object store until its disk is fully local (the node reported the VM
	// hydrated). A sandbox that restored nothing is never pending.
	HydrationPending bool
	// KeptDiskUnsaved is true while the stopped disk on DiskNodeID holds
	// writes that no completed generation has: the server archived the sandbox
	// itself and could not snapshot the disk. The sandbox then only resumes on
	// that node and its disk is never evicted. READY clears it, and so does a
	// later stop that saved the disk.
	KeptDiskUnsaved bool
	// EnvironmentVersionID is the pinned environment version; nil for a noEnv
	// sandbox and for one from before migration 00026. NoEnv is one-way.
	EnvironmentVersionID *uuid.UUID
	NoEnv                bool
	// EnvironmentRevision is the last revision committed for an
	// ApplyEnvironment call, EnvDelivery how variables reach the guest, and
	// Disk what the disk may still hold of an environment (see
	// start_environment.go).
	EnvironmentRevision int64
	EnvDelivery         EnvDelivery
	Disk                DiskRecord
	// EnvApplyingVersionID is set from the commit of an upgrade's revision until
	// its outcome is recorded: a call may have put this version in force in the
	// running VM although the pin names another (environment_upgrade.go).
	EnvApplyingVersionID *uuid.UUID
	// SSH is the endpoint+host-key pair a successful AddSSHKey produced for
	// the current boot. It is nil until the API stores one and is cleared by
	// every state change that leaves the ready-ish states.
	SSH *SSHAccess
	// Degraded is set while the sandbox is running but its node cannot fully
	// reach the guest agent; nil means healthy. It is cleared by every change
	// that ends the boot (see health.go).
	Degraded *Degradation
	// MachineID is the sandbox's 32-hex machine id, assigned once when the row
	// is made and never changed; empty for a sandbox from before Phase 5
	// (migration 00036), which keeps the machine id and hostname of its disk.
	MachineID string
	// CreatedBy is the person who made the sandbox; OwnerID remains the wallet.
	CreatedBy      uuid.UUID
	CreatedByKeyID *uuid.UUID
	// Visibility is empty for a personal sandbox. MadePrivate records an
	// unshare, HoldsCreatorLogins restricts teammates to view, and WipePending
	// says a later start must erase those logins ([Sandbox.WipesLogins]).
	// ForeignLogins says that they may be somebody else's than the creator's.
	Visibility         SandboxVisibility
	MadePrivate        bool
	HoldsCreatorLogins bool
	WipePending        bool
	ForeignLogins      bool
	CreatedAt          time.Time
	UpdatedAt          time.Time
	DeletedAt          *time.Time
}

// String renders the row without payload contents.
func (s Sandbox) String() string {
	var b strings.Builder
	b.WriteString(s.ID)
	b.WriteString(" state=")
	b.WriteString(string(s.State))
	if s.NodeID != nil {
		b.WriteString(" node=")
		b.WriteString(*s.NodeID)
	}
	if s.DeletedAt != nil {
		b.WriteString(" deleted")
	}
	return b.String()
}

const sandboxCols = `id, owner_id, state, machine_type, name, labels, node_id,
	reserved_vcpus, reserved_memory_mib, reserved_disk_gib,
	desired_vcpus, desired_memory_mib, desired_disk_gib,
	ttl_seconds, subdomain, stopped_at, stop_operation_id, lifecycle_generation,
	version, expires_at, error_reason, snapshot_id, snapshot_pin, from_snapshot_id,
	created_at, updated_at, deleted_at, ssh_endpoint, ssh_host_key,
	chain_id, snapshots_enabled, next_snapshot_at, disk_node_id,
	hydrated_at, data_expired_at, last_recover_at, from_manifest_key, hydration_pending,
	health, health_reason, degraded_since, kept_disk_unsaved,
	environment_version_id, no_env, environment_revision, env_delivery,
	disk_env_versions::text[], disk_foreign, monitoring, env_applying_version_id, machine_id,
	created_by, created_by_key_id, visibility, made_private, holds_creator_logins, wipe_pending,
	foreign_logins`

func scanSandbox(row scanner) (Sandbox, error) {
	var (
		s            Sandbox
		labels       []byte
		reservedVCPU int64
		reservedMem  int64
		reservedDisk int64
		desiredVCPU  int64
		desiredMem   int64
		desiredDisk  int64
		sshEndpoint  *string
		sshHostKey   *string
		health       *string
		healthReason *string
		degradedAt   *time.Time
		diskVersions []string
		machineID    *string
		visibility   *string
	)
	err := row.Scan(&s.ID, &s.OwnerID, &s.State, &s.MachineType, &s.Name,
		&labels, &s.NodeID,
		&reservedVCPU, &reservedMem, &reservedDisk,
		&desiredVCPU, &desiredMem, &desiredDisk,
		&s.TTLSeconds, &s.Subdomain, &s.StoppedAt, &s.StopOperationID,
		&s.LifecycleGeneration,
		&s.Version, &s.ExpiresAt, &s.ErrorReason,
		&s.SnapshotID, &s.SnapshotPin, &s.FromSnapshotID,
		&s.CreatedAt, &s.UpdatedAt, &s.DeletedAt,
		&sshEndpoint, &sshHostKey,
		&s.ChainID, &s.SnapshotsEnabled, &s.NextSnapshotAt, &s.DiskNodeID,
		&s.HydratedAt, &s.DataExpiredAt, &s.LastRecoverAt, &s.FromManifestKey, &s.HydrationPending,
		&health, &healthReason, &degradedAt, &s.KeptDiskUnsaved,
		&s.EnvironmentVersionID, &s.NoEnv, &s.EnvironmentRevision, &s.EnvDelivery,
		&diskVersions, &s.Disk.Foreign, &s.Monitoring, &s.EnvApplyingVersionID, &machineID,
		&s.CreatedBy, &s.CreatedByKeyID, &visibility, &s.MadePrivate, &s.HoldsCreatorLogins, &s.WipePending,
		&s.ForeignLogins)
	if err != nil {
		return Sandbox{}, err
	}
	if machineID != nil {
		s.MachineID = *machineID
	}
	if visibility != nil {
		s.Visibility = SandboxVisibility(*visibility)
	}
	if s.Disk.Versions, err = parseUUIDs(diskVersions); err != nil {
		return Sandbox{}, err
	}
	if health != nil {
		d := &Degradation{}
		if healthReason != nil {
			d.Reason = *healthReason
		}
		if degradedAt != nil {
			d.Since = *degradedAt
		}
		s.Degraded = d
	}
	s.Reserved = Resources{VCPUs: uint32(reservedVCPU), MemoryMiB: uint64(reservedMem), DiskGiB: uint64(reservedDisk)}
	s.Desired = Resources{VCPUs: uint32(desiredVCPU), MemoryMiB: uint64(desiredMem), DiskGiB: uint64(desiredDisk)}
	if s.Labels, err = unmarshalStringMap(labels); err != nil {
		return Sandbox{}, err
	}
	if sshEndpoint != nil || sshHostKey != nil {
		// The schema keeps the pair together; fail closed rather than
		// exposing a host key without its endpoint.
		if sshEndpoint == nil || sshHostKey == nil {
			return Sandbox{}, errors.New("db: corrupt sandbox ssh metadata")
		}
		s.SSH = &SSHAccess{Endpoint: *sshEndpoint, HostKey: *sshHostKey}
	}
	return s, nil
}

// CreateSandboxParams is the input of the atomic sandbox creation. The
// caller generates ID (ids.Sandbox) and chooses NodeID from candidate nodes;
// the reservation is re-verified inside the transaction. Env is plaintext
// input only: the store seals it before persisting, and it never reaches
// jobs, events or errors.
//
// TTLSeconds and ExpiresAt are mutually exclusive: TTLSeconds is the
// API-facing duration captured at admission, and the database computes
// expires_at from the same now() as created_at. ExpiresAt remains for legacy
// callers that already carry an absolute deadline.
type CreateSandboxParams struct {
	ID          string
	Owner       uuid.UUID
	MachineType string
	Name        string
	Labels      map[string]string
	Env         map[string]string
	// Subdomain, when set, stores a caller-chosen subdomain instead of a
	// generated one: it is validated like a PATCH subdomain
	// ([ErrInvalidSubdomain]) and a collision answers [ErrSubdomainTaken]
	// rather than triggering a retry.
	Subdomain   *string
	ExpiresAt   *time.Time
	TTLSeconds  *int
	NodeID      string
	Reserve     Resources
	MaxAttempts int

	// TakePool asks for a ready pool VM of MachineType sized exactly
	// Reserve (see [takePoolVMTx]) on a node whose inventory is newer than
	// PoolFresh, not stale for PoolMaxAge (-pool.max-age, required). With one, the sandbox gets the pool VM's id, node and
	// machine id (ID and NodeID are replaced; env and setup are sealed to the
	// new id) and the provision job assigns the VM instead of creating one.
	// Without one the create answers [ErrNoPoolVM] and writes nothing. Only
	// for a create from nothing: not with Restore, FromManifest, ShareID or
	// HostedPorts (whose tokens are bound to the id the caller minted).
	TakePool   bool
	PoolFresh  time.Duration
	PoolMaxAge time.Duration
	// PoolAgents is the server's canonical -pool.agents: a take only hands out
	// a VM installed with exactly that set ([PoolVM.Agents]).
	PoolAgents string
	// YieldPool lets the reservation on NodeID, when the node is full, give
	// up ready pool VMs on it (see [yieldPoolTx]); the provision job deletes
	// them before its CreateVM.
	YieldPool bool

	// SnapshotsEnabled turns periodic object-store snapshots on or off for
	// the sandbox; nil means on.
	SnapshotsEnabled *bool
	// Monitoring turns the recording of command and process output on or off
	// for the sandbox. nil takes the setting a copy of the same account was made
	// with (Restore, FromManifest); without one, or with a copy of another
	// account, it means on.
	Monitoring *bool

	// CreatedBy is the person making the sandbox. Its zero value means Owner,
	// which keeps internal personal-wallet callers compatible.
	CreatedBy uuid.UUID
	// Visibility is empty for a personal sandbox and private or shared for an
	// org sandbox.
	Visibility SandboxVisibility
	// CreatedByKeyID is the api_keys row of the key that made the request; nil
	// for no key.
	CreatedByKeyID *uuid.UUID

	// IdempotencyKey and RequestSHA256 together opt into exactly-once
	// create. RequestSHA256 is the hash of the raw request body.
	IdempotencyKey string
	RequestSHA256  []byte

	// Restore, when set, creates the sandbox from one immutable saved
	// snapshot generation. The transaction locks and revalidates the row
	// (owner, ready, not retired or deleted, same node and artifact id) and
	// increments its pin counter before the reservation. NodeID must be the
	// artifact's recorded node.
	Restore *SnapshotSource

	// FromManifest, when set, creates the sandbox from one completed
	// object-store generation: the row keeps the manifest key, starts with
	// hydration_pending set and SourceGenerationID (which must name the
	// generation whose manifest_key is FromManifest) as its restore source,
	// and the provision job boots CreateVM from_manifest and records
	// SourceGenerationID too, so the chunk collector keeps its chunks while
	// the job is active and the restore hydrates. The
	// transaction locks the generation row FOR SHARE and refuses with
	// [ErrSnapshotNotFound] unless it is completed, unpurged and has that
	// manifest key, and with [ErrSnapshotDiskTooSmall] when Reserve.DiskGiB
	// is smaller than its disk. A generation its owner deleted is refused
	// too, unless the create restores through a ready saved snapshot of it
	// (SavedSnapshotID, or the one ShareID deploys). It does NOT check the
	// generation's owner:
	// the caller authorizes the source (a share deploys another account's
	// generation). Exclusive with Restore.
	FromManifest       string
	SourceGenerationID *uuid.UUID

	// SavedSnapshotID, when set with FromManifest, is the saved_snapshots
	// row the generation was resolved from (the name's current row at
	// admission). The sandbox records it so its restores use, and the
	// owner's own restores teach, that snapshot's prefetch list. It is kept
	// only if the row still points at SourceGenerationID.
	SavedSnapshotID *uuid.UUID

	// ShareID, when set, is the snapshot_shares row that authorized a
	// cross-account restore. The create records one use of it in the same
	// transaction (a code revoked meanwhile answers [ErrSnapshotNotFound]).
	ShareID string

	// HostedPorts are hosted with the sandbox, in the same transaction. The
	// ports must be distinct and at most [MaxHostedPorts].
	HostedPorts []HostedPortSpec

	// Environment chooses the environment version to pin: its latest, or the
	// default environment's. An unknown name answers [ErrUnknownEnvironment];
	// variables that are too many or too large together with Env answer a
	// *[environments.ValidationError]. A copy of a noEnv sandbox is noEnv
	// whatever is asked.
	Environment EnvironmentChoice
	// Setup is what the first start does once.
	Setup SetupInput
}

// MaxTTLSeconds is the Phase 0.5 upper bound for create TTLSeconds (30
// days). The API layer may apply a tighter configured limit; the
// store still refuses anything outside this absolute range.
const MaxTTLSeconds = 30 * 24 * 60 * 60

// ErrInvalidTTL rejects TTL inputs that are non-positive, out of range or
// supplied together with a legacy absolute ExpiresAt.
var ErrInvalidTTL = errors.New("db: invalid sandbox ttl")

// ValidateTTLSeconds checks the API-facing duration source. Callers that
// also accept ExpiresAt must reject the simultaneous form themselves (the
// store does it too).
func ValidateTTLSeconds(ttl *int) error {
	if ttl == nil {
		return nil
	}
	if *ttl <= 0 || *ttl > MaxTTLSeconds {
		return ErrInvalidTTL
	}
	return nil
}

// validateTTL rejects a create that mixes duration and absolute expiry, or
// carries an out-of-range duration.
func validateTTL(expiresAt *time.Time, ttl *int) error {
	if ttl == nil {
		return nil
	}
	if expiresAt != nil {
		return ErrInvalidTTL
	}
	return ValidateTTLSeconds(ttl)
}

// CreateSandboxResult is what one accepted create produced. Replayed is true
// when the idempotency key already existed: no new rows were written and
// Sandbox is the previously created sandbox.
type CreateSandboxResult struct {
	Sandbox  Sandbox
	Job      Job
	Replayed bool
}

// idempotencyRetention is how long create keys are kept (v1 API: 24 hours).
const idempotencyRetention = 24 * time.Hour

// CreateSandbox atomically reserves capacity on the chosen node, writes the
// sandbox, its first event and the provision job, and (when requested) the
// idempotency key. Creates with the same owner and key serialize on a
// transaction-scoped advisory lock before capacity is touched, so a duplicate
// racing the create that consumed the last slot replays the winner instead of
// answering no-capacity. A repeated key with the same request hash replays the
// original sandbox; a repeated key with a different hash answers
// [ErrIdempotencyReused]; the unique-key guard still answers
// [ErrIdempotencyInProgress] if an unserialized writer wins the insert (map it
// to API 409 idempotency_in_progress).
func (s *Store) CreateSandbox(ctx context.Context, p CreateSandboxParams) (CreateSandboxResult, error) {
	prep, err := s.prepareCreate(p)
	if err != nil {
		return CreateSandboxResult{}, err
	}
	if err := s.ensurePinnable(ctx, prep.p.Owner, prep.p.Environment); err != nil {
		return CreateSandboxResult{}, err
	}
	var out CreateSandboxResult
	err = s.runTx(ctx, "create sandbox", func(ctx context.Context, tx pgx.Tx) error {
		// Replay lives inside the capacity transaction, after a per
		// owner+key advisory lock: a racing duplicate waits here and
		// then replays, never competing for the slot the winner took.
		if prep.p.IdempotencyKey != "" {
			if err := lockCreateKeyTx(ctx, tx, prep.p.Owner, prep.p.IdempotencyKey); err != nil {
				return err
			}
			res, found, err := s.replayCreateTx(ctx, tx, prep.p)
			if err != nil {
				return err
			}
			if found {
				out = res
				return nil
			}
		}
		// After the replay: a replayed create starts nothing and counts
		// nothing.
		account, err := s.lockQuotaTx(ctx, tx, prep.p.Owner)
		if err != nil {
			return err
		}
		member, err := lockMemberCapTx(ctx, tx, prep.p.Owner, prep.p.CreatedBy)
		if err != nil {
			return err
		}
		if err := member.requireMember(); err != nil {
			return err
		}
		res, err := s.createSandboxTx(ctx, tx, prep)
		if err != nil {
			return err
		}
		if err := admitStartsTx(ctx, tx, account, startCreate, res.Sandbox); err != nil {
			return err
		}
		if err := member.admitTx(ctx, tx, res.Sandbox); err != nil {
			return err
		}
		out = res
		if prep.p.IdempotencyKey != "" {
			// The key names the sandbox made: a pool take's id, not the one
			// the caller minted.
			keyed := prep.p
			keyed.ID = res.Sandbox.ID
			return insertCreateKeyTx(ctx, tx, keyed, nil)
		}
		return nil
	})
	if err != nil {
		return CreateSandboxResult{}, err
	}
	return out, nil
}

// preparedCreate is one validated create with its sealed env and encoded
// labels, ready for [createSandboxTx].
type preparedCreate struct {
	p         CreateSandboxParams
	labels    string
	envSealed []byte
}

// prepareCreate validates and encodes one create outside any transaction and
// fills its defaults.
func (s *Store) prepareCreate(p CreateSandboxParams) (preparedCreate, error) {
	if p.CreatedBy == uuid.Nil() {
		p.CreatedBy = p.Owner
	}
	if p.Visibility != "" && p.Visibility != VisibilityPrivate && p.Visibility != VisibilityShared {
		return preparedCreate{}, errors.New("db: invalid sandbox visibility")
	}
	if err := validateTTL(p.ExpiresAt, p.TTLSeconds); err != nil {
		return preparedCreate{}, err
	}
	if p.Restore != nil && p.FromManifest != "" {
		return preparedCreate{}, errors.New("db: create sandbox takes a saved snapshot or a manifest, not both")
	}
	if (p.FromManifest == "") != (p.SourceGenerationID == nil) {
		return preparedCreate{}, errors.New("db: create from a manifest needs both the manifest key and its generation id")
	}
	if err := validateCreateHostedPorts(p.HostedPorts); err != nil {
		return preparedCreate{}, err
	}
	labels, err := marshalStringMap(p.Labels)
	if err != nil {
		return preparedCreate{}, err
	}
	if p.Subdomain != nil {
		if err := ValidateSubdomain(*p.Subdomain); err != nil {
			return preparedCreate{}, err
		}
	}
	envSealed, err := s.sealEnv(p.Env, p.Owner, p.ID)
	if err != nil {
		return preparedCreate{}, err
	}
	if p.MachineType == "" {
		p.MachineType = "default"
	}
	if p.MaxAttempts <= 0 {
		p.MaxAttempts = DefaultMaxAttempts
	}
	return preparedCreate{p: p, labels: labels, envSealed: envSealed}, nil
}

// createSandboxTx reserves capacity on the chosen node and writes the
// sandbox, its first event and the provision job inside the caller's
// transaction. The idempotency key is the caller's.
func (s *Store) createSandboxTx(ctx context.Context, tx pgx.Tx, prep preparedCreate) (CreateSandboxResult, error) {
	p := prep.p
	var out CreateSandboxResult

	// A pool take comes first and replaces the id and the node: everything
	// below writes the pool VM's id.
	var pooled *PoolVM
	if p.TakePool {
		if p.Restore != nil || p.FromManifest != "" || p.ShareID != "" || len(p.HostedPorts) > 0 || p.YieldPool {
			return CreateSandboxResult{}, errors.New("db: only a create from nothing may take a pool vm")
		}
		vm, err := takePoolVMTx(ctx, tx, p.MachineType, p.Reserve, p.PoolFresh, p.PoolMaxAge, p.PoolAgents)
		if err != nil {
			return CreateSandboxResult{}, err
		}
		pooled = &vm
		p.ID, p.NodeID, p.Reserve = vm.ID, vm.NodeID, vm.Reserved
		if prep.envSealed, err = s.sealEnv(p.Env, p.Owner, p.ID); err != nil {
			return CreateSandboxResult{}, err
		}
	}

	// The account's snapshots and monitoring defaults, read under the lock a
	// change of them waits for (accountDefaultsTx).
	var err error
	if p.SnapshotsEnabled, p.Monitoring, err = accountDefaultsTx(ctx, tx, p.CreatedBy, p.SnapshotsEnabled, p.Monitoring); err != nil {
		return CreateSandboxResult{}, err
	}

	// A restore pins its exact generation before anything else so the
	// artifact cannot be retired and cleaned up while this transaction is
	// still reserving capacity.
	var (
		snapshotRowID  *uuid.UUID
		fromSnapshotID string
		// A fresh disk holds nothing of an environment.
		disk           = DiskRecord{Versions: []uuid.UUID{}}
		inheritedNoEnv bool
		// What a create that names no setting gets.
		monitoring = true
	)
	if p.Restore != nil {
		snapshot, err := lockRestoreSourceTx(ctx, tx, p.Owner, p.NodeID, p.Reserve, *p.Restore)
		if err != nil {
			return CreateSandboxResult{}, err
		}
		rowID := snapshot.ID
		snapshotRowID = &rowID
		fromSnapshotID = snapshot.ArtifactID
		copied, err := savedDiskTx(ctx, tx, rowID)
		if err != nil {
			return CreateSandboxResult{}, err
		}
		disk, inheritedNoEnv = copied.recordFor(p.Owner), copied.noEnv
		monitoring = copied.monitoringFor(p.Owner)
	}
	var (
		image       string
		sourceOwner any // the generation's owner (prefetch source lookup); nil without a manifest
	)
	if p.FromManifest != "" {
		var (
			genOwner uuid.UUID
			err      error
		)
		if image, genOwner, err = lockGenerationSourceTx(ctx, tx, *p.SourceGenerationID, p.FromManifest, p.Reserve,
			p.SavedSnapshotID, p.ShareID); err != nil {
			return CreateSandboxResult{}, err
		}
		sourceOwner = genOwner
		// A generation may belong to another account only through an
		// active share code, checked and use-counted here in the same
		// transaction. Without one it is indistinguishable from a missing
		// generation.
		if p.ShareID != "" {
			if err := consumeSnapshotGenerationShareTx(ctx, tx, p.ShareID, genOwner, *p.SourceGenerationID); err != nil {
				return CreateSandboxResult{}, err
			}
		} else if genOwner != p.Owner {
			return CreateSandboxResult{}, ErrSnapshotNotFound
		}
		copied, err := generationDiskTx(ctx, tx, *p.SourceGenerationID)
		if err != nil {
			return CreateSandboxResult{}, err
		}
		if err := savedMonitoringTx(ctx, tx, &copied, p.SavedSnapshotID, *p.SourceGenerationID); err != nil {
			return CreateSandboxResult{}, err
		}
		disk, inheritedNoEnv = copied.recordFor(p.Owner), copied.noEnv
		monitoring = copied.monitoringFor(p.Owner)
	}
	pin, err := pinCreateTx(ctx, tx, pinFor{wallet: p.Owner, creator: p.CreatedBy}, p.Environment, inheritedNoEnv)
	if err != nil {
		return CreateSandboxResult{}, err
	}
	if err := s.checkMergedEnvTx(ctx, tx, pin, func() (map[string]string, error) { return p.Env, nil }); err != nil {
		return CreateSandboxResult{}, err
	}
	pinLogins, err := pin.holdsLoginsTx(ctx, tx, p.CreatedBy)
	if err != nil {
		return CreateSandboxResult{}, err
	}
	savedCopy := snapshotRowID
	if savedCopy == nil {
		savedCopy = p.SavedSnapshotID
	}
	copyLogins, err := copiedLoginsTx(ctx, tx, p.Owner, p.CreatedBy, p.SourceGenerationID, snapshotRowID)
	if err != nil {
		return CreateSandboxResult{}, err
	}
	holdsLogins := len(p.Env) > 0 || pinLogins || copyLogins.holds

	// Capacity next: the node row lock serializes concurrent reservations
	// for the same node. A pool take already holds its VM's reservation.
	var yielded []string
	if pooled == nil {
		if yielded, err = reserveCreateTx(ctx, tx, p.NodeID, p.Reserve, p.YieldPool); err != nil {
			return CreateSandboxResult{}, err
		}
	}
	payload, err := marshalJobPayload(ProvisionPayload{
		NodeID:       p.NodeID,
		Resources:    p.Reserve,
		FromSnapshot: fromSnapshotID,
		FromManifest: p.FromManifest,
		Image:        image,
		FromPool:     pooled != nil,
		YieldPool:    yielded,
	})
	if err != nil {
		return CreateSandboxResult{}, err
	}

	machineID, err := newMachineID()
	if err != nil {
		return CreateSandboxResult{}, err
	}
	if pooled != nil {
		machineID = pooled.MachineID
	}

	var expires any
	if p.ExpiresAt != nil {
		expires = *p.ExpiresAt
	}
	var ttl any
	if p.TTLSeconds != nil {
		ttl = *p.TTLSeconds
	}
	var snapshotArg any
	if snapshotRowID != nil {
		snapshotArg = *snapshotRowID
	}
	var visibility any
	if p.Visibility != "" {
		visibility = p.Visibility
	}
	out.Sandbox, err = s.insertSandboxSlugTx(ctx, tx, "create sandbox", p.Subdomain, func(subdomain string) (Sandbox, error) {
		row := tx.QueryRow(ctx, `
			INSERT INTO sandboxes (id, owner_id, state, machine_type, name, labels, env_sealed,
				node_id, reserved_vcpus, reserved_memory_mib, reserved_disk_gib,
				desired_vcpus, desired_memory_mib, desired_disk_gib,
				expires_at, ttl_seconds,
				snapshot_id, snapshot_pin, from_snapshot_id,
				chain_id, snapshots_enabled, disk_node_id, from_manifest_key,
				hydration_pending, restore_source_generation_id,
				from_saved_snapshot_id, from_share_id, subdomain, created_at,
				environment_version_id, no_env, disk_env_versions, disk_foreign, monitoring, machine_id,
				created_by, visibility, holds_creator_logins, created_by_key_id, wipe_pending, foreign_logins)
			VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7, $8, $9, $10, $11,
				$9, $10, $11,
				CASE WHEN $12::integer IS NULL THEN $13 ELSE now() + make_interval(secs => $12::integer) END,
				$12,
				$14, $15, $16,
				$17, COALESCE($18::boolean, true), $8, $19,
				$20::uuid IS NOT NULL, $20,
				-- the saved snapshot row admission resolved, kept only if it still
				-- is the generation's own row of the generation's owner; it
				-- decides whose prefetch list a restore uses
				(SELECT sv.id FROM saved_snapshots sv
				 WHERE sv.id = $21::uuid AND sv.generation_id = $20 AND sv.owner_id = $22::uuid),
				NULLIF($23::text, ''), $24, now(),
				$25::uuid, $26, $27::text[]::uuid[], $28, COALESCE($29::boolean, $30::boolean), $31,
				$32, $33, $34, $35, $36, $36)
			RETURNING `+sandboxCols,
			p.ID, p.Owner, StateProvisioning, p.MachineType, p.Name, prep.labels, prep.envSealed,
			p.NodeID, p.Reserve.VCPUs, p.Reserve.MemoryMiB, p.Reserve.DiskGiB, ttl, expires,
			snapshotArg, p.Restore != nil, fromSnapshotID, uuid.NewV7(), p.SnapshotsEnabled, p.FromManifest,
			p.SourceGenerationID, p.SavedSnapshotID, sourceOwner, p.ShareID, subdomain,
			pin.versionID(), pin.noEnv, uuidTexts(disk.Versions), disk.Foreign, p.Monitoring, monitoring, machineID,
			p.CreatedBy, visibility, holdsLogins, p.CreatedByKeyID, copyLogins.wipe)
		return scanSandbox(row)
	})
	if err != nil {
		return CreateSandboxResult{}, err
	}
	if err := s.insertSetupTx(ctx, tx, p.Owner, p.ID, p.Setup); err != nil {
		return CreateSandboxResult{}, err
	}
	if err := copySSHKeysTx(ctx, tx, p.Owner, p.ID, p.SourceGenerationID, savedCopy); err != nil {
		return CreateSandboxResult{}, err
	}
	if err := insertCreateHostedPortsTx(ctx, tx, p.Owner, p.ID, p.HostedPorts); err != nil {
		return CreateSandboxResult{}, err
	}

	if err := insertEventTx(ctx, tx, out.Sandbox, EventInput{Type: EventStatePrefix + string(StateProvisioning)}); err != nil {
		return CreateSandboxResult{}, err
	}
	job, err := enqueueJobTx(ctx, tx, JobInput{
		Kind:               JobProvision,
		OwnerID:            p.Owner,
		SandboxID:          &p.ID,
		Payload:            payload,
		MaxAttempts:        p.MaxAttempts,
		SourceGenerationID: p.SourceGenerationID,
	})
	if err != nil {
		return CreateSandboxResult{}, err
	}
	out.Job = job
	return out, nil
}

// insertCreateKeyTx stores the idempotency key of a create (batch, when not
// nil, lists every sandbox of a batch create in creation order). The caller
// holds the owner+key advisory lock.
func insertCreateKeyTx(ctx context.Context, tx pgx.Tx, p CreateSandboxParams, batch []string) error {
	// An expired key no longer replays: remove it so the primary key never
	// blocks reuse of the key forever. The delete races nobody: only this
	// transaction can insert the owner+key pair while holding the lock.
	if _, err := tx.Exec(ctx, `
		DELETE FROM idempotency_keys
		WHERE owner_id = $1 AND key = $2 AND expires_at <= now()`,
		p.Owner, p.IdempotencyKey); err != nil {
		return fmtError("create sandbox idempotency purge", err)
	}
	_, err := tx.Exec(ctx, `
		INSERT INTO idempotency_keys (owner_id, key, request_sha256, sandbox_id, expires_at, batch_sandbox_ids)
		VALUES ($1, $2, $3, $4, now() + make_interval(secs => $5::float8), $6)`,
		p.Owner, p.IdempotencyKey, p.RequestSHA256, p.ID,
		idempotencyRetention.Seconds(), batch)
	if isUniqueViolation(err, "idempotency_keys_pkey") {
		// A concurrent create with the same key committed first; the
		// client retries and replays.
		return ErrIdempotencyInProgress
	}
	if err != nil {
		return fmtError("create sandbox idempotency insert", err)
	}
	return nil
}

// lockCreateKeyTx serializes creates for one owner and idempotency key for
// the rest of the transaction. The advisory lock is transaction-scoped, so it
// is released on commit or rollback; a hash collision only serializes two
// unrelated creates.
func lockCreateKeyTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, key string) error {
	if _, err := tx.Exec(ctx,
		`SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`,
		"bbraft-create:"+owner.String()+":"+key); err != nil {
		return fmtError("lock create key", err)
	}
	return nil
}

// replayCreateTx returns the stored create for an existing unexpired
// idempotency key inside the caller's transaction. found is false when the
// key is absent or expired and the create should proceed.
func (s *Store) replayCreateTx(ctx context.Context, tx pgx.Tx, p CreateSandboxParams) (CreateSandboxResult, bool, error) {
	var (
		hash      []byte
		sandboxID string
	)
	err := tx.QueryRow(ctx,
		`SELECT request_sha256, sandbox_id FROM idempotency_keys
		 WHERE owner_id = $1 AND key = $2 AND expires_at > now()`,
		p.Owner, p.IdempotencyKey).Scan(&hash, &sandboxID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return CreateSandboxResult{}, false, nil // fresh or expired key
		}
		return CreateSandboxResult{}, false, fmtError("idempotency lookup", err)
	}
	if !bytes.Equal(hash, p.RequestSHA256) {
		return CreateSandboxResult{}, true, ErrIdempotencyReused
	}
	sandbox, err := sandboxRow(ctx, tx,
		`SELECT `+sandboxCols+` FROM sandboxes WHERE id = $1 AND owner_id = $2`, sandboxID, p.Owner)
	if err != nil {
		return CreateSandboxResult{}, true, err
	}
	job, err := latestJob(ctx, tx, p.Owner, sandboxID, JobProvision)
	if err != nil {
		return CreateSandboxResult{}, true, err
	}
	return CreateSandboxResult{Sandbox: sandbox, Job: job, Replayed: true}, true, nil
}

// SetIdempotencyResponse stores the success payload of a create on its
// idempotency row. The column is jsonb, so PostgreSQL normalizes whitespace
// and key order: callers must not rely on byte-identical text. This package
// exposes no getter for it yet; the API layer owns the response
// representation. Missing rows answer ErrNotFound; the create itself is
// already durable without it.
func (s *Store) SetIdempotencyResponse(ctx context.Context, owner uuid.UUID, key string, response []byte) error {
	tag, err := s.pool.Exec(ctx,
		`UPDATE idempotency_keys SET response = $3::jsonb WHERE owner_id = $1 AND key = $2`,
		owner, key, string(response))
	if err != nil {
		return fmtError("store idempotency response", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// reserveCreateTx makes a create's reservation on nodeID. With yield, a full
// node first gives up ready pool VMs ([yieldPoolTx]) and their ids are
// answered; otherwise a full node is [ErrNoCapacity] and an unknown one
// [ErrNotFound].
func reserveCreateTx(ctx context.Context, tx pgx.Tx, nodeID string, need Resources, yield bool) ([]string, error) {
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
		nodeID, need.VCPUs, need.MemoryMiB, need.DiskGiB)
	if err != nil {
		return nil, fmtError("create sandbox reserve", err)
	}
	if tag.RowsAffected() != 0 {
		return nil, nil
	}
	if !yield {
		return nil, noCapacityOrMissing(ctx, tx, nodeID)
	}
	return yieldPoolTx(ctx, tx, nodeID, need)
}

// noCapacityOrMissing distinguishes a full node from an unknown one after a
// failed in-transaction reservation.
func noCapacityOrMissing(ctx context.Context, tx pgx.Tx, nodeID string) error {
	var exists bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM nodes WHERE id = $1)`, nodeID).Scan(&exists); err != nil {
		return fmtError("check node", err)
	}
	if !exists {
		return ErrNotFound
	}
	return ErrNoCapacity
}

// sandboxRow scans a single sandbox from a prepared one-row query.
func sandboxRow(ctx context.Context, q rowQuerier, sql string, args ...any) (Sandbox, error) {
	sbx, err := scanSandbox(q.QueryRow(ctx, sql, args...))
	if err != nil {
		return Sandbox{}, errNoRows("select sandbox", err)
	}
	return sbx, nil
}

// Sandbox returns one live sandbox owned by owner. Deleted, unknown and
// foreign sandboxes all answer ErrNotFound.
func (s *Store) Sandbox(ctx context.Context, owner uuid.UUID, id string) (Sandbox, error) {
	return sandboxRow(ctx, s.pool,
		`SELECT `+sandboxCols+` FROM sandboxes WHERE id = $1 AND owner_id = $2 AND deleted_at IS NULL`,
		id, owner)
}

// TransitionParams describes one optimistic lifecycle move. The move only
// commits when the sandbox is still in FromStates at ExpectedVersion, is
// owned by Owner and has not been deleted; it then writes the new state, an
// event and an optional follow-up job in the same transaction.
type TransitionParams struct {
	SandboxID string
	// Owner scopes the move to one account. There is no internal bypass:
	// job workers and the TTL reaper carry the job's owner explicitly.
	Owner           uuid.UUID
	FromStates      []SandboxState
	ExpectedVersion int64
	To              SandboxState
	ErrorReason     string
	Event           EventInput
	Job             *JobInput
	// Restored marks the READY move of a restore from the object store:
	// [Store.TransitionSandboxJob] records the job's source generation as the
	// sandbox's restore source (the chunk collector keeps it). It leaves
	// hydration_pending as admission set it.
	Restored bool
	// Hydrated records that the restored disk is fully local in the same
	// move: hydrated_at is set to HydratedAt, hydration_pending is cleared and
	// an [EventSandboxHydrated] event is written. The boot sets it only when
	// the READY VM reports itself hydrated (an eager restore); a lazy restore
	// is finished later by [Store.MarkHydrated]. For
	// [Store.TransitionSandboxJob] it implies Restored.
	Hydrated bool
	// HydratedAt is when the node reported the disk hydrated; zero means the
	// database's now(). Used only with Hydrated.
	HydratedAt time.Time
	// DiskScrubbed records that this start scrubbed the disk of everything
	// another environment left (see [DiskRecord]). Only
	// [Store.TransitionSandboxJob] uses it, on the move to ready.
	DiskScrubbed bool
	// LoginsWiped records, with DiskScrubbed, that this start's own
	// ApplyEnvironment answered that it wiped the creator's logins. Nothing else
	// ends a pending wipe.
	LoginsWiped bool
}

// hydratedAtArg is the hydrated_at argument of a Hydrated move: nil makes
// the SQL fall back to now().
func hydratedAtArg(p TransitionParams) any {
	if !p.Hydrated || p.HydratedAt.IsZero() {
		return nil
	}
	return p.HydratedAt
}

// ErrNoOwner rejects writes that would operate without an explicit owner.
var ErrNoOwner = errors.New("db: operation requires an explicit owner")

// TransitionSandbox applies one lifecycle move. A zero Owner answers
// [ErrNoOwner] without touching the row. Version or from-state mismatches
// answer ErrConflict; an unknown, foreign or deleted sandbox answers
// ErrNotFound.
func (s *Store) TransitionSandbox(ctx context.Context, p TransitionParams) (Sandbox, error) {
	if p.Owner == uuid.Nil() {
		return Sandbox{}, ErrNoOwner
	}
	if len(p.FromStates) == 0 {
		p.FromStates = []SandboxState{p.To}
	}
	if p.Event.Type == "" {
		p.Event.Type = EventStatePrefix + string(p.To)
	}
	var out Sandbox
	err := s.runTx(ctx, "transition sandbox", func(ctx context.Context, tx pgx.Tx) error {
		// The account's retention row first: see lockRetentionTx.
		if p.To == StateArchived {
			if err := holdRetentionTx(ctx, tx, p.Owner, p.SandboxID); err != nil {
				return err
			}
		}

		if err := validateFollowUpJob(&p); err != nil {
			return err
		}
		previous, err := lockSandboxStateTx(ctx, tx, p.Owner, p.SandboxID)
		if err != nil {
			return err
		}
		row := tx.QueryRow(ctx, `
			UPDATE sandboxes SET
				state = $3, version = version + 1, error_reason = $4,
				ssh_endpoint = CASE WHEN $3 IN ('ready', 'idle', 'running') THEN ssh_endpoint ELSE NULL END,
				ssh_host_key = CASE WHEN $3 IN ('ready', 'idle', 'running') THEN ssh_host_key ELSE NULL END,
				hydrated_at = CASE WHEN $7 THEN COALESCE($8::timestamptz, now()) ELSE hydrated_at END,
				hydration_pending = hydration_pending AND NOT $7,
				good_generation_id = CASE WHEN $3 = 'ready' THEN NULL ELSE good_generation_id END,
				kept_disk_unsaved = kept_disk_unsaved AND $3 <> 'ready',
				updated_at = now()
			WHERE id = $1 AND owner_id = $6 AND version = $2 AND state = ANY($5) AND deleted_at IS NULL
			RETURNING `+sandboxCols,
			p.SandboxID, p.ExpectedVersion, p.To, p.ErrorReason, statesToStrings(p.FromStates), p.Owner, p.Hydrated,
			hydratedAtArg(p))
		out, err = scanSandbox(row)
		if errors.Is(err, pgx.ErrNoRows) {
			return transitionError(ctx, tx, p)
		}
		if err != nil {
			// A genuine SQL or cancellation failure: report it, do
			// not re-classify it as a guard mismatch.
			return fmtError("transition sandbox", err)
		}
		if err := insertStateEventTx(ctx, tx, out, previous, p.Event); err != nil {
			return err
		}
		if p.To == StateArchived {
			// Zero data retention: no writer of the archived state keeps a sandbox.
			if out, err = s.acceptZDRDeletionIfOnTx(ctx, tx, out, false); err != nil {
				return err
			}
		}
		if p.Hydrated {
			if err := insertEventTx(ctx, tx, out, EventInput{Type: EventSandboxHydrated}); err != nil {
				return err
			}
		}
		if p.Job != nil {
			if _, err := enqueueJobTx(ctx, tx, *p.Job); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return Sandbox{}, err
	}
	return out, nil
}

// validateFollowUpJob keeps an optional follow-up job inside the move it
// belongs to: same owner and the same sandbox. A nil job sandbox defaults to
// the parent; an explicit different sandbox is rejected.
func validateFollowUpJob(p *TransitionParams) error {
	if p.Job == nil {
		return nil
	}
	if p.Job.OwnerID != p.Owner {
		return fmt.Errorf("db: transition %s follow-up job owner %s does not match %s",
			p.SandboxID, p.Job.OwnerID, p.Owner)
	}
	if p.Job.SandboxID == nil {
		p.Job.SandboxID = &p.SandboxID
		return nil
	}
	if *p.Job.SandboxID != p.SandboxID {
		return fmt.Errorf("db: transition %s follow-up job targets %s", p.SandboxID, *p.Job.SandboxID)
	}
	return nil
}

// transitionError explains a zero-row UPDATE by re-reading the row. The
// owner predicate is part of the read too, so a foreign row stays a safe
// not-found just like in the guarded update.
func transitionError(ctx context.Context, tx pgx.Tx, p TransitionParams) error {
	var (
		version int64
		state   string
		deleted *time.Time
	)
	err := tx.QueryRow(ctx,
		`SELECT version, state, deleted_at FROM sandboxes WHERE id = $1 AND owner_id = $2`,
		p.SandboxID, p.Owner).Scan(&version, &state, &deleted)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return fmtError("transition sandbox recheck", err)
	}
	if deleted != nil {
		return ErrNotFound
	}
	return ErrConflict
}

// PageCursor is the keyset position after the last row of a page: creation
// time at PostgreSQL microsecond precision plus the row id as tie-break.
// The API layer encodes it opaquely; the owner filter is always applied
// independently of the cursor.
type PageCursor struct {
	CreatedAt time.Time
	ID        string
}

// truncate ensures cursor times carry no sub-microsecond digits a SQL
// comparison would never reproduce.
func (c PageCursor) truncate() PageCursor {
	return PageCursor{CreatedAt: c.CreatedAt.Truncate(time.Microsecond), ID: c.ID}
}

// SandboxListQuery is an owner-scoped, cursor-paginated sandbox listing.
// Filters combine with AND; Labels requires every pair to match. Name is a
// pointer so filtering for the empty name stays distinct from no name
// filter.
type SandboxListQuery struct {
	Owner uuid.UUID
	// Scope limits the page to what the caller's key reaches.
	Scope      SandboxScope
	States     []SandboxState
	Name       *string
	NamePrefix string
	Labels     map[string]string
	Limit      int  // 1..200; values out of range are clamped
	Ascending  bool // default is newest first
	After      *PageCursor
}

// ListSandboxes returns one page of live owner-visible sandboxes and the
// cursor for the next page, or a nil cursor at the end.
func (s *Store) ListSandboxes(ctx context.Context, q SandboxListQuery) ([]Sandbox, *PageCursor, error) {
	q.Limit = clamp(q.Limit, 1, 200, 100)
	where := []string{"owner_id = $1", "deleted_at IS NULL"}
	args := []any{q.Owner}
	add := func(fragment string, arg any) {
		args = append(args, arg)
		where = append(where, strings.Replace(fragment, "$n", "$"+strconv.Itoa(len(args)), 1))
	}
	where = append(where, q.Scope.conditions("", func(arg any) string {
		args = append(args, arg)
		return "$" + strconv.Itoa(len(args))
	})...)
	if len(q.States) > 0 {
		add(`state = ANY($n)`, statesToStrings(q.States))
	}
	if q.Name != nil {
		add(`name = $n`, *q.Name)
	}
	if q.NamePrefix != "" {
		add(`name LIKE $n`, escapeLike(q.NamePrefix)+"%")
	}
	if len(q.Labels) > 0 {
		m, err := marshalStringMap(q.Labels)
		if err != nil {
			return nil, nil, err
		}
		add(`labels @> $n::jsonb`, m)
	}
	if q.After != nil {
		c := q.After.truncate()
		op := ">"
		if !q.Ascending {
			op = "<"
		}
		args = append(args, c.CreatedAt, c.ID)
		where = append(where, fmt.Sprintf("(created_at, id) %s ($%d, $%d)",
			op, len(args)-1, len(args)))
	}
	order := `created_at DESC, id DESC`
	if q.Ascending {
		order = `created_at ASC, id ASC`
	}
	sql := `SELECT ` + sandboxCols + ` FROM sandboxes WHERE ` +
		strings.Join(where, " AND ") +
		` ORDER BY ` + order + ` LIMIT ` + strconv.Itoa(q.Limit+1)
	rows, err := s.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, nil, fmtError("list sandboxes", err)
	}
	defer rows.Close()
	var page []Sandbox
	for rows.Next() {
		sbx, err := scanSandbox(rows)
		if err != nil {
			return nil, nil, fmtError("list sandboxes scan", err)
		}
		page = append(page, sbx)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmtError("list sandboxes", err)
	}
	if len(page) > q.Limit {
		last := page[q.Limit-1]
		page = page[:q.Limit]
		next := PageCursor{CreatedAt: last.CreatedAt, ID: last.ID}
		return page, &next, nil
	}
	return page, nil, nil
}

// SandboxesExpiring returns up to limit live sandboxes in an active state
// whose TTL passed before the given time, oldest deadline first. The TTL
// reaper turns each into an accepted deletion. A sandbox is skipped while an
// agent's prompt run is running in it AND its agent showed activity in the
// last [AgentActiveWindow] (an event written or replaced, message text
// appended, a run started): its run start and its agent events push the
// deadline (agent_state.go). A VM that reported a run running and then went
// silent is reaped like any other.
func (s *Store) SandboxesExpiring(ctx context.Context, before time.Time, limit int) ([]Sandbox, error) {
	limit = clamp(limit, 1, 500, 100)
	rows, err := s.pool.Query(ctx, `SELECT `+sandboxCols+` FROM sandboxes
		WHERE deleted_at IS NULL AND expires_at IS NOT NULL AND expires_at <= $1
		  AND state = ANY($2)
		  AND NOT (
		    EXISTS (SELECT 1 FROM prompt_runs r WHERE r.sandbox_id = sandboxes.id AND r.status = 'running')
		    AND (EXISTS (SELECT 1 FROM agent_events e
		                 WHERE e.sandbox_id = sandboxes.id AND e.updated_at > now() - $4 * interval '1 second')
		      OR EXISTS (SELECT 1 FROM agent_texts x
		                 WHERE x.sandbox_id = sandboxes.id AND x.updated_at > now() - $4 * interval '1 second')
		      OR EXISTS (SELECT 1 FROM prompt_runs r WHERE r.sandbox_id = sandboxes.id AND r.status = 'running'
		                 AND r.started_at > now() - $4 * interval '1 second')))
		ORDER BY expires_at, id LIMIT $3`,
		before, statesToStrings(ActiveStates()), limit, int64(AgentActiveWindow/time.Second))
	if err != nil {
		return nil, fmtError("list expiring", err)
	}
	defer rows.Close()
	var out []Sandbox
	for rows.Next() {
		sbx, err := scanSandbox(rows)
		if err != nil {
			return nil, fmtError("list expiring scan", err)
		}
		out = append(out, sbx)
	}
	if err := rows.Err(); err != nil {
		return nil, fmtError("list expiring", err)
	}
	return out, nil
}

// latestJob returns the most recent job of kind for an owner's sandbox, if
// any. The owner predicate is part of the read.
func latestJob(ctx context.Context, q rowQuerier, owner uuid.UUID, sandboxID string, kind JobKind) (Job, error) {
	row := q.QueryRow(ctx, `SELECT `+jobCols+` FROM jobs
		WHERE sandbox_id = $1 AND owner_id = $2 AND kind = $3
		ORDER BY created_at DESC, id DESC LIMIT 1`,
		sandboxID, owner, kind)
	j, err := scanJob(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return Job{}, nil
	}
	if err != nil {
		return Job{}, fmtError("latest job", err)
	}
	return j, nil
}
