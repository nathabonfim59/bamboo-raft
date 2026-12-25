package db

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// Saved-snapshot errors. Owner-scoped lookups never distinguish missing rows
// from foreign ones.
var (
	// ErrInvalidSnapshotName rejects a name outside the pinned syntax.
	ErrInvalidSnapshotName = errors.New("db: invalid snapshot name")
	// ErrSnapshotNotFound means the name or no deployable ready generation
	// exists for this owner.
	ErrSnapshotNotFound = errors.New("db: snapshot not found")
	// ErrSnapshotSaveInProgress means the current generation of this name is
	// still saving.
	ErrSnapshotSaveInProgress = errors.New("db: snapshot save in progress")
	// ErrSnapshotSourceNotReady means the source sandbox exists and is live
	// but cannot be saved in its current state.
	ErrSnapshotSourceNotReady = errors.New("db: snapshot source not ready")
	// ErrSnapshotPinMismatch means a pin flag and its counter disagree. It is
	// a data-integrity error, never silently clamped.
	ErrSnapshotPinMismatch = errors.New("db: snapshot pin counter mismatch")
	// ErrInvalidSnapshotArtifact rejects an artifact id outside the pinned
	// snap-<32 lowercase hex> shape.
	ErrInvalidSnapshotArtifact = errors.New("db: invalid snapshot artifact id")
	// ErrSnapshotNotPurgeable means cleanup was asked to mark a row purged
	// while it still has pins or is not retired/deleted/failed.
	ErrSnapshotNotPurgeable = errors.New("db: snapshot not purgeable")
	// ErrSnapshotPinNotReleasable means the restore is neither ready nor
	// archived (StopVM confirmed the disk kept), nor provably cleaned up
	// (reservation released); the pin must stay.
	ErrSnapshotPinNotReleasable = errors.New("db: snapshot pin not releasable")
	// ErrSnapshotDiskTooSmall means the requested restore disk is smaller
	// than the snapshot's canonical disk. Growth is allowed.
	ErrSnapshotDiskTooSmall = errors.New("db: snapshot disk too small")
	// ErrSnapshotDiskUnknown means a legacy snapshot row has no recorded
	// disk and no known machine-type floor. Restore refuses instead of
	// guessing a smaller disk.
	ErrSnapshotDiskUnknown = errors.New("db: snapshot disk unknown")
	// ErrSnapshotJobActive means a save job is queued or running; the
	// reconciler must not decide its outcome.
	ErrSnapshotJobActive = errors.New("db: snapshot job still active")
)

var (
	snapshotNamePattern     = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)
	snapshotArtifactPattern = regexp.MustCompile(`^snap-[a-f0-9]{32}$`)
)

// ValidSnapshotName reports the pinned saved-snapshot name syntax.
func ValidSnapshotName(name string) bool { return snapshotNamePattern.MatchString(name) }

// NewSnapshotArtifactID returns a fresh server-chosen artifact id: "snap-"
// plus 32 lowercase hex digits. It is never derived from a user name.
func NewSnapshotArtifactID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("db: snapshot artifact id: %w", err)
	}
	return "snap-" + hex.EncodeToString(b[:]), nil
}

// ValidSnapshotArtifactID reports the exact artifact id shape the database
// CHECK enforces.
func ValidSnapshotArtifactID(id string) bool { return snapshotArtifactPattern.MatchString(id) }

// AcceptSnapshotSaveParams is one accepted save. ArtifactID is server-chosen;
// an empty value is generated here. GenerationBacked marks a save that will
// pin an object-store generation instead of a node artifact: it may start from
// a stopped sandbox without a local node, and the completed row records no
// node.
type AcceptSnapshotSaveParams struct {
	Owner uuid.UUID
	// CreatedBy is the person who saves; nil is Owner, a personal wallet.
	CreatedBy        uuid.UUID
	SandboxID        string
	Name             string
	ArtifactID       string
	MaxAttempts      int
	GenerationBacked bool
}

// AcceptSnapshotSave atomically starts a new saved-snapshot generation. It
// serializes same-name saves, rejects a save while the current generation is
// saving, refuses a source that is not an own live ready/idle/running sandbox
// (or whose stored data expired), and enqueues the leased save job. A
// generation-backed save also takes a stopped (archived) source that has a
// completed generation to pin. A name another member of the org holds is
// [ErrNameTaken]: a save never replaces a snapshot its caller cannot see. The
// previous ready generation stays untouched (non-current but ready) until the
// new one completes.
func (s *Store) AcceptSnapshotSave(ctx context.Context, p AcceptSnapshotSaveParams) (SavedSnapshot, error) {
	if p.Owner == uuid.Nil() || p.SandboxID == "" {
		return SavedSnapshot{}, errors.New("db: accept snapshot save requires owner and sandbox id")
	}
	if p.CreatedBy == uuid.Nil() {
		p.CreatedBy = p.Owner
	}
	if !ValidSnapshotName(p.Name) {
		return SavedSnapshot{}, ErrInvalidSnapshotName
	}
	if p.ArtifactID == "" {
		id, err := NewSnapshotArtifactID()
		if err != nil {
			return SavedSnapshot{}, err
		}
		p.ArtifactID = id
	}
	if !ValidSnapshotArtifactID(p.ArtifactID) {
		return SavedSnapshot{}, ErrInvalidSnapshotArtifact
	}
	if p.MaxAttempts <= 0 {
		p.MaxAttempts = DefaultMaxAttempts
	}

	var out SavedSnapshot
	err := s.runTx(ctx, "accept snapshot save", func(ctx context.Context, tx pgx.Tx) error {
		account, err := s.lockQuotaTx(ctx, tx, p.Owner)
		if err != nil {
			return err
		}
		// Only a member saves into an org's wallet, and an org being deleted
		// takes no new snapshot.
		member, err := lockMemberCapTx(ctx, tx, p.Owner, p.CreatedBy)
		if err != nil {
			return err
		}
		if err := member.requireMember(); err != nil {
			return err
		}
		// Zero data retention keeps no saved snapshot. A plain read: a save
		// that races the enabling is ordered before it, and its snapshot is
		// deleted by the pass that follows the enabling (or the sweep, once the
		// save has completed). The setting is the saver's, who made the source.
		if r, err := readRetentionTx(ctx, tx, p.CreatedBy); err != nil {
			return err
		} else if r.ZDR() {
			return ErrZeroDataRetention
		}
		if err := lockSnapshotNameTx(ctx, tx, p.Owner, p.Name); err != nil {
			return err
		}
		// Fixed lock order: sandbox row first, then saved_snapshot rows.
		var (
			state         SandboxState
			machineType   string
			diskGiB       int64
			nodeID        *string
			deletedAt     *time.Time
			enabled       bool
			dataExpiredAt *time.Time
		)
		err = tx.QueryRow(ctx, `
			SELECT state, machine_type, reserved_disk_gib, node_id, deleted_at, snapshots_enabled, data_expired_at
			FROM sandboxes WHERE id = $1 AND owner_id = $2 FOR SHARE`,
			p.SandboxID, p.Owner).Scan(&state, &machineType, &diskGiB, &nodeID, &deletedAt, &enabled, &dataExpiredAt)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return fmtError("snapshot source read", err)
		}
		if deletedAt != nil {
			// A source whose deletion was accepted is indistinguishable
			// from one that never existed.
			return ErrNotFound
		}
		if dataExpiredAt != nil {
			// The source's stored data expired: there is nothing left to
			// save as a new snapshot.
			return ErrSnapshotDataExpired
		}
		if !enabled {
			return ErrSnapshotsDisabled
		}
		// A generation-backed save may pin a stopped sandbox's latest
		// generation and needs no node of its own; a node-local save needs
		// a live ready source with a node.
		stopped := p.GenerationBacked && state == StateArchived
		if !snapshotSourceReady(state) && !stopped {
			return ErrSnapshotSourceNotReady
		}
		if stopped {
			// A stopped source is refused here, not by a failed row later,
			// when it has nothing to pin.
			if err := stoppedSaveGenerationTx(ctx, tx, p.Owner, p.SandboxID); err != nil {
				return err
			}
		}
		sourceNode := ""
		if nodeID != nil {
			sourceNode = *nodeID
		}
		if !p.GenerationBacked && sourceNode == "" {
			return ErrSnapshotSourceNotReady
		}
		var storedNode any = nodeID
		if p.GenerationBacked {
			// A generation-backed save never creates a node artifact, so
			// the row carries no node even if it fails halfway.
			storedNode = nil
		}

		rows, err := lockSnapshotRowsTx(ctx, tx, p.Owner, p.Name)
		if err != nil {
			return err
		}
		current := currentSnapshot(rows)
		if current != nil && current.CreatedBy != p.CreatedBy {
			return ErrNameTaken
		}
		if current != nil && current.Status == SnapshotSaving {
			return ErrSnapshotSaveInProgress
		}
		if err := admitSnapshotNameTx(ctx, tx, account, p.Name); err != nil {
			return err
		}
		// Generations are monotonic for the lifetime of the name, even
		// after a delete and reuse, so a late job can never be mistaken for
		// a newer generation.
		generation := int64(1)
		for _, row := range rows {
			if row.Generation >= generation {
				generation = row.Generation + 1
			}
		}
		var previousID any // the pointer being retired, for its prefetch list
		if current != nil {
			previousID = current.ID
			if _, err := tx.Exec(ctx, `
				UPDATE saved_snapshots SET is_current = false, updated_at = now()
				WHERE id = $1 AND owner_id = $2 AND is_current`, current.ID, p.Owner); err != nil {
				return fmtError("retire snapshot name pointer", err)
			}
		}

		row := tx.QueryRow(ctx, `
			INSERT INTO saved_snapshots
				(id, owner_id, name, sandbox_id, status, artifact_id, generation,
				 machine_type, disk_gib, node_id, is_current, read_order, created_by)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, true,
				-- re-saving a name keeps its learned prefetch list
				(SELECT read_order FROM saved_snapshots WHERE id = $11::uuid AND owner_id = $2), $12)
			RETURNING `+snapshotCols,
			uuid.NewV7(), p.Owner, p.Name, p.SandboxID, SnapshotSaving,
			p.ArtifactID, generation, machineType, diskGiB, storedNode, previousID, p.CreatedBy)
		out, err = scanSnapshot(row)
		if err != nil {
			return fmtError("insert snapshot generation", err)
		}
		if err := saveDiskTx(ctx, tx, p.SandboxID, out.ID, false); err != nil {
			return err
		}
		if err := saveSSHKeysTx(ctx, tx, p.SandboxID, out.ID); err != nil {
			return err
		}

		payload, err := marshalJobPayload(SaveSnapshotPayload{
			SnapshotID: out.ID,
			NodeID:     sourceNode,
			VMID:       p.SandboxID,
			ArtifactID: out.ArtifactID,
			Generation: out.Generation,
		})
		if err != nil {
			return err
		}
		if _, err := enqueueJobTx(ctx, tx, JobInput{
			Kind:        JobSaveSnapshot,
			OwnerID:     p.Owner,
			SandboxID:   &p.SandboxID,
			SnapshotID:  &out.ID,
			Payload:     payload,
			MaxAttempts: p.MaxAttempts,
		}); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return SavedSnapshot{}, err
	}
	return out, nil
}

// AcceptSnapshotDeleteParams names one deletion.
type AcceptSnapshotDeleteParams struct {
	Owner uuid.UUID
	Name  string
	// CreatedBy, when set, deletes only a snapshot this person saved: another
	// member's is [ErrNotFound]. Nil deletes the name whoever saved it.
	CreatedBy uuid.UUID
}

// AcceptSnapshotDelete removes every live generation of a name. The accepted
// deletion marks rows retired/deleted and enqueues idempotent node cleanup;
// artifacts with active restore pins are cleaned only after the pin releases.
// A save in progress refuses with [ErrSnapshotSaveInProgress].
func (s *Store) AcceptSnapshotDelete(ctx context.Context, p AcceptSnapshotDeleteParams) (SavedSnapshot, error) {
	if p.Owner == uuid.Nil() || p.Name == "" {
		return SavedSnapshot{}, ErrNotFound
	}
	var out SavedSnapshot
	err := s.runTx(ctx, "accept snapshot delete", func(ctx context.Context, tx pgx.Tx) error {
		var err error
		out, err = s.acceptSnapshotDeleteTx(ctx, tx, p, nil)
		return err
	})
	if err != nil {
		return SavedSnapshot{}, err
	}
	return out, nil
}

// DeleteFormerMemberSnapshot deletes a saved snapshot of the org whose saver is
// not a member any more, on behalf of actor, an owner or an admin: what
// [Store.FormerMemberSnapshots] lists, deleted as [Store.AcceptSnapshotDelete]
// deletes. The actor's role and whether the saver left are read inside the
// delete, under the org's lock that a change of members takes, so a saver who
// comes back or an actor who is demoted meanwhile is seen: [ErrNotFound] for a
// name that is not a former member's, [ErrOrgRole] for an actor who does not
// manage the org, [ErrNotOrgMember] for one who is not in it.
func (s *Store) DeleteFormerMemberSnapshot(ctx context.Context, actor, org uuid.UUID, name string) (SavedSnapshot, error) {
	if org == uuid.Nil() || name == "" {
		return SavedSnapshot{}, ErrNotFound
	}
	var out SavedSnapshot
	err := s.runTx(ctx, "delete a former member's snapshot", func(ctx context.Context, tx pgx.Tx) error {
		// The org first, as a change of members and ReassignSandbox take it.
		role, err := lockOrgChangeTx(ctx, tx, actor, org, "FOR NO KEY UPDATE")
		if err != nil {
			return err
		}
		if !role.Manages() {
			return ErrOrgRole
		}
		out, err = s.acceptSnapshotDeleteTx(ctx, tx, AcceptSnapshotDeleteParams{Owner: org, Name: name},
			func(current SavedSnapshot, rows []SavedSnapshot) error {
				listed := slices.ContainsFunc(rows, func(row SavedSnapshot) bool {
					return row.DeletedAt == nil && row.RetiredAt == nil && row.CreatedBy == current.CreatedBy &&
						(row.Status == SnapshotSaving || row.Status == SnapshotReady)
				})
				if !listed {
					return ErrNotFound
				}
				switch _, err := memberRoleTx(ctx, tx, org, current.CreatedBy); {
				case err == nil:
					return ErrNotFound
				case !errors.Is(err, ErrNotFound):
					return err
				}
				return nil
			})
		return err
	})
	if err != nil {
		return SavedSnapshot{}, err
	}
	return out, nil
}

// acceptSnapshotDeleteTx is the delete of [Store.AcceptSnapshotDelete] in tx.
// check, when set, may refuse the name's current row once it is locked.
func (s *Store) acceptSnapshotDeleteTx(ctx context.Context, tx pgx.Tx, p AcceptSnapshotDeleteParams,
	check func(current SavedSnapshot, rows []SavedSnapshot) error) (SavedSnapshot, error) {
	var out SavedSnapshot
	err := func() error {
		if err := lockSnapshotNameTx(ctx, tx, p.Owner, p.Name); err != nil {
			return err
		}
		rows, err := lockSnapshotRowsTx(ctx, tx, p.Owner, p.Name)
		if err != nil {
			return err
		}
		current := currentSnapshot(rows)
		if current == nil || p.CreatedBy != uuid.Nil() && current.CreatedBy != p.CreatedBy {
			return ErrNotFound
		}
		if check != nil {
			if err := check(*current, rows); err != nil {
				return err
			}
		}
		if current.Status == SnapshotSaving {
			return ErrSnapshotSaveInProgress
		}
		live := false
		for _, row := range rows {
			if row.DeletedAt == nil {
				live = true
				break
			}
		}
		if !live {
			return ErrNotFound
		}
		updated, err := tx.Query(ctx, `
			UPDATE saved_snapshots SET
				deleted_at = now(),
				retired_at = CASE
					WHEN status = 'ready' AND retired_at IS NULL THEN now()
					ELSE retired_at
				END,
				is_current = false,
				updated_at = now()
			WHERE owner_id = $1 AND name = $2 AND deleted_at IS NULL
			RETURNING `+snapshotCols,
			p.Owner, p.Name)
		if err != nil {
			return fmtError("mark snapshot name deleted", err)
		}
		var deleted []SavedSnapshot
		for updated.Next() {
			row, err := scanSnapshot(updated)
			if err != nil {
				updated.Close()
				return fmtError("scan deleted snapshot", err)
			}
			deleted = append(deleted, row)
		}
		if err := updated.Err(); err != nil {
			updated.Close()
			return fmtError("mark snapshot name deleted", err)
		}
		updated.Close()
		// Deleting the name revokes every code that deploys it.
		if _, err := tx.Exec(ctx, `
			UPDATE snapshot_shares SET status = 'revoked', revoked_at = now()
			WHERE owner_id = $1 AND name = $2 AND status = 'active'`,
			p.Owner, p.Name); err != nil {
			return fmtError("revoke snapshot shares", err)
		}
		out = *current
		for _, row := range deleted {
			if row.ID == current.ID {
				out = row
			}
			if _, err := enqueueSnapshotDeleteTx(ctx, tx, p.Owner, row); err != nil {
				return err
			}
		}
		return nil
	}()
	if err != nil {
		return SavedSnapshot{}, err
	}
	return out, nil
}

// SnapshotRestoreSource resolves the newest deployable ready generation of a
// name. A replacement may be saving or failed; the previous ready generation
// stays deployable until the replacement becomes ready. Missing, foreign and
// names without a ready generation all answer [ErrSnapshotNotFound].
//
// A generation-backed row resolves to its completed generation and can be
// restored on any node; a legacy row keeps the artifact's recorded node rule.
func (s *Store) SnapshotRestoreSource(ctx context.Context, owner uuid.UUID, name string) (SnapshotSource, error) {
	return s.snapshotRestoreSource(ctx, s.pool, owner, name)
}

// snapshotRestoreSource is the shared owner+name resolution used by an own-name
// restore and by a share code (which resolves the sharer's owner and name).
func (s *Store) snapshotRestoreSource(ctx context.Context, q rowQuerier, owner uuid.UUID, name string) (SnapshotSource, error) {
	if owner == uuid.Nil() || name == "" {
		return SnapshotSource{}, ErrSnapshotNotFound
	}
	row := q.QueryRow(ctx, `
		SELECT `+snapshotCols+` FROM saved_snapshots
		WHERE owner_id = $1 AND name = $2 AND deleted_at IS NULL
		  AND status = 'ready' AND retired_at IS NULL
		ORDER BY generation DESC, id DESC
		LIMIT 1`, owner, name)
	snap, err := scanSnapshot(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return SnapshotSource{}, ErrSnapshotNotFound
	}
	if err != nil {
		return SnapshotSource{}, fmtError("resolve snapshot source", err)
	}
	return s.snapshotSourceFromRow(ctx, q, snap)
}

// snapshotSourceFromRow turns one ready saved-snapshot row into its immutable
// restore source. A generation-backed row reads the generation it pins; a
// legacy row keeps its node artifact.
func (s *Store) snapshotSourceFromRow(ctx context.Context, q rowQuerier, snap SavedSnapshot) (SnapshotSource, error) {
	base := SnapshotSource{
		RowID:           snap.ID,
		OwnerID:         snap.OwnerID,
		Name:            snap.Name,
		SourceSandboxID: snap.SandboxID,
		ArtifactID:      snap.ArtifactID,
		MachineType:     snap.MachineType,
		SizeBytes:       snap.SizeBytes,
		Generation:      snap.Generation,
	}
	if snap.GenerationID != nil {
		var (
			manifestKey string
			image       *string
			disk        *int64
			nodeID      string
		)
		err := q.QueryRow(ctx, `
			SELECT manifest_key, image, disk_bytes, node_id FROM snapshots
			WHERE id = $1 AND status = 'completed' AND purged_at IS NULL`,
			*snap.GenerationID).Scan(&manifestKey, &image, &disk, &nodeID)
		if errors.Is(err, pgx.ErrNoRows) {
			// The generation was purged or never completed: the saved name
			// has nothing to deploy.
			return SnapshotSource{}, ErrSnapshotNotFound
		}
		if err != nil {
			return SnapshotSource{}, fmtError("resolve snapshot generation", err)
		}
		if image == nil || disk == nil || manifestKey == "" {
			return SnapshotSource{}, ErrSnapshotNotFound
		}
		diskGiB := max(snapshotCanonicalDisk(snap), DiskGiBFor(uint64(*disk)))
		if diskGiB == 0 {
			return SnapshotSource{}, ErrSnapshotDiskUnknown
		}
		base.NodeID = nodeID
		base.DiskGiB = diskGiB
		base.GenerationID = new(*snap.GenerationID)
		base.ManifestKey = manifestKey
		base.Image = *image
		base.DiskBytes = uint64(*disk)
		return base, nil
	}
	if snap.NodeID == nil || *snap.NodeID == "" || !ValidSnapshotArtifactID(snap.ArtifactID) {
		// A legacy row without a durable node cannot be restored without
		// guessing where its artifact lives.
		return SnapshotSource{}, ErrSnapshotNotFound
	}
	disk := snapshotCanonicalDisk(snap)
	if disk == 0 {
		// Never bypass the grow-only guard because a legacy row has no
		// recorded disk and no known machine type.
		return SnapshotSource{}, ErrSnapshotDiskUnknown
	}
	base.NodeID = *snap.NodeID
	base.DiskGiB = disk
	return base, nil
}

// lockRestoreSourceTx locks and revalidates the exact generation a create was
// admitted from, increments its pin, and returns the row. Every mismatch is a
// safe [ErrSnapshotNotFound]: the client sees a missing snapshot, never
// another owner's row.
//
// A row owned by another account is accepted only with a share code that is
// still active and still deploys exactly this owner+name; the share check and
// its use count happen in this same create transaction.
func lockRestoreSourceTx(ctx context.Context, tx pgx.Tx, caller uuid.UUID, nodeID string, reserve Resources, want SnapshotSource) (SavedSnapshot, error) {
	if want.RowID == uuid.Nil() || want.OwnerID == uuid.Nil() || nodeID == "" || want.ArtifactID == "" {
		return SavedSnapshot{}, ErrSnapshotNotFound
	}
	row := tx.QueryRow(ctx, `
		SELECT `+snapshotCols+` FROM saved_snapshots
		WHERE id = $1 AND owner_id = $2 FOR UPDATE`, want.RowID, want.OwnerID)
	snap, err := scanSnapshot(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return SavedSnapshot{}, ErrSnapshotNotFound
	}
	if err != nil {
		return SavedSnapshot{}, fmtError("lock snapshot source", err)
	}
	// Every identity field is immutable and part of the admission decision.
	// A tampered or stale source row is indistinguishable from a missing one.
	disk := snapshotCanonicalDisk(snap)
	if disk == 0 {
		return SavedSnapshot{}, ErrSnapshotDiskUnknown
	}
	if snap.Status != SnapshotReady || snap.RetiredAt != nil || snap.DeletedAt != nil ||
		snap.GenerationID != nil ||
		snap.NodeID == nil || *snap.NodeID != nodeID || snap.ArtifactID != want.ArtifactID ||
		want.Name != snap.Name || want.SourceSandboxID != snap.SandboxID ||
		want.Generation != snap.Generation || want.MachineType != snap.MachineType ||
		want.DiskGiB != disk || want.NodeID != nodeID {
		return SavedSnapshot{}, ErrSnapshotNotFound
	}
	// Cross-account restores need an active share for exactly this name.
	if snap.OwnerID != caller {
		if want.ShareID == "" {
			return SavedSnapshot{}, ErrSnapshotNotFound
		}
	}
	if want.ShareID != "" {
		if err := consumeSnapshotRestoreShareTx(ctx, tx, want.ShareID, snap); err != nil {
			return SavedSnapshot{}, err
		}
	}
	// CPU and RAM may grow or shrink with the requested type; only the disk
	// is grow-only because the snapshot's filesystem must fit. The floor is
	// the larger of the recorded disk and the known type floor.
	if reserve.DiskGiB < disk {
		return SavedSnapshot{}, ErrSnapshotDiskTooSmall
	}
	if _, err := tx.Exec(ctx, `
		UPDATE saved_snapshots SET pins = pins + 1, updated_at = now()
		WHERE id = $1 AND owner_id = $2`, snap.ID, snap.OwnerID); err != nil {
		return SavedSnapshot{}, fmtError("pin snapshot source", err)
	}
	snap.Pins++
	return snap, nil
}

// CompleteSnapshotSaveParams is the durable result of one successful save.
// JobID/Worker/Token fence the live worker claim; Generation/ArtifactID fence
// a stale generation. GenerationID, when set, makes the row generation-backed:
// it records the object-store generation and no node artifact.
type CompleteSnapshotSaveParams struct {
	Owner      uuid.UUID
	SnapshotID uuid.UUID
	ArtifactID string
	Generation int64
	NodeID     string
	SizeBytes  *int64

	// GenerationID is the completed snapshots row this save pins. Its sandbox
	// and owner must match the save source.
	GenerationID *uuid.UUID

	JobID  uuid.UUID
	Worker string
	Token  uuid.UUID
}

// CompleteSnapshotSave marks one saving generation ready. If the row is still
// the current generation it becomes deployable and every older ready
// generation is retired; if a newer current generation exists the completion
// only retires its own row, so a stale worker can never switch or resurrect a
// name. A deleted name is never resurrected.
func (s *Store) CompleteSnapshotSave(ctx context.Context, p CompleteSnapshotSaveParams) (SavedSnapshot, bool, error) {
	var (
		out     SavedSnapshot
		changed bool
	)
	err := s.runTx(ctx, "complete snapshot save", func(ctx context.Context, tx pgx.Tx) error {
		if err := lockSnapshotSaveJobFenceTx(ctx, tx, p.JobID, p.Worker, p.Token, p.Owner, p.SnapshotID); err != nil {
			return err
		}
		name, err := snapshotNameTx(ctx, tx, p.Owner, p.SnapshotID)
		if err != nil {
			return err
		}
		rows, err := lockSnapshotRowsTx(ctx, tx, p.Owner, name)
		if err != nil {
			return err
		}
		row, ok := findSnapshot(rows, p.SnapshotID)
		if !ok {
			return ErrNotFound
		}
		if row.ArtifactID != p.ArtifactID || row.Generation != p.Generation {
			return ErrConflict
		}
		switch row.Status {
		case SnapshotReady:
			out, changed = row, false
			return nil
		case SnapshotFailed:
			// Another actor already recorded a terminal failure for this
			// generation; a delayed success must not resurrect it.
			out, changed = row, false
			return nil
		}
		var nodeID *string
		if p.GenerationID != nil {
			// A generation-backed save records the generation and no node
			// artifact. The generation must be a completed, unpurged row of
			// this save's own source sandbox.
			var owned bool
			if err := tx.QueryRow(ctx, `
				SELECT EXISTS (
					SELECT 1 FROM snapshots
					WHERE id = $1 AND owner_id = $2 AND sandbox_id = $3
					  AND status = 'completed' AND purged_at IS NULL AND deleted_at IS NULL)`,
				*p.GenerationID, p.Owner, row.SandboxID).Scan(&owned); err != nil {
				return fmtError("snapshot save generation read", err)
			}
			if !owned {
				return ErrSnapshotNotFound
			}
		} else {
			merged, err := mergeSnapshotNodeID(row.NodeID, p.NodeID)
			if err != nil {
				return err
			}
			nodeID = &merged
			if err := saveDiskTx(ctx, tx, row.SandboxID, row.ID, true); err != nil {
				return err
			}
		}
		// Keys that were added since the save was accepted can be on it too.
		if err := saveSSHKeysTx(ctx, tx, row.SandboxID, row.ID); err != nil {
			return err
		}
		current := currentSnapshot(rows)
		switch {
		case current == nil || current.DeletedAt != nil:
			// The name was deleted while the save ran. Keep the fact that
			// the artifact succeeded, but never resurrect the name.
			out, err = updateSnapshotReadyTx(ctx, tx, row, nodeID, p.SizeBytes, p.GenerationID,
				snapshotReadyDeleted)
			if err != nil {
				return err
			}
			changed = true
			return enqueueSnapshotDeleteOrNoop(ctx, tx, p.Owner, out)
		case current.ID == row.ID:
			out, err = updateSnapshotReadyTx(ctx, tx, row, nodeID, p.SizeBytes, p.GenerationID,
				snapshotReadyCurrent)
			if err != nil {
				return err
			}
			changed = true
			retired, err := retireOlderReadyTx(ctx, tx, p.Owner, name, row.ID)
			if err != nil {
				return err
			}
			for _, old := range retired {
				if _, err := enqueueSnapshotDeleteTx(ctx, tx, p.Owner, old); err != nil {
					return err
				}
			}
			return nil
		default:
			// A newer generation is current: retire only this stale
			// completion; the current row is never mutated.
			out, err = updateSnapshotReadyTx(ctx, tx, row, nodeID, p.SizeBytes, p.GenerationID,
				snapshotReadyStale)
			if err != nil {
				return err
			}
			changed = true
			return enqueueSnapshotDeleteOrNoop(ctx, tx, p.Owner, out)
		}
	})
	if err != nil {
		return SavedSnapshot{}, false, err
	}
	return out, changed, nil
}

type snapshotReadyMode int

const (
	snapshotReadyCurrent snapshotReadyMode = iota
	snapshotReadyStale
	snapshotReadyDeleted
)

// updateSnapshotReadyTx writes one ready generation. It never touches another
// generation's current flag. nodeID is nil for a generation-backed row (no node
// artifact), and generationID is the object-store generation it pins.
func updateSnapshotReadyTx(ctx context.Context, tx pgx.Tx, row SavedSnapshot, nodeID *string,
	size *int64, generationID *uuid.UUID, mode snapshotReadyMode,
) (SavedSnapshot, error) {
	var (
		retired   any
		deleted   any
		isCurrent = row.IsCurrent
		sizeArg   any
	)
	if size != nil {
		sizeArg = *size
	}
	switch mode {
	case snapshotReadyCurrent:
		isCurrent = true
	case snapshotReadyStale:
		retired = time.Now()
		isCurrent = false
	case snapshotReadyDeleted:
		retired = time.Now()
		deleted = time.Now()
		isCurrent = false
	}
	updated := tx.QueryRow(ctx, `
		UPDATE saved_snapshots SET
			status = 'ready',
			size_bytes = COALESCE($3, size_bytes),
			node_id = $4,
			generation_id = $8,
			error_reason = '',
			ready_at = now(),
			retired_at = $5,
			deleted_at = COALESCE(deleted_at, $6),
			is_current = $7,
			updated_at = now()
		WHERE id = $1 AND owner_id = $2
		RETURNING `+snapshotCols,
		row.ID, row.OwnerID, sizeArg, nodeID, retired, deleted, isCurrent, generationID)
	out, err := scanSnapshot(updated)
	if err != nil {
		return SavedSnapshot{}, fmtError("mark snapshot ready", err)
	}
	return out, nil
}

// FailSnapshotSaveParams records a terminal save failure under a live worker
// claim. reason must be a fixed, non-secret classification.
type FailSnapshotSaveParams struct {
	Owner      uuid.UUID
	SnapshotID uuid.UUID
	ArtifactID string
	Generation int64
	Reason     string

	JobID  uuid.UUID
	Worker string
	Token  uuid.UUID
}

// FailSnapshotSave moves a saving generation to failed without touching earlier
// ready generations. When the failed row is current the name reports failed;
// restore-by-name still resolves the newest earlier ready generation.
func (s *Store) FailSnapshotSave(ctx context.Context, p FailSnapshotSaveParams) (SavedSnapshot, bool, error) {
	var (
		out     SavedSnapshot
		changed bool
	)
	err := s.runTx(ctx, "fail snapshot save", func(ctx context.Context, tx pgx.Tx) error {
		if err := lockSnapshotSaveJobFenceTx(ctx, tx, p.JobID, p.Worker, p.Token, p.Owner, p.SnapshotID); err != nil {
			return err
		}
		name, err := snapshotNameTx(ctx, tx, p.Owner, p.SnapshotID)
		if err != nil {
			return err
		}
		rows, err := lockSnapshotRowsTx(ctx, tx, p.Owner, name)
		if err != nil {
			return err
		}
		row, ok := findSnapshot(rows, p.SnapshotID)
		if !ok {
			return ErrNotFound
		}
		if row.ArtifactID != p.ArtifactID || row.Generation != p.Generation {
			return ErrConflict
		}
		if row.Status != SnapshotSaving {
			out, changed = row, false
			return nil
		}
		var retired any
		if !row.IsCurrent {
			retired = time.Now()
		}
		updated := tx.QueryRow(ctx, `
			UPDATE saved_snapshots SET
				status = 'failed',
				error_reason = $3,
				retired_at = COALESCE(retired_at, $4),
				updated_at = now()
			WHERE id = $1 AND owner_id = $2
			RETURNING `+snapshotCols,
			row.ID, p.Owner, p.Reason, retired)
		out, err = scanSnapshot(updated)
		if err != nil {
			return fmtError("mark snapshot failed", err)
		}
		changed = true
		return enqueueSnapshotDeleteOrNoop(ctx, tx, p.Owner, out)
	})
	if err != nil {
		return SavedSnapshot{}, false, err
	}
	return out, changed, nil
}

// ReconcileSnapshotSaveFailureParams records a terminal save failure from a
// reconciler that has no worker claim.
type ReconcileSnapshotSaveFailureParams struct {
	Owner      uuid.UUID
	SnapshotID uuid.UUID
	ArtifactID string
	Generation int64
	Reason     string
}

// ReconcileSnapshotSaveFailure fails a saving generation only after atomically
// proving every canonical save job for it is terminal or missing. It locks all
// matching job rows FOR UPDATE first; a queued/running claim therefore answers
// [ErrSnapshotJobActive] instead of racing a new worker into a terminal row.
func (s *Store) ReconcileSnapshotSaveFailure(ctx context.Context, p ReconcileSnapshotSaveFailureParams) (SavedSnapshot, bool, error) {
	var (
		out     SavedSnapshot
		changed bool
	)
	err := s.runTx(ctx, "reconcile snapshot save failure", func(ctx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			SELECT state FROM jobs
			WHERE owner_id = $1 AND snapshot_id = $2 AND kind = $3
			ORDER BY id FOR UPDATE`,
			p.Owner, p.SnapshotID, JobSaveSnapshot)
		if err != nil {
			return fmtError("lock snapshot save jobs", err)
		}
		active := false
		for rows.Next() {
			var state JobState
			if err := rows.Scan(&state); err != nil {
				rows.Close()
				return fmtError("scan snapshot save jobs", err)
			}
			if state == JobQueued || state == JobRunning {
				active = true
			}
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return fmtError("lock snapshot save jobs", err)
		}
		rows.Close()
		if active {
			return ErrSnapshotJobActive
		}

		name, err := snapshotNameTx(ctx, tx, p.Owner, p.SnapshotID)
		if err != nil {
			return err
		}
		locks, err := lockSnapshotRowsTx(ctx, tx, p.Owner, name)
		if err != nil {
			return err
		}
		row, ok := findSnapshot(locks, p.SnapshotID)
		if !ok {
			return ErrNotFound
		}
		if row.ArtifactID != p.ArtifactID || row.Generation != p.Generation {
			return ErrConflict
		}
		if row.Status != SnapshotSaving {
			out, changed = row, false
			return nil
		}
		var retired any
		if !row.IsCurrent {
			retired = time.Now()
		}
		updated := tx.QueryRow(ctx, `
			UPDATE saved_snapshots SET
				status = 'failed',
				error_reason = $3,
				retired_at = COALESCE(retired_at, $4),
				updated_at = now()
			WHERE id = $1 AND owner_id = $2
			RETURNING `+snapshotCols,
			row.ID, p.Owner, p.Reason, retired)
		out, err = scanSnapshot(updated)
		if err != nil {
			return fmtError("reconcile snapshot failure write", err)
		}
		changed = true
		return enqueueSnapshotDeleteOrNoop(ctx, tx, p.Owner, out)
	})
	if err != nil {
		return SavedSnapshot{}, false, err
	}
	return out, changed, nil
}

// ReleaseSnapshotPin releases one restore's artifact pin exactly once. It
// locks the sandbox first and the artifact second (the fixed snapshot lock
// order). A flag without a counter is [ErrSnapshotPinMismatch], never clamped.
func (s *Store) ReleaseSnapshotPin(ctx context.Context, owner uuid.UUID, sandboxID string) error {
	return s.runTx(ctx, "release snapshot pin", func(ctx context.Context, tx pgx.Tx) error {
		var (
			snapshotID *uuid.UUID
			pinned     bool
			state      SandboxState
			vcpus      int64
			memoryMiB  int64
			diskGiB    int64
		)
		err := tx.QueryRow(ctx, `
			SELECT snapshot_id, snapshot_pin, state,
			       reserved_vcpus, reserved_memory_mib, reserved_disk_gib
			FROM sandboxes WHERE id = $1 AND owner_id = $2 FOR UPDATE`,
			sandboxID, owner).Scan(&snapshotID, &pinned, &state, &vcpus, &memoryMiB, &diskGiB)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return fmtError("release snapshot pin read", err)
		}
		if !pinned {
			return nil
		}
		// Releasing early would let cleanup delete an artifact a boot may
		// still need. Only a sandbox that reached ready, one that reached
		// archived after StopVM confirmed the disk kept, or one whose
		// reservation was released after confirmed DeleteVM is proof.
		if !snapshotPinReleasable(state, vcpus, memoryMiB, diskGiB) {
			return ErrSnapshotPinNotReleasable
		}
		if snapshotID == nil {
			return ErrSnapshotPinMismatch
		}
		// The row id came from the owner-checked sandbox read above (its
		// snapshot_id reference): it may belong to another account when the
		// sandbox was created from a share code, but no caller input reaches
		// this id. The pin belongs to that row, so it is decremented by id,
		// never by the caller's owner.
		tag, err := tx.Exec(ctx, `
			UPDATE saved_snapshots SET pins = pins - 1, updated_at = now()
			WHERE id = $1 AND pins > 0`, *snapshotID)
		if err != nil {
			return fmtError("release snapshot pin decrement", err)
		}
		if tag.RowsAffected() == 0 {
			return ErrSnapshotPinMismatch
		}
		if _, err := tx.Exec(ctx, `
			UPDATE sandboxes SET snapshot_pin = false, updated_at = now()
			WHERE id = $1 AND owner_id = $2`, sandboxID, owner); err != nil {
			return fmtError("release snapshot pin clear", err)
		}
		row := tx.QueryRow(ctx,
			`SELECT `+snapshotCols+` FROM saved_snapshots WHERE id = $1`,
			*snapshotID)
		snap, err := scanSnapshot(row)
		if err != nil {
			return fmtError("release snapshot pin snapshot read", err)
		}
		_, err = enqueueSnapshotDeleteTx(ctx, tx, snap.OwnerID, snap)
		return err
	})
}

// SnapshotCleanupCursor is the keyset position after one maintenance page:
// updated_at at PostgreSQL microsecond precision plus the row id.
type SnapshotCleanupCursor struct {
	UpdatedAt time.Time
	ID        uuid.UUID
}

// SnapshotPinCursor is the keyset position for eligible-pin scans on the
// sandboxes table.
type SnapshotPinCursor struct {
	UpdatedAt time.Time
	ID        string
}

// ReleaseEligibleSnapshotPins releases at most one page of pins whose restore
// outcome is already proven: a sandbox that reached ready/idle/running or
// archived, or whose reservation was released after a confirmed DeleteVM. It
// returns the next keyset cursor (nil at the end) so a batch containing an
// integrity mismatch cannot starve later rows on the next call.
func (s *Store) ReleaseEligibleSnapshotPins(ctx context.Context, after *SnapshotPinCursor, limit int) (int, *SnapshotPinCursor, error) {
	limit = clamp(limit, 1, 500, 100)
	args := []any{}
	where := `snapshot_pin
		  AND (state IN ('ready', 'idle', 'running', 'archived')
		       OR (reserved_vcpus = 0 AND reserved_memory_mib = 0 AND reserved_disk_gib = 0))`
	if after != nil {
		args = append(args, after.UpdatedAt, after.ID)
		where += fmt.Sprintf(" AND (updated_at, id) > ($%d, $%d)", len(args)-1, len(args))
	}
	args = append(args, limit+1)
	rows, err := s.pool.Query(ctx, `
		SELECT updated_at, id, owner_id FROM sandboxes
		WHERE `+where+`
		ORDER BY updated_at, id
		LIMIT $`+fmt.Sprintf("%d", len(args)), args...)
	if err != nil {
		return 0, nil, fmtError("list eligible snapshot pins", err)
	}
	type pin struct {
		updatedAt time.Time
		id        string
		owner     uuid.UUID
	}
	var pins []pin
	for rows.Next() {
		var p pin
		if err := rows.Scan(&p.updatedAt, &p.id, &p.owner); err != nil {
			rows.Close()
			return 0, nil, fmtError("scan eligible snapshot pin", err)
		}
		pins = append(pins, p)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, nil, fmtError("list eligible snapshot pins", err)
	}
	rows.Close()
	var next *SnapshotPinCursor
	if len(pins) > limit {
		pins = pins[:limit]
		last := pins[len(pins)-1]
		next = &SnapshotPinCursor{UpdatedAt: last.updatedAt, ID: last.id}
	}
	released := 0
	for _, p := range pins {
		if ctx.Err() != nil {
			return released, next, ctx.Err()
		}
		if err := s.ReleaseSnapshotPin(ctx, p.owner, p.id); err != nil {
			if errors.Is(err, ErrNotFound) || errors.Is(err, ErrSnapshotPinMismatch) ||
				errors.Is(err, ErrSnapshotPinNotReleasable) {
				continue
			}
			return released, next, err
		}
		released++
	}
	return released, next, nil
}

// PurgeableSnapshots returns one keyset page of retired/deleted/failed
// generations whose node artifact is safe to remove: no restore pins, a
// recorded node and not yet purged. Order is (updated_at, id). Callers walk
// pages instead of re-reading a sticky first batch, so rows blocked by an
// active cleanup job cannot starve later rows.
func (s *Store) PurgeableSnapshots(ctx context.Context, after *SnapshotCleanupCursor, limit int) ([]SavedSnapshot, *SnapshotCleanupCursor, error) {
	limit = clamp(limit, 1, 500, 100)
	args := []any{}
	where := `purged_at IS NULL AND pins = 0 AND node_id IS NOT NULL
		  AND (deleted_at IS NOT NULL OR retired_at IS NOT NULL OR status = 'failed')`
	if after != nil {
		args = append(args, after.UpdatedAt, after.ID)
		where += fmt.Sprintf(" AND (updated_at, id) > ($%d, $%d)", len(args)-1, len(args))
	}
	args = append(args, limit+1)
	sql := `SELECT ` + snapshotCols + ` FROM saved_snapshots WHERE ` + where +
		` ORDER BY updated_at, id LIMIT $` + fmt.Sprintf("%d", len(args))
	rows, err := s.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, nil, fmtError("list purgeable snapshots", err)
	}
	defer rows.Close()
	var out []SavedSnapshot
	for rows.Next() {
		snap, err := scanSnapshot(rows)
		if err != nil {
			return nil, nil, fmtError("scan purgeable snapshot", err)
		}
		out = append(out, snap)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmtError("list purgeable snapshots", err)
	}
	if len(out) > limit {
		out = out[:limit]
		last := out[len(out)-1]
		return out, &SnapshotCleanupCursor{UpdatedAt: last.UpdatedAt, ID: last.ID}, nil
	}
	return out, nil, nil
}

// CleanupArtifactsOnNode walks every immutable generation recorded on a node,
// including rows already marked purged. The node inventory reconciler compares
// these with Info.snapshots so an artifact that reappears after a late
// SaveSnapshot (DeleteSnapshot does not fence an earlier save) is cleaned
// again. It never invents an artifact: only rows with this node_id are
// returned.
func (s *Store) CleanupArtifactsOnNode(ctx context.Context, nodeID string, after *SnapshotCleanupCursor, limit int) ([]SavedSnapshot, *SnapshotCleanupCursor, error) {
	limit = clamp(limit, 1, 500, 100)
	args := []any{nodeID}
	where := `node_id = $1
		  AND (deleted_at IS NOT NULL OR retired_at IS NOT NULL OR status = 'failed')`
	if after != nil {
		args = append(args, after.UpdatedAt, after.ID)
		where += fmt.Sprintf(" AND (updated_at, id) > ($%d, $%d)", len(args)-1, len(args))
	}
	args = append(args, limit+1)
	sql := `SELECT ` + snapshotCols + ` FROM saved_snapshots WHERE ` + where +
		` ORDER BY updated_at, id LIMIT $` + fmt.Sprintf("%d", len(args))
	rows, err := s.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, nil, fmtError("list node cleanup artifacts", err)
	}
	defer rows.Close()
	var out []SavedSnapshot
	for rows.Next() {
		snap, err := scanSnapshot(rows)
		if err != nil {
			return nil, nil, fmtError("scan node cleanup artifact", err)
		}
		out = append(out, snap)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmtError("list node cleanup artifacts", err)
	}
	if len(out) > limit {
		out = out[:limit]
		last := out[len(out)-1]
		return out, &SnapshotCleanupCursor{UpdatedAt: last.UpdatedAt, ID: last.ID}, nil
	}
	return out, nil, nil
}

// SavedSnapshotByArtifact is the system reconciler's global artifact lookup.
// Artifact ids are server-generated and unique, so a node's Info list can be
// matched without guessing an owner. Unknown ids report false and are never
// deleted.
func (s *Store) SavedSnapshotByArtifact(ctx context.Context, artifactID string) (SavedSnapshot, bool, error) {
	row := s.pool.QueryRow(ctx,
		`SELECT `+snapshotCols+` FROM saved_snapshots WHERE artifact_id = $1`, artifactID)
	snap, err := scanSnapshot(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return SavedSnapshot{}, false, nil
	}
	if err != nil {
		return SavedSnapshot{}, false, fmtError("select snapshot by artifact", err)
	}
	return snap, true, nil
}

// EnqueueSnapshotDelete writes one snapshot.delete job unless the artifact
// already has a queued or running cleanup. The artifact row is locked so two
// reconcilers cannot enqueue duplicates; DeleteSnapshot is idempotent anyway.
func (s *Store) EnqueueSnapshotDelete(ctx context.Context, owner uuid.UUID, snapshotID uuid.UUID) (bool, error) {
	var added bool
	err := s.runTx(ctx, "enqueue snapshot delete", func(ctx context.Context, tx pgx.Tx) error {
		row := tx.QueryRow(ctx, `
			SELECT `+snapshotCols+` FROM saved_snapshots
			WHERE id = $1 AND owner_id = $2 FOR UPDATE`, snapshotID, owner)
		snap, err := scanSnapshot(row)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return fmtError("enqueue snapshot delete read", err)
		}
		added, err = enqueueSnapshotDeleteTx(ctx, tx, owner, snap)
		return err
	})
	if err != nil {
		return false, err
	}
	return added, nil
}

// MarkSnapshotPurged records that the node confirmed its snapshot artifact is
// gone. It is idempotent and refuses a row that still has a restore pin or is
// not retired/deleted/failed.
func (s *Store) MarkSnapshotPurged(ctx context.Context, owner uuid.UUID, snapshotID uuid.UUID, artifactID string) (SavedSnapshot, error) {
	var out SavedSnapshot
	err := s.runTx(ctx, "mark snapshot purged", func(ctx context.Context, tx pgx.Tx) error {
		row := tx.QueryRow(ctx, `
			SELECT `+snapshotCols+` FROM saved_snapshots
			WHERE id = $1 AND owner_id = $2 FOR UPDATE`, snapshotID, owner)
		snap, err := scanSnapshot(row)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return fmtError("mark snapshot purged read", err)
		}
		if snap.ArtifactID != artifactID {
			return ErrConflict
		}
		if snap.PurgedAt != nil {
			out = snap
			return nil
		}
		if !snapshotPurgeable(snap) {
			return ErrSnapshotNotPurgeable
		}
		updated := tx.QueryRow(ctx, `
			UPDATE saved_snapshots SET purged_at = now(), cleanup_error = '', updated_at = now()
			WHERE id = $1 AND owner_id = $2
			RETURNING `+snapshotCols, snapshotID, owner)
		out, err = scanSnapshot(updated)
		if err != nil {
			return fmtError("mark snapshot purged", err)
		}
		if _, err := tx.Exec(ctx, `DELETE FROM saved_snapshot_ssh_keys WHERE saved_snapshot_id = $1`, snapshotID); err != nil {
			return fmtError("delete a purged snapshot's ssh keys", err)
		}
		return nil
	})
	if err != nil {
		return SavedSnapshot{}, err
	}
	return out, nil
}

// ReopenSnapshotCleanup re-arms cleanup for an artifact that reappeared in a
// node's Info list after it had been marked purged. It never touches unknown
// artifacts: the row must be known, immutable (retired/deleted/failed), have
// no pins and a recorded node. It clears purged_at and enqueues one cleanup
// job transactionally.
func (s *Store) ReopenSnapshotCleanup(ctx context.Context, owner uuid.UUID, snapshotID uuid.UUID, artifactID string) (SavedSnapshot, bool, error) {
	var (
		out     SavedSnapshot
		changed bool
	)
	err := s.runTx(ctx, "reopen snapshot cleanup", func(ctx context.Context, tx pgx.Tx) error {
		row := tx.QueryRow(ctx, `
			SELECT `+snapshotCols+` FROM saved_snapshots
			WHERE id = $1 AND owner_id = $2 FOR UPDATE`, snapshotID, owner)
		snap, err := scanSnapshot(row)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return fmtError("reopen snapshot cleanup read", err)
		}
		if snap.ArtifactID != artifactID {
			return ErrConflict
		}
		if !snapshotImmutableArtifact(snap) {
			return ErrSnapshotNotPurgeable
		}
		if snap.PurgedAt == nil {
			out = snap
			return nil
		}
		updated := tx.QueryRow(ctx, `
			UPDATE saved_snapshots SET purged_at = NULL, cleanup_error = '', updated_at = now()
			WHERE id = $1 AND owner_id = $2
			RETURNING `+snapshotCols, snapshotID, owner)
		out, err = scanSnapshot(updated)
		if err != nil {
			return fmtError("reopen snapshot cleanup", err)
		}
		changed = true
		_, err = enqueueSnapshotDeleteTx(ctx, tx, owner, out)
		return err
	})
	if err != nil {
		return SavedSnapshot{}, false, err
	}
	return out, changed, nil
}

// snapshotNameTx reads the immutable name of one generation.
func snapshotNameTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, snapshotID uuid.UUID) (string, error) {
	var name string
	err := tx.QueryRow(ctx,
		`SELECT name FROM saved_snapshots WHERE id = $1 AND owner_id = $2`,
		snapshotID, owner).Scan(&name)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrNotFound
	}
	if err != nil {
		return "", fmtError("snapshot name read", err)
	}
	return name, nil
}

// lockSnapshotSaveJobFenceTx proves this caller still owns the live save claim
// and that the claim belongs to this owner and artifact generation. It locks
// the job row FOR SHARE, the same fixed order as the reconciler's FOR UPDATE,
// so a completion and a reconciliation decision cannot interleave.
func lockSnapshotSaveJobFenceTx(ctx context.Context, tx pgx.Tx, jobID uuid.UUID,
	worker string, token uuid.UUID, owner uuid.UUID, snapshotID uuid.UUID,
) error {
	if jobID == uuid.Nil() || worker == "" || token == uuid.Nil() {
		return ErrJobNotLeased
	}
	var one int
	err := tx.QueryRow(ctx, `
		SELECT 1 FROM jobs
		WHERE id = $1 AND `+jobFence+`
		  AND owner_id = $4 AND snapshot_id = $5 AND kind = $6
		FOR SHARE`, jobID, worker, token, owner, snapshotID, JobSaveSnapshot).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrJobNotLeased
	}
	if err != nil {
		return fmtError("lock snapshot save job fence", err)
	}
	return nil
}

// lockSnapshotNameTx serializes same-name saves/deletes for one owner.
func lockSnapshotNameTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, name string) error {
	if _, err := tx.Exec(ctx,
		`SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`,
		"bbraft-snapshot:"+owner.String()+":"+name); err != nil {
		return fmtError("lock snapshot name", err)
	}
	return nil
}

// lockSnapshotRowsTx locks every generation row of one owner+name in id order.
// This is the fixed lock order every snapshot writer uses.
func lockSnapshotRowsTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, name string) ([]SavedSnapshot, error) {
	rows, err := tx.Query(ctx, `
		SELECT `+snapshotCols+` FROM saved_snapshots
		WHERE owner_id = $1 AND name = $2 ORDER BY id FOR UPDATE`, owner, name)
	if err != nil {
		return nil, fmtError("lock snapshot rows", err)
	}
	defer rows.Close()
	var out []SavedSnapshot
	for rows.Next() {
		snap, err := scanSnapshot(rows)
		if err != nil {
			return nil, fmtError("scan locked snapshot", err)
		}
		out = append(out, snap)
	}
	if err := rows.Err(); err != nil {
		return nil, fmtError("lock snapshot rows", err)
	}
	return out, nil
}

// findSnapshot returns the generation with id from an already-locked set.
func findSnapshot(rows []SavedSnapshot, id uuid.UUID) (SavedSnapshot, bool) {
	for _, row := range rows {
		if row.ID == id {
			return row, true
		}
	}
	return SavedSnapshot{}, false
}

// currentSnapshot returns the live current generation from an already-locked
// set, if any.
func currentSnapshot(rows []SavedSnapshot) *SavedSnapshot {
	for i := range rows {
		if rows[i].DeletedAt == nil && rows[i].IsCurrent {
			return &rows[i]
		}
	}
	return nil
}

// retireOlderReadyTx marks every other live ready generation of the name
// retired and returns the updated rows for cleanup.
func retireOlderReadyTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, name string, keep uuid.UUID) ([]SavedSnapshot, error) {
	rows, err := tx.Query(ctx, `
		UPDATE saved_snapshots SET retired_at = now(), is_current = false, updated_at = now()
		WHERE owner_id = $1 AND name = $2 AND id <> $3
		  AND deleted_at IS NULL AND status = 'ready' AND retired_at IS NULL
		RETURNING `+snapshotCols, owner, name, keep)
	if err != nil {
		return nil, fmtError("retire older snapshot generation", err)
	}
	defer rows.Close()
	var out []SavedSnapshot
	for rows.Next() {
		snap, err := scanSnapshot(rows)
		if err != nil {
			return nil, fmtError("scan retired snapshot", err)
		}
		out = append(out, snap)
	}
	if err := rows.Err(); err != nil {
		return nil, fmtError("retire older snapshot generation", err)
	}
	return out, nil
}

// mergeSnapshotNodeID prefers the row's recorded node and refuses a payload
// that tries to redirect the artifact to another node.
func mergeSnapshotNodeID(recorded *string, fromPayload string) (string, error) {
	if recorded != nil && *recorded != "" {
		if fromPayload != "" && fromPayload != *recorded {
			return "", ErrConflict
		}
		return *recorded, nil
	}
	if fromPayload == "" {
		return "", errors.New("db: snapshot has no artifact node")
	}
	return fromPayload, nil
}

// enqueueSnapshotDeleteOrNoop is the transaction-local backstop after a row
// becomes purgeable.
func enqueueSnapshotDeleteOrNoop(ctx context.Context, tx pgx.Tx, owner uuid.UUID, snap SavedSnapshot) error {
	_, err := enqueueSnapshotDeleteTx(ctx, tx, owner, snap)
	return err
}

// enqueueSnapshotDeleteTx inserts at most one active cleanup job per artifact.
func enqueueSnapshotDeleteTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, snap SavedSnapshot) (bool, error) {
	if snap.PurgedAt != nil || snap.NodeID == nil || *snap.NodeID == "" || !snapshotPurgeable(snap) {
		return false, nil
	}
	if _, err := tx.Exec(ctx,
		`SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`,
		"bbraft-snapshot-delete:"+snap.ID.String()); err != nil {
		return false, fmtError("lock snapshot cleanup", err)
	}
	var active bool
	if err := tx.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM jobs
			WHERE owner_id = $1 AND snapshot_id = $2 AND kind = $3
			  AND state IN ('queued', 'running'))`,
		owner, snap.ID, JobDeleteSnapshot).Scan(&active); err != nil {
		return false, fmtError("check active snapshot cleanup", err)
	}
	if active {
		return false, nil
	}
	payload, err := marshalJobPayload(DeleteSnapshotPayload{
		SnapshotID: snap.ID,
		NodeID:     *snap.NodeID,
		ArtifactID: snap.ArtifactID,
	})
	if err != nil {
		return false, err
	}
	sandboxID := snap.SandboxID
	if _, err := enqueueJobTx(ctx, tx, JobInput{
		Kind:       JobDeleteSnapshot,
		OwnerID:    owner,
		SandboxID:  &sandboxID,
		SnapshotID: &snap.ID,
		Payload:    payload,
	}); err != nil {
		return false, err
	}
	return true, nil
}

// snapshotPurgeable is the single cleanup predicate: an immutable retired,
// deleted or failed artifact that has not been purged yet.
func snapshotPurgeable(snap SavedSnapshot) bool {
	return snap.PurgedAt == nil && snapshotImmutableArtifact(snap)
}

// snapshotImmutableArtifact reports the terminal artifact states and safety
// conditions under which cleanup may run. A purged row is included so node
// inventory reconciliation can detect an artifact that reappeared after a late
// SaveSnapshot; DeleteSnapshot is idempotent but does not fence an earlier
// save, so repeated reconciliation is required.
func snapshotImmutableArtifact(snap SavedSnapshot) bool {
	return snap.Pins == 0 && snap.NodeID != nil && *snap.NodeID != "" &&
		(snap.DeletedAt != nil || snap.RetiredAt != nil || snap.Status == SnapshotFailed)
}

// snapshotCanonicalDisk returns the grow-only floor for a saved snapshot: the
// larger of its recorded disk and the known machine-type disk. Zero means
// neither is known and restore must refuse rather than guess.
func snapshotCanonicalDisk(snap SavedSnapshot) uint64 {
	floor := uint64(0)
	switch snap.MachineType {
	case "small", "default":
		floor = 51
	case "large":
		floor = 111
	case "xlarge":
		floor = 251
	}
	return max(snap.DiskGiB, floor)
}

// stoppedSaveGenerationTx admits a generation-backed save of a stopped source
// only when [Store.LatestGeneration] would find a generation to pin: none
// completed is [ErrSnapshotSourceNotReady], and a newest generation its owner
// deleted is [ErrNewestSnapshotDeleted] (an older one never stands in). The
// save job checks again, since a generation can still go before it runs.
func stoppedSaveGenerationTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID string) error {
	var deleted bool
	err := tx.QueryRow(ctx, `
		SELECT deleted_at IS NOT NULL FROM snapshots
		WHERE owner_id = $1 AND sandbox_id = $2 AND status = 'completed' AND purged_at IS NULL
		ORDER BY cut_at DESC, generation DESC, id DESC
		LIMIT 1`, owner, sandboxID).Scan(&deleted)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrSnapshotSourceNotReady
	}
	if err != nil {
		return fmtError("snapshot source generation read", err)
	}
	if deleted {
		return ErrNewestSnapshotDeleted
	}
	return nil
}

// snapshotSourceReady reports the states a save may start from.
func snapshotSourceReady(state SandboxState) bool {
	switch state {
	case StateReady, StateIdle, StateRunning:
		return true
	default:
		return false
	}
}

// snapshotPinReleasable reports the confirmed outcomes that may release a
// restore pin: the sandbox reached a ready-ish state, StopVM confirmed the VM
// off with its disk kept (canonical archived), or its reservation was already
// released after a confirmed DeleteVM. Archiving is deliberately excluded
// (unless nothing is reserved): the first disk may still be in flight and the
// artifact must stay until the stop outcome is confirmed. This is not part of
// the save/create source rules; snapshotSourceReady stays unchanged.
func snapshotPinReleasable(state SandboxState, vcpus, memoryMiB, diskGiB int64) bool {
	if snapshotSourceReady(state) || state == StateArchived {
		return true
	}
	return vcpus == 0 && memoryMiB == 0 && diskGiB == 0
}
