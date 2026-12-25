package db

// What a start that is not admitted yet needs of its node. Placement asks before
// it looks for one; the admission decides the pin again in its transaction, and
// the worker asks the node once more before anything boots.

import (
	"context"
	"errors"

	"uuid"
)

// StartRequest is a start as its admission will decide it.
type StartRequest struct {
	Owner       uuid.UUID
	Environment EnvironmentChoice
	// SandboxID is the sandbox a resume starts, or the source of a fork. Empty
	// is a create.
	SandboxID string
	// GenerationID is the generation whose disk the start restores, and
	// SavedSnapshotID the node-local saved copy. Without one, a resume and a
	// fork start from the disk of SandboxID, and a create from a fresh one.
	GenerationID    *uuid.UUID
	SavedSnapshotID *uuid.UUID
}

// StartNeedsEnvironment reports whether only a node with the environment feature
// can take the start: its environment passes something, or its disk must be
// scrubbed, or rid of its creator's logins or of an SSH key. The copy named by
// the request may be another account's: the caller has authorized it, and learns
// nothing of it but this answer.
//
// [ErrUnknownEnvironment] is an environment the account does not have,
// [ErrNotFound] a sandbox, and [ErrSnapshotNotFound] a copy that is gone.
func (s *Store) StartNeedsEnvironment(ctx context.Context, r StartRequest) (bool, error) {
	if r.Owner == uuid.Nil() {
		return false, ErrNoOwner
	}
	sbx := Sandbox{OwnerID: r.Owner, Disk: DiskRecord{Versions: []uuid.UUID{}}}
	var current Sandbox
	if r.SandboxID != "" {
		var err error
		if current, err = s.Sandbox(ctx, r.Owner, r.SandboxID); err != nil {
			return false, err
		}
		if held, err := s.needsHold(ctx, current, r.GenerationID != nil); err != nil || held {
			return held, err
		}
		sbx.Disk = current.Disk
	} else if err := s.ensurePinnable(ctx, r.Owner, r.Environment); err != nil {
		return false, err
	}
	var copied copiedDisk
	if r.GenerationID != nil || r.SavedSnapshotID != nil {
		var err error
		if r.GenerationID != nil {
			copied, err = generationDiskTx(ctx, s.pool, *r.GenerationID)
		} else {
			copied, err = savedDiskTx(ctx, s.pool, *r.SavedSnapshotID)
		}
		if errors.Is(err, ErrNotFound) {
			return false, ErrSnapshotNotFound
		}
		if err != nil {
			return false, err
		}
		sbx.Disk = copied.recordFor(r.Owner)
	}
	var (
		who = pinFor{wallet: r.Owner, creator: current.CreatedBy}
		pin environmentPin
		err error
	)
	if r.SandboxID != "" {
		pin, err = pinChangeTx(ctx, s.pool, who, r.Environment, current.EnvironmentVersionID, current.NoEnv)
	} else {
		// A create's request does not say who makes it. An environment that was
		// resolved is one the caller may use, as the copy above; the admission
		// checks its owner against the creator.
		who.creator = r.Owner
		if r.Environment.ID != uuid.Nil() {
			if who.creator, err = environmentOwner(ctx, s.pool, r.Environment.ID); err != nil {
				return false, err
			}
		}
		pin, err = pinCreateTx(ctx, s.pool, who, r.Environment, copied.noEnv)
	}
	if err != nil {
		return false, err
	}
	sbx.NoEnv = pin.noEnv
	if pin.version != nil {
		sbx.EnvironmentVersionID = new(pin.version.ID)
	}
	if scrub, err := needsScrub(ctx, s.pool, sbx); err != nil || scrub {
		return scrub, err
	}
	return versionNeedsNode(ctx, s.pool, sbx.EnvironmentVersionID)
}
