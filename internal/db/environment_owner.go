package db

// Whose environment a sandbox is pinned to, and what that lets the sandbox have.
//
// A sandbox in a person's wallet is pinned to one of their environments. One in
// an organization's wallet is pinned to an environment of the organization or to
// one of the person who made it (created_by), never to a stranger's (migration
// 00074). Everything about the pinned version belongs to the version's owner: its
// contents are sealed for them, and the repositories, git credentials and AI
// credential profiles it names are theirs. Everything about the sandbox belongs
// to its wallet (owner_id): its own env, its jobs, events and placeholders.
//
// Two rules decide what may be read, and every read of a pinned version uses one
// of them:
//
//   - pinOpenSQL: the version may be opened. It is what the start of the sandbox
//     delivers.
//   - pinLoginsSQL: the sandbox may also have the live logins of the version's
//     owner: a git credential, AI keys, placeholders for them. These can appear
//     long after the start. The owner's logins reach a sandbox of an
//     organization only while it is marked as holding them (so that no teammate
//     is let into it) and the person is a member of the organization.

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

const (
	// pinOpenSQL is the first rule, for a sandbox s and its version v.
	pinOpenSQL = `v.owner_id IN (s.owner_id, s.created_by)`

	// creatorMemberSQL says, for a sandbox s of an organization, that the person
	// who made it is a member of it now.
	creatorMemberSQL = `EXISTS (
		SELECT 1 FROM org_members lm WHERE lm.org_id = s.owner_id AND lm.account_id = s.created_by)`

	// pinLoginsSQL is the second rule, for a sandbox s and the owner of its
	// version (or of a credential profile it names), v.
	pinLoginsSQL = `(v.owner_id = s.owner_id OR v.owner_id = s.created_by AND s.holds_creator_logins AND ` + creatorMemberSQL + `)`

	// pinUpgradeSQL says that a sandbox s follows its version v: the owner of the
	// environment may move it to another version. A person's environment reaches
	// the sandboxes they made, in an organization while they are a member.
	pinUpgradeSQL = `(v.owner_id = s.owner_id OR v.owner_id = s.created_by AND ` + creatorMemberSQL + `)`
)

// pinnedOwner returns the owner of a version that sbx is, or is about to be,
// pinned to: its wallet or its creator. Any other version is [ErrNotFound].
func pinnedOwner(ctx context.Context, q rowQuerier, sbx Sandbox, version uuid.UUID) (uuid.UUID, error) {
	if sbx.CreatedBy == sbx.OwnerID {
		return sbx.OwnerID, nil // the read that follows is scoped by it
	}
	var owner uuid.UUID
	if err := q.QueryRow(ctx, `SELECT owner_id FROM environment_versions WHERE id = $1 AND owner_id IN ($2, $3)`,
		version, sbx.OwnerID, sbx.CreatedBy).Scan(&owner); err != nil {
		return uuid.Nil(), errNoRows("read the owner of a pinned environment version", err)
	}
	return owner, nil
}

// pinnedVersionConfig is [Store.EnvironmentVersionConfig] of a version that sbx
// is, or is about to be, pinned to.
func (s *Store) pinnedVersionConfig(ctx context.Context, sbx Sandbox, version uuid.UUID) (EnvironmentVersion, environments.Config, error) {
	owner, err := pinnedOwner(ctx, s.pool, sbx, version)
	if err != nil {
		return EnvironmentVersion{}, environments.Config{}, err
	}
	return s.EnvironmentVersionConfig(ctx, owner, version)
}

// sandboxVersion returns the metadata of a version that the sandbox may be pinned
// to, deleted or not. owner is the sandbox's wallet.
func sandboxVersion(ctx context.Context, q rowQuerier, owner uuid.UUID, sandboxID string, version uuid.UUID) (EnvironmentVersion, error) {
	v, err := scanEnvironmentVersion(q.QueryRow(ctx, `
		SELECT `+versionColumns+` FROM environment_versions
		WHERE id = $1 AND EXISTS (SELECT 1 FROM sandboxes s
			WHERE s.id = $2 AND s.owner_id = $3 AND environment_versions.owner_id IN (s.owner_id, s.created_by))`,
		version, sandboxID, owner))
	if err != nil {
		return EnvironmentVersion{}, errNoRows("read a sandbox's environment version", err)
	}
	return v, nil
}

// loginsReach reports whether the live logins of versionOwner, whose environment
// sbx is pinned to, may reach sbx now: pinLoginsSQL for a sandbox that was read
// already. sbx carries its wallet, its creator and its mark.
func loginsReach(ctx context.Context, q rowQuerier, sbx Sandbox, versionOwner uuid.UUID) (bool, error) {
	if versionOwner == sbx.OwnerID {
		return true, nil
	}
	if versionOwner != sbx.CreatedBy || !sbx.HoldsCreatorLogins {
		return false, nil
	}
	var member bool
	if err := q.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM org_members WHERE org_id = $1 AND account_id = $2)`,
		sbx.OwnerID, sbx.CreatedBy).Scan(&member); err != nil {
		return false, fmtError("read the creator's membership", err)
	}
	return member, nil
}

// envSandbox reads of a live sandbox what composing its environment needs: the
// identity, the pin, the mark, how the env is delivered and the sealed env.
func envSandbox(ctx context.Context, q rowQuerier, owner uuid.UUID, sandboxID string) (sbx Sandbox, delivery EnvDelivery, sealed []byte, _ error) {
	sbx = Sandbox{ID: sandboxID, OwnerID: owner}
	err := q.QueryRow(ctx, `
		SELECT created_by, holds_creator_logins, environment_version_id, env_delivery, env_sealed FROM sandboxes
		WHERE id = $1 AND owner_id = $2 AND deleted_at IS NULL`, sandboxID, owner).
		Scan(&sbx.CreatedBy, &sbx.HoldsCreatorLogins, &sbx.EnvironmentVersionID, &delivery, &sealed)
	if err != nil {
		return Sandbox{}, "", nil, errNoRows("read sandbox environment", err)
	}
	return sbx, delivery, sealed, nil
}

// environmentOwner returns the owner of an environment that is not deleted.
func environmentOwner(ctx context.Context, q rowQuerier, id uuid.UUID) (uuid.UUID, error) {
	var owner uuid.UUID
	err := q.QueryRow(ctx, `SELECT owner_id FROM environments WHERE id = $1 AND deleted_at IS NULL`, id).Scan(&owner)
	if errors.Is(err, pgx.ErrNoRows) {
		return uuid.Nil(), ErrUnknownEnvironment
	}
	if err != nil {
		return uuid.Nil(), fmtError("read the owner of an environment", err)
	}
	return owner, nil
}
