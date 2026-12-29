package db

// The members of an org: who changes whom, transfer, removal, deletion of the
// org and reassignment of a sandbox.
//
// Every change of a membership locks the org's account row first and reads the
// roles in later statements, so two changes of one org run one at a time and
// each decides on what the earlier one committed: the org always has exactly one
// owner. A start takes the same row FOR KEY SHARE (see [lockMemberCapTx]),
// which [Store.DeleteOrg] alone excludes.

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// Errors of the member methods, compared with errors.Is.
var (
	// ErrNotOrgMember means the caller is not a member of the org, or there is
	// no such org; the two are one answer.
	ErrNotOrgMember = errors.New("db: not a member of the organization")
	// ErrOrgNotEmpty refuses to delete an org that still has a sandbox or a
	// saved snapshot.
	ErrOrgNotEmpty = errors.New("db: organization is not empty")
	// ErrOwnerCannotLeave refuses to remove or demote the owner: only a
	// transfer ends ownership.
	ErrOwnerCannotLeave = errors.New("db: the owner cannot leave the organization")
	// ErrInvalidMemberRole rejects a role a member or an invite cannot be
	// given: anything but admin and member.
	ErrInvalidMemberRole = errors.New("db: invalid member role")
	// ErrTransferSelf rejects a transfer to the owner who makes it.
	ErrTransferSelf = errors.New("db: the organization is already yours")
	// ErrCreatorIsMember refuses to hand over the sandbox of someone who is
	// still a member of the org.
	ErrCreatorIsMember = errors.New("db: the sandbox's creator is still a member")
	// ErrSandboxHoldsLogins refuses to hand over a sandbox that holds its
	// creator's logins, or whose wipe of them is still pending.
	ErrSandboxHoldsLogins = errors.New("db: sandbox holds its creator's logins")
	// ErrSandboxHoldsMemory refuses to hand over a sandbox with a memory
	// snapshot.
	ErrSandboxHoldsMemory = errors.New("db: sandbox has a memory snapshot")
)

// Member is one person of an org.
type Member struct {
	ID   uuid.UUID
	Name string
	Role OrgRole
	// MaxActiveSandboxes is the member's cap on active sandboxes; nil is none.
	MaxActiveSandboxes *int
	// JoinedAt is when the person became a member.
	JoinedAt time.Time
}

// MemberPatch is a change to one member; a zero patch changes nothing.
type MemberPatch struct {
	// Role, when set, is admin or member.
	Role *OrgRole
	// SetMaxActiveSandboxes says that MaxActiveSandboxes is part of the change;
	// a nil cap then removes it.
	SetMaxActiveSandboxes bool
	MaxActiveSandboxes    *int
}

// Manages reports the roles that change members and invites and act on what
// other members made: owner and admin.
func (r OrgRole) Manages() bool { return r == OrgOwner || r == OrgAdmin }

// invitable reports whether an invite or a change of role may give r.
func (r OrgRole) invitable() bool { return r == OrgAdmin || r == OrgMember }

// lockOrgForUseTx holds the org's row against [Store.DeleteOrg] for the rest of
// the transaction. It waits for a membership change only if that one deletes the
// org. A transaction that locks a membership calls it first.
func lockOrgForUseTx(ctx context.Context, tx pgx.Tx, org uuid.UUID) error {
	if _, err := tx.Exec(ctx, `SELECT 1 FROM accounts WHERE id = $1 AND kind = 'org' FOR KEY SHARE`, org); err != nil {
		return fmtError("lock org for use", err)
	}
	return nil
}

// lockOrgChangeTx locks the org's row for a change of who is in it and returns
// the actor's role, read once the lock is held. strength is "FOR NO KEY UPDATE",
// or "FOR UPDATE" to shut out every start as well. [ErrNotOrgMember] means the
// actor is not a member; [ErrOrgSuspended] that the org is suspended, and the
// role comes with it for the one change a suspended org allows.
func lockOrgChangeTx(ctx context.Context, tx pgx.Tx, actor, org uuid.UUID, strength string) (OrgRole, error) {
	var suspended *time.Time
	err := tx.QueryRow(ctx,
		`SELECT suspended_at FROM accounts WHERE id = $1 AND kind = 'org' `+strength, org).Scan(&suspended)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrNotOrgMember
	}
	if err != nil {
		return "", fmtError("lock org", err)
	}
	role, err := memberRoleTx(ctx, tx, org, actor)
	if errors.Is(err, ErrNotFound) {
		return "", ErrNotOrgMember
	}
	if err != nil {
		return "", err
	}
	if suspended != nil {
		return role, ErrOrgSuspended
	}
	return role, nil
}

// memberRoleTx is person's role in org, or [ErrNotFound].
func memberRoleTx(ctx context.Context, tx pgx.Tx, org, person uuid.UUID) (OrgRole, error) {
	var role string
	err := tx.QueryRow(ctx,
		`SELECT role FROM org_members WHERE org_id = $1 AND account_id = $2`, org, person).Scan(&role)
	if err != nil {
		return "", errNoRows("select member role", err)
	}
	return OrgRole(role), nil
}

const memberSelect = `SELECT a.id, a.name, m.role, m.max_active_sandboxes, m.created_at
	FROM org_members m JOIN accounts a ON a.id = m.account_id
	WHERE m.org_id = $1 `

func scanMember(row scanner) (Member, error) {
	var (
		m    Member
		role string
	)
	err := row.Scan(&m.ID, &m.Name, &role, &m.MaxActiveSandboxes, &m.JoinedAt)
	m.Role = OrgRole(role)
	return m, err
}

// OrgMembers lists the members of org, oldest first, for a person who is one.
func (s *Store) OrgMembers(ctx context.Context, actor, org uuid.UUID) ([]Member, error) {
	if _, err := s.PersonOrg(ctx, actor, org); err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, ErrNotOrgMember
		}
		return nil, err
	}
	rows, err := s.pool.Query(ctx, memberSelect+`ORDER BY m.created_at, a.id`, org)
	if err != nil {
		return nil, fmtError("list members", err)
	}
	members, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Member, error) { return scanMember(row) })
	if err != nil {
		return nil, fmtError("list members", err)
	}
	return members, nil
}

// UpdateMember changes a member's role or cap on behalf of actor, an owner or an
// admin, and returns the member. Only the owner touches the owner, and the
// owner's role changes by [Store.TransferOrg] alone ([ErrOwnerCannotLeave]).
// Nobody becomes owner this way ([ErrInvalidMemberRole]). [ErrNotFound] means
// target is not a member. A person who stops being an admin loses the invites
// they made and nobody used.
func (s *Store) UpdateMember(ctx context.Context, actor, org, target uuid.UUID, patch MemberPatch) (Member, error) {
	if patch.Role != nil && !patch.Role.invitable() {
		return Member{}, ErrInvalidMemberRole
	}
	var out Member
	err := s.runTx(ctx, "update member", func(ctx context.Context, tx pgx.Tx) error {
		role, err := lockOrgChangeTx(ctx, tx, actor, org, "FOR NO KEY UPDATE")
		if err != nil {
			return err
		}
		if !role.Manages() {
			return ErrOrgRole
		}
		current, err := memberRoleTx(ctx, tx, org, target)
		if err != nil {
			return err
		}
		if current == OrgOwner {
			if role != OrgOwner {
				return ErrOrgRole
			}
			if patch.Role != nil {
				return ErrOwnerCannotLeave
			}
		}
		if patch.Role != nil {
			if _, err := tx.Exec(ctx, `UPDATE org_members SET role = $3 WHERE org_id = $1 AND account_id = $2`,
				org, target, string(*patch.Role)); err != nil {
				return fmtError("set member role", err)
			}
			if !patch.Role.Manages() {
				if err := dropInvitesOfTx(ctx, tx, org, target); err != nil {
					return err
				}
			}
		}
		if patch.SetMaxActiveSandboxes {
			if _, err := tx.Exec(ctx, `UPDATE org_members SET max_active_sandboxes = $3 WHERE org_id = $1 AND account_id = $2`,
				org, target, patch.MaxActiveSandboxes); err != nil {
				return fmtError("set member cap", err)
			}
		}
		out, err = scanMember(tx.QueryRow(ctx, memberSelect+`AND m.account_id = $2`, org, target))
		if err != nil {
			return errNoRows("reread member", err)
		}
		return nil
	})
	if err != nil {
		return Member{}, err
	}
	return out, nil
}

// RemoveMember takes target out of org: an owner or an admin removes, anyone
// removes themselves. The owner is never removed ([ErrOwnerCannotLeave] for the
// owner's own request, [ErrOrgRole] for another's). A suspended org lets a
// member leave and refuses every other removal ([ErrOrgSuspended]).
//
// The same transaction revokes target's keys of the org, deletes the unused
// invites they made and revokes the share codes of the org snapshots they saved.
// Their SSH keys leave the org's sandboxes (ssh_keys.go). Their sandboxes and
// snapshots stay the org's.
func (s *Store) RemoveMember(ctx context.Context, actor, org, target uuid.UUID) error {
	return s.runTx(ctx, "remove member", func(ctx context.Context, tx pgx.Tx) error {
		role, err := lockOrgChangeTx(ctx, tx, actor, org, "FOR NO KEY UPDATE")
		if err != nil && !(actor == target && errors.Is(err, ErrOrgSuspended)) {
			return err
		}
		if actor != target && !role.Manages() {
			return ErrOrgRole
		}
		current, err := memberRoleTx(ctx, tx, org, target)
		if err != nil {
			return err
		}
		if current == OrgOwner {
			if actor != target {
				return ErrOrgRole
			}
			return ErrOwnerCannotLeave
		}
		// The delete waits for the starts of this member that hold the row; they
		// commit first and their sandboxes stay with the org.
		if _, err := tx.Exec(ctx, `DELETE FROM org_members WHERE org_id = $1 AND account_id = $2`, org, target); err != nil {
			return fmtError("delete member", err)
		}
		if _, err := tx.Exec(ctx, `UPDATE api_keys SET revoked_at = now()
			WHERE account_id = $2 AND org_id = $1 AND revoked_at IS NULL`, org, target); err != nil {
			return fmtError("revoke a member's org keys", err)
		}
		if err := dropInvitesOfTx(ctx, tx, org, target); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE snapshot_shares s SET status = 'revoked', revoked_at = now()
			WHERE s.owner_id = $1 AND s.status = 'active' AND EXISTS (
				SELECT 1 FROM saved_snapshots v
				WHERE v.owner_id = s.owner_id AND v.name = s.name AND v.created_by = $2 AND v.deleted_at IS NULL)`,
			org, target); err != nil {
			return fmtError("revoke a member's share codes", err)
		}
		// Their SSH keys leave the running sandboxes now, the others at their
		// next start. Their quick tunnels end.
		return enqueueAccessJobsTx(ctx, tx, `s.owner_id = $1 AND (`+sshKeysDueSQL()+` OR `+tunnelsDueSQL()+`)`, org)
	})
}

// TransferOrg makes target, a member, the owner and the owner who asks an admin.
// [ErrOrgRole] means actor is not the owner.
func (s *Store) TransferOrg(ctx context.Context, actor, org, target uuid.UUID) error {
	return s.runTx(ctx, "transfer org", func(ctx context.Context, tx pgx.Tx) error {
		role, err := lockOrgChangeTx(ctx, tx, actor, org, "FOR NO KEY UPDATE")
		if err != nil {
			return err
		}
		if role != OrgOwner {
			return ErrOrgRole
		}
		if actor == target {
			return ErrTransferSelf
		}
		if _, err := memberRoleTx(ctx, tx, org, target); err != nil {
			return err
		}
		for _, change := range []struct {
			person uuid.UUID
			role   OrgRole
		}{{actor, OrgAdmin}, {target, OrgOwner}} {
			if _, err := tx.Exec(ctx, `UPDATE org_members SET role = $3 WHERE org_id = $1 AND account_id = $2`,
				org, change.person, string(change.role)); err != nil {
				return fmtError("transfer org", err)
			}
		}
		return nil
	})
}

// DeleteOrg deletes an org on behalf of its owner. It must be empty: no sandbox
// that is not deleted and no saved snapshot that is kept or being saved
// ([ErrOrgNotEmpty]). The check is made under a lock on the org's row that
// every start and save in the org also takes, so none slips in behind it.
//
// The account row stays, with no members: the history of the org's deleted
// sandboxes refers to it. Its memberships and invites go (and with a membership
// every listing of the person in an access list), and its keys and share codes
// are revoked. Its environments are deleted and every version of them, with the
// sealed variables, files and repositories, is removed from the database; the
// deleted sandboxes and snapshots that were pinned to one are pinned to none.
// Deletions still running finish on their own: none of them reads a version.
func (s *Store) DeleteOrg(ctx context.Context, actor, org uuid.UUID) error {
	return s.runTx(ctx, "delete org", func(ctx context.Context, tx pgx.Tx) error {
		role, err := lockOrgChangeTx(ctx, tx, actor, org, "FOR UPDATE")
		if err != nil {
			return err
		}
		if role != OrgOwner {
			return ErrOrgRole
		}
		var inUse bool
		if err := tx.QueryRow(ctx, `
			SELECT EXISTS (SELECT 1 FROM sandboxes WHERE owner_id = $1 AND deleted_at IS NULL)
				OR EXISTS (SELECT 1 FROM saved_snapshots
					WHERE owner_id = $1 AND deleted_at IS NULL AND retired_at IS NULL AND status IN ($2, $3))`,
			org, SnapshotSaving, SnapshotReady).Scan(&inUse); err != nil {
			return fmtError("check org is empty", err)
		}
		if inUse {
			return ErrOrgNotEmpty
		}
		// Everything a member could still reach the org with. What gives an org
		// a new kind of secret removes it here.
		for _, step := range []string{
			`DELETE FROM org_invites WHERE org_id = $1`,
			`DELETE FROM org_members WHERE org_id = $1`,
			`UPDATE api_keys SET revoked_at = now() WHERE org_id = $1 AND revoked_at IS NULL`,
			`UPDATE snapshot_shares SET status = 'revoked', revoked_at = now() WHERE owner_id = $1 AND status = 'active'`,
			// The environments and their secrets. Writers of them hold the org's
			// row, so none is running. The versions are what hold the contents;
			// what is pinned to one lets go of it first.
			`UPDATE environments SET deleted_at = coalesce(deleted_at, now()), is_default = false,
				access_restricted = false, updated_at = now() WHERE owner_id = $1`,
			`UPDATE sandboxes SET environment_version_id = NULL WHERE owner_id = $1 AND environment_version_id IS NOT NULL`,
			`UPDATE snapshots SET environment_version_id = NULL WHERE owner_id = $1 AND environment_version_id IS NOT NULL`,
			`UPDATE saved_snapshots SET environment_version_id = NULL WHERE owner_id = $1 AND environment_version_id IS NOT NULL`,
			`UPDATE memory_snapshots SET environment_version_id = NULL WHERE owner_id = $1 AND environment_version_id IS NOT NULL`,
			`DELETE FROM environment_versions WHERE owner_id = $1`,
		} {
			if _, err := tx.Exec(ctx, step, org); err != nil {
				return fmtError("delete org", err)
			}
		}
		return nil
	})
}

// ReassignSandbox makes target, a member, the creator of an org sandbox whose
// creator has left, on behalf of actor, an owner or an admin. A sandbox that was
// started with an environment of its old creator's own is left without one, and
// nothing else about the sandbox changes; its new creator gets what a creator
// has: the disk, its snapshots, its command history and its conversations. So a
// member's sandbox stays theirs ([ErrCreatorIsMember]). A sandbox that holds logins
// ([ErrSandboxHoldsLogins]) or has a memory snapshot ([ErrSandboxHoldsMemory])
// stays with its creator, and an active one must fit target's cap (a
// *[quota.Refusal] of [quota.KindMember]). [ErrNotFound] means there is no such
// sandbox in the org or target is not a member.
func (s *Store) ReassignSandbox(ctx context.Context, actor, org uuid.UUID, sandboxID string, target uuid.UUID) error {
	return s.runTx(ctx, "reassign sandbox", func(ctx context.Context, tx pgx.Tx) error {
		role, err := lockOrgChangeTx(ctx, tx, actor, org, "FOR NO KEY UPDATE")
		if err != nil {
			return err
		}
		if !role.Manages() {
			return ErrOrgRole
		}
		member, err := lockMemberCapTx(ctx, tx, org, target)
		if err != nil {
			return err
		}
		if target == org || !member.present {
			return ErrNotFound
		}
		var (
			creator      uuid.UUID
			logins, wipe bool
		)
		err = tx.QueryRow(ctx, `
			SELECT created_by, holds_creator_logins, wipe_pending FROM sandboxes
			WHERE id = $1 AND owner_id = $2 AND deleted_at IS NULL FOR UPDATE`,
			sandboxID, org).Scan(&creator, &logins, &wipe)
		if err != nil {
			return errNoRows("lock sandbox to reassign", err)
		}
		if creator == target {
			return nil
		}
		// The org's lock holds who is a member until this commits.
		switch _, err := memberRoleTx(ctx, tx, org, creator); {
		case err == nil:
			return ErrCreatorIsMember
		case !errors.Is(err, ErrNotFound):
			return err
		}
		if logins || wipe {
			return ErrSandboxHoldsLogins
		}
		var memory bool
		if err := tx.QueryRow(ctx,
			`SELECT EXISTS (SELECT 1 FROM memory_snapshots WHERE sandbox_id = $1)`, sandboxID).Scan(&memory); err != nil {
			return fmtError("read the sandbox's memory snapshot", err)
		}
		if memory {
			return ErrSandboxHoldsMemory
		}
		// An environment of the old creator's own stays theirs: the sandbox is
		// pinned to none from here.
		sbx, err := scanSandbox(tx.QueryRow(ctx, `
			UPDATE sandboxes SET created_by = $2, updated_at = now(),
				environment_version_id = (SELECT v.id FROM environment_versions v
					WHERE v.id = sandboxes.environment_version_id AND v.owner_id = sandboxes.owner_id)
			WHERE id = $1 RETURNING `+sandboxCols,
			sandboxID, target))
		if err != nil {
			return fmtError("reassign sandbox", err)
		}
		// A stopped sandbox counts against no cap; a resume checks it then.
		if !slices.Contains(activeStates, string(sbx.State)) {
			return nil
		}
		// The old creator's SSH keys are not a creator's any more.
		if err := enqueueAccessJobTx(ctx, tx, org, sandboxID); err != nil {
			return err
		}
		return member.admitTx(ctx, tx, sbx)
	})
}

// FormerMemberSnapshots lists the org's saved snapshots whose saver is not a
// member any more, for an owner or an admin. Nobody else sees them, and they
// keep the org from being empty.
func (s *Store) FormerMemberSnapshots(ctx context.Context, actor, org uuid.UUID) ([]SavedSnapshot, error) {
	m, err := s.PersonOrg(ctx, actor, org)
	if errors.Is(err, ErrNotFound) {
		return nil, ErrNotOrgMember
	}
	if err != nil {
		return nil, err
	}
	if !m.Role.Manages() {
		return nil, ErrOrgRole
	}
	rows, err := s.pool.Query(ctx, `
		SELECT `+snapshotCols+` FROM saved_snapshots
		WHERE owner_id = $1 AND deleted_at IS NULL AND retired_at IS NULL AND status IN ($2, $3)
			AND NOT EXISTS (SELECT 1 FROM org_members m
				WHERE m.org_id = saved_snapshots.owner_id AND m.account_id = saved_snapshots.created_by)
		ORDER BY name, generation`, org, SnapshotSaving, SnapshotReady)
	if err != nil {
		return nil, fmtError("list former members' snapshots", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (SavedSnapshot, error) { return scanSnapshot(row) })
	if err != nil {
		return nil, fmtError("list former members' snapshots", err)
	}
	return out, nil
}
