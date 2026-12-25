package db

// Invites: a code that makes its bearer a member, once. Only the code's SHA-256
// is stored; the code leaves this package once, from [Store.CreateInvite].

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// InviteTTL is how long an invite stays good.
const InviteTTL = 7 * 24 * time.Hour

// InviteCodePrefix starts every invite code.
const InviteCodePrefix = "bbi_"

// Errors of the invite methods, compared with errors.Is.
var (
	// ErrInviteInvalid is the one answer for a code that is unknown, expired,
	// used or revoked.
	ErrInviteInvalid = errors.New("db: invite is not valid")
	// ErrAlreadyMember refuses an invite accepted by a member of its org.
	ErrAlreadyMember = errors.New("db: already a member of the organization")
)

// Invite is one invite nobody has used, without its code.
type Invite struct {
	ID        uuid.UUID
	Role      OrgRole
	CreatedBy uuid.UUID
	CreatedAt time.Time
	ExpiresAt time.Time
}

const inviteCols = `id, role, created_by, created_at, expires_at`

func scanInvite(row scanner) (Invite, error) {
	var (
		i    Invite
		role string
	)
	err := row.Scan(&i.ID, &role, &i.CreatedBy, &i.CreatedAt, &i.ExpiresAt)
	i.Role = OrgRole(role)
	return i, err
}

// CreateInvite makes an invite to org with role, admin or member
// ([ErrInvalidMemberRole]), on behalf of an owner or an admin, and returns it
// with its code.
func (s *Store) CreateInvite(ctx context.Context, actor, org uuid.UUID, role OrgRole) (Invite, string, error) {
	if !role.invitable() {
		return Invite{}, "", ErrInvalidMemberRole
	}
	var raw [apiKeySecretBytes]byte
	rand.Read(raw[:]) // crypto/rand.Read never fails
	code := InviteCodePrefix + keyEncoding.EncodeToString(raw[:])
	digest := sha256.Sum256([]byte(code))
	var out Invite
	err := s.runTx(ctx, "create invite", func(ctx context.Context, tx pgx.Tx) error {
		if err := lockInviteChangeTx(ctx, tx, actor, org); err != nil {
			return err
		}
		var err error
		out, err = scanInvite(tx.QueryRow(ctx, `
			INSERT INTO org_invites (id, org_id, code_sha256, role, created_by, expires_at)
			VALUES ($1, $2, $3, $4, $5, now() + make_interval(secs => $6))
			RETURNING `+inviteCols,
			uuid.NewV7(), org, digest[:], string(role), actor, InviteTTL.Seconds()))
		if err != nil {
			return fmtError("insert invite", err)
		}
		return nil
	})
	if err != nil {
		return Invite{}, "", err
	}
	return out, code, nil
}

// Invites lists the org's invites that can still be accepted, oldest first, for
// an owner or an admin.
func (s *Store) Invites(ctx context.Context, actor, org uuid.UUID) ([]Invite, error) {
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
	rows, err := s.pool.Query(ctx, `SELECT `+inviteCols+` FROM org_invites
		WHERE org_id = $1 AND used_at IS NULL AND expires_at > now() ORDER BY created_at, id`, org)
	if err != nil {
		return nil, fmtError("list invites", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Invite, error) { return scanInvite(row) })
	if err != nil {
		return nil, fmtError("list invites", err)
	}
	return out, nil
}

// RevokeInvite deletes an unused invite of org on behalf of an owner or an
// admin. [ErrNotFound] means the org has no such unused invite.
func (s *Store) RevokeInvite(ctx context.Context, actor, org, id uuid.UUID) error {
	return s.runTx(ctx, "revoke invite", func(ctx context.Context, tx pgx.Tx) error {
		if err := lockInviteChangeTx(ctx, tx, actor, org); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx,
			`DELETE FROM org_invites WHERE id = $1 AND org_id = $2 AND used_at IS NULL`, id, org)
		if err != nil {
			return fmtError("delete invite", err)
		}
		if tag.RowsAffected() == 0 {
			return ErrNotFound
		}
		return nil
	})
}

// lockInviteChangeTx locks the org for actor, who must be an owner or an admin.
func lockInviteChangeTx(ctx context.Context, tx pgx.Tx, actor, org uuid.UUID) error {
	role, err := lockOrgChangeTx(ctx, tx, actor, org, "FOR NO KEY UPDATE")
	if err != nil {
		return err
	}
	if !role.Manages() {
		return ErrOrgRole
	}
	return nil
}

// dropInvitesOfTx deletes the unused invites person made in org.
func dropInvitesOfTx(ctx context.Context, tx pgx.Tx, org, person uuid.UUID) error {
	if _, err := tx.Exec(ctx,
		`DELETE FROM org_invites WHERE org_id = $1 AND created_by = $2 AND used_at IS NULL`, org, person); err != nil {
		return fmtError("delete a member's invites", err)
	}
	return nil
}

// AcceptInvite makes person a member of the org of code, once, and returns the
// org as they now see it. [ErrInviteInvalid] is the answer for every code that
// does not work, [ErrAlreadyMember] leaves the code unused, and a suspended org
// is [ErrOrgSuspended].
func (s *Store) AcceptInvite(ctx context.Context, person uuid.UUID, code string) (OrgMembership, error) {
	digest := sha256.Sum256([]byte(code))
	var out OrgMembership
	err := s.runTx(ctx, "accept invite", func(ctx context.Context, tx pgx.Tx) error {
		var org uuid.UUID
		err := tx.QueryRow(ctx, `SELECT org_id FROM org_invites WHERE code_sha256 = $1`, digest[:]).Scan(&org)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrInviteInvalid
		}
		if err != nil {
			return fmtError("find invite", err)
		}
		// The org's row first: a delete of the org either finds this member or
		// has removed the invite before it is read again below.
		var suspended *time.Time
		if err := tx.QueryRow(ctx,
			`SELECT suspended_at FROM accounts WHERE id = $1 AND kind = 'org' FOR NO KEY UPDATE`, org).Scan(&suspended); err != nil {
			return fmtError("lock the invite's org", err)
		}
		var role string
		err = tx.QueryRow(ctx, `
			UPDATE org_invites SET used_at = now(), used_by = $2
			WHERE code_sha256 = $1 AND used_at IS NULL AND expires_at > now()
			RETURNING role`, digest[:], person).Scan(&role)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrInviteInvalid
		}
		if err != nil {
			return fmtError("use invite", err)
		}
		if suspended != nil {
			return ErrOrgSuspended
		}
		// A refusal rolls the use back with everything else.
		err = insertMember(ctx, tx, org, person, OrgRole(role))
		if errors.Is(err, ErrConflict) {
			return ErrAlreadyMember
		}
		if err != nil {
			return err
		}
		out, err = scanMembership(tx.QueryRow(ctx, membershipSelect(`AND o.id = $2`), person, org))
		if err != nil {
			return errNoRows("reread org", err)
		}
		return nil
	})
	if err != nil {
		return OrgMembership{}, err
	}
	return out, nil
}
