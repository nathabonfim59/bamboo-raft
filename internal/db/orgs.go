package db

import (
	"context"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"uuid"
)

// Account kinds (accounts.kind).
const (
	// AccountKindPersonal is a person: what a key belongs to.
	AccountKindPersonal = "personal"
	// AccountKindOrg is an organization: a wallet with members. It never
	// authenticates itself.
	AccountKindOrg = "org"
)

// OrgRole is a member's role in an org.
type OrgRole string

// The roles of org_members.role.
const (
	// OrgOwner owns the org: renames it, deletes it, transfers it.
	OrgOwner OrgRole = "owner"
	// OrgAdmin manages members and the org's settings, except its name.
	OrgAdmin OrgRole = "admin"
	// OrgMember uses the org's wallet.
	OrgMember OrgRole = "member"
)

// Valid reports whether r is one of the three roles.
func (r OrgRole) Valid() bool {
	switch r {
	case OrgOwner, OrgAdmin, OrgMember:
		return true
	}
	return false
}

// OrgIDPrefix starts the wire form of an org id: "team_" and the account's
// uuid. The personal row of an org list uses the bare account uuid instead.
const OrgIDPrefix = "team_"

// MaxOrgNameLength is the longest org name, in characters.
const MaxOrgNameLength = 80

// PersonalWallet is the word that names a person's own account where an org is
// expected. No org may be called that, in any case.
const PersonalWallet = "personal"

// Errors of the org methods, compared with errors.Is.
var (
	// ErrInvalidOrgName rejects an org name that is empty once trimmed, longer
	// than [MaxOrgNameLength] characters, "personal" in any case, or the form
	// of an org id.
	ErrInvalidOrgName = errors.New("db: invalid organization name")

	// ErrOrgRole means the caller is a member of the org, but their role may not
	// make the change.
	ErrOrgRole = errors.New("db: organization role too low")

	// ErrOrgSuspended means the org is suspended and refuses the change.
	ErrOrgSuspended = errors.New("db: organization is suspended")
)

// OrgWireID returns the wire form of an org's id: "team_" and the uuid.
func OrgWireID(id uuid.UUID) string {
	return OrgIDPrefix + id.String()
}

// ParseOrgWireID parses the wire form of an org id, "team_" and a uuid. It
// reports false for anything else, a bare uuid included.
func ParseOrgWireID(s string) (uuid.UUID, bool) {
	rest, ok := strings.CutPrefix(s, OrgIDPrefix)
	if !ok {
		return uuid.Nil(), false
	}
	id, err := uuid.Parse(rest)
	if err != nil || id == uuid.Nil() {
		return uuid.Nil(), false
	}
	return id, true
}

// NormalizeOrgName trims name and checks it against the rules of an org name.
// The schema repeats them (accounts_org_name_check).
func NormalizeOrgName(name string) (string, error) {
	name = strings.TrimSpace(name)
	switch {
	case name == "",
		utf8.RuneCountInString(name) > MaxOrgNameLength,
		strings.EqualFold(name, PersonalWallet),
		!utf8.ValidString(name),
		strings.ContainsRune(name, 0):
		return "", ErrInvalidOrgName
	}
	// The form of an org id, in any case, nil uuid included: a name must never
	// be mistaken for an id.
	if rest, ok := strings.CutPrefix(strings.ToLower(name), OrgIDPrefix); ok {
		if _, err := uuid.Parse(rest); err == nil {
			return "", ErrInvalidOrgName
		}
	}
	return name, nil
}

// Person is a personal account with its wallet settings.
type Person struct {
	ID   uuid.UUID
	Name string
	// SuspendedAt is when an install admin suspended the account; nil if not.
	SuspendedAt *time.Time
	// InstallAdmin reports whether the person may use the admin routes.
	InstallAdmin bool
	// ActiveOrgID is the org the person chose as their active wallet; nil is
	// personal.
	ActiveOrgID *uuid.UUID
	// ActiveWalletChosen is whether the person ever chose: false means personal
	// by default, never by choice.
	ActiveWalletChosen bool
	CreatedAt          time.Time
}

// Org is an organization: an account of kind org.
type Org struct {
	ID   uuid.UUID
	Name string
	// SuspendedAt is when an install admin suspended the org; nil if not.
	SuspendedAt *time.Time
	// NewSandboxesPrivate is the default visibility of a new sandbox of the
	// org: true starts them private.
	NewSandboxesPrivate bool
	CreatedAt           time.Time
}

// OrgMembership is an org as one person sees it: the person's role, their cap
// and how many members the org has.
type OrgMembership struct {
	Org
	Role OrgRole
	// MaxActiveSandboxes is the member's cap on active sandboxes; nil is none.
	MaxActiveSandboxes *int
	MemberCount        int
}

// OrgPatch is a change to an org's settings; a nil member is left alone.
type OrgPatch struct {
	// Name is the new name, normalized by the method (see [NormalizeOrgName]).
	// Only an owner may rename.
	Name *string
	// NewSandboxesPrivate sets the default visibility of new sandboxes. An
	// owner or an admin may change it.
	NewSandboxesPrivate *bool
}

const personCols = `id, name, suspended_at, install_admin, active_org_id, active_wallet_chosen, created_at`

func scanPerson(row scanner) (Person, error) {
	var p Person
	err := row.Scan(&p.ID, &p.Name, &p.SuspendedAt, &p.InstallAdmin, &p.ActiveOrgID, &p.ActiveWalletChosen, &p.CreatedAt)
	return p, err
}

// Person returns the personal account id, or [ErrNotFound] when the id is an
// org or no account.
func (s *Store) Person(ctx context.Context, id uuid.UUID) (Person, error) {
	row := s.pool.QueryRow(ctx, `SELECT `+personCols+` FROM accounts WHERE id = $1 AND kind = 'personal'`, id)
	p, err := scanPerson(row)
	if err != nil {
		return Person{}, errNoRows("select person", err)
	}
	return p, nil
}

// membershipSelect reads the orgs a person belongs to with their role. The
// person is $1; where adds a filter on o or m. Every query is scoped to the
// person's own memberships.
func membershipSelect(where string) string {
	return `SELECT o.id, o.name, o.suspended_at, o.new_sandboxes_private, o.created_at,
			m.role, m.max_active_sandboxes,
			(SELECT count(*) FROM org_members c WHERE c.org_id = o.id)
		FROM org_members m JOIN accounts o ON o.id = m.org_id AND o.kind = 'org'
		WHERE m.account_id = $1 ` + where
}

func scanMembership(row scanner) (OrgMembership, error) {
	var (
		m    OrgMembership
		role string
	)
	err := row.Scan(&m.ID, &m.Name, &m.SuspendedAt, &m.NewSandboxesPrivate, &m.CreatedAt,
		&role, &m.MaxActiveSandboxes, &m.MemberCount)
	m.Role = OrgRole(role)
	return m, err
}

func collectMemberships(op string, rows pgx.Rows) ([]OrgMembership, error) {
	defer rows.Close()
	var out []OrgMembership
	for rows.Next() {
		m, err := scanMembership(rows)
		if err != nil {
			return nil, fmtError(op, err)
		}
		out = append(out, m)
	}
	if err := rows.Err(); err != nil {
		return nil, fmtError(op, err)
	}
	return out, nil
}

// PersonOrgs lists the orgs the person belongs to, by name (any case) and id.
func (s *Store) PersonOrgs(ctx context.Context, person uuid.UUID) ([]OrgMembership, error) {
	rows, err := s.pool.Query(ctx, membershipSelect(`ORDER BY lower(o.name), o.id`), person)
	if err != nil {
		return nil, fmtError("list person orgs", err)
	}
	return collectMemberships("list person orgs", rows)
}

// PersonOrg returns the org id as the person sees it, or [ErrNotFound] when
// there is no such org or the person is not a member. The two are one answer.
func (s *Store) PersonOrg(ctx context.Context, person, org uuid.UUID) (OrgMembership, error) {
	m, err := scanMembership(s.pool.QueryRow(ctx, membershipSelect(`AND o.id = $2`), person, org))
	if err != nil {
		return OrgMembership{}, errNoRows("select person org", err)
	}
	return m, nil
}

// PersonOrgsByName returns the person's orgs whose name is name in any case,
// ordered by id. More than one means the name is ambiguous.
func (s *Store) PersonOrgsByName(ctx context.Context, person uuid.UUID, name string) ([]OrgMembership, error) {
	rows, err := s.pool.Query(ctx,
		membershipSelect(`AND lower(o.name) = lower($2) ORDER BY o.id`), person, name)
	if err != nil {
		return nil, fmtError("select person orgs by name", err)
	}
	return collectMemberships("select person orgs by name", rows)
}

// CreateOrg makes an org named name (see [NormalizeOrgName]) with creator, a
// person, as its owner. [ErrNotFound] means creator is not a personal account.
func (s *Store) CreateOrg(ctx context.Context, creator uuid.UUID, name string) (Org, error) {
	name, err := NormalizeOrgName(name)
	if err != nil {
		return Org{}, err
	}
	var org Org
	err = s.runTx(ctx, "create org", func(ctx context.Context, tx pgx.Tx) error {
		row := tx.QueryRow(ctx, `
			INSERT INTO accounts (id, name, kind) VALUES ($1, $2, 'org')
			RETURNING id, name, suspended_at, new_sandboxes_private, created_at`, uuid.NewV7(), name)
		if err := row.Scan(&org.ID, &org.Name, &org.SuspendedAt, &org.NewSandboxesPrivate, &org.CreatedAt); err != nil {
			return fmtError("insert org", err)
		}
		return insertMember(ctx, tx, org.ID, creator, OrgOwner)
	})
	if err != nil {
		return Org{}, err
	}
	return org, nil
}

// AddMember makes person a member of org with role. [ErrConflict] means they
// already are one; [ErrNotFound] means org is not an org or person is not a
// personal account.
func (s *Store) AddMember(ctx context.Context, org, person uuid.UUID, role OrgRole) error {
	if !role.Valid() {
		return errors.New("db: add member: unknown role")
	}
	return insertMember(ctx, s.pool, org, person, role)
}

// execer is satisfied by *pgxpool.Pool and pgx.Tx.
type execer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

func insertMember(ctx context.Context, x execer, org, person uuid.UUID, role OrgRole) error {
	_, err := x.Exec(ctx,
		`INSERT INTO org_members (org_id, account_id, role) VALUES ($1, $2, $3)`, org, person, string(role))
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok {
		switch pgErr.Code {
		case "23505":
			return ErrConflict
		case "23503":
			return ErrNotFound
		}
	}
	if err != nil {
		return fmtError("insert org member", err)
	}
	return nil
}

// UpdateOrg changes the settings of an org on behalf of person and returns the
// org as they see it afterwards. It decides under a lock on the org's row, so a
// role changed meanwhile cannot slip through:
//
//   - [ErrNotFound]: the person is not a member of the org (or there is none);
//   - [ErrOrgSuspended]: the org is suspended;
//   - [ErrOrgRole]: the role may not make one of the changes (a name needs the
//     owner; the visibility default an owner or an admin);
//   - [ErrInvalidOrgName]: the new name breaks the rules.
//
// A patch with no member changes nothing and is not an error.
func (s *Store) UpdateOrg(ctx context.Context, person, org uuid.UUID, patch OrgPatch) (OrgMembership, error) {
	var name *string
	if patch.Name != nil {
		normalized, err := NormalizeOrgName(*patch.Name)
		if err != nil {
			return OrgMembership{}, err
		}
		name = &normalized
	}
	var out OrgMembership
	err := s.runTx(ctx, "update org", func(ctx context.Context, tx pgx.Tx) error {
		var (
			role      string
			suspended *time.Time
		)
		err := tx.QueryRow(ctx, `
			SELECT m.role, o.suspended_at
			FROM org_members m JOIN accounts o ON o.id = m.org_id AND o.kind = 'org'
			WHERE m.account_id = $1 AND o.id = $2
			FOR UPDATE OF o`, person, org).Scan(&role, &suspended)
		if err != nil {
			return errNoRows("lock org", err)
		}
		if suspended != nil {
			return ErrOrgSuspended
		}
		r := OrgRole(role)
		if name != nil && r != OrgOwner {
			return ErrOrgRole
		}
		if patch.NewSandboxesPrivate != nil && r != OrgOwner && r != OrgAdmin {
			return ErrOrgRole
		}
		if name != nil {
			if _, err := tx.Exec(ctx, `UPDATE accounts SET name = $2, updated_at = now() WHERE id = $1`, org, *name); err != nil {
				return fmtError("rename org", err)
			}
		}
		if patch.NewSandboxesPrivate != nil {
			if _, err := tx.Exec(ctx,
				`UPDATE accounts SET new_sandboxes_private = $2, updated_at = now() WHERE id = $1`,
				org, *patch.NewSandboxesPrivate); err != nil {
				return fmtError("set org visibility default", err)
			}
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

// SetActiveWallet sets the person's active wallet: the org, or nil for
// personal, and records that they chose. [ErrNotFound] means the person is not
// a member of the org. A suspended org is [ErrOrgSuspended].
func (s *Store) SetActiveWallet(ctx context.Context, person uuid.UUID, org *uuid.UUID) error {
	return s.runTx(ctx, "set active wallet", func(ctx context.Context, tx pgx.Tx) error {
		if org != nil {
			// Held before the membership, as [Store.DeleteOrg] locks them.
			if err := lockOrgForUseTx(ctx, tx, *org); err != nil {
				return err
			}
			var suspended *time.Time
			err := tx.QueryRow(ctx, `
				SELECT o.suspended_at
				FROM org_members m JOIN accounts o ON o.id = m.org_id AND o.kind = 'org'
				WHERE m.account_id = $1 AND o.id = $2
				FOR SHARE OF m`, person, *org).Scan(&suspended)
			if err != nil {
				return errNoRows("check active org", err)
			}
			if suspended != nil {
				return ErrOrgSuspended
			}
		}
		tag, err := tx.Exec(ctx, `
			UPDATE accounts SET active_org_id = $2, active_wallet_chosen = true, updated_at = now()
			WHERE id = $1 AND kind = 'personal'`, person, org)
		if err != nil {
			return fmtError("set active wallet", err)
		}
		if tag.RowsAffected() != 1 {
			return ErrNotFound
		}
		return nil
	})
}
