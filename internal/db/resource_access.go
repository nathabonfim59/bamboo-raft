package db

// Access lists of an organization's resources: every member may use a resource,
// or only the org's owner, its admins and the members listed for it. A kind of
// resource has a table with id, owner_id and access_restricted, and a members
// table with (its id column, org_id, account_id) whose foreign keys drop a row
// with the membership (see migration 00073 for environments, the first kind).

import (
	"context"
	"errors"
	"slices"
	"uuid"

	"github.com/jackc/pgx/v5"
)

// ErrInvalidAccess means a change of an access list cannot be applied. The
// error is an [*AccessError], which says why.
var ErrInvalidAccess = errors.New("db: invalid access")

// AccessError says why a change of an access list was refused. Reason names no
// member and may be shown to the caller.
type AccessError struct{ Reason string }

// Error returns the reason.
func (e *AccessError) Error() string { return ErrInvalidAccess.Error() + ": " + e.Reason }

// Unwrap makes the error an [ErrInvalidAccess].
func (e *AccessError) Unwrap() error { return ErrInvalidAccess }

// ResourceAccess says who in an organization may use one of its resources. The
// zero value is every member.
type ResourceAccess struct {
	Restricted bool
	// Members are the account ids of the listed members, ordered by their wire
	// form. None when Restricted is false.
	Members []uuid.UUID
}

// Allows reports whether person, a member of the resource's org in role, may use
// the resource: everyone when it is not restricted, else the owner, the admins
// and the listed members. It does not check the membership itself.
func (a ResourceAccess) Allows(role OrgRole, person uuid.UUID) bool {
	return !a.Restricted || role.Manages() || slices.Contains(a.Members, person)
}

// ResourceAccessUpdate changes the access of a resource.
type ResourceAccessUpdate struct {
	Restricted bool
	// Members, when not nil, replaces the list; nil keeps it. An unrestricted
	// resource has no list: opening it drops the list, and naming members while
	// opening it is refused.
	Members *[]uuid.UUID
}

// accessKind names the tables of one kind of resource with an access list. The
// names go into SQL text: they are constants of this package only.
type accessKind struct {
	resources, members, column string
}

// environmentAccess is the access lists of environments.
var environmentAccess = accessKind{resources: "environments", members: "environment_access_members", column: "environment_id"}

// setAccessTx applies update to the resource id of owner. The caller's
// transaction holds the resource's row lock. An [*AccessError] refuses a
// resource that is not an organization's, a list that is not wanted, an id that
// repeats and one that is not a member of the org.
//
// The listed members' memberships are locked before the old list is touched: a
// removal of one of them then waits for this transaction and takes the new row
// with it, and the two can never wait for each other.
func setAccessTx(ctx context.Context, tx pgx.Tx, kind accessKind, owner, id uuid.UUID, update ResourceAccessUpdate) error {
	var accountKind string
	if err := tx.QueryRow(ctx, `SELECT kind FROM accounts WHERE id = $1`, owner).Scan(&accountKind); err != nil {
		return errNoRows("read the owner of a restricted resource", err)
	}
	if accountKind != AccountKindOrg {
		return &AccessError{Reason: "only an organization's resources have an access list"}
	}
	var members []string
	if update.Members != nil {
		for _, member := range *update.Members {
			members = append(members, member.String())
		}
	}
	if !update.Restricted && len(members) > 0 {
		return &AccessError{Reason: "members needs restricted to be true"}
	}
	slices.Sort(members)
	if len(slices.Compact(slices.Clone(members))) != len(members) {
		return &AccessError{Reason: "members lists an id twice"}
	}
	if len(members) > 0 {
		var found int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM (
				SELECT 1 FROM org_members WHERE org_id = $1 AND account_id::text = ANY($2::text[]) FOR KEY SHARE
			) AS listed`, owner, members).Scan(&found); err != nil {
			return fmtError("check listed members", err)
		}
		if found != len(members) {
			return &AccessError{Reason: "every listed id must be a member of the organization"}
		}
	}
	if _, err := tx.Exec(ctx, `UPDATE `+kind.resources+` SET access_restricted = $2 WHERE id = $1`, id, update.Restricted); err != nil {
		return fmtError("set access", err)
	}
	if update.Restricted && update.Members == nil {
		return nil
	}
	if _, err := tx.Exec(ctx, `DELETE FROM `+kind.members+` WHERE `+kind.column+` = $1`, id); err != nil {
		return fmtError("clear access list", err)
	}
	if len(members) == 0 {
		return nil
	}
	if _, err := tx.Exec(ctx, `INSERT INTO `+kind.members+` (`+kind.column+`, org_id, account_id)
		SELECT $1, $2, member::uuid FROM unnest($3::text[]) AS member`, id, owner, members); err != nil {
		return fmtError("write access list", err)
	}
	return nil
}
