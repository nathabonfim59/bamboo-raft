package api

// The members of a sandbox that say whose it is and what the caller may do with
// it, and the members a request asks for with include=.

import (
	"context"
	"errors"
	"net/url"
	"slices"
	"strings"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// AccountLabeler reads the names that answers show for a sandbox's wallet and
// creator.
type AccountLabeler interface {
	AccountLabels(ctx context.Context, ids []uuid.UUID) (map[uuid.UUID]db.AccountLabel, error)
}

// SandboxIncluder reads what the include= members of a sandbox show.
type SandboxIncluder interface {
	EnvironmentLabeler
	APIKeyLabels(ctx context.Context, ids []uuid.UUID) (map[uuid.UUID]db.APIKeyLabel, error)
	SandboxVariableNames(ctx context.Context, owner uuid.UUID, ids []string) (map[string][]string, error)
}

var (
	_ AccountLabeler  = (*db.Store)(nil)
	_ SandboxIncluder = (*db.Store)(nil)
)

// sandboxLevel is what a person who may see the sandbox may do with it: the one
// rule of the access step and of the access member. A person who is neither its
// owner nor in its org has no level; the access step refuses them before it asks.
func sandboxLevel(person uuid.UUID, row db.Sandbox) authz.Level {
	switch {
	case row.OwnerID == person || row.CreatedBy == person:
		return authz.SandboxOwner
	case row.Visibility == db.VisibilityShared && !row.HoldsCreatorLogins:
		return authz.SandboxUse
	default:
		return authz.SandboxView
	}
}

// accessNames are the wire values of the access member.
var accessNames = map[authz.Level]string{
	authz.SandboxOwner: "owner",
	authz.SandboxUse:   "use",
	authz.SandboxView:  "view",
}

// requestPerson is the person the access step put in ctx, or wallet: without the
// step, or for a personal sandbox, they are one account.
func requestPerson(ctx context.Context, wallet uuid.UUID) uuid.UUID {
	if person, ok := ctx.Value(requestPersonKey{}).(uuid.UUID); ok {
		return person
	}
	return wallet
}

// labelAccess sets on each view whose sandbox it is and what the person of ctx
// may do with it, with one query for every name. A store without the reader
// leaves the names out, and so does a failed read, whose error it returns after
// it has set the rest.
func labelAccess(ctx context.Context, store any, owner uuid.UUID, views []Sandbox, rows []db.Sandbox) error {
	if len(rows) == 0 {
		return nil
	}
	person := requestPerson(ctx, owner)
	var ids []uuid.UUID
	for _, row := range rows {
		for _, id := range []uuid.UUID{row.OwnerID, row.CreatedBy} {
			if id != uuid.Nil() && !slices.Contains(ids, id) {
				ids = append(ids, id)
			}
		}
	}
	var (
		labels map[uuid.UUID]db.AccountLabel
		err    error
	)
	if labeler, ok := store.(AccountLabeler); ok && len(ids) > 0 {
		labels, err = labeler.AccountLabels(ctx, ids)
	}
	for i, row := range rows {
		view := &views[i]
		view.Access = accessNames[sandboxLevel(person, row)]
		view.HoldsCreatorLogins, view.WipePendingUntilRestart = row.HoldsCreatorLogins, row.WipesLogins()
		if row.CreatedBy != uuid.Nil() {
			view.CreatedByID = new(row.CreatedBy.String())
		}
		if creator, ok := labels[row.CreatedBy]; ok {
			view.CreatedBy = new(creator.Name)
		}
		wallet := labels[row.OwnerID]
		if wallet.Org {
			view.Team = &SandboxTeam{ID: db.OrgWireID(row.OwnerID), Name: wallet.Name}
		}
		// What a teammate finds: a shared sandbox that still holds its creator's
		// logins is private to them until its next start erases those.
		if wallet.Org || row.Visibility != "" {
			visibility := db.VisibilityPrivate
			if row.Visibility == db.VisibilityShared && !row.HoldsCreatorLogins {
				visibility = db.VisibilityShared
			}
			view.Visibility = new(string(visibility))
		}
	}
	return err
}

// SandboxIncludes are the members a request asks for with include= that this
// server has.
type SandboxIncludes struct {
	CreatedByAPIKey bool
	EnvironmentID   bool
	MadePrivate     bool
	Variables       bool
	// Cost and DeletedCost are the list's alone.
	Cost        bool
	DeletedCost bool
}

// The names include= takes on one sandbox, and the ones only the list takes.
const (
	sandboxIncludeNames     = "createdByApiKey, awakeSince, dataExpiresAt, variables, ipv6, madePrivate, keyLocked, environmentId"
	sandboxListIncludeNames = "cost, deletedCost, counts, " + sandboxIncludeNames
)

// add asks for the member name and reports whether the route takes that name.
// The members this server has no data for are taken and stay absent.
func (inc *SandboxIncludes) add(name string, list bool) bool {
	switch name {
	case "createdByApiKey":
		inc.CreatedByAPIKey = true
	case "environmentId":
		inc.EnvironmentID = true
	case "madePrivate":
		inc.MadePrivate = true
	case "variables":
		inc.Variables = true
	case "awakeSince", "dataExpiresAt", "ipv6", "keyLocked":
	case "cost":
		inc.Cost = list
		return list
	case "deletedCost":
		inc.DeletedCost = list
		return list
	case "counts":
		return list
	default:
		return false
	}
	return true
}

// memberRoleReader reads a person's membership of an org. *db.Store implements
// it; a store without it shows nobody another person's key.
type memberRoleReader interface {
	PersonOrg(ctx context.Context, person, org uuid.UUID) (db.OrgMembership, error)
}

var _ memberRoleReader = (*db.Store)(nil)

// seesCreatorKeys reports whether person is told which API key made every
// sandbox of wallet: on their own account, or as the organization's owner or
// admin, the rule of a sandbox's AI usage. Anyone else is told only of the
// sandboxes they made.
func seesCreatorKeys(ctx context.Context, store any, person, wallet uuid.UUID) (bool, error) {
	if person == wallet {
		return true, nil
	}
	reader, ok := store.(memberRoleReader)
	if !ok {
		return false, nil
	}
	membership, err := reader.PersonOrg(ctx, person, wallet)
	if errors.Is(err, db.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return membership.Role.Manages(), nil
}

// parseSandboxIncludes parses the include parameter of the sandbox list, or of
// one sandbox: a comma-separated list of the names the v1 API defines for that
// route. Any other name is refused, never ignored.
func parseSandboxIncludes(values url.Values, list bool) (SandboxIncludes, error) {
	var out SandboxIncludes
	raw, ok, err := singleValue(values, "include")
	if err != nil || !ok {
		return out, err
	}
	for name := range strings.SplitSeq(raw, ",") {
		if !out.add(name, list) {
			names := sandboxIncludeNames
			if list {
				names = sandboxListIncludeNames
			}
			return SandboxIncludes{}, &QueryError{Param: "include", Reason: "must be a comma-separated list of " + names}
		}
	}
	return out, nil
}

// includeFields sets the members inc asks for on each view, with one query per
// kind of member for all of them.
func includeFields(ctx context.Context, store any, owner uuid.UUID, inc SandboxIncludes, views []Sandbox, rows []db.Sandbox) error {
	if inc == (SandboxIncludes{}) || len(rows) == 0 {
		return nil
	}
	if inc.MadePrivate {
		for i, row := range rows {
			views[i].MadePrivate = new(row.MadePrivate)
		}
	}
	reader, ok := store.(SandboxIncluder)
	if !ok {
		return nil
	}
	if inc.CreatedByAPIKey {
		// A teammate's key is theirs: only they, and the org's owner and admins,
		// are told which one made the sandbox. The others read null, as for a
		// sandbox made without a key.
		person := requestPerson(ctx, owner)
		seesAll, err := seesCreatorKeys(ctx, store, person, owner)
		if err != nil {
			return err
		}
		shown := func(row db.Sandbox) bool {
			return row.CreatedByKeyID != nil && (seesAll || row.CreatedBy == person)
		}
		var ids []uuid.UUID
		for _, row := range rows {
			if shown(row) && !slices.Contains(ids, *row.CreatedByKeyID) {
				ids = append(ids, *row.CreatedByKeyID)
			}
		}
		keys := map[uuid.UUID]db.APIKeyLabel{}
		if len(ids) > 0 {
			if keys, err = reader.APIKeyLabels(ctx, ids); err != nil {
				return err
			}
		}
		for i, row := range rows {
			var key *SandboxAPIKey
			if shown(row) {
				if label, ok := keys[*row.CreatedByKeyID]; ok {
					key = &SandboxAPIKey{ID: label.PublicID, Name: new(label.Name)}
				}
			}
			views[i].CreatedByAPIKey = new(key)
		}
	}
	if inc.EnvironmentID {
		labels, err := environmentLabels(ctx, reader, owner, rows)
		if err != nil {
			return err
		}
		for i, row := range rows {
			var id *string
			if row.EnvironmentVersionID != nil {
				if label, ok := labels[*row.EnvironmentVersionID]; ok {
					id = new(label.EnvironmentID.String())
				}
			}
			views[i].EnvironmentID = new(id)
		}
	}
	if inc.Variables {
		// A name can itself be a secret, so only a caller who may use the
		// sandbox, and so runs commands with these variables, reads the names;
		// at view level the list is empty, as for a sandbox without variables.
		// The level is the row's own, so a list decides per sandbox.
		person := requestPerson(ctx, owner)
		var ids []string
		for _, row := range rows {
			if accessLevelAtLeast(sandboxLevel(person, row), authz.SandboxUse) {
				ids = append(ids, row.ID)
			}
		}
		var names map[string][]string
		if len(ids) > 0 {
			var err error
			if names, err = reader.SandboxVariableNames(ctx, owner, ids); err != nil {
				return err
			}
		}
		for i, row := range rows {
			// Never nil: a sandbox without variables answers an empty list.
			views[i].Variables = append([]string{}, names[row.ID]...)
		}
	}
	return nil
}
