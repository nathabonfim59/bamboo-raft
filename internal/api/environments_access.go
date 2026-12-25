package api

// Who in an organization may use its environments. An environment route takes
// the org from the org query parameter or from an org key and nothing else; a
// start of a sandbox takes it from the wallet resolution of its route. The org's
// owner and admins write its environments; its members read and use those their
// access list lets them.

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"net/http"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// ResourceAccess is who in an organization may use one of its resources, on the
// wire: every member, or with Restricted the owner, the admins and Members, a
// list of member ids. A personal resource answers restricted false and no
// members.
type ResourceAccess struct {
	Restricted bool     `json:"restricted"`
	Members    []string `json:"members"`
}

// wireResourceAccess converts an access list; Members is never nil.
func wireResourceAccess(a db.ResourceAccess) ResourceAccess {
	out := ResourceAccess{Restricted: a.Restricted, Members: make([]string, len(a.Members))}
	for i, member := range a.Members {
		out.Members[i] = member.String()
	}
	return out
}

// envUser is a member of the org a request acts in, for the access lists of its
// environments. A nil one is a personal wallet, where none applies.
type envUser struct {
	person uuid.UUID
	role   db.OrgRole
}

// allows reports whether the user may use the environment.
func (u *envUser) allows(e db.Environment) bool {
	return u == nil || e.Access.Allows(u.role, u.person)
}

// manages reports whether the user may write the wallet's environments and read
// their contents.
func (u *envUser) manages() bool { return u == nil || u.role.Manages() }

// requestEnvUser is the envUser of a request the access step gave an org's
// wallet, nil for every other.
func requestEnvUser(r *http.Request) *envUser {
	wallet, ok := requestWallet(r)
	if !ok || wallet.Org == nil {
		return nil
	}
	return &envUser{person: wallet.Owner, role: wallet.Org.Role}
}

// environmentWriter is the person who makes a change of owner's environments: the
// member of an organization, else the owner themselves.
func environmentWriter(r *http.Request, owner uuid.UUID) uuid.UUID {
	if user := requestEnvUser(r); user != nil {
		return user.person
	}
	return owner
}

// ResolveQueryOrg picks the wallet of a route that takes only the org query
// parameter, the environment routes: what it names, else the org of an org key,
// else the person's own account. The header and the active wallet do not apply
// there, so that a change meant for one's own environments never reaches a
// team's. The errors are those of [WalletResolver.Resolve].
func (rs *WalletResolver) ResolveQueryOrg(r *http.Request, org *string) (Wallet, *apierr.Error) {
	owner, apiErr := corePerson(r)
	if apiErr != nil {
		return Wallet{}, apiErr
	}
	identity, _ := auth.IdentityFrom(r.Context()) // corePerson found it
	if name := firstWalletName(org); name != "" {
		wallet, apiErr := rs.resolveName(r.Context(), owner, name, WalletFromQuery)
		if apiErr != nil {
			return Wallet{}, apiErr
		}
		if apiErr := KeyWalletError(identity, wallet.ID.String()); apiErr != nil {
			return Wallet{}, apiErr
		}
		return wallet, nil
	}
	if identity.OrgID != "" {
		id, err := uuid.Parse(identity.OrgID)
		if err != nil {
			rs.logger.ErrorContext(r.Context(), "api: wallet: an org key carries a malformed org id")
			return Wallet{}, coreInternal()
		}
		return rs.org(r.Context(), owner, id, WalletFromKey)
	}
	return Wallet{Owner: owner, ID: owner, Source: WalletPersonal}, nil
}

// orgEnvironmentRoute refuses what the wallet's member may not do on an
// environment route of an org, and then what their key does not reach. An
// environment the member may not use is a 404, like one that is not there; one
// they may use and not write is a 403.
func (a *SandboxAccess) orgEnvironmentRoute(r *http.Request, pattern string, identity auth.Identity, wallet Wallet) *apierr.Error {
	user := &envUser{person: wallet.Owner, role: wallet.Org.Role}
	switch pattern {
	case "GET " + PathEnvironments:
		return nil // the list keeps what the member may use and the key reaches
	case "POST " + PathEnvironments:
		if !user.manages() {
			return accessOrgRole()
		}
		if identity.EnvironmentIDs != nil {
			return accessKeyScopeForbidden("environments")
		}
		return nil
	}
	// Every other route names one environment. One that does not is refused.
	id, err := uuid.Parse(r.PathValue(ParamEnvironmentID))
	if err != nil || id == uuid.Nil() {
		return coreNotFound()
	}
	environment, err := a.store.Environment(r.Context(), wallet.ID, id)
	if errors.Is(err, db.ErrNotFound) {
		return coreNotFound()
	}
	if err != nil {
		a.logFailure(r.Context(), "read environment", err)
		return coreInternal()
	}
	if !user.allows(environment) {
		return coreNotFound()
	}
	// An upgrade moves the caller's own sandboxes: it is a use, not a write.
	if pattern != "POST "+PathEnvironmentUpgrade && !user.manages() {
		return accessOrgRole()
	}
	if identity.EnvironmentIDs != nil && !accessUUIDListContains(identity.EnvironmentIDs, id.String()) {
		return accessKeyScopeForbidden("environments")
	}
	return nil
}

// pinnedEnvironment refuses a resume, fork or recovery that keeps a pinned
// environment its caller may not use. A deleted environment keeps its list. The
// sandbox creator's own environment has none: who may use the sandbox may start
// it again as it is.
func (a *SandboxAccess) pinnedEnvironment(r *http.Request, sandbox db.Sandbox, user *envUser) *apierr.Error {
	if user == nil || sandbox.EnvironmentVersionID == nil {
		return nil
	}
	id, err := a.store.EnvironmentOfVersion(r.Context(), *sandbox.EnvironmentVersionID)
	if err == nil {
		var environment db.Environment
		if environment, err = a.store.EnvironmentAny(r.Context(), sandbox.OwnerID, id); err == nil {
			if !user.allows(environment) {
				return accessEnvironmentForbidden()
			}
			return nil
		}
		if errors.Is(err, db.ErrNotFound) {
			if _, err = a.store.EnvironmentAny(r.Context(), sandbox.CreatedBy, id); err == nil {
				return nil
			}
		}
	}
	a.logFailure(r.Context(), "read a sandbox's environment", err)
	return coreInternal()
}

// accessOrgRole refuses a member what only the org's owner and admins do.
func accessOrgRole() *apierr.Error {
	return apierr.New(http.StatusForbidden, apierr.CodeForbidden, "your role in the organization does not allow this")
}

// accessEnvironmentForbidden refuses a start with an org environment whose
// access list leaves the caller out.
func accessEnvironmentForbidden() *apierr.Error {
	return apierr.New(http.StatusForbidden, apierr.CodeEnvironmentForbidden, "You cannot use this environment.")
}

// invalidAccess refuses an access member that cannot be applied.
func invalidAccess(message string) *apierr.Error {
	return apierr.New(http.StatusBadRequest, apierr.CodeInvalidAccess, message)
}

// parseAccess reads the access member of an environment request, a
// ResourceAccessUpdate: restricted is required, members (ids) replaces the list.
// An absent member is nil. The list itself is checked where it is written.
func parseAccess(raw jsontext.Value) (*db.ResourceAccessUpdate, *apierr.Error) {
	if coreJSONAbsent(raw) {
		return nil, nil
	}
	if string(coreJSONTrim(raw)) == "null" {
		return nil, invalidAccess("access cannot be null")
	}
	if !coreJSONObject(raw) {
		return nil, coreInvalidJSON("access must be an object")
	}
	var body struct {
		Restricted jsontext.Value `json:"restricted,omitzero"`
		Members    jsontext.Value `json:"members,omitzero"`
	}
	if apiErr := environmentDecode(raw, &body); apiErr != nil {
		return nil, apiErr
	}
	restricted, apiErr := optionalBool(body.Restricted, "access.restricted")
	if apiErr != nil {
		return nil, apiErr
	}
	if restricted == nil {
		return nil, invalidAccess("access.restricted is required")
	}
	update := &db.ResourceAccessUpdate{Restricted: *restricted}
	if coreJSONAbsent(body.Members) {
		return update, nil
	}
	var names []string
	if !coreJSONArray(body.Members) || json.Unmarshal(body.Members, &names) != nil {
		return nil, coreInvalidJSON("access.members must be an array of member ids")
	}
	members := make([]uuid.UUID, len(names))
	for i, name := range names {
		id, err := uuid.Parse(name)
		if err != nil || id == uuid.Nil() {
			return nil, invalidAccess("every listed id must be a member of the organization")
		}
		members[i] = id
	}
	update.Members = &members
	return update, nil
}
