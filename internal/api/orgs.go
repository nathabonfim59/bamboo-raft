package api

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// Route patterns of the organization operations of the v1 API.
const (
	// PathOrgs lists the person's wallets.
	PathOrgs = "/api/v1/orgs"
	// PathOrg is one org: PATCH changes its settings. It takes the org's id or
	// name, as every operation that names an org does.
	PathOrg = "/api/v1/orgs/{org}"
	// PathOrgsActive sets the person's active wallet. The literal segment wins
	// over {org}, so an org called "active" is named by its id here.
	PathOrgsActive = "/api/v1/orgs/active"
)

// Success discriminators of the organization operations.
const (
	TypeOrgList          = "org.list"
	TypeOrgUpdated       = "org.updated"
	TypeOrgActiveUpdated = "org.active_updated"
)

// The values of OrgInfo.Type.
const (
	orgTypePersonal = "personal"
	orgTypeOrg      = "org"
)

// OrgStore is the persistence of the org routes. The accepted [*db.Store]
// satisfies it.
type OrgStore interface {
	WalletStore
	// PersonOrgs lists the orgs the person belongs to.
	PersonOrgs(ctx context.Context, person uuid.UUID) ([]db.OrgMembership, error)
	// UpdateOrg changes an org's settings on behalf of a member.
	UpdateOrg(ctx context.Context, person, org uuid.UUID, patch db.OrgPatch) (db.OrgMembership, error)
	// SetActiveWallet sets the person's active wallet: an org, or nil for
	// personal.
	SetActiveWallet(ctx context.Context, person uuid.UUID, org *uuid.UUID) error
}

var _ OrgStore = (*db.Store)(nil)

// OrgOptions configures [NewOrgHandlers].
type OrgOptions struct {
	Store OrgStore
	// Wallets resolves the org a path or body names. Required.
	Wallets *WalletResolver
	// Logger receives failures; nil discards them.
	Logger *slog.Logger
}

// OrgHandlers serves the organization routes.
type OrgHandlers struct {
	store   OrgStore
	wallets *WalletResolver
	logger  *slog.Logger
}

// NewOrgHandlers returns the org handlers. Register their routes with
// [RegisterOrgs].
func NewOrgHandlers(options OrgOptions) (*OrgHandlers, error) {
	if options.Store == nil {
		return nil, errors.New("api: org handlers need a store")
	}
	if options.Wallets == nil {
		return nil, errors.New("api: org handlers need a wallet resolver")
	}
	logger := options.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &OrgHandlers{store: options.Store, wallets: options.Wallets, logger: logger}, nil
}

// RegisterOrgs adds the org routes to mux.
func RegisterOrgs(mux authz.Mux, h *OrgHandlers) {
	mux.HandleFunc("GET "+PathOrgs, h.list)
	mux.HandleFunc("PATCH "+PathOrg, h.update)
	mux.HandleFunc("PATCH "+PathOrgsActive, h.setActive)
}

// OrgInfo is one wallet of GET /orgs. The personal row's id is the account id;
// an org's is "team_" and its uuid.
type OrgInfo struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Type        string `json:"type"`
	Role        string `json:"role"`
	MemberCount int    `json:"memberCount"`
	// Active marks the wallet a request that names none bills.
	Active bool `json:"active"`
}

// OrgListResponse is the GET /api/v1/orgs response.
type OrgListResponse struct {
	SuccessBase
	// ActiveWalletChosen is whether the account ever set its active wallet.
	ActiveWalletChosen bool      `json:"activeWalletChosen"`
	Orgs               []OrgInfo `json:"orgs"`
}

// OrgUpdatedResponse is the PATCH /api/v1/orgs/{org} response: each field the
// request changed.
type OrgUpdatedResponse struct {
	SuccessBase
	Success             bool    `json:"success"`
	Name                *string `json:"name,omitzero"`
	NewSandboxesPrivate *bool   `json:"newSandboxesPrivate,omitzero"`
}

// ActiveOrg is the wallet PATCH /orgs/active made active.
type ActiveOrg struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	Type string `json:"type"`
}

// OrgActiveResponse is the PATCH /api/v1/orgs/active response.
type OrgActiveResponse struct {
	SuccessBase
	Active ActiveOrg `json:"active"`
}

// orgInfo is an org as one of its members lists it.
func orgInfo(m db.OrgMembership, active bool) OrgInfo {
	return OrgInfo{
		ID: db.OrgWireID(m.ID), Name: m.Name, Type: orgTypeOrg, Role: string(m.Role),
		MemberCount: m.MemberCount, Active: active,
	}
}

// list serves GET /api/v1/orgs: the person's own account first, then each org
// by name. An org key lists only its own org, which is its wallet.
func (h *OrgHandlers) list(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	identity, _ := auth.IdentityFrom(r.Context()) // coreOwner found it
	if identity.OrgID != "" {
		h.listKeyOrg(w, r, owner, identity.OrgID)
		return
	}
	person, err := h.store.Person(r.Context(), owner)
	if err != nil {
		h.fail(w, r, "read person", err)
		return
	}
	orgs, err := h.store.PersonOrgs(r.Context(), owner)
	if err != nil {
		h.fail(w, r, "list orgs", err)
		return
	}
	response := OrgListResponse{
		SuccessBase:        success(TypeOrgList),
		ActiveWalletChosen: person.ActiveWalletChosen,
		Orgs: []OrgInfo{{
			ID: person.ID.String(), Name: person.Name, Type: orgTypePersonal, Role: string(db.OrgOwner),
			MemberCount: 1, Active: person.ActiveOrgID == nil,
		}},
	}
	for _, m := range orgs {
		response.Orgs = append(response.Orgs, orgInfo(m, person.ActiveOrgID != nil && *person.ActiveOrgID == m.ID))
	}
	apierr.Write(w, http.StatusOK, TypeOrgList, response)
}

// listKeyOrg answers an org key: its org as the only row, active, and the
// wallet as chosen: the key fixes it.
func (h *OrgHandlers) listKeyOrg(w http.ResponseWriter, r *http.Request, owner uuid.UUID, keyOrg string) {
	org, err := uuid.Parse(keyOrg)
	if err != nil {
		h.logger.ErrorContext(r.Context(), "api: orgs: an org key carries a malformed org id")
		apierr.WriteError(w, r, coreInternal())
		return
	}
	m, err := h.store.PersonOrg(r.Context(), owner, org)
	if errors.Is(err, db.ErrNotFound) {
		apierr.WriteError(w, r, notOrgMember())
		return
	}
	if err != nil {
		h.fail(w, r, "read key org", err)
		return
	}
	apierr.Write(w, http.StatusOK, TypeOrgList, OrgListResponse{
		SuccessBase: success(TypeOrgList), ActiveWalletChosen: true, Orgs: []OrgInfo{orgInfo(m, true)},
	})
}

// orgPatchBody is the body of PATCH /api/v1/orgs/{org}.
type orgPatchBody struct {
	Name                Optional[string] `json:"name"`
	NewSandboxesPrivate Optional[bool]   `json:"newSandboxesPrivate"`
}

// update serves PATCH /api/v1/orgs/{org}: the owner renames the org, an owner
// or an admin sets whether its new sandboxes start private.
func (h *OrgHandlers) update(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := h.person(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	wallet, apiErr := h.wallets.ResolveName(r.Context(), owner, r.PathValue("org"))
	if apiErr == nil && wallet.Org == nil {
		apiErr = notOrgMember() // the personal account is no org
	}
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	var body orgPatchBody
	if apiErr := agentReadBody(r, &body, false); apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	if body.Name.Present && body.Name.Value == nil {
		apierr.WriteError(w, r, coreInvalidJSON("name must not be null"))
		return
	}
	if body.NewSandboxesPrivate.Present && body.NewSandboxesPrivate.Value == nil {
		apierr.WriteError(w, r, coreInvalidJSON("newSandboxesPrivate must not be null"))
		return
	}
	if !body.Name.Present && !body.NewSandboxesPrivate.Present {
		apierr.WriteError(w, r, coreInvalidJSON("at least one of name and newSandboxesPrivate is required"))
		return
	}
	updated, err := h.store.UpdateOrg(r.Context(), owner, wallet.ID, db.OrgPatch{
		Name: body.Name.Value, NewSandboxesPrivate: body.NewSandboxesPrivate.Value,
	})
	switch {
	case errors.Is(err, db.ErrInvalidOrgName):
		apierr.WriteError(w, r, coreInvalidName("name must be 1 to 80 characters, and not \"personal\" or an organization id"))
	case errors.Is(err, db.ErrNotFound):
		apierr.WriteError(w, r, notOrgMember())
	case errors.Is(err, db.ErrOrgSuspended):
		apierr.WriteError(w, r, orgSuspended())
	case errors.Is(err, db.ErrOrgRole):
		message := "only an owner or an admin of the organization can change this"
		if body.Name.Present {
			message = "only the owner of the organization can rename it"
		}
		apierr.WriteError(w, r, apierr.New(http.StatusForbidden, apierr.CodeForbidden, message))
	case err != nil:
		h.fail(w, r, "update org", err)
	default:
		response := OrgUpdatedResponse{SuccessBase: success(TypeOrgUpdated), Success: true}
		if body.Name.Present {
			response.Name = &updated.Name
		}
		if body.NewSandboxesPrivate.Present {
			response.NewSandboxesPrivate = &updated.NewSandboxesPrivate
		}
		apierr.Write(w, http.StatusOK, TypeOrgUpdated, response)
	}
}

// orgActiveBody is the body of PATCH /api/v1/orgs/active: the org to make
// active by id or name, "personal", the person's own id, or null.
type orgActiveBody struct {
	Org Optional[string] `json:"org"`
}

// setActive serves PATCH /api/v1/orgs/active.
func (h *OrgHandlers) setActive(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := h.person(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	var body orgActiveBody
	if apiErr := agentReadBody(r, &body, false); apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	if !body.Org.Present {
		apierr.WriteError(w, r, coreInvalidJSON("org is required: an organization id or name, \"personal\" or null"))
		return
	}
	wallet := Wallet{Owner: owner, ID: owner}
	if body.Org.Value != nil {
		if *body.Org.Value == "" {
			apierr.WriteError(w, r, coreInvalidJSON("org must not be empty: use \"personal\" or null for your own account"))
			return
		}
		if wallet, apiErr = h.wallets.ResolveName(r.Context(), owner, *body.Org.Value); apiErr != nil {
			apierr.WriteError(w, r, apiErr)
			return
		}
	}
	var org *uuid.UUID
	if wallet.Org != nil {
		org = &wallet.ID
	}
	switch err := h.store.SetActiveWallet(r.Context(), owner, org); {
	case errors.Is(err, db.ErrNotFound):
		apierr.WriteError(w, r, notOrgMember())
		return
	case errors.Is(err, db.ErrOrgSuspended):
		apierr.WriteError(w, r, orgSuspended())
		return
	case err != nil:
		h.fail(w, r, "set active wallet", err)
		return
	}
	active := ActiveOrg{Type: orgTypePersonal}
	if wallet.Org != nil {
		active = ActiveOrg{ID: wallet.TeamID(), Name: wallet.Org.Name, Type: orgTypeOrg}
	} else {
		person, err := h.store.Person(r.Context(), owner)
		if err != nil {
			h.fail(w, r, "read person", err)
			return
		}
		active.ID, active.Name = person.ID.String(), person.Name
	}
	apierr.Write(w, http.StatusOK, TypeOrgActiveUpdated, OrgActiveResponse{
		SuccessBase: success(TypeOrgActiveUpdated), Active: active,
	})
}

// person reads the person of a request that changes the account's own
// settings or an org's. An org key is refused, as the route table refuses it
// already, and so is a key limited to some sandboxes or environments, as the
// member routes refuse it ([limitedKeyRefusal]): such a key acts on what it
// names, not on an org.
func (h *OrgHandlers) person(r *http.Request) (uuid.UUID, *apierr.Error) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		return uuid.Nil(), apiErr
	}
	identity, _ := auth.IdentityFrom(r.Context())
	if identity.OrgID != "" {
		return uuid.Nil(), authz.OrgForbiddenError()
	}
	if apiErr := limitedKeyRefusal(identity); apiErr != nil {
		return uuid.Nil(), apiErr
	}
	return owner, nil
}

// fail logs a store failure by name and answers the safe 500.
func (h *OrgHandlers) fail(w http.ResponseWriter, r *http.Request, op string, err error) {
	if r.Context().Err() != nil {
		return
	}
	h.logger.ErrorContext(r.Context(), "api: orgs failed", "op", op, "error", coreErrorName(err))
	apierr.WriteError(w, r, coreInternal())
}
