package api

// AI credential profiles of /api/v1: the 12 operations that list, create,
// change and delete a profile, set its API keys, switch between the accounts
// of a credential and set its custom APIs. The store (internal/db) seals every
// value; nothing here puts one in an answer, a log line or an error, and every
// answer is Cache-Control: no-store because the requests carry them.

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/credprofiles"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// Credential profile route patterns.
const (
	PathCredentialProfiles      = "/api/v1/credential-profiles"
	PathCredentialProfile       = "/api/v1/credential-profiles/{profile}"
	PathCredentialProfileKey    = "/api/v1/credential-profiles/{profile}/keys/{credential}"
	PathCredentialAccounts      = "/api/v1/credential-profiles/{profile}/accounts/{credential}"
	PathCredentialAccountActive = "/api/v1/credential-profiles/{profile}/accounts/{credential}/{account}/active"
	PathCredentialAccount       = "/api/v1/credential-profiles/{profile}/accounts/{credential}/{account}"
	PathCredentialCustomAPI     = "/api/v1/credential-profiles/{profile}/custom-apis/{name}"
)

// Path parameter names of the credential profile routes.
const (
	ParamProfile       = "profile"
	ParamCredential    = "credential"
	ParamAccount       = "account"
	ParamCustomAPIName = "name"
)

// Response types of the credential profile routes. The list type is the v1
// API's; the others follow its style and are listed in docs/api.md.
const (
	TypeCredentialProfileList    = "credential_profile.list"
	TypeCredentialProfileCreated = "credential_profile.created"
	TypeCredentialProfileUpdated = "credential_profile.updated"
	TypeCredentialProfileDeleted = "credential_profile.deleted"
	TypeCredentialAccountList    = "credential_account.list"
)

// CredentialProfileStore is the persistence the credential profile handlers
// consume. *db.Store implements it.
type CredentialProfileStore interface {
	ListCredentialProfiles(ctx context.Context, owner uuid.UUID) ([]db.CredentialProfileView, error)
	CreateCredentialProfile(ctx context.Context, owner uuid.UUID, name, copyFrom string) (db.CredentialProfileView, error)
	UpdateCredentialProfile(ctx context.Context, owner uuid.UUID, ref string, name *string, makeDefault bool) (db.CredentialProfileView, error)
	DeleteCredentialProfile(ctx context.Context, owner uuid.UUID, ref string) error
	SetCredentialKey(ctx context.Context, owner uuid.UUID, ref, credential, value string, keepCurrent bool) (db.CredentialProfileView, error)
	DeleteCredentialKey(ctx context.Context, owner uuid.UUID, ref, credential string) (db.CredentialProfileView, error)
	CredentialAccounts(ctx context.Context, owner uuid.UUID, ref, credential string) (uuid.UUID, []db.CredentialAccount, error)
	AddCredentialAccount(ctx context.Context, owner uuid.UUID, ref, credential, value string) (uuid.UUID, []db.CredentialAccount, error)
	SwitchCredentialAccount(ctx context.Context, owner uuid.UUID, ref, credential string, account uuid.UUID) (uuid.UUID, []db.CredentialAccount, error)
	DeleteCredentialAccount(ctx context.Context, owner uuid.UUID, ref, credential string, account uuid.UUID) (uuid.UUID, []db.CredentialAccount, error)
	SetCustomAPI(ctx context.Context, owner uuid.UUID, ref, name, value, baseURL string) (db.CredentialProfileView, error)
	DeleteCustomAPI(ctx context.Context, owner uuid.UUID, ref, name string) (db.CredentialProfileView, error)
	AIProxyEnabled(ctx context.Context, owner uuid.UUID) (bool, error)
	AccountName(ctx context.Context, owner uuid.UUID) (string, error)
}

var _ CredentialProfileStore = (*db.Store)(nil)

// CredentialProfileOptions configures the credential profile handlers.
type CredentialProfileOptions struct {
	// Store is the persistence. Required.
	Store CredentialProfileStore
	// Logger receives operational failures. Nil discards them.
	Logger *slog.Logger
}

// CredentialProfileHandlers serves the credential profile routes.
type CredentialProfileHandlers struct {
	store  CredentialProfileStore
	logger *slog.Logger
}

// NewCredentialProfileHandlers validates options. Register the routes with
// [RegisterCredentialProfiles].
func NewCredentialProfileHandlers(o CredentialProfileOptions) (*CredentialProfileHandlers, error) {
	if o.Store == nil {
		return nil, errors.New("api: credential profiles need a store")
	}
	logger := o.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &CredentialProfileHandlers{store: o.Store, logger: logger}, nil
}

func (h *CredentialProfileHandlers) routes() []environmentRoute {
	routes := []environmentRoute{
		{"GET " + PathCredentialProfiles, h.list},
		{"POST " + PathCredentialProfiles, h.create},
		{"PUT " + PathCredentialProfile, h.update},
		{"DELETE " + PathCredentialProfile, h.delete},
		{"PUT " + PathCredentialProfileKey, h.setKey},
		{"DELETE " + PathCredentialProfileKey, h.deleteKey},
		{"GET " + PathCredentialAccounts, h.listAccounts},
		{"POST " + PathCredentialAccounts, h.addAccount},
		{"PUT " + PathCredentialAccountActive, h.switchAccount},
		{"DELETE " + PathCredentialAccount, h.deleteAccount},
		{"PUT " + PathCredentialCustomAPI, h.setCustomAPI},
		{"DELETE " + PathCredentialCustomAPI, h.deleteCustomAPI},
	}
	for i := range routes {
		next := routes[i].handler
		routes[i].handler = func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", "no-store")
			next(w, r)
		}
	}
	return routes
}

// CredentialProfileRoutePatterns returns the patterns
// [RegisterCredentialProfiles] registers, so that a test can walk them.
func CredentialProfileRoutePatterns() []string {
	var h *CredentialProfileHandlers // routes does not read it
	routes := h.routes()
	out := make([]string, len(routes))
	for i, route := range routes {
		out[i] = route.pattern
	}
	return out
}

// RegisterCredentialProfiles adds the credential profile routes to mux.
func RegisterCredentialProfiles(mux authz.Mux, h *CredentialProfileHandlers) {
	for _, route := range h.routes() {
		mux.HandleFunc(route.pattern, route.handler)
	}
}

// CredentialProfileOwner is the owner member of a profile on the wire.
type CredentialProfileOwner struct {
	ID             string `json:"id"`
	Kind           string `json:"kind"`
	Name           string `json:"name"`
	AIProxyEnabled bool   `json:"aiProxyEnabled"`
}

// CredentialAccountWire is one account of a credential on the wire: a label,
// never the key.
type CredentialAccountWire struct {
	ID      string    `json:"id"`
	Label   string    `json:"label"`
	Active  bool      `json:"active"`
	AddedAt time.Time `json:"addedAt"`
}

// CredentialProfileWire is one profile on the wire. Values are never part of it.
type CredentialProfileWire struct {
	ID         string                             `json:"id"`
	Name       string                             `json:"name"`
	IsDefault  bool                               `json:"isDefault"`
	Owner      CredentialProfileOwner             `json:"owner"`
	CanManage  bool                               `json:"canManage"`
	Connected  []string                           `json:"connected"`
	Accounts   map[string][]CredentialAccountWire `json:"accounts"`
	CustomAPIs []string                           `json:"customApis"`
	CreatedAt  time.Time                          `json:"createdAt"`
	UpdatedAt  time.Time                          `json:"updatedAt"`
}

// CredentialProfileListResponse answers GET /credential-profiles.
type CredentialProfileListResponse struct {
	SuccessBase
	Profiles []CredentialProfileWire `json:"profiles"`
}

// CredentialProfileResponse answers the operations that return one profile.
type CredentialProfileResponse struct {
	SuccessBase
	Success bool                  `json:"success"`
	Profile CredentialProfileWire `json:"profile"`
}

// CredentialProfileDeletedResponse answers DELETE /credential-profiles/{profile}.
type CredentialProfileDeletedResponse struct {
	SuccessBase
	Success bool `json:"success"`
}

// CredentialAccountsResponse answers the account operations.
type CredentialAccountsResponse struct {
	SuccessBase
	Success    bool                    `json:"success"`
	ProfileID  string                  `json:"profileId"`
	Credential string                  `json:"credential"`
	Accounts   []CredentialAccountWire `json:"accounts"`
}

func wireAccounts(accounts []db.CredentialAccount) []CredentialAccountWire {
	out := make([]CredentialAccountWire, len(accounts))
	for i, a := range accounts {
		out[i] = CredentialAccountWire{ID: a.ID.String(), Label: a.Label, Active: a.Active, AddedAt: a.AddedAt.UTC()}
	}
	return out
}

// wireProfile builds the wire form of a profile for the caller.
func wireProfile(caller uuid.UUID, ownerName string, proxy bool, v db.CredentialProfileView) CredentialProfileWire {
	accounts := map[string][]CredentialAccountWire{}
	for credential, list := range v.Accounts {
		if len(list) > 0 {
			accounts[credential] = wireAccounts(list)
		}
	}
	return CredentialProfileWire{
		ID:        v.ID.String(),
		Name:      v.Name,
		IsDefault: v.IsDefault,
		Owner: CredentialProfileOwner{
			ID: v.OwnerID.String(), Kind: "personal", Name: ownerName, AIProxyEnabled: proxy,
		},
		CanManage:  credprofiles.CanManage(caller, v.OwnerID),
		Connected:  v.ConnectedCredentials(),
		Accounts:   accounts,
		CustomAPIs: v.CustomAPIs,
		CreatedAt:  v.CreatedAt.UTC(),
		UpdatedAt:  v.UpdatedAt.UTC(),
	}
}

// profileWire reads what the owner member needs and builds the wire form.
func (h *CredentialProfileHandlers) profileWire(ctx context.Context, owner uuid.UUID, views ...db.CredentialProfileView) ([]CredentialProfileWire, error) {
	name, err := h.store.AccountName(ctx, owner)
	if err != nil {
		return nil, err
	}
	proxy, err := h.store.AIProxyEnabled(ctx, owner)
	if err != nil {
		return nil, err
	}
	out := make([]CredentialProfileWire, len(views))
	for i, v := range views {
		out[i] = wireProfile(owner, name, proxy, v)
	}
	return out, nil
}

// fail answers a store failure: foreign and missing rows are the same 404, the
// rules of the store have their codes, every other fault is the approved 500.
// The log line names the kind of error, never its text.
func (h *CredentialProfileHandlers) fail(w http.ResponseWriter, r *http.Request, op string, err error) {
	ctx := r.Context()
	if ctx.Err() != nil {
		return
	}
	if apiErr := credentialStoreError(err); apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	h.logger.ErrorContext(ctx, "api: credential profile route failed", "op", op, "error", coreErrorName(err))
	apierr.WriteError(w, r, coreInternal())
}

// credentialStoreError maps the refusals of the store and of credprofiles to
// their answers; nil for any other error.
func credentialStoreError(err error) *apierr.Error {
	switch {
	case errors.Is(err, db.ErrNotFound):
		return coreNotFound()
	case errors.Is(err, db.ErrNameTaken):
		return apierr.New(http.StatusConflict, apierr.CodeConflict, "a credential profile with this name already exists")
	case errors.Is(err, db.ErrProfileIsDefault):
		return apierr.New(http.StatusConflict, apierr.CodeIsDefault,
			"this is the default credential profile; make another one the default first")
	case errors.Is(err, db.ErrProfileInUse):
		return apierr.New(http.StatusConflict, apierr.CodeInUse, "an environment names this credential profile")
	case errors.Is(err, db.ErrNotAnAPIKey):
		return apierr.New(http.StatusBadRequest, apierr.CodeNotAnAPIKey,
			"this credential is not an API key; the server never holds a sign-in or a Bedrock credential")
	case errors.Is(err, db.ErrCredentialLimit):
		return apierr.New(http.StatusBadRequest, apierr.CodeInvalidRequest, "a limit of credential profiles is reached")
	case errors.Is(err, credprofiles.ErrProfileName):
		return coreInvalidName(err.Error())
	case errors.Is(err, credprofiles.ErrCustomName), errors.Is(err, credprofiles.ErrCustomReserved):
		return coreInvalidName(err.Error())
	case errors.Is(err, credprofiles.ErrValueEmpty), errors.Is(err, credprofiles.ErrValueTooLong),
		errors.Is(err, credprofiles.ErrValueSpaces), errors.Is(err, credprofiles.ErrValueNotPrint):
		return apierr.New(http.StatusBadRequest, apierr.CodeInvalidRequest, err.Error())
	case errors.Is(err, credprofiles.ErrBaseURL), isBaseURLError(err):
		return apierr.New(http.StatusBadRequest, apierr.CodeInvalidURL, err.Error())
	}
	return nil
}

// isBaseURLError reports whether err comes from credprofiles.NormalizeBaseURL,
// whose texts all start with "baseUrl". They never quote the URL.
func isBaseURLError(err error) bool {
	return strings.HasPrefix(err.Error(), "baseUrl")
}

// credentialPath reads the {credential} of a path: an id of the v1 enum, else
// 400. A sign-in or Bedrock id is valid here; the routes that store a key refuse
// it themselves.
func credentialPath(r *http.Request) (string, *apierr.Error) {
	id := r.PathValue(ParamCredential)
	if credprofiles.KindOf(id) == credprofiles.KindUnknown {
		return "", apierr.New(http.StatusBadRequest, apierr.CodeInvalidRequest, "credential is not a known credential id")
	}
	return id, nil
}

// keyCredentialPath is [credentialPath] for the routes that store a key: a
// sign-in or Bedrock id answers 400 not_an_api_key.
func keyCredentialPath(r *http.Request) (string, *apierr.Error) {
	id, apiErr := credentialPath(r)
	if apiErr != nil {
		return "", apiErr
	}
	if credprofiles.KindOf(id) != credprofiles.KindAPIKey {
		return "", credentialStoreError(db.ErrNotAnAPIKey)
	}
	return id, nil
}

// accountPath reads the {account} of a path; an id that is not a UUID cannot
// exist.
func accountPath(r *http.Request) (uuid.UUID, *apierr.Error) {
	id, err := uuid.Parse(r.PathValue(ParamAccount))
	if err != nil || id == uuid.Nil() {
		return uuid.Nil(), coreNotFound()
	}
	return id, nil
}

func (h *CredentialProfileHandlers) list(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	views, err := h.store.ListCredentialProfiles(r.Context(), owner)
	if err != nil {
		h.fail(w, r, "list credential profiles", err)
		return
	}
	wires, err := h.profileWire(r.Context(), owner, views...)
	if err != nil {
		h.fail(w, r, "list credential profiles", err)
		return
	}
	apierr.Write(w, http.StatusOK, TypeCredentialProfileList, CredentialProfileListResponse{Profiles: wires})
}

// writeProfile answers with one profile.
func (h *CredentialProfileHandlers) writeProfile(w http.ResponseWriter, r *http.Request, owner uuid.UUID, status int, typ string, v db.CredentialProfileView) {
	wires, err := h.profileWire(r.Context(), owner, v)
	if err != nil {
		h.fail(w, r, "answer credential profile", err)
		return
	}
	apierr.Write(w, status, typ, CredentialProfileResponse{Success: true, Profile: wires[0]})
}

func (h *CredentialProfileHandlers) create(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	var body struct {
		Name     *string `json:"name"`
		Org      *string `json:"org"`
		CopyFrom *string `json:"copyFrom"`
	}
	if apiErr := agentReadBody(r, &body, false); apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	if body.Org != nil && *body.Org != "" {
		// There are no organizations yet: none exists that the caller belongs to.
		apierr.WriteError(w, r, apierr.New(http.StatusForbidden, apierr.CodeNotOrgMember,
			"no organization with that id or name that you belong to"))
		return
	}
	if body.Name == nil {
		apierr.WriteError(w, r, coreInvalidName("name is required"))
		return
	}
	copyFrom := ""
	if body.CopyFrom != nil {
		copyFrom = *body.CopyFrom
	}
	v, err := h.store.CreateCredentialProfile(r.Context(), owner, *body.Name, copyFrom)
	if copyFrom != "" && errors.Is(err, db.ErrNotFound) {
		apierr.WriteError(w, r, apierr.New(http.StatusNotFound, apierr.CodeCredentialProfileNotFound, "credential profile not found"))
		return
	}
	if err != nil {
		h.fail(w, r, "create credential profile", err)
		return
	}
	h.writeProfile(w, r, owner, http.StatusCreated, TypeCredentialProfileCreated, v)
}

func (h *CredentialProfileHandlers) update(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	var body struct {
		Name      *string        `json:"name"`
		IsDefault *bool          `json:"isDefault"`
		Access    jsontext.Value `json:"access"`
	}
	if apiErr := agentReadBody(r, &body, false); apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	if !coreJSONAbsent(body.Access) && string(coreJSONTrim(body.Access)) != "null" {
		apierr.WriteError(w, r, apierr.New(http.StatusBadRequest, apierr.CodeInvalidAccess, "access is not supported yet"))
		return
	}
	// isDefault false is ignored: make another profile the default instead.
	makeDefault := body.IsDefault != nil && *body.IsDefault
	v, err := h.store.UpdateCredentialProfile(r.Context(), owner, r.PathValue(ParamProfile), body.Name, makeDefault)
	if err != nil {
		h.fail(w, r, "update credential profile", err)
		return
	}
	h.writeProfile(w, r, owner, http.StatusOK, TypeCredentialProfileUpdated, v)
}

func (h *CredentialProfileHandlers) delete(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	if err := h.store.DeleteCredentialProfile(r.Context(), owner, r.PathValue(ParamProfile)); err != nil {
		h.fail(w, r, "delete credential profile", err)
		return
	}
	apierr.Write(w, http.StatusOK, TypeCredentialProfileDeleted, CredentialProfileDeletedResponse{Success: true})
}

// keyBody is the body of the routes that take an API key.
type keyBody struct {
	Value       *string `json:"value"`
	KeepCurrent *bool   `json:"keepCurrent"`
}

// readKeyBody reads the body of a key route; the value is "" when missing, which
// the store refuses as an empty value.
func readKeyBody(r *http.Request) (value string, keepCurrent bool, apiErr *apierr.Error) {
	var body keyBody
	if apiErr := agentReadBody(r, &body, false); apiErr != nil {
		return "", false, apiErr
	}
	if body.Value != nil {
		value = *body.Value
	}
	return value, body.KeepCurrent != nil && *body.KeepCurrent, nil
}

func (h *CredentialProfileHandlers) setKey(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	credential, apiErr := keyCredentialPath(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	value, keepCurrent, apiErr := readKeyBody(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	v, err := h.store.SetCredentialKey(r.Context(), owner, r.PathValue(ParamProfile), credential, value, keepCurrent)
	if err != nil {
		h.fail(w, r, "set credential key", err)
		return
	}
	h.writeProfile(w, r, owner, http.StatusOK, TypeCredentialProfileUpdated, v)
}

func (h *CredentialProfileHandlers) deleteKey(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	credential, apiErr := credentialPath(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	v, err := h.store.DeleteCredentialKey(r.Context(), owner, r.PathValue(ParamProfile), credential)
	if err != nil {
		h.fail(w, r, "delete credential key", err)
		return
	}
	h.writeProfile(w, r, owner, http.StatusOK, TypeCredentialProfileUpdated, v)
}

func (h *CredentialProfileHandlers) writeAccounts(w http.ResponseWriter, status int, profile uuid.UUID, credential string, accounts []db.CredentialAccount) {
	apierr.Write(w, status, TypeCredentialAccountList, CredentialAccountsResponse{
		Success: true, ProfileID: profile.String(), Credential: credential, Accounts: wireAccounts(accounts),
	})
}

func (h *CredentialProfileHandlers) listAccounts(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	credential, apiErr := credentialPath(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	profile, accounts, err := h.store.CredentialAccounts(r.Context(), owner, r.PathValue(ParamProfile), credential)
	if err != nil {
		h.fail(w, r, "list credential accounts", err)
		return
	}
	h.writeAccounts(w, http.StatusOK, profile, credential, accounts)
}

func (h *CredentialProfileHandlers) addAccount(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	credential, apiErr := keyCredentialPath(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	value, _, apiErr := readKeyBody(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	profile, accounts, err := h.store.AddCredentialAccount(r.Context(), owner, r.PathValue(ParamProfile), credential, value)
	if err != nil {
		h.fail(w, r, "add credential account", err)
		return
	}
	h.writeAccounts(w, http.StatusCreated, profile, credential, accounts)
}

func (h *CredentialProfileHandlers) switchAccount(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	credential, apiErr := credentialPath(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	account, apiErr := accountPath(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	profile, accounts, err := h.store.SwitchCredentialAccount(r.Context(), owner, r.PathValue(ParamProfile), credential, account)
	if err != nil {
		h.fail(w, r, "switch credential account", err)
		return
	}
	h.writeAccounts(w, http.StatusOK, profile, credential, accounts)
}

func (h *CredentialProfileHandlers) deleteAccount(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	credential, apiErr := credentialPath(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	account, apiErr := accountPath(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	profile, accounts, err := h.store.DeleteCredentialAccount(r.Context(), owner, r.PathValue(ParamProfile), credential, account)
	if err != nil {
		h.fail(w, r, "delete credential account", err)
		return
	}
	h.writeAccounts(w, http.StatusOK, profile, credential, accounts)
}

func (h *CredentialProfileHandlers) setCustomAPI(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	name := r.PathValue(ParamCustomAPIName)
	if err := credprofiles.ValidateCustomAPIName(name); err != nil {
		apierr.WriteError(w, r, credentialStoreError(err))
		return
	}
	var body struct {
		Value   *string `json:"value"`
		BaseURL *string `json:"baseUrl"`
	}
	if apiErr := agentReadBody(r, &body, false); apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	if body.Value == nil || body.BaseURL == nil {
		apierr.WriteError(w, r, apierr.New(http.StatusBadRequest, apierr.CodeInvalidRequest, "value and baseUrl are required"))
		return
	}
	v, err := h.store.SetCustomAPI(r.Context(), owner, r.PathValue(ParamProfile), name, *body.Value, *body.BaseURL)
	if err != nil {
		h.fail(w, r, "set custom api", err)
		return
	}
	h.writeProfile(w, r, owner, http.StatusOK, TypeCredentialProfileUpdated, v)
}

func (h *CredentialProfileHandlers) deleteCustomAPI(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	v, err := h.store.DeleteCustomAPI(r.Context(), owner, r.PathValue(ParamProfile), r.PathValue(ParamCustomAPIName))
	if err != nil {
		h.fail(w, r, "delete custom api", err)
		return
	}
	h.writeProfile(w, r, owner, http.StatusOK, TypeCredentialProfileUpdated, v)
}
