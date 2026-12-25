package api

// The admin account routes. The access step lets only an install admin reach
// them (authz.InstallAdmin); nothing here decides that again.

import (
	"errors"
	"net/http"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// Route patterns of the admin account routes. {account} takes an account's id,
// an org's "team_" id or a person's name.
const (
	PathAdminAccounts         = "/api/bbraft/admin/accounts"
	PathAdminAccountSuspend   = "/api/bbraft/admin/accounts/{account}/suspend"
	PathAdminAccountUnsuspend = "/api/bbraft/admin/accounts/{account}/unsuspend"
)

// Success discriminators of the admin account routes.
const (
	TypeAccountCreated = "account.created"
	TypeAccounts       = "accounts.list"
	TypeAccountUpdated = "account.updated"
)

// AdminAccountInfo is one account as an install admin sees it.
type AdminAccountInfo struct {
	// ID is an account id, or "team_" and an org's.
	ID   string `json:"id"`
	Name string `json:"name"`
	// Type is "personal" or "org".
	Type         string    `json:"type"`
	Suspended    bool      `json:"suspended"`
	InstallAdmin bool      `json:"installAdmin"`
	CreatedAt    time.Time `json:"createdAt"`
}

type accountCreatedResponse struct {
	SuccessBase
	Account AdminAccountInfo `json:"account"`
	KeyID   string           `json:"keyId"`
	// Key is shown once; only its SHA-256 is kept.
	Key string `json:"key"`
}

type accountsResponse struct {
	SuccessBase
	Accounts []AdminAccountInfo `json:"accounts"`
}

type accountResponse struct {
	SuccessBase
	Account AdminAccountInfo `json:"account"`
}

func adminAccountInfo(a db.AccountInfo) AdminAccountInfo {
	info := AdminAccountInfo{
		ID: a.ID.String(), Name: a.Name, Type: orgTypePersonal, Suspended: a.SuspendedAt != nil,
		InstallAdmin: a.InstallAdmin, CreatedAt: a.CreatedAt.UTC(),
	}
	if a.Kind == db.AccountKindOrg {
		info.ID, info.Type = db.OrgWireID(a.ID), orgTypeOrg
	}
	return info
}

// createAccount serves POST /api/bbraft/admin/accounts: a personal account and
// its first key, which holds every action.
func (h *MemberHandlers) createAccount(w http.ResponseWriter, r *http.Request) {
	var body nameBody
	if apiErr := agentReadBody(r, &body, false); apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	account, key, secret, err := h.store.CreateAccountWithKey(r.Context(), body.Name, h.prefix)
	switch {
	case err == nil:
	case errors.Is(err, db.ErrConflict):
		apierr.WriteError(w, r, apierr.New(http.StatusConflict, apierr.CodeNameTaken, "an account has that name"))
		return
	default:
		h.fail(w, r, "create account", err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	apierr.Write(w, http.StatusCreated, TypeAccountCreated, accountCreatedResponse{
		SuccessBase: success(TypeAccountCreated), Account: adminAccountInfo(account), KeyID: key.PublicID, Key: secret,
	})
}

// listAccounts serves GET /api/bbraft/admin/accounts.
func (h *MemberHandlers) listAccounts(w http.ResponseWriter, r *http.Request) {
	accounts, err := h.store.Accounts(r.Context())
	if err != nil {
		h.fail(w, r, "list accounts", err)
		return
	}
	response := accountsResponse{SuccessBase: success(TypeAccounts), Accounts: []AdminAccountInfo{}}
	for _, a := range accounts {
		response.Accounts = append(response.Accounts, adminAccountInfo(a))
	}
	apierr.Write(w, http.StatusOK, TypeAccounts, response)
}

// suspend serves POST /api/bbraft/admin/accounts/{account}/suspend.
func (h *MemberHandlers) suspend(w http.ResponseWriter, r *http.Request) {
	h.setSuspended(w, r, true)
}

// unsuspend serves POST /api/bbraft/admin/accounts/{account}/unsuspend.
func (h *MemberHandlers) unsuspend(w http.ResponseWriter, r *http.Request) {
	h.setSuspended(w, r, false)
}

func (h *MemberHandlers) setSuspended(w http.ResponseWriter, r *http.Request, suspended bool) {
	account, err := h.store.FindAccount(r.Context(), r.PathValue("account"))
	if err == nil {
		account, err = h.store.SetSuspended(r.Context(), account.ID, suspended)
	}
	if err != nil {
		h.fail(w, r, "set suspension", err)
		return
	}
	apierr.Write(w, http.StatusOK, TypeAccountUpdated, accountResponse{
		SuccessBase: success(TypeAccountUpdated), Account: adminAccountInfo(account),
	})
}
