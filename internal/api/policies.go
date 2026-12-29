package api

// Policies: who may use a feature that an install can turn off. An install admin
// sets them for the install, an organization or a person; whoever may use a
// sandbox reads what they come to for it. The access step decides who reaches
// these routes.

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"slices"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// Route patterns of the policies. {feature} is one of [db.PolicyFeatures];
// {account} takes an account's id, an org's "team_" id or a person's name.
const (
	PathAdminPolicies      = "/api/bbraft/admin/policies"
	PathAdminPolicy        = "/api/bbraft/admin/policies/{feature}"
	PathAdminAccountPolicy = "/api/bbraft/admin/policies/{feature}/accounts/{account}"
	PathSandboxPolicies    = "/api/bbraft/sandboxes/{sandboxId}/policies"
)

// Success discriminators of the policy routes.
const (
	TypePolicies        = "policies.list"
	TypePolicyUpdated   = "policy.updated"
	TypeSandboxPolicies = "sandbox_policies.list"
)

// FeatureSSHForwarding is the name of port forwarding over SSH.
const FeatureSSHForwarding = string(db.PolicySSHForwarding)

// FeatureQuickTunnels is the name of Cloudflare quick tunnels.
const FeatureQuickTunnels = string(db.PolicyQuickTunnels)

// The values of a setting. Inherit is no setting: the next wider one decides.
const (
	PolicyAllow   = "allow"
	PolicyDeny    = "deny"
	PolicyInherit = "inherit"
)

// PolicyStore is the persistence of the policies. [*db.Store] implements it.
type PolicyStore interface {
	Policies(ctx context.Context) ([]db.FeaturePolicy, error)
	SetPolicy(ctx context.Context, feature db.PolicyFeature, account *uuid.UUID, allowed *bool) error
	SandboxPolicy(ctx context.Context, owner uuid.UUID, sandboxID string, person uuid.UUID, feature db.PolicyFeature) (db.PolicyDecision, error)
	FindAccount(ctx context.Context, ref string) (db.AccountInfo, error)
}

var _ PolicyStore = (*db.Store)(nil)

// PolicyInfo holds the settings of one feature.
type PolicyInfo struct {
	Feature string `json:"feature"`
	// Install is the install's setting: "allow", "deny" or "inherit" for none,
	// which allows.
	Install  string              `json:"install"`
	Accounts []AccountPolicyInfo `json:"accounts"`
}

// AccountPolicyInfo is the setting of one person or organization.
type AccountPolicyInfo struct {
	// ID is an account id, or "team_" and an org's.
	ID   string `json:"id"`
	Name string `json:"name"`
	// Type is "personal" or "org".
	Type string `json:"type"`
	// Policy is "allow" or "deny".
	Policy string `json:"policy"`
}

// PoliciesResponse answers GET /api/bbraft/admin/policies.
type PoliciesResponse struct {
	SuccessBase
	Policies []PolicyInfo `json:"policies"`
}

// PolicyRequest is the body of the two PUT routes.
type PolicyRequest struct {
	Policy string `json:"policy"`
}

// PolicyUpdatedResponse answers the two PUT routes with the feature's settings.
type PolicyUpdatedResponse struct {
	SuccessBase
	Policy PolicyInfo `json:"policy"`
}

// SandboxPolicyInfo says whether the caller may use a feature with a sandbox.
type SandboxPolicyInfo struct {
	Feature string `json:"feature"`
	Allowed bool   `json:"allowed"`
	// Source is the setting that decided: "account", "organization", "install",
	// or "default" when there is none.
	Source string `json:"source"`
}

// SandboxPoliciesResponse answers GET /api/bbraft/sandboxes/{sandboxId}/policies.
type SandboxPoliciesResponse struct {
	SuccessBase
	Policies []SandboxPolicyInfo `json:"policies"`
}

// PolicyHandlers serves the policy routes.
type PolicyHandlers struct {
	store  PolicyStore
	logger *slog.Logger
}

// NewPolicyHandlers returns the handlers. Register their routes with
// [RegisterPolicies]. A nil logger discards.
func NewPolicyHandlers(store PolicyStore, logger *slog.Logger) (*PolicyHandlers, error) {
	if store == nil {
		return nil, errors.New("api: policy handlers need a store")
	}
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &PolicyHandlers{store: store, logger: logger}, nil
}

// RegisterPolicies adds the policy routes to mux.
func RegisterPolicies(mux authz.Mux, h *PolicyHandlers) {
	mux.HandleFunc("GET "+PathAdminPolicies, h.list)
	mux.HandleFunc("PUT "+PathAdminPolicy, h.set)
	mux.HandleFunc("PUT "+PathAdminAccountPolicy, h.set)
	mux.HandleFunc("GET "+PathSandboxPolicies, h.sandbox)
}

// list serves GET /api/bbraft/admin/policies.
func (h *PolicyHandlers) list(w http.ResponseWriter, r *http.Request) {
	policies, err := h.store.Policies(r.Context())
	if err != nil {
		h.fail(w, r, "list policies", err)
		return
	}
	response := PoliciesResponse{SuccessBase: success(TypePolicies), Policies: []PolicyInfo{}}
	for _, p := range policies {
		response.Policies = append(response.Policies, policyInfo(p))
	}
	apierr.Write(w, http.StatusOK, TypePolicies, response)
}

// set serves the two PUT routes: the install's setting, or an account's.
func (h *PolicyHandlers) set(w http.ResponseWriter, r *http.Request) {
	feature := db.PolicyFeature(r.PathValue("feature"))
	if !slices.Contains(db.PolicyFeatures(), feature) {
		apierr.WriteError(w, r, apierr.New(http.StatusNotFound, apierr.CodeNotFound, "no such feature"))
		return
	}
	var body PolicyRequest
	if apiErr := agentReadBody(r, &body, false); apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	var allowed *bool
	switch body.Policy {
	case PolicyAllow:
		allowed = new(true)
	case PolicyDeny:
		allowed = new(false)
	case PolicyInherit:
	default:
		apierr.WriteError(w, r, apierr.New(http.StatusBadRequest, apierr.CodeInvalidRequest,
			`policy must be "allow", "deny" or "inherit"`))
		return
	}
	var account *uuid.UUID
	if ref := r.PathValue("account"); ref != "" {
		found, err := h.store.FindAccount(r.Context(), ref)
		if err != nil {
			h.fail(w, r, "find account", err)
			return
		}
		account = &found.ID
	}
	if err := h.store.SetPolicy(r.Context(), feature, account, allowed); err != nil {
		h.fail(w, r, "set policy", err)
		return
	}
	policies, err := h.store.Policies(r.Context())
	if err != nil {
		h.fail(w, r, "list policies", err)
		return
	}
	response := PolicyUpdatedResponse{SuccessBase: success(TypePolicyUpdated)}
	for _, p := range policies {
		if p.Feature == feature {
			response.Policy = policyInfo(p)
		}
	}
	apierr.Write(w, http.StatusOK, TypePolicyUpdated, response)
}

// sandbox serves GET /api/bbraft/sandboxes/{sandboxId}/policies.
func (h *PolicyHandlers) sandbox(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	response := SandboxPoliciesResponse{SuccessBase: success(TypeSandboxPolicies), Policies: []SandboxPolicyInfo{}}
	for _, feature := range db.PolicyFeatures() {
		d, err := h.store.SandboxPolicy(r.Context(), owner, r.PathValue(ParamSandboxID), requestPerson(r.Context(), owner), feature)
		if err != nil {
			h.fail(w, r, "read a sandbox's policies", err)
			return
		}
		response.Policies = append(response.Policies, SandboxPolicyInfo{
			Feature: string(feature), Allowed: d.Allowed, Source: string(d.Source),
		})
	}
	apierr.Write(w, http.StatusOK, TypeSandboxPolicies, response)
}

func (h *PolicyHandlers) fail(w http.ResponseWriter, r *http.Request, op string, err error) {
	if r.Context().Err() != nil {
		return
	}
	if errors.Is(err, db.ErrNotFound) {
		apierr.WriteError(w, r, apierr.New(http.StatusNotFound, apierr.CodeNotFound, "not found"))
		return
	}
	h.logger.ErrorContext(r.Context(), "api: policies failed", "op", op, "error", coreErrorName(err))
	apierr.WriteError(w, r, coreInternal())
}

func policyInfo(p db.FeaturePolicy) PolicyInfo {
	info := PolicyInfo{Feature: string(p.Feature), Install: PolicyInherit, Accounts: []AccountPolicyInfo{}}
	if p.Install != nil {
		info.Install = policyWord(*p.Install)
	}
	for _, a := range p.Accounts {
		account := adminAccountInfo(a.Account)
		info.Accounts = append(info.Accounts, AccountPolicyInfo{
			ID: account.ID, Name: account.Name, Type: account.Type, Policy: policyWord(a.Allowed),
		})
	}
	return info
}

func policyWord(allowed bool) string {
	if allowed {
		return PolicyAllow
	}
	return PolicyDeny
}
