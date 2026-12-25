package api

// The members extension: creating, transferring and deleting organizations,
// their members and invites, handing a sandbox to another member and the saved
// snapshots of people who left. The store decides who may do what, under a lock
// on the org; these handlers read requests and name the answers.

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"net/http"
	"slices"
	"strings"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// Route patterns of the members extension. {org} takes an org's id or name,
// {member} a member's account id or name.
const (
	PathExtOrgs         = "/api/bbraft/orgs"
	PathExtOrg          = "/api/bbraft/orgs/{org}"
	PathExtOrgTransfer  = "/api/bbraft/orgs/{org}/transfer"
	PathExtOrgMembers   = "/api/bbraft/orgs/{org}/members"
	PathExtOrgMember    = "/api/bbraft/orgs/{org}/members/{member}"
	PathExtOrgInvites   = "/api/bbraft/orgs/{org}/invites"
	PathExtOrgInvite    = "/api/bbraft/orgs/{org}/invites/{inviteId}"
	PathExtInviteAccept = "/api/bbraft/invites/accept"
	PathExtOrgReassign  = "/api/bbraft/orgs/{org}/sandboxes/{sandboxId}/reassign"
	PathExtOrgSnapshots = "/api/bbraft/orgs/{org}/saved-snapshots"
	PathExtOrgSnapshot  = "/api/bbraft/orgs/{org}/saved-snapshots/{name}"
	PathExtOrgUsage     = "/api/bbraft/orgs/{org}/usage"
)

// Success discriminators of the members extension.
const (
	TypeOrgCreated         = "org.created"
	TypeOrgDeleted         = "org.deleted"
	TypeOrgTransferred     = "org.transferred"
	TypeOrgMembers         = "org_members.list"
	TypeOrgMemberUpdated   = "org_member.updated"
	TypeOrgMemberRemoved   = "org_member.removed"
	TypeOrgInviteCreated   = "org_invite.created"
	TypeOrgInvites         = "org_invites.list"
	TypeOrgInviteRevoked   = "org_invite.revoked"
	TypeOrgInviteAccepted  = "org_invite.accepted"
	TypeSandboxReassigned  = "sandbox.reassigned"
	TypeOrgSnapshots       = "org_snapshots.list"
	TypeOrgSnapshotDeleted = "org_snapshot.deleted"
	TypeOrgUsage           = "org.usage"
)

// MemberStore is the persistence of the members extension and the admin routes.
// The accepted [*db.Store] satisfies it.
type MemberStore interface {
	CreateOrg(ctx context.Context, creator uuid.UUID, name string) (db.Org, error)
	DeleteOrg(ctx context.Context, actor, org uuid.UUID) error
	TransferOrg(ctx context.Context, actor, org, target uuid.UUID) error
	OrgMembers(ctx context.Context, actor, org uuid.UUID) ([]db.Member, error)
	OrgUsage(ctx context.Context, actor, org uuid.UUID, since, until time.Time) ([]db.MemberUsage, time.Time, error)
	UpdateMember(ctx context.Context, actor, org, target uuid.UUID, patch db.MemberPatch) (db.Member, error)
	RemoveMember(ctx context.Context, actor, org, target uuid.UUID) error
	CreateInvite(ctx context.Context, actor, org uuid.UUID, role db.OrgRole) (db.Invite, string, error)
	Invites(ctx context.Context, actor, org uuid.UUID) ([]db.Invite, error)
	RevokeInvite(ctx context.Context, actor, org, id uuid.UUID) error
	AcceptInvite(ctx context.Context, person uuid.UUID, code string) (db.OrgMembership, error)
	ReassignSandbox(ctx context.Context, actor, org uuid.UUID, sandboxID string, target uuid.UUID) error
	FormerMemberSnapshots(ctx context.Context, actor, org uuid.UUID) ([]db.SavedSnapshot, error)
	DeleteFormerMemberSnapshot(ctx context.Context, actor, org uuid.UUID, name string) (db.SavedSnapshot, error)
	CreateAccountWithKey(ctx context.Context, name, prefix string) (db.AccountInfo, db.APIKey, string, error)
	Accounts(ctx context.Context) ([]db.AccountInfo, error)
	FindAccount(ctx context.Context, ref string) (db.AccountInfo, error)
	SetSuspended(ctx context.Context, id uuid.UUID, suspended bool) (db.AccountInfo, error)
}

var _ MemberStore = (*db.Store)(nil)

// MemberOptions configures [NewMemberHandlers].
type MemberOptions struct {
	Store MemberStore
	// Wallets resolves the org a path names. Required.
	Wallets *WalletResolver
	// KeyPrefix starts the key of a new account. Required.
	KeyPrefix string
	// SecondsPerDollar is the price of machine time, as in [CoreOptions].
	SecondsPerDollar int64
	// Now is the clock; nil is time.Now.
	Now func() time.Time
	// Logger receives failures; nil discards them.
	Logger *slog.Logger
}

// MemberHandlers serves the members extension and the admin account routes.
type MemberHandlers struct {
	store   MemberStore
	wallets *WalletResolver
	prefix  string
	logger  *slog.Logger
	now     func() time.Time
	// secondsPerDollar is MemberOptions.SecondsPerDollar.
	secondsPerDollar int64
}

// NewMemberHandlers returns the handlers. Register their routes with
// [RegisterMembers].
func NewMemberHandlers(options MemberOptions) (*MemberHandlers, error) {
	if options.Store == nil || options.Wallets == nil || options.KeyPrefix == "" {
		return nil, errors.New("api: member handlers need a store, a wallet resolver and a key prefix")
	}
	if options.SecondsPerDollar < 0 {
		return nil, errors.New("api: the seconds of a dollar must not be negative")
	}
	now := options.Now
	if now == nil {
		now = time.Now
	}
	logger := options.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &MemberHandlers{
		store: options.Store, wallets: options.Wallets, prefix: options.KeyPrefix, logger: logger,
		now: now, secondsPerDollar: options.SecondsPerDollar,
	}, nil
}

// RegisterMembers adds the routes of the members extension and the admin
// account routes to mux. Who reaches the admin routes is the access step's to
// decide (authz.InstallAdmin).
func RegisterMembers(mux authz.Mux, h *MemberHandlers) {
	mux.HandleFunc("POST "+PathExtOrgs, h.createOrg)
	mux.HandleFunc("DELETE "+PathExtOrg, h.deleteOrg)
	mux.HandleFunc("POST "+PathExtOrgTransfer, h.transferOrg)
	mux.HandleFunc("GET "+PathExtOrgMembers, h.listMembers)
	mux.HandleFunc("GET "+PathExtOrgUsage, h.orgUsage)
	mux.HandleFunc("PATCH "+PathExtOrgMember, h.updateMember)
	mux.HandleFunc("DELETE "+PathExtOrgMember, h.removeMember)
	mux.HandleFunc("POST "+PathExtOrgInvites, h.createInvite)
	mux.HandleFunc("GET "+PathExtOrgInvites, h.listInvites)
	mux.HandleFunc("DELETE "+PathExtOrgInvite, h.revokeInvite)
	mux.HandleFunc("POST "+PathExtInviteAccept, h.acceptInvite)
	mux.HandleFunc("POST "+PathExtOrgReassign, h.reassign)
	mux.HandleFunc("GET "+PathExtOrgSnapshots, h.listFormerSnapshots)
	mux.HandleFunc("DELETE "+PathExtOrgSnapshot, h.deleteFormerSnapshot)
	mux.HandleFunc("POST "+PathAdminAccounts, h.createAccount)
	mux.HandleFunc("GET "+PathAdminAccounts, h.listAccounts)
	mux.HandleFunc("POST "+PathAdminAccountSuspend, h.suspend)
	mux.HandleFunc("POST "+PathAdminAccountUnsuspend, h.unsuspend)
}

// MemberOrg is an org a person just joined or made.
type MemberOrg struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	Role string `json:"role"`
}

// OrgMemberInfo is one member of an org.
type OrgMemberInfo struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	Role string `json:"role"`
	// MaxActiveSandboxes is the member's cap; null is none.
	MaxActiveSandboxes *int      `json:"maxActiveSandboxes"`
	JoinedAt           time.Time `json:"joinedAt"`
}

// OrgInviteInfo is one invite nobody has used. It never holds the code.
type OrgInviteInfo struct {
	ID        string    `json:"id"`
	Role      string    `json:"role"`
	CreatedBy string    `json:"createdBy"`
	CreatedAt time.Time `json:"createdAt"`
	ExpiresAt time.Time `json:"expiresAt"`
}

// FormerSnapshotInfo names a saved snapshot of someone who left the org: enough
// to decide to delete it, and nothing of what it holds.
type FormerSnapshotInfo struct {
	Name      string    `json:"name"`
	CreatedBy string    `json:"createdBy"`
	Status    string    `json:"status"`
	SizeBytes *int64    `json:"sizeBytes"`
	CreatedAt time.Time `json:"createdAt"`
}

// MemberOrgResponse answers creating an org and accepting an invite.
type MemberOrgResponse struct {
	SuccessBase
	Org MemberOrg `json:"org"`
}

// OrgDeletedResponse answers deleting an org.
type OrgDeletedResponse struct {
	SuccessBase
	OrgID string `json:"orgId"`
}

// OrgTransferredResponse answers a transfer of ownership.
type OrgTransferredResponse struct {
	SuccessBase
	OrgID   string `json:"orgId"`
	OwnerID string `json:"ownerId"`
}

// OrgMembersResponse lists an org's members.
type OrgMembersResponse struct {
	SuccessBase
	Members []OrgMemberInfo `json:"members"`
}

// OrgMemberResponse answers a change of a member.
type OrgMemberResponse struct {
	SuccessBase
	Member OrgMemberInfo `json:"member"`
}

// OrgMemberRemovedResponse answers a removal or a leave.
type OrgMemberRemovedResponse struct {
	SuccessBase
	OrgID    string `json:"orgId"`
	MemberID string `json:"memberId"`
}

// OrgInviteCreatedResponse answers a new invite, with its code.
type OrgInviteCreatedResponse struct {
	SuccessBase
	Invite OrgInviteInfo `json:"invite"`
	// Code is shown once; only its SHA-256 is kept.
	Code string `json:"code"`
}

// OrgInvitesResponse lists the invites nobody has used.
type OrgInvitesResponse struct {
	SuccessBase
	Invites []OrgInviteInfo `json:"invites"`
}

// OrgInviteRevokedResponse answers a revoked invite.
type OrgInviteRevokedResponse struct {
	SuccessBase
	InviteID string `json:"inviteId"`
}

// SandboxReassignedResponse answers handing a sandbox to a member.
type SandboxReassignedResponse struct {
	SuccessBase
	SandboxID string `json:"sandboxId"`
	CreatedBy string `json:"createdBy"`
}

// OrgSnapshotsResponse lists the saved snapshots of former members.
type OrgSnapshotsResponse struct {
	SuccessBase
	Snapshots []FormerSnapshotInfo `json:"snapshots"`
}

// OrgSnapshotDeletedResponse answers deleting one of them.
type OrgSnapshotDeletedResponse struct {
	SuccessBase
	Name string `json:"name"`
}

type nameBody struct {
	Name string `json:"name"`
}

type memberRefBody struct {
	Member string `json:"member"`
}

type memberPatchBody struct {
	Role               Optional[string] `json:"role"`
	MaxActiveSandboxes Optional[int]    `json:"maxActiveSandboxes"`
}

type inviteBody struct {
	Role string `json:"role"`
}

type acceptBody struct {
	Code string `json:"code"`
}

// person is the person of a member route. An org key is refused, as the route
// table refuses it already.
func (h *MemberHandlers) person(r *http.Request) (uuid.UUID, *apierr.Error) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		return uuid.Nil(), apiErr
	}
	if identity, _ := auth.IdentityFrom(r.Context()); identity.OrgID != "" {
		return uuid.Nil(), authz.OrgForbiddenError()
	}
	return owner, nil
}

// writer is [MemberHandlers.person] of a route that changes who may use an org
// or what is in it. A key limited to some sandboxes is refused: it could
// otherwise let in an account that reaches them all. The usage route, which only
// reads, uses it too: its figures cover sandboxes such a key cannot reach.
func (h *MemberHandlers) writer(r *http.Request) (uuid.UUID, *apierr.Error) {
	person, apiErr := h.person(r)
	if apiErr != nil {
		return uuid.Nil(), apiErr
	}
	identity, _ := auth.IdentityFrom(r.Context())
	if apiErr := limitedKeyRefusal(identity); apiErr != nil {
		return uuid.Nil(), apiErr
	}
	return person, nil
}

// limitedKeyRefusal refuses a key limited to some sandboxes or environments on
// a route that changes an org or who is in it; nil passes every other identity.
func limitedKeyRefusal(identity auth.Identity) *apierr.Error {
	switch {
	case identity.SandboxIDs != nil:
		return accessKeyScopeForbidden("sandboxes")
	case identity.EnvironmentIDs != nil:
		return accessKeyScopeForbidden("environments")
	}
	return nil
}

// orgOf resolves the {org} of the path among person's orgs.
func (h *MemberHandlers) orgOf(r *http.Request, person uuid.UUID) (uuid.UUID, *apierr.Error) {
	wallet, apiErr := h.wallets.ResolveName(r.Context(), person, r.PathValue("org"))
	if apiErr != nil {
		return uuid.Nil(), apiErr
	}
	if wallet.Org == nil {
		return uuid.Nil(), notOrgMember() // the personal account is no org
	}
	return wallet.ID, nil
}

// orgToLeave is [MemberHandlers.orgOf] for a removal: a suspended org resolves
// too, since a member may leave it. The store refuses every other removal there.
func (h *MemberHandlers) orgToLeave(r *http.Request, person uuid.UUID) (uuid.UUID, *apierr.Error) {
	m, apiErr := h.wallets.lookup(r.Context(), person, strings.TrimSpace(r.PathValue("org")))
	if apiErr != nil {
		return uuid.Nil(), apiErr
	}
	if m == nil {
		return uuid.Nil(), notOrgMember() // the personal account is no org
	}
	return m.ID, nil
}

// memberOf finds the member ref names, by account id first and then by name.
func (h *MemberHandlers) memberOf(ctx context.Context, person, org uuid.UUID, ref string) (uuid.UUID, error) {
	members, err := h.store.OrgMembers(ctx, person, org)
	if err != nil {
		return uuid.Nil(), err
	}
	if id, err := uuid.Parse(ref); err == nil {
		if slices.ContainsFunc(members, func(m db.Member) bool { return m.ID == id }) {
			return id, nil
		}
	}
	for _, m := range members {
		if m.Name == ref {
			return m.ID, nil
		}
	}
	return uuid.Nil(), db.ErrNotFound
}

// request is what every org route starts with: the person and their org. It
// answers the refusal itself and reports false.
func (h *MemberHandlers) request(w http.ResponseWriter, r *http.Request,
	who func(*http.Request) (uuid.UUID, *apierr.Error),
) (person, org uuid.UUID, ok bool) {
	person, apiErr := who(r)
	if apiErr == nil {
		org, apiErr = h.orgOf(r, person)
	}
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return uuid.Nil(), uuid.Nil(), false
	}
	return person, org, true
}

// fail names the answer of a store refusal; anything else is logged by kind and
// answered with the safe 500.
func (h *MemberHandlers) fail(w http.ResponseWriter, r *http.Request, op string, err error) {
	if r.Context().Err() != nil {
		return
	}
	if apiErr := quotaFailure(err); apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	conflict := func(code, message string) *apierr.Error { return apierr.New(http.StatusConflict, code, message) }
	var apiErr *apierr.Error
	switch {
	case errors.Is(err, db.ErrOrgSuspended):
		apiErr = orgSuspended()
	case errors.Is(err, db.ErrNotOrgMember):
		apiErr = notOrgMember()
	case errors.Is(err, db.ErrOrgRole):
		apiErr = apierr.New(http.StatusForbidden, apierr.CodeForbidden,
			"your role in the organization does not allow this")
	case errors.Is(err, db.ErrNotFound):
		apiErr = coreNotFound()
	case errors.Is(err, db.ErrOwnerCannotLeave):
		apiErr = conflict(apierr.CodeOwnerCannotLeave,
			"the owner cannot leave the organization or change their own role; transfer it first")
	case errors.Is(err, db.ErrInvalidMemberRole):
		apiErr = apierr.New(http.StatusBadRequest, apierr.CodeInvalidRole, `role must be "admin" or "member"`)
	case errors.Is(err, db.ErrTransferSelf):
		apiErr = apierr.New(http.StatusBadRequest, apierr.CodeInvalidRequest, "you already own this organization")
	case errors.Is(err, db.ErrOrgNotEmpty):
		apiErr = conflict(apierr.CodeOrgNotEmpty,
			"the organization still has sandboxes or saved snapshots; delete them first")
	case errors.Is(err, db.ErrInviteInvalid):
		apiErr = apierr.New(http.StatusNotFound, apierr.CodeInviteInvalid,
			"this invite code is not valid: it is unknown, expired, used or revoked")
	case errors.Is(err, db.ErrAlreadyMember):
		apiErr = conflict(apierr.CodeAlreadyMember, "you are already a member of this organization")
	case errors.Is(err, db.ErrCreatorIsMember):
		apiErr = conflict(apierr.CodeCreatorIsMember,
			"the sandbox's creator is still a member; only the sandbox of someone who left can be handed over")
	case errors.Is(err, db.ErrSandboxHoldsLogins):
		apiErr = conflict(apierr.CodeSandboxHoldsLogins,
			"the sandbox holds its creator's logins and cannot be handed to someone else")
	case errors.Is(err, db.ErrSandboxHoldsMemory):
		apiErr = conflict(apierr.CodeSandboxHoldsMemory,
			"the sandbox has a memory snapshot and cannot be handed to someone else; erase it first")
	case errors.Is(err, db.ErrInvalidOrgName):
		apiErr = coreInvalidName("name must be 1 to 80 characters, and not \"personal\" or an organization id")
	case errors.Is(err, db.ErrInstallAdminSuspend):
		apiErr = conflict(apierr.CodeConflict, "an install admin cannot be suspended")
	case errors.Is(err, db.ErrSnapshotSaveInProgress):
		apiErr = conflict(apierr.CodeSaveInProgress, "a save under this name is still running")
	default:
		h.logger.ErrorContext(r.Context(), "api: members failed", "op", op, "error", coreErrorName(err))
		apiErr = coreInternal()
	}
	apierr.WriteError(w, r, apiErr)
}

func memberInfo(m db.Member) OrgMemberInfo {
	return OrgMemberInfo{
		ID: m.ID.String(), Name: m.Name, Role: string(m.Role),
		MaxActiveSandboxes: m.MaxActiveSandboxes, JoinedAt: m.JoinedAt.UTC(),
	}
}

func inviteInfo(i db.Invite) OrgInviteInfo {
	return OrgInviteInfo{
		ID: i.ID.String(), Role: string(i.Role), CreatedBy: i.CreatedBy.String(),
		CreatedAt: i.CreatedAt.UTC(), ExpiresAt: i.ExpiresAt.UTC(),
	}
}

// createOrg serves POST /api/bbraft/orgs: the caller owns the new org.
func (h *MemberHandlers) createOrg(w http.ResponseWriter, r *http.Request) {
	person, apiErr := h.writer(r)
	var body nameBody
	if apiErr == nil {
		apiErr = agentReadBody(r, &body, false)
	}
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	org, err := h.store.CreateOrg(r.Context(), person, body.Name)
	if err != nil {
		h.fail(w, r, "create org", err)
		return
	}
	apierr.Write(w, http.StatusCreated, TypeOrgCreated, MemberOrgResponse{
		SuccessBase: success(TypeOrgCreated),
		Org:         MemberOrg{ID: db.OrgWireID(org.ID), Name: org.Name, Role: string(db.OrgOwner)},
	})
}

// deleteOrg serves DELETE /api/bbraft/orgs/{org}.
func (h *MemberHandlers) deleteOrg(w http.ResponseWriter, r *http.Request) {
	person, org, ok := h.request(w, r, h.writer)
	if !ok {
		return
	}
	if err := h.store.DeleteOrg(r.Context(), person, org); err != nil {
		h.fail(w, r, "delete org", err)
		return
	}
	apierr.Write(w, http.StatusOK, TypeOrgDeleted, OrgDeletedResponse{
		SuccessBase: success(TypeOrgDeleted), OrgID: db.OrgWireID(org),
	})
}

// transferOrg serves POST /api/bbraft/orgs/{org}/transfer.
func (h *MemberHandlers) transferOrg(w http.ResponseWriter, r *http.Request) {
	person, org, ok := h.request(w, r, h.writer)
	if !ok {
		return
	}
	var body memberRefBody
	if apiErr := agentReadBody(r, &body, false); apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	target, err := h.memberOf(r.Context(), person, org, body.Member)
	if err == nil {
		err = h.store.TransferOrg(r.Context(), person, org, target)
	}
	if err != nil {
		h.fail(w, r, "transfer org", err)
		return
	}
	apierr.Write(w, http.StatusOK, TypeOrgTransferred, OrgTransferredResponse{
		SuccessBase: success(TypeOrgTransferred), OrgID: db.OrgWireID(org), OwnerID: target.String(),
	})
}

// listMembers serves GET /api/bbraft/orgs/{org}/members.
func (h *MemberHandlers) listMembers(w http.ResponseWriter, r *http.Request) {
	person, org, ok := h.request(w, r, h.person)
	if !ok {
		return
	}
	members, err := h.store.OrgMembers(r.Context(), person, org)
	if err != nil {
		h.fail(w, r, "list members", err)
		return
	}
	response := OrgMembersResponse{SuccessBase: success(TypeOrgMembers), Members: []OrgMemberInfo{}}
	for _, m := range members {
		response.Members = append(response.Members, memberInfo(m))
	}
	apierr.Write(w, http.StatusOK, TypeOrgMembers, response)
}

// memberPatch checks the body of a member change.
func memberPatch(body memberPatchBody) (db.MemberPatch, *apierr.Error) {
	var patch db.MemberPatch
	if !body.Role.Present && !body.MaxActiveSandboxes.Present {
		return patch, coreInvalidJSON("at least one of role and maxActiveSandboxes is required")
	}
	if body.Role.Present {
		if body.Role.Value == nil {
			return patch, coreInvalidJSON("role must not be null")
		}
		patch.Role = new(db.OrgRole(*body.Role.Value))
	}
	if limit := body.MaxActiveSandboxes.Value; limit != nil && (*limit < 0 || *limit > math.MaxInt32) {
		return patch, coreInvalidJSON("maxActiveSandboxes must be null or 0 or more")
	}
	patch.SetMaxActiveSandboxes = body.MaxActiveSandboxes.Present
	patch.MaxActiveSandboxes = body.MaxActiveSandboxes.Value
	return patch, nil
}

// updateMember serves PATCH /api/bbraft/orgs/{org}/members/{member}.
func (h *MemberHandlers) updateMember(w http.ResponseWriter, r *http.Request) {
	person, org, ok := h.request(w, r, h.writer)
	if !ok {
		return
	}
	var body memberPatchBody
	apiErr := agentReadBody(r, &body, false)
	var patch db.MemberPatch
	if apiErr == nil {
		patch, apiErr = memberPatch(body)
	}
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	target, err := h.memberOf(r.Context(), person, org, r.PathValue("member"))
	var member db.Member
	if err == nil {
		member, err = h.store.UpdateMember(r.Context(), person, org, target, patch)
	}
	if err != nil {
		h.fail(w, r, "update member", err)
		return
	}
	apierr.Write(w, http.StatusOK, TypeOrgMemberUpdated, OrgMemberResponse{
		SuccessBase: success(TypeOrgMemberUpdated), Member: memberInfo(member),
	})
}

// removeMember serves DELETE /api/bbraft/orgs/{org}/members/{member}: a removal,
// or the caller leaving.
func (h *MemberHandlers) removeMember(w http.ResponseWriter, r *http.Request) {
	person, apiErr := h.writer(r)
	var org uuid.UUID
	if apiErr == nil {
		org, apiErr = h.orgToLeave(r, person)
	}
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	target, err := h.memberOf(r.Context(), person, org, r.PathValue("member"))
	if err == nil {
		err = h.store.RemoveMember(r.Context(), person, org, target)
	}
	if err != nil {
		h.fail(w, r, "remove member", err)
		return
	}
	apierr.Write(w, http.StatusOK, TypeOrgMemberRemoved, OrgMemberRemovedResponse{
		SuccessBase: success(TypeOrgMemberRemoved), OrgID: db.OrgWireID(org), MemberID: target.String(),
	})
}

// createInvite serves POST /api/bbraft/orgs/{org}/invites. The answer is the
// only place the code appears.
func (h *MemberHandlers) createInvite(w http.ResponseWriter, r *http.Request) {
	person, org, ok := h.request(w, r, h.writer)
	if !ok {
		return
	}
	var body inviteBody
	if apiErr := agentReadBody(r, &body, false); apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	invite, code, err := h.store.CreateInvite(r.Context(), person, org, db.OrgRole(body.Role))
	if err != nil {
		h.fail(w, r, "create invite", err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	apierr.Write(w, http.StatusCreated, TypeOrgInviteCreated, OrgInviteCreatedResponse{
		SuccessBase: success(TypeOrgInviteCreated), Invite: inviteInfo(invite), Code: code,
	})
}

// listInvites serves GET /api/bbraft/orgs/{org}/invites.
func (h *MemberHandlers) listInvites(w http.ResponseWriter, r *http.Request) {
	person, org, ok := h.request(w, r, h.person)
	if !ok {
		return
	}
	invites, err := h.store.Invites(r.Context(), person, org)
	if err != nil {
		h.fail(w, r, "list invites", err)
		return
	}
	response := OrgInvitesResponse{SuccessBase: success(TypeOrgInvites), Invites: []OrgInviteInfo{}}
	for _, i := range invites {
		response.Invites = append(response.Invites, inviteInfo(i))
	}
	apierr.Write(w, http.StatusOK, TypeOrgInvites, response)
}

// revokeInvite serves DELETE /api/bbraft/orgs/{org}/invites/{inviteId}.
func (h *MemberHandlers) revokeInvite(w http.ResponseWriter, r *http.Request) {
	person, org, ok := h.request(w, r, h.writer)
	if !ok {
		return
	}
	id, err := uuid.Parse(r.PathValue("inviteId"))
	if err != nil {
		apierr.WriteError(w, r, coreNotFound())
		return
	}
	if err := h.store.RevokeInvite(r.Context(), person, org, id); err != nil {
		h.fail(w, r, "revoke invite", err)
		return
	}
	apierr.Write(w, http.StatusOK, TypeOrgInviteRevoked, OrgInviteRevokedResponse{
		SuccessBase: success(TypeOrgInviteRevoked), InviteID: id.String(),
	})
}

// acceptInvite serves POST /api/bbraft/invites/accept.
func (h *MemberHandlers) acceptInvite(w http.ResponseWriter, r *http.Request) {
	person, apiErr := h.writer(r)
	var body acceptBody
	if apiErr == nil {
		apiErr = agentReadBody(r, &body, false)
	}
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	joined, err := h.store.AcceptInvite(r.Context(), person, body.Code)
	if err != nil {
		h.fail(w, r, "accept invite", err)
		return
	}
	apierr.Write(w, http.StatusOK, TypeOrgInviteAccepted, MemberOrgResponse{
		SuccessBase: success(TypeOrgInviteAccepted),
		Org:         MemberOrg{ID: db.OrgWireID(joined.ID), Name: joined.Name, Role: string(joined.Role)},
	})
}

// reassign serves POST /api/bbraft/orgs/{org}/sandboxes/{sandboxId}/reassign.
func (h *MemberHandlers) reassign(w http.ResponseWriter, r *http.Request) {
	person, org, ok := h.request(w, r, h.writer)
	if !ok {
		return
	}
	var body memberRefBody
	if apiErr := agentReadBody(r, &body, false); apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	sandboxID := r.PathValue(ParamSandboxID)
	target, err := h.memberOf(r.Context(), person, org, body.Member)
	if err == nil {
		err = h.store.ReassignSandbox(r.Context(), person, org, sandboxID, target)
	}
	if err != nil {
		h.fail(w, r, "reassign sandbox", err)
		return
	}
	apierr.Write(w, http.StatusOK, TypeSandboxReassigned, SandboxReassignedResponse{
		SuccessBase: success(TypeSandboxReassigned), SandboxID: sandboxID, CreatedBy: target.String(),
	})
}

// listFormerSnapshots serves GET /api/bbraft/orgs/{org}/saved-snapshots: the
// snapshots that only this route can name, because their saver left.
func (h *MemberHandlers) listFormerSnapshots(w http.ResponseWriter, r *http.Request) {
	person, org, ok := h.request(w, r, h.person)
	if !ok {
		return
	}
	snapshots, err := h.store.FormerMemberSnapshots(r.Context(), person, org)
	if err != nil {
		h.fail(w, r, "list former members' snapshots", err)
		return
	}
	response := OrgSnapshotsResponse{SuccessBase: success(TypeOrgSnapshots), Snapshots: []FormerSnapshotInfo{}}
	for _, s := range snapshots {
		info := FormerSnapshotInfo{
			Name: s.Name, CreatedBy: s.CreatedBy.String(), Status: string(s.Status),
			SizeBytes: s.SizeBytes, CreatedAt: s.CreatedAt.UTC(),
		}
		// A save that replaces a ready one is listed once, as the newer row.
		if n := len(response.Snapshots); n > 0 && response.Snapshots[n-1].Name == s.Name {
			response.Snapshots[n-1] = info
			continue
		}
		response.Snapshots = append(response.Snapshots, info)
	}
	apierr.Write(w, http.StatusOK, TypeOrgSnapshots, response)
}

// deleteFormerSnapshot serves DELETE /api/bbraft/orgs/{org}/saved-snapshots/{name}.
func (h *MemberHandlers) deleteFormerSnapshot(w http.ResponseWriter, r *http.Request) {
	person, org, ok := h.request(w, r, h.writer)
	if !ok {
		return
	}
	name := r.PathValue(ParamSnapshotName)
	// The store reads the caller's role and whether the saver left inside the
	// delete, so neither can change between the check and the delete.
	if _, err := h.store.DeleteFormerMemberSnapshot(r.Context(), person, org, name); err != nil {
		h.fail(w, r, "delete a former member's snapshot", err)
		return
	}
	apierr.Write(w, http.StatusOK, TypeOrgSnapshotDeleted, OrgSnapshotDeletedResponse{
		SuccessBase: success(TypeOrgSnapshotDeleted), Name: name,
	})
}
