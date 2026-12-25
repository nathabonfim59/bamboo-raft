package api

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strings"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// SandboxAccessStore is the persistence the route access step reads. The two
// unscoped lookups are used only to authorize; the handler still receives an
// effective owner and keeps its owner-scoped queries.
type SandboxAccessStore interface {
	SandboxForAccess(ctx context.Context, id string) (db.Sandbox, error)
	SandboxIDForSnapshotAccess(ctx context.Context, id uuid.UUID) (string, error)
	PersonOrg(ctx context.Context, person, org uuid.UUID) (db.OrgMembership, error)
	// EnvironmentOfVersion returns the environment a sandbox's pinned version
	// belongs to.
	EnvironmentOfVersion(ctx context.Context, version uuid.UUID) (uuid.UUID, error)
	DefaultEnvironment(ctx context.Context, owner uuid.UUID) (db.Environment, error)
	// Environment returns an environment that is not deleted, EnvironmentAny
	// also a deleted one, each with its access list.
	Environment(ctx context.Context, owner, id uuid.UUID) (db.Environment, error)
	EnvironmentAny(ctx context.Context, owner, id uuid.UUID) (db.Environment, error)
	EnvironmentByName(ctx context.Context, owner uuid.UUID, name string) (db.Environment, error)
	ListEnvironments(ctx context.Context, owner uuid.UUID) ([]db.Environment, error)
	SavedSnapshotByName(ctx context.Context, owner uuid.UUID, name string) (db.SavedSnapshot, error)
	DeletionOperation(ctx context.Context, owner uuid.UUID, id string) (db.DeletionOperation, error)
	// SandboxRetention returns the retention settings that apply to a sandbox.
	SandboxRetention(ctx context.Context, owner uuid.UUID, sandboxID string) (db.AccountRetention, error)
	Person(ctx context.Context, id uuid.UUID) (db.Person, error)
	// AccountSuspended reports whether an account, a person or an org, is
	// suspended.
	AccountSuspended(ctx context.Context, id uuid.UUID) (bool, error)
}

var _ SandboxAccessStore = (*db.Store)(nil)

// SandboxAccessOptions configures [NewSandboxAccess].
type SandboxAccessOptions struct {
	Store   SandboxAccessStore
	Wallets *WalletResolver
	Logger  *slog.Logger
}

// SandboxAccess is the api role's wallet, key-scope and sandbox authorization
// step. It is immutable after construction and safe for concurrent requests.
type SandboxAccess struct {
	store   SandboxAccessStore
	wallets *WalletResolver
	logger  *slog.Logger
}

// NewSandboxAccess returns the route wrapper's access step.
func NewSandboxAccess(options SandboxAccessOptions) (*SandboxAccess, error) {
	if options.Store == nil {
		return nil, errors.New("api: sandbox access needs a store")
	}
	logger := options.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &SandboxAccess{store: options.Store, wallets: options.Wallets, logger: logger}, nil
}

// Check rejects every sandbox-level route whose id source the step cannot
// resolve. The server runs it beside authz.Check before it starts serving.
func (a *SandboxAccess) Check(table authz.Table) error {
	var problems []string
	for pattern, rule := range table {
		if rule.Level != authz.SandboxView && rule.Level != authz.SandboxUse && rule.Level != authz.SandboxOwner {
			continue
		}
		switch rule.SandboxID {
		case authz.SandboxIDPath:
			if !strings.Contains(pattern, "{"+ParamSandboxID+"}") {
				problems = append(problems, fmt.Sprintf("sandbox route %q has no {%s} path member", pattern, ParamSandboxID))
			}
		case authz.SandboxIDSnapshot:
			if !strings.Contains(pattern, "{"+ParamSnapshotID+"}") {
				problems = append(problems, fmt.Sprintf("snapshot sandbox route %q has no {%s} path member", pattern, ParamSnapshotID))
			}
		case authz.SandboxIDBody:
			if !strings.HasPrefix(pattern, "POST ") {
				problems = append(problems, fmt.Sprintf("body sandbox route %q is not a POST", pattern))
			}
		default:
			problems = append(problems, fmt.Sprintf("sandbox route %q has unknown id source %q", pattern, rule.SandboxID))
		}
	}
	if len(problems) == 0 {
		return nil
	}
	slices.Sort(problems)
	return &authz.MismatchError{Problems: problems}
}

// Wrap applies sandbox levels, the install-admin level, environment key limits
// and the wallet of account-level sandbox/snapshot reads, and refuses the guest
// calls of a suspended wallet. Unrelated account and public routes pass through
// unchanged.
func (a *SandboxAccess) Wrap(pattern string, rule authz.Rule, next http.Handler) http.Handler {
	switch rule.Level {
	case authz.InstallAdmin:
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			a.serveInstallAdmin(w, r, next)
		})
	case authz.GuestOnly:
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// A request without an identity is the handler's to refuse.
			if wallet, apiErr := coreOwner(r); apiErr == nil && a.refusedSuspended(w, r, wallet) {
				return
			}
			next.ServeHTTP(w, r)
		})
	}
	if rule.Level == authz.SandboxView || rule.Level == authz.SandboxUse || rule.Level == authz.SandboxOwner {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			a.serveSandbox(w, r, pattern, rule, next)
		})
	}
	if rule.Action == authz.EnvironmentRead || rule.Action == authz.EnvironmentWrite {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			a.serveEnvironment(w, r, pattern, next)
		})
	}
	if accessWalletRoute(pattern) {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			a.serveWallet(w, r, pattern, next)
		})
	}
	return next
}

// requestPersonKey preserves the authenticated person after the identity's
// owner becomes a sandbox or request wallet. Existing handlers that read
// identity.Owner directly therefore get the same effective tenant as coreOwner.
type requestPersonKey struct{}

type requestWalletKey struct{}

// withEffectiveOwner returns r with owner as the tenant every handler reads
// (coreOwner and identity.Owner), the person kept beside it for corePerson, and
// the resolved wallet of an account-level route when there is one.
func withEffectiveOwner(r *http.Request, person, owner uuid.UUID, wallet *Wallet) *http.Request {
	ctx := context.WithValue(r.Context(), requestPersonKey{}, person)
	if wallet != nil {
		ctx = context.WithValue(ctx, requestWalletKey{}, *wallet)
	}
	identity, _ := auth.IdentityFrom(r.Context())
	identity.Owner = owner.String()
	return r.WithContext(auth.WithIdentity(ctx, identity))
}

// corePerson returns the authenticated person, not the effective wallet that
// coreOwner and identity.Owner carry after the route access step.
func corePerson(r *http.Request) (uuid.UUID, *apierr.Error) {
	if person, ok := r.Context().Value(requestPersonKey{}).(uuid.UUID); ok {
		return person, nil
	}
	return coreOwner(r)
}

func requestWallet(r *http.Request) (Wallet, bool) {
	wallet, ok := r.Context().Value(requestWalletKey{}).(Wallet)
	return wallet, ok
}

type requestTeammateKey struct{}

// readsPrivate reports whether the caller may read what was recorded while only
// the sandbox's creator could use it. The creator may, and the owner of a personal
// sandbox; nobody else, whatever their role in the organization.
func readsPrivate(ctx context.Context) bool {
	teammate, _ := ctx.Value(requestTeammateKey{}).(bool)
	return !teammate
}

type requestEnvironmentKey struct{}

// requestEnvironment is the id of the environment the access step resolved and
// checked for a request that starts a sandbox. The zero id is none: what the
// request says is then the admission's to resolve.
func requestEnvironment(r *http.Request) uuid.UUID {
	id, _ := r.Context().Value(requestEnvironmentKey{}).(uuid.UUID)
	return id
}

// withEnvironment returns r with the environment requestEnvironment reads.
func withEnvironment(r *http.Request, id uuid.UUID) *http.Request {
	if id == uuid.Nil() {
		return r
	}
	return r.WithContext(context.WithValue(r.Context(), requestEnvironmentKey{}, id))
}

// listScope is what an account-level list may show the caller: the sandboxes
// the key reaches and, for what only a sandbox's creator sees (snapshots, saved
// snapshots, prompts), those the person made in an org wallet. It is the list
// form of keyReaches; no handler reads a key's limits itself.
func listScope(r *http.Request, creatorOnly bool) (db.SandboxScope, *apierr.Error) {
	var scope db.SandboxScope
	if wallet, ok := requestWallet(r); ok && creatorOnly && wallet.Org != nil {
		scope.CreatedBy = wallet.Owner
	}
	identity, _ := auth.IdentityFrom(r.Context())
	if identity.SandboxIDs != nil {
		scope.SandboxIDs = identity.SandboxIDs
		return scope, nil
	}
	if identity.EnvironmentIDs != nil {
		scope.EnvironmentIDs = make([]uuid.UUID, len(identity.EnvironmentIDs))
		for i, raw := range identity.EnvironmentIDs {
			id, err := uuid.Parse(raw)
			if err != nil {
				return db.SandboxScope{}, coreInternal()
			}
			scope.EnvironmentIDs[i] = id
		}
	}
	return scope, nil
}

// listQuery parses the query of an account-level list. The access step has
// already resolved the wallet names, so the list's own parser never sees them.
func listQuery(r *http.Request) (url.Values, *apierr.Error) {
	values, apiErr := coreParseQuery(r)
	if apiErr != nil {
		return nil, apiErr
	}
	if _, resolved := requestWallet(r); resolved {
		values.Del("org")
		values.Del("teamId")
	}
	return values, nil
}

// keyEnvironments returns the environments of envs the caller's key reaches.
func keyEnvironments(r *http.Request, envs []db.Environment) []db.Environment {
	identity, _ := auth.IdentityFrom(r.Context())
	if identity.EnvironmentIDs == nil {
		return envs
	}
	out := make([]db.Environment, 0, len(envs))
	for _, e := range envs {
		if accessUUIDListContains(identity.EnvironmentIDs, e.ID.String()) {
			out = append(out, e)
		}
	}
	return out
}

// walletIdempotencyKey is the stored form of a create's or fork's idempotency
// key. Keys are stored per wallet; in an org's wallet the person is part of the
// key, so that two members who send the same one never get each other's sandbox.
func walletIdempotencyKey(owner, person uuid.UUID, key string) string {
	if key == "" || owner == person {
		return key
	}
	return "person:" + person.String() + ":" + key
}

func (a *SandboxAccess) serveSandbox(w http.ResponseWriter, r *http.Request, pattern string, rule authz.Rule, next http.Handler) {
	identity, ok := auth.IdentityFrom(r.Context())
	if !ok {
		apierr.WriteError(w, r, coreUnauthorized())
		return
	}
	person, err := uuid.Parse(identity.Owner)
	if err != nil || person == uuid.Nil() {
		apierr.WriteError(w, r, coreUnauthorized())
		return
	}
	sandboxID, force, resolvable, apiErr := a.sandboxRequest(r, rule)
	if apiErr != nil {
		if r.Context().Err() == nil {
			apierr.WriteError(w, r, apiErr)
		}
		return
	}
	if !resolvable {
		// A malformed body or one without sandboxId reaches its strict parser,
		// which cannot mutate anything without first accepting that id.
		next.ServeHTTP(w, r)
		return
	}
	row, err := a.store.SandboxForAccess(r.Context(), sandboxID)
	if err != nil {
		a.accessStoreFailure(w, r, "read sandbox", err)
		return
	}
	if row.ID != sandboxID {
		apierr.WriteError(w, r, coreNotFound())
		return
	}
	// Org binding conceals a personal or other-org sandbox even when the key's
	// person owns or created it. This branch must precede personal ownership.
	if identity.OrgID != "" && identity.OrgID != row.OwnerID.String() {
		apierr.WriteError(w, r, coreNotFound())
		return
	}
	if identity.KeyID == GuestCallKeyID {
		// The pump already authenticated the stamped id, node and allowlist. It
		// acts as the sandbox wallet, never as an org member or an API key.
		if identity.Owner != row.OwnerID.String() {
			apierr.WriteError(w, r, coreNotFound())
			return
		}
		if a.refusedSuspended(w, r, row.OwnerID) {
			return
		}
		next.ServeHTTP(w, r)
		return
	}

	level, membership, visible, err := a.personAccess(r, person, row)
	if err != nil {
		a.accessStoreFailure(w, r, "read org membership", err)
		return
	}
	// Nobody else could delete what a member who left had made: the org's owner
	// and admins can, and it opens nothing else of that sandbox.
	if rule.Action == authz.SandboxDelete && membership != nil && level != authz.SandboxOwner && membership.Role.Manages() {
		left, err := a.creatorLeft(r.Context(), row)
		if err != nil {
			a.accessStoreFailure(w, r, "read the creator's membership", err)
			return
		}
		if left {
			level = authz.SandboxOwner
		}
	}
	// A deleted sandbox exists only for its owner level: a repeated DELETE
	// answers the operation of the first, and every other handler answers its
	// own 404. Anyone else gets the 404 here, never a 403 that tells it existed.
	if !visible || row.DeletedAt != nil && level != authz.SandboxOwner {
		apierr.WriteError(w, r, coreNotFound())
		return
	}
	if membership != nil && membership.SuspendedAt != nil {
		apierr.WriteError(w, r, orgSuspended())
		return
	}
	// Generations and the agents' history are creator-only even when the
	// sandbox itself is shared.
	if row.CreatedBy != person && (rule.Action == authz.SnapshotRead || accessCreatorOnlyHistory(pattern)) {
		apierr.WriteError(w, r, coreNotFound())
		return
	}
	required := rule.Level
	// A stop that loses data is the creator's or the org owner's: a forced one,
	// any stop of a sandbox with snapshots off (its disk is erased), and any stop
	// under the creator's zero data retention (the sandbox is deleted).
	losesData := force || !row.SnapshotsEnabled
	if rule.Action == authz.SandboxStop && !losesData && level != authz.SandboxOwner {
		retention, err := a.store.SandboxRetention(r.Context(), row.OwnerID, row.ID)
		if err != nil {
			a.accessStoreFailure(w, r, "read the sandbox's data retention", err)
			return
		}
		losesData = retention.ZDR()
	}
	if rule.Action == authz.SandboxStop && losesData {
		if level != authz.SandboxOwner && (membership == nil || membership.Role != db.OrgOwner) {
			apierr.WriteError(w, r, accessOwnerOnly())
			return
		}
		required = authz.SandboxView
	}
	if rule.Action == authz.SandboxStop && row.MadePrivate && level != authz.SandboxOwner &&
		(membership == nil || !membership.Role.Manages()) {
		apierr.WriteError(w, r, accessSandboxPrivate(row))
		return
	}
	if rule.Action == authz.SandboxResume && accessWipedByResume(row) {
		required = authz.SandboxView
	}
	if !accessLevelAtLeast(level, required) {
		if required == authz.SandboxOwner {
			apierr.WriteError(w, r, accessOwnerOnly())
		} else {
			apierr.WriteError(w, r, accessSandboxPrivate(row))
		}
		return
	}
	// The person decision comes first; key scope can only narrow it.
	if apiErr := a.keyReaches(r.Context(), identity, row); apiErr != nil {
		a.refuse(w, r, apiErr)
		return
	}
	if rule.SandboxID == authz.SandboxIDBody {
		if apiErr := a.replacesReachable(r, identity, row.OwnerID); apiErr != nil {
			a.refuse(w, r, apiErr)
			return
		}
	}
	// An org environment's access list is read here, before the admission's
	// transaction, like the key's scope above: a change of the list that races
	// one request may let that one start through.
	var user *envUser
	if membership != nil {
		user = &envUser{person: person, role: membership.Role}
	}
	var environment uuid.UUID
	switch {
	case rule.Action == authz.SandboxResume || rule.Action == authz.SandboxFork:
		if environment, apiErr = a.chooseEnvironment(r, identity, row.OwnerID, user, &row); apiErr != nil {
			a.refuse(w, r, apiErr)
			return
		}
	case pattern == "POST "+PathSandboxRecover:
		if apiErr := a.pinnedEnvironment(r, row, user); apiErr != nil {
			a.refuse(w, r, apiErr)
			return
		}
	}
	r = withEnvironment(withEffectiveOwner(r, person, row.OwnerID, nil), environment)
	if sandboxLevel(person, row) != authz.SandboxOwner {
		ctx := context.WithValue(r.Context(), requestTeammateKey{}, true)
		r = r.WithContext(auth.WithAccessCheck(ctx, a.stillAllowed(person, row.ID, required)))
	}
	next.ServeHTTP(w, r)
}

// stillAllowed is the check that an open stream of a teammate repeats with its
// key's ([auth.WatchKey]): person must still have the level that let the request
// in. A sandbox that is made private, or that gets its creator's logins, ends the
// stream within 15 seconds.
func (a *SandboxAccess) stillAllowed(person uuid.UUID, sandboxID string, required authz.Level) func(context.Context) error {
	return func(ctx context.Context) error {
		row, err := a.store.SandboxForAccess(ctx, sandboxID)
		if err != nil {
			return err
		}
		if !accessLevelAtLeast(sandboxLevel(person, row), required) {
			return auth.ErrAccessEnded
		}
		return nil
	}
}

// refuse writes apiErr unless the request is already gone.
func (a *SandboxAccess) refuse(w http.ResponseWriter, r *http.Request, apiErr *apierr.Error) {
	if r.Context().Err() == nil {
		apierr.WriteError(w, r, apiErr)
	}
}

// keyReaches decides whether a key's limits let it act on a sandbox its person
// may act on. A sandbox list alone decides when the key has one; only without
// one do the key's environments limit it to the sandboxes pinned to them. A
// sandbox without an environment is in none.
func (a *SandboxAccess) keyReaches(ctx context.Context, identity auth.Identity, row db.Sandbox) *apierr.Error {
	if identity.SandboxIDs != nil {
		if !slices.Contains(identity.SandboxIDs, row.ID) {
			return accessKeyScopeForbidden("sandboxes")
		}
		return nil
	}
	if identity.EnvironmentIDs == nil {
		return nil
	}
	if row.EnvironmentVersionID == nil {
		return accessKeyScopeForbidden("environments")
	}
	environment, err := a.store.EnvironmentOfVersion(ctx, *row.EnvironmentVersionID)
	if err != nil {
		a.logFailure(ctx, "read a sandbox's environment", err)
		return coreInternal()
	}
	if !accessUUIDListContains(identity.EnvironmentIDs, environment.String()) {
		return accessKeyScopeForbidden("environments")
	}
	return nil
}

// keyLimited reports whether the key reaches only some sandboxes.
func keyLimited(identity auth.Identity) bool {
	return identity.SandboxIDs != nil || identity.EnvironmentIDs != nil
}

// savedSnapshotAccess applies the rule of a sandbox to what was saved from it:
// in an org wallet only the person who saved a snapshot sees it, and a limited
// key only the snapshots of its sandboxes. A name that does not exist is left to
// the handler, whose answer differs per route.
func (a *SandboxAccess) savedSnapshotAccess(ctx context.Context, identity auth.Identity, wallet Wallet, name string, hidden *apierr.Error) *apierr.Error {
	if wallet.Org == nil && !keyLimited(identity) {
		return nil
	}
	saved, err := a.store.SavedSnapshotByName(ctx, wallet.ID, name)
	if errors.Is(err, db.ErrNotFound) {
		return nil
	}
	if err != nil {
		a.logFailure(ctx, "read saved snapshot", err)
		return coreInternal()
	}
	if wallet.Org != nil && saved.CreatedBy != wallet.Owner {
		return hidden
	}
	return a.sourceReachable(ctx, identity, saved.SandboxID)
}

// sourceReachable is [SandboxAccess.keyReaches] of the sandbox something was
// made from, which may be deleted.
func (a *SandboxAccess) sourceReachable(ctx context.Context, identity auth.Identity, sandboxID string) *apierr.Error {
	if !keyLimited(identity) {
		return nil
	}
	source, err := a.store.SandboxForAccess(ctx, sandboxID)
	if errors.Is(err, db.ErrNotFound) {
		return coreNotFound()
	}
	if err != nil {
		a.logFailure(ctx, "read a snapshot's source", err)
		return coreInternal()
	}
	return a.keyReaches(ctx, identity, source)
}

// replacesReachable refuses a limited key that would replace a saved snapshot of
// a sandbox it does not reach. The name of another person is the save's to
// refuse, inside its transaction.
func (a *SandboxAccess) replacesReachable(r *http.Request, identity auth.Identity, owner uuid.UUID) *apierr.Error {
	if !keyLimited(identity) {
		return nil
	}
	var body struct {
		Name string `json:"name"`
	}
	if apiErr := readAccessMembers(r, &body); apiErr != nil || body.Name == "" {
		return apiErr
	}
	saved, err := a.store.SavedSnapshotByName(r.Context(), owner, body.Name)
	if errors.Is(err, db.ErrNotFound) {
		return nil
	}
	if err != nil {
		a.logFailure(r.Context(), "read saved snapshot", err)
		return coreInternal()
	}
	return a.sourceReachable(r.Context(), identity, saved.SandboxID)
}

// serveInstallAdmin lets through only an install admin's key that is limited to
// no sandbox or environment.
func (a *SandboxAccess) serveInstallAdmin(w http.ResponseWriter, r *http.Request, next http.Handler) {
	person, apiErr := corePerson(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	account, err := a.store.Person(r.Context(), person)
	if err != nil {
		a.accessStoreFailure(w, r, "read person", err)
		return
	}
	identity, _ := auth.IdentityFrom(r.Context())
	if !account.InstallAdmin || identity.OrgID != "" || identity.KeyID == GuestCallKeyID || keyLimited(identity) {
		a.refuse(w, r, apierr.New(http.StatusForbidden, apierr.CodeForbidden,
			"only an install admin's unrestricted key can use this"))
		return
	}
	next.ServeHTTP(w, r)
}

// refusedSuspended answers a guest call of a suspended wallet and reports that
// it did; so it does when the suspension cannot be read.
func (a *SandboxAccess) refusedSuspended(w http.ResponseWriter, r *http.Request, wallet uuid.UUID) bool {
	suspended, err := a.store.AccountSuspended(r.Context(), wallet)
	if err != nil {
		a.accessStoreFailure(w, r, "read suspension", err)
		return true
	}
	if suspended {
		a.refuse(w, r, apierr.New(http.StatusForbidden, apierr.CodeOrgSuspended, "the account is suspended"))
	}
	return suspended
}

// creatorLeft reports that row's creator is no longer a member of the org whose
// wallet it is in.
func (a *SandboxAccess) creatorLeft(ctx context.Context, row db.Sandbox) (bool, error) {
	_, err := a.store.PersonOrg(ctx, row.CreatedBy, row.OwnerID)
	if errors.Is(err, db.ErrNotFound) {
		return true, nil
	}
	return false, err
}

// deletionAccess applies the rule of a sandbox to the deletion of it or of one
// of its snapshots: only the creator deletes, so only the creator follows it,
// and the org's owner and admins once the creator has left.
func (a *SandboxAccess) deletionAccess(ctx context.Context, identity auth.Identity, wallet Wallet, operationID string) *apierr.Error {
	if wallet.Org == nil && !keyLimited(identity) {
		return nil
	}
	fail := func(operation string, err error) *apierr.Error {
		if errors.Is(err, db.ErrNotFound) {
			return coreNotFound()
		}
		a.logFailure(ctx, operation, err)
		return coreInternal()
	}
	op, err := a.store.DeletionOperation(ctx, wallet.ID, operationID)
	if err != nil {
		return fail("read deletion operation", err)
	}
	sandboxID := op.TargetID
	if op.Kind == db.DeletionSnapshot {
		snapshot, err := uuid.Parse(op.TargetID)
		if err != nil {
			return coreNotFound()
		}
		if sandboxID, err = a.store.SandboxIDForSnapshotAccess(ctx, snapshot); err != nil {
			return fail("read a deleted snapshot's sandbox", err)
		}
	}
	row, err := a.store.SandboxForAccess(ctx, sandboxID)
	if err != nil {
		return fail("read a deleted sandbox", err)
	}
	if row.OwnerID != wallet.ID {
		return coreNotFound()
	}
	if wallet.Org != nil && row.CreatedBy != wallet.Owner {
		if !wallet.Org.Role.Manages() {
			return coreNotFound()
		}
		left, err := a.creatorLeft(ctx, row)
		if err != nil {
			return fail("read the creator's membership", err)
		}
		if !left {
			return coreNotFound()
		}
	}
	return a.keyReaches(ctx, identity, row)
}

// chooseEnvironment applies, to the environment a create, resume or fork asks
// for, the access list of an org's environment (user; nil in a personal wallet)
// and then the key's environments. sandbox is the one a resume or fork starts
// from, nil for a create. It returns the environment it checked, so that the
// admission uses that one whatever is renamed or made in between: the named one
// ([SandboxAccess.namedEnvironment]), and for a create that names none the org's
// default or the one picked for a key that does not cover the default. The zero
// id is none. An unknown name and a malformed body are the handler's to refuse.
func (a *SandboxAccess) chooseEnvironment(r *http.Request, identity auth.Identity, owner uuid.UUID, user *envUser, sandbox *db.Sandbox) (uuid.UUID, *apierr.Error) {
	none := uuid.Nil()
	scoped := identity.EnvironmentIDs != nil
	if !scoped && user == nil {
		return none, nil
	}
	var body struct {
		Environment *string `json:"environment"`
		NoEnv       *bool   `json:"noEnv"`
	}
	if apiErr := readAccessMembers(r, &body); apiErr != nil {
		return none, apiErr
	}
	noEnv := body.NoEnv != nil && *body.NoEnv
	if noEnv && scoped {
		return none, accessKeyScopeForbidden("environments")
	}
	ctx := r.Context()
	// A named environment is checked with noEnv too: the start resolves the name.
	if body.Environment != nil {
		named, personal, err := a.namedEnvironment(ctx, identity, owner, user, sandbox, *body.Environment)
		if errors.Is(err, db.ErrNotFound) {
			return none, nil
		}
		if err != nil {
			a.logFailure(ctx, "read environment", err)
			return none, coreInternal()
		}
		if !personal && !user.allows(named) {
			return none, accessEnvironmentForbidden()
		}
		if scoped && !accessUUIDListContains(identity.EnvironmentIDs, named.ID.String()) {
			return none, accessKeyScopeForbidden("environments")
		}
		return named.ID, nil
	}
	if noEnv {
		return none, nil // nothing of an environment reaches the sandbox
	}
	if sandbox != nil {
		// It keeps the environment it has, which the key's scope has judged.
		return none, a.pinnedEnvironment(r, *sandbox, user)
	}
	if !scoped {
		environment, err := a.store.DefaultEnvironment(ctx, owner)
		if errors.Is(err, db.ErrNotFound) {
			return none, nil
		}
		if err != nil {
			a.logFailure(ctx, "read default environment", err)
			return none, coreInternal()
		}
		if !user.allows(environment) {
			return none, accessEnvironmentForbidden()
		}
		return environment.ID, nil
	}
	envs, err := a.store.ListEnvironments(ctx, owner)
	if err != nil {
		a.logFailure(ctx, "list environments", err)
		return none, coreInternal()
	}
	reached := keyEnvironments(r, envs)
	var usable []db.Environment
	for _, e := range reached {
		if !user.allows(e) {
			continue
		}
		if e.IsDefault {
			return e.ID, nil
		}
		usable = append(usable, e)
	}
	switch len(usable) {
	case 0:
		if len(reached) > 0 {
			return none, accessEnvironmentForbidden()
		}
		return none, accessKeyScopeForbidden("environments")
	case 1:
		return usable[0].ID, nil
	}
	names := make([]string, len(usable))
	for i, e := range usable {
		names[i] = e.Name
	}
	return none, apierr.New(http.StatusBadRequest, apierr.CodeEnvironmentRequired,
		"this API key is limited to several environments; name one in environment").
		WithDetail("environments", names)
}

// namedEnvironment finds the environment name means in the wallet owner. In an
// org's wallet (user is set) it is the sandbox creator's own environment, which
// has no access list, else the org's; personal says which. Only the creator
// reaches their own ones, and never with an org key: a teammate who resumes the
// sandbox, and an org key, get the org's or none.
func (a *SandboxAccess) namedEnvironment(ctx context.Context, identity auth.Identity, owner uuid.UUID, user *envUser, sandbox *db.Sandbox, name string) (environment db.Environment, personal bool, err error) {
	if user != nil && identity.OrgID == "" && (sandbox == nil || sandbox.CreatedBy == user.person) {
		environment, err = a.store.EnvironmentByName(ctx, user.person, name)
		if !errors.Is(err, db.ErrNotFound) {
			return environment, true, err
		}
	}
	environment, err = a.store.EnvironmentByName(ctx, owner, name)
	return environment, false, err
}

// readAccessMembers reads the members of dst from the request's body and puts
// the body back. A body that does not parse is no error here: the strict parser
// of the handler refuses it before it changes anything.
func readAccessMembers(r *http.Request, dst any) *apierr.Error {
	raw, apiErr := readAccessBody(r)
	if apiErr != nil || len(raw) == 0 {
		return apiErr
	}
	// What a failed decode did fill in is still checked: that only refuses more.
	_ = json.Unmarshal(raw, dst)
	return nil
}

func (a *SandboxAccess) personAccess(r *http.Request, person uuid.UUID, row db.Sandbox) (authz.Level, *db.OrgMembership, bool, error) {
	if row.OwnerID == person {
		return authz.SandboxOwner, nil, true, nil
	}
	membership, err := a.store.PersonOrg(r.Context(), person, row.OwnerID)
	if errors.Is(err, db.ErrNotFound) {
		return "", nil, false, nil
	}
	if err != nil {
		return "", nil, false, err
	}
	m := new(db.OrgMembership)
	*m = membership
	return sandboxLevel(person, row), m, true, nil
}

func accessLevelAtLeast(have, want authz.Level) bool {
	rank := func(level authz.Level) int {
		switch level {
		case authz.SandboxOwner:
			return 3
		case authz.SandboxUse:
			return 2
		case authz.SandboxView:
			return 1
		default:
			return 0
		}
	}
	return rank(have) >= rank(want)
}

// accessWipedByResume reports whether a stopped sandbox is shared and only waits
// for the start that wipes its creator's logins. A teammate may make that start
// and nothing else: until it has wiped them, the sandbox stays theirs to view.
func accessWipedByResume(row db.Sandbox) bool {
	return row.Visibility == db.VisibilityShared && row.WipePending && row.State == db.StateArchived
}

// accessCreatorOnlyHistory reports the routes that show what was asked of a
// sandbox's agents: the conversations hold the text of prompts, and nothing says
// yet which of it is from a time when the sandbox was private. The command
// history does say it, and its readers leave that out for everyone but the
// creator (readsPrivate). The setup shows what the creator's own scripts printed.
func accessCreatorOnlyHistory(pattern string) bool {
	_, path, _ := strings.Cut(pattern, " ")
	return path == PathSandboxEvents || path == PathSandboxEventsStream || path == PathSandboxConversations ||
		path == PathSandboxSetup
}

// sandboxRequest resolves the id and, for stops, the force escalation. The
// original body is restored byte for byte before the strict handler reads it.
func (a *SandboxAccess) sandboxRequest(r *http.Request, rule authz.Rule) (id string, force, resolvable bool, apiErr *apierr.Error) {
	var raw []byte
	needBody := rule.SandboxID == authz.SandboxIDBody || rule.Action == authz.SandboxStop
	if needBody {
		raw, apiErr = readAccessBody(r)
		if apiErr != nil {
			return "", false, false, apiErr
		}
	}
	switch rule.SandboxID {
	case authz.SandboxIDPath:
		id = r.PathValue(ParamSandboxID)
	case authz.SandboxIDSnapshot:
		snapshotID, err := uuid.Parse(r.PathValue(ParamSnapshotID))
		if err != nil || snapshotID == uuid.Nil() {
			return "", false, false, coreNotFound()
		}
		id, err = a.store.SandboxIDForSnapshotAccess(r.Context(), snapshotID)
		if errors.Is(err, db.ErrNotFound) {
			return "", false, false, coreNotFound()
		}
		if err != nil {
			a.logFailure(r.Context(), "read snapshot's sandbox", err)
			return "", false, false, coreInternal()
		}
	case authz.SandboxIDBody:
		var body struct {
			SandboxID string `json:"sandboxId"`
		}
		if err := json.Unmarshal(raw, &body); err != nil || body.SandboxID == "" {
			return "", false, false, nil
		}
		id = body.SandboxID
	default:
		return "", false, false, coreNotFound()
	}
	if id == "" {
		return "", false, false, coreNotFound()
	}
	if rule.Action == authz.SandboxStop && len(raw) > 0 {
		var body struct {
			Force *bool `json:"force"`
		}
		if err := json.Unmarshal(raw, &body); err == nil && body.Force != nil {
			force = *body.Force
		}
	}
	return id, force, true, nil
}

func readAccessBody(r *http.Request) ([]byte, *apierr.Error) {
	if r.Body == nil {
		return nil, nil
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, MaxJSONBodyBytes+1))
	if err != nil {
		return nil, coreInvalidJSON("request body could not be read")
	}
	if len(raw) > MaxJSONBodyBytes {
		return nil, coreInvalidJSON("request body is too large")
	}
	r.Body = io.NopCloser(bytes.NewReader(raw))
	r.ContentLength = int64(len(raw))
	return raw, nil
}

func (a *SandboxAccess) accessStoreFailure(w http.ResponseWriter, r *http.Request, operation string, err error) {
	if r.Context().Err() != nil {
		return
	}
	if errors.Is(err, db.ErrNotFound) {
		apierr.WriteError(w, r, coreNotFound())
		return
	}
	a.logFailure(r.Context(), operation, err)
	apierr.WriteError(w, r, coreInternal())
}

// logFailure logs a store failure by its kind only: never an id, a query or
// key material. A request that is already gone is not a failure.
func (a *SandboxAccess) logFailure(ctx context.Context, operation string, err error) {
	if ctx.Err() == nil {
		a.logger.ErrorContext(ctx, "api: sandbox access failed", "op", operation, "error", coreErrorName(err))
	}
}

func accessOwnerOnly() *apierr.Error {
	return apierr.New(http.StatusForbidden, apierr.CodeOwnerOnly, "only the sandbox creator may perform this action")
}

func accessSandboxPrivate(row db.Sandbox) *apierr.Error {
	out := apierr.New(http.StatusForbidden, apierr.CodeSandboxPrivate, "the sandbox is private to its creator").
		WithDetail("createdBy", row.CreatedBy.String()).
		WithDetail("holdsCreatorLogins", row.HoldsCreatorLogins)
	if row.MadePrivate {
		out = out.WithDetail("madePrivate", true)
	}
	return out
}

func accessKeyScopeForbidden(dimension string) *apierr.Error {
	return apierr.New(http.StatusForbidden, apierr.CodeAPIKeySandboxForbidden,
		"this API key may not use this resource").WithDetail("scope", dimension)
}

// serveEnvironment serves the environment routes. Those that name the default
// environment (/secrets and the repository selection) are personal. The others
// act on the wallet the org query parameter or an org key names.
func (a *SandboxAccess) serveEnvironment(w http.ResponseWriter, r *http.Request, pattern string, next http.Handler) {
	identity, ok := auth.IdentityFrom(r.Context())
	if !ok {
		next.ServeHTTP(w, r)
		return
	}
	if !accessDefaultEnvironmentRoute(pattern) {
		wallet, apiErr := a.environmentWallet(r, identity)
		if apiErr != nil {
			a.refuse(w, r, apiErr)
			return
		}
		if wallet.Org != nil {
			if apiErr := a.orgEnvironmentRoute(r, pattern, identity, wallet); apiErr != nil {
				a.refuse(w, r, apiErr)
				return
			}
			next.ServeHTTP(w, withEffectiveOwner(r, wallet.Owner, wallet.ID, &wallet))
			return
		}
	}
	if identity.EnvironmentIDs == nil {
		next.ServeHTTP(w, r)
		return
	}
	switch pattern {
	case "GET " + PathEnvironments:
		// The list shows what keyEnvironments keeps.
		next.ServeHTTP(w, r)
		return
	case "POST " + PathEnvironments:
		apierr.WriteError(w, r, accessKeyScopeForbidden("environments"))
		return
	}
	id := r.PathValue(ParamEnvironmentID)
	if accessDefaultEnvironmentRoute(pattern) {
		owner, apiErr := coreOwner(r)
		if apiErr != nil {
			apierr.WriteError(w, r, apiErr)
			return
		}
		environment, err := a.store.DefaultEnvironment(r.Context(), owner)
		if err != nil {
			a.accessStoreFailure(w, r, "read default environment", err)
			return
		}
		id = environment.ID.String()
	}
	if id == "" || !accessUUIDListContains(identity.EnvironmentIDs, id) {
		apierr.WriteError(w, r, accessKeyScopeForbidden("environments"))
		return
	}
	next.ServeHTTP(w, r)
}

// environmentWallet is the wallet of an environment route (see
// [WalletResolver.ResolveQueryOrg]). The zero Wallet, a personal one, is what a
// request without an org name and without an org key gets when there is no
// resolver.
func (a *SandboxAccess) environmentWallet(r *http.Request, identity auth.Identity) (Wallet, *apierr.Error) {
	values, apiErr := coreParseQuery(r)
	if apiErr != nil {
		return Wallet{}, apiErr
	}
	org := accessQueryValue(values, "org")
	if a.wallets == nil {
		if identity.OrgID != "" || org != nil {
			a.logger.ErrorContext(r.Context(), "api: environment route has no resolver")
			return Wallet{}, coreInternal()
		}
		return Wallet{}, nil
	}
	return a.wallets.ResolveQueryOrg(r, org)
}

// accessDefaultEnvironmentRoute reports the environment routes that name none
// and read or change the default environment: its secrets, and the repositories
// selected in it.
func accessDefaultEnvironmentRoute(pattern string) bool {
	switch pattern {
	case "GET " + PathSecrets, "POST " + PathSecrets, "GET " + PathReposListing, "POST " + PathSelectRepo:
		return true
	default:
		return false
	}
}

func accessUUIDListContains(ids []string, id string) bool {
	parsed, err := uuid.Parse(id)
	if err != nil || parsed == uuid.Nil() {
		return false
	}
	for _, candidate := range ids {
		if other, err := uuid.Parse(candidate); err == nil && other == parsed {
			return true
		}
	}
	return false
}

func accessWalletRoute(pattern string) bool {
	switch pattern {
	case "GET " + PathSandboxes, "POST " + PathSandboxes,
		"GET " + PathAgentsActivity, "GET " + PathSnapshots,
		"GET " + PathSavedSnapshots, "GET " + PathSavedSnapshot, "DELETE " + PathSavedSnapshot,
		"GET " + PathSavedSnapshotShares, "POST " + PathSavedSnapshotShares, "DELETE " + PathSavedSnapshotShare,
		"GET " + PathNamedSnapshots, "GET " + PathNamedSnapshot, "DELETE " + PathNamedSnapshot,
		"GET " + PathDeletionOperation, "GET " + PathDeletionSteps:
		return true
	default:
		return false
	}
}

func (a *SandboxAccess) serveWallet(w http.ResponseWriter, r *http.Request, pattern string, next http.Handler) {
	identity, ok := auth.IdentityFrom(r.Context())
	if !ok {
		apierr.WriteError(w, r, coreUnauthorized())
		return
	}
	person, err := uuid.Parse(identity.Owner)
	if err != nil || person == uuid.Nil() {
		apierr.WriteError(w, r, coreUnauthorized())
		return
	}
	names, apiErr := accessWalletNames(r, pattern)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	wallet := Wallet{Owner: person, ID: person, Source: WalletPersonal}
	if a.wallets != nil {
		if wallet, apiErr = a.wallets.Resolve(r, names); apiErr != nil {
			a.refuse(w, r, apiErr)
			return
		}
	} else if identity.OrgID != "" || names.BodyOrg != nil || names.BodyTeamID != nil || names.QueryOrg != nil || names.QueryTeamID != nil {
		a.logger.ErrorContext(r.Context(), "api: wallet route has no resolver")
		apierr.WriteError(w, r, coreInternal())
		return
	}
	environment, apiErr := a.walletRowAccess(r, pattern, identity, wallet)
	if apiErr != nil {
		a.refuse(w, r, apiErr)
		return
	}
	next.ServeHTTP(w, withEnvironment(withEffectiveOwner(r, person, wallet.ID, &wallet), environment))
}

// walletRowAccess checks the one row an account-level route names, if it names
// one: a saved snapshot, a deletion operation, or the source and environment of
// a create, whose picked environment it returns. The lists narrow their rows
// with listScope instead.
func (a *SandboxAccess) walletRowAccess(r *http.Request, pattern string, identity auth.Identity, wallet Wallet) (environment uuid.UUID, apiErr *apierr.Error) {
	ctx := r.Context()
	none := uuid.Nil()
	switch pattern {
	case "GET " + PathSavedSnapshot, "DELETE " + PathSavedSnapshot,
		"GET " + PathSavedSnapshotShares, "POST " + PathSavedSnapshotShares, "DELETE " + PathSavedSnapshotShare,
		"GET " + PathNamedSnapshot, "DELETE " + PathNamedSnapshot:
		return none, a.savedSnapshotAccess(ctx, identity, wallet, r.PathValue(ParamSnapshotName), coreNotFound())
	case "GET " + PathDeletionOperation, "GET " + PathDeletionSteps:
		return none, a.deletionAccess(ctx, identity, wallet, r.PathValue(ParamOperationID))
	case "POST " + PathSandboxes:
		var body struct {
			From string `json:"from"`
		}
		if apiErr := readAccessMembers(r, &body); apiErr != nil {
			return none, apiErr
		}
		// A share code is its own permission, whoever made the snapshot.
		if body.From != "" && !strings.HasPrefix(body.From, ShareCodePrefix) {
			if apiErr := a.savedSnapshotAccess(ctx, identity, wallet, body.From, snapshotNotFound()); apiErr != nil {
				return none, apiErr
			}
		}
		var user *envUser
		if wallet.Org != nil {
			user = &envUser{person: wallet.Owner, role: wallet.Org.Role}
		}
		return a.chooseEnvironment(r, identity, wallet.ID, user, nil)
	}
	return none, nil
}

func accessWalletNames(r *http.Request, pattern string) (WalletNames, *apierr.Error) {
	var names WalletNames
	if pattern == "POST "+PathSandboxes {
		raw, apiErr := readAccessBody(r)
		if apiErr != nil {
			return names, apiErr
		}
		if len(raw) == 0 {
			return names, nil
		}
		var body struct {
			Org    *string `json:"org"`
			TeamID *string `json:"teamId"`
		}
		if err := json.Unmarshal(raw, &body); err != nil {
			// The strict create parser returns the malformed-body answer.
			return names, nil
		}
		names.BodyOrg, names.BodyTeamID = body.Org, body.TeamID
		return names, nil
	}
	values, apiErr := coreParseQuery(r)
	if apiErr != nil {
		return names, apiErr
	}
	names.QueryOrg = accessQueryValue(values, "org")
	names.QueryTeamID = accessQueryValue(values, "teamId")
	return names, nil
}

func accessQueryValue(values url.Values, name string) *string {
	entries, ok := values[name]
	if !ok || len(entries) == 0 {
		return nil
	}
	value := entries[0]
	return &value
}
