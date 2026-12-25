package api

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"strings"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// OrgHeader is the request header that picks the wallet of a request, next to
// the aliases an operator configures (-api.org-header-aliases).
const OrgHeader = "X-Bbraft-Org"

// WalletStore is what wallet resolution reads: the person, and the orgs they
// belong to. The accepted [*db.Store] satisfies it.
type WalletStore interface {
	// Person returns the personal account id.
	Person(ctx context.Context, id uuid.UUID) (db.Person, error)
	// PersonOrg returns an org the person belongs to, or [db.ErrNotFound].
	PersonOrg(ctx context.Context, person, org uuid.UUID) (db.OrgMembership, error)
	// PersonOrgsByName returns the person's orgs named name in any case.
	PersonOrgsByName(ctx context.Context, person uuid.UUID, name string) ([]db.OrgMembership, error)
}

var _ WalletStore = (*db.Store)(nil)

// WalletSource says which rule of the order picked a wallet.
type WalletSource string

// The sources of a wallet, in the order resolution tries them.
const (
	// WalletFromBody: the org (or teamId) member of a create's body.
	WalletFromBody WalletSource = "body"
	// WalletFromQuery: the org (or teamId) query parameter.
	WalletFromQuery WalletSource = "query"
	// WalletFromHeader: the org header or one of its aliases.
	WalletFromHeader WalletSource = "header"
	// WalletFromKey: the org an org key is bound to.
	WalletFromKey WalletSource = "key"
	// WalletFromActive: the person's active wallet.
	WalletFromActive WalletSource = "active"
	// WalletPersonal: the person's own account, as nothing else chose.
	WalletPersonal WalletSource = "personal"
)

// WalletNames are the wallet names a request carries in its body and query.
// The header is read from the request itself. A nil or blank member is absent.
type WalletNames struct {
	// BodyOrg and BodyTeamID are the org and teamId members of a create's
	// body. teamId is the legacy alias of org; org wins.
	BodyOrg, BodyTeamID *string
	// QueryOrg and QueryTeamID are the org and teamId query parameters.
	// teamId is the legacy alias of org; teamId wins.
	QueryOrg, QueryTeamID *string
}

// Wallet is the account a request bills.
type Wallet struct {
	// Owner is the person making the request.
	Owner uuid.UUID
	// ID is the account the request counts against: Owner for the personal
	// wallet, the org's id otherwise. It is the owner_id of what the request
	// creates.
	ID uuid.UUID
	// Org is the person's membership of the org, nil for the personal wallet.
	Org *db.OrgMembership
	// Source is the rule that chose it.
	Source WalletSource
}

// TeamID is the wire id of the org ("team_..."), or "" for the personal wallet.
func (w Wallet) TeamID() string {
	if w.Org == nil {
		return ""
	}
	return db.OrgWireID(w.Org.ID)
}

// WalletResolver picks the wallet of a request. It holds no state besides its
// store and header names.
type WalletResolver struct {
	store   WalletStore
	headers []string
	logger  *slog.Logger
}

// WalletOptions configures [NewWalletResolver].
type WalletOptions struct {
	Store WalletStore
	// HeaderAliases are extra names of the org header, from the setting
	// -api.org-header-aliases; empty by default.
	HeaderAliases []string
	// Logger receives failures; nil discards them.
	Logger *slog.Logger
}

// NewWalletResolver returns the resolver.
func NewWalletResolver(options WalletOptions) (*WalletResolver, error) {
	if options.Store == nil {
		return nil, errors.New("api: wallet resolution needs a store")
	}
	logger := options.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	headers := []string{http.CanonicalHeaderKey(OrgHeader)}
	for _, alias := range options.HeaderAliases {
		name := http.CanonicalHeaderKey(strings.TrimSpace(alias))
		if name == "" {
			return nil, errors.New("api: wallet resolution: an org header alias is empty")
		}
		if !slices.Contains(headers, name) {
			headers = append(headers, name)
		}
	}
	return &WalletResolver{store: options.Store, headers: headers, logger: logger}, nil
}

// Resolve picks the wallet of r, in this order:
//
//  1. the body's org member (teamId is its legacy alias; org wins);
//  2. the org query parameter (teamId is its legacy alias; teamId wins);
//  3. the org header, then its configured aliases;
//  4. the org an org key is bound to;
//  5. the person's active wallet;
//  6. the person's own account.
//
// A name is "personal" (or the person's own account id), a "team_..." org id,
// or an org name in any case among the person's orgs. The errors are 403
// not_org_member (no such org among the person's), 409 ambiguous_org (two of
// their orgs share the name), 403 api_key_org_mismatch (an org key that names
// another wallet, the personal one included) and 403 org_suspended.
func (rs *WalletResolver) Resolve(r *http.Request, names WalletNames) (Wallet, *apierr.Error) {
	owner, apiErr := corePerson(r)
	if apiErr != nil {
		return Wallet{}, apiErr
	}
	identity, _ := auth.IdentityFrom(r.Context()) // corePerson found it

	named, source := rs.named(r, names)
	if named != "" {
		wallet, apiErr := rs.resolveName(r.Context(), owner, named, source)
		if apiErr != nil {
			return Wallet{}, apiErr
		}
		if apiErr := KeyWalletError(identity, wallet.ID.String()); apiErr != nil {
			return Wallet{}, apiErr
		}
		return wallet, nil
	}
	if identity.OrgID != "" {
		org, err := uuid.Parse(identity.OrgID)
		if err != nil {
			rs.logger.ErrorContext(r.Context(), "api: wallet: an org key carries a malformed org id")
			return Wallet{}, coreInternal()
		}
		return rs.org(r.Context(), owner, org, WalletFromKey)
	}
	person, err := rs.store.Person(r.Context(), owner)
	if err != nil {
		return Wallet{}, rs.fail(r.Context(), "read person", err)
	}
	if person.ActiveOrgID != nil {
		return rs.org(r.Context(), owner, *person.ActiveOrgID, WalletFromActive)
	}
	return Wallet{Owner: owner, ID: owner, Source: WalletPersonal}, nil
}

// ResolveName resolves one value the caller names, as the org of a path or of
// PATCH /orgs/active does: no source order, no key check.
func (rs *WalletResolver) ResolveName(ctx context.Context, owner uuid.UUID, value string) (Wallet, *apierr.Error) {
	return rs.resolveName(ctx, owner, strings.TrimSpace(value), WalletFromBody)
}

// named returns the first wallet name of the request in source order, trimmed,
// and which source it came from; "" when nothing names one.
func (rs *WalletResolver) named(r *http.Request, names WalletNames) (string, WalletSource) {
	if v := firstWalletName(names.BodyOrg, names.BodyTeamID); v != "" {
		return v, WalletFromBody
	}
	if v := firstWalletName(names.QueryTeamID, names.QueryOrg); v != "" {
		return v, WalletFromQuery
	}
	for _, header := range rs.headers {
		if v := strings.TrimSpace(r.Header.Get(header)); v != "" {
			return v, WalletFromHeader
		}
	}
	return "", ""
}

// firstWalletName is the first of values that is set and not blank, trimmed.
func firstWalletName(values ...*string) string {
	for _, v := range values {
		if v != nil {
			if s := strings.TrimSpace(*v); s != "" {
				return s
			}
		}
	}
	return ""
}

// resolveName resolves one non-empty name for owner.
func (rs *WalletResolver) resolveName(ctx context.Context, owner uuid.UUID, name string, source WalletSource) (Wallet, *apierr.Error) {
	m, apiErr := rs.lookup(ctx, owner, name)
	switch {
	case apiErr != nil:
		return Wallet{}, apiErr
	case m == nil:
		return Wallet{Owner: owner, ID: owner, Source: source}, nil
	}
	return rs.membership(*m, owner, source)
}

// lookup finds what name names among owner's wallets: an org owner belongs to,
// suspended or not, or nil for the personal account.
func (rs *WalletResolver) lookup(ctx context.Context, owner uuid.UUID, name string) (*db.OrgMembership, *apierr.Error) {
	if strings.EqualFold(name, db.PersonalWallet) {
		return nil, nil
	}
	if id, err := uuid.Parse(name); err == nil && id == owner {
		return nil, nil
	}
	if id, ok := db.ParseOrgWireID(name); ok {
		return rs.byID(ctx, owner, id)
	}
	matches, err := rs.store.PersonOrgsByName(ctx, owner, name)
	if err != nil {
		return nil, rs.fail(ctx, "find org by name", err)
	}
	switch len(matches) {
	case 0:
		return nil, notOrgMember()
	case 1:
		return &matches[0], nil
	}
	return nil, apierr.New(http.StatusConflict, apierr.CodeAmbiguousOrg,
		"several of your organizations have that name; use the organization id")
}

// byID is the org with that id that owner belongs to, suspended or not.
func (rs *WalletResolver) byID(ctx context.Context, owner, org uuid.UUID) (*db.OrgMembership, *apierr.Error) {
	m, err := rs.store.PersonOrg(ctx, owner, org)
	if errors.Is(err, db.ErrNotFound) {
		return nil, notOrgMember()
	}
	if err != nil {
		return nil, rs.fail(ctx, "find org", err)
	}
	return &m, nil
}

// org resolves an org the person belongs to by id.
func (rs *WalletResolver) org(ctx context.Context, owner, org uuid.UUID, source WalletSource) (Wallet, *apierr.Error) {
	m, apiErr := rs.byID(ctx, owner, org)
	if apiErr != nil {
		return Wallet{}, apiErr
	}
	return rs.membership(*m, owner, source)
}

// membership turns a membership into a wallet, refusing a suspended org.
func (rs *WalletResolver) membership(m db.OrgMembership, owner uuid.UUID, source WalletSource) (Wallet, *apierr.Error) {
	if m.SuspendedAt != nil {
		return Wallet{}, orgSuspended()
	}
	return Wallet{Owner: owner, ID: m.ID, Org: &m, Source: source}, nil
}

// fail logs a store failure by name and answers the safe 500.
func (rs *WalletResolver) fail(ctx context.Context, op string, err error) *apierr.Error {
	if ctx.Err() == nil {
		rs.logger.ErrorContext(ctx, "api: wallet resolution failed", "op", op, "error", coreErrorName(err))
	}
	return coreInternal()
}

// notOrgMember is the 403 for an org the caller cannot name: there is none by
// that id or name among the orgs they belong to.
func notOrgMember() *apierr.Error {
	return apierr.New(http.StatusForbidden, apierr.CodeNotOrgMember,
		"no organization with that id or name that you belong to")
}

// orgSuspended is the 403 for a suspended org.
func orgSuspended() *apierr.Error {
	return apierr.New(http.StatusForbidden, apierr.CodeOrgSuspended, "the organization is suspended")
}
