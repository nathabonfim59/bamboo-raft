package api

// API key operations (/api/v1/api-keys): list, create a scoped key, revoke,
// rotate and read the usage of one. A key's secret is in the create and rotate
// answers and nowhere else; nothing here logs it, a request body or a digest.

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"maps"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

// API key route patterns.
const (
	PathAPIKeys       = "/api/v1/api-keys"
	PathAPIKeysScoped = "/api/v1/api-keys/scoped"
	PathAPIKey        = "/api/v1/api-keys/{apiKeyId}"
	PathAPIKeyRotate  = PathAPIKey + "/rotate"
	PathAPIKeyUsage   = PathAPIKey + "/usage"
)

// ParamAPIKeyID is the key routes' path parameter name.
const ParamAPIKeyID = "apiKeyId"

// API key response types.
const (
	TypeAPIKeyList    = "api_key.list"
	TypeAPIKeyCreated = "api_key.created"
	TypeAPIKeyRevoked = "api_key.revoked"
	TypeAPIKeyRotated = "api_key.rotated"
	TypeAPIKeyUsage   = "api_key.usage"
)

// Limits of a create body.
const (
	// maxAPIKeyName is the longest key name, in characters.
	maxAPIKeyName = 100
	// maxAPIKeyScopeItems is the most sandbox ids, and the most environment
	// ids, a key can be limited to.
	maxAPIKeyScopeItems = 100
	// defaultAPIKeyName names a key created without a name.
	defaultAPIKeyName = "API key"
)

// apiKeyIDRE is the shape of a key's public id; anything else cannot exist.
var apiKeyIDRE = regexp.MustCompile(`^sak_[0-9a-hjkmnp-tv-z]{26}$`)

// APIKeyStore is the persistence the key handlers consume. *db.Store
// implements it.
type APIKeyStore interface {
	CreateAPIKey(ctx context.Context, owner uuid.UUID, p db.NewAPIKey) (db.APIKey, string, error)
	APIKeys(ctx context.Context, owner uuid.UUID) ([]db.APIKey, error)
	APIKeyByPublicID(ctx context.Context, owner uuid.UUID, publicID string) (db.APIKey, error)
	RevokeAPIKey(ctx context.Context, owner uuid.UUID, publicID string) (db.APIKey, error)
	RotateAPIKey(ctx context.Context, owner uuid.UUID, publicID, prefix string) (db.APIKey, string, error)
	APIKeyUsages(ctx context.Context, owner uuid.UUID, ids []uuid.UUID) (map[uuid.UUID]db.APIKeyUsage, error)
	APIKeyCreated(ctx context.Context, owner, id uuid.UUID) ([]db.CreatedSandbox, error)
	Sandbox(ctx context.Context, owner uuid.UUID, id string) (db.Sandbox, error)
	Environment(ctx context.Context, owner, id uuid.UUID) (db.Environment, error)
	PersonOrgs(ctx context.Context, person uuid.UUID) ([]db.OrgMembership, error)
	APIKeyMeters(ctx context.Context, person uuid.UUID, keyIDs []uuid.UUID, since, until time.Time) (map[uuid.UUID]db.UsageMeter, error)
}

var _ APIKeyStore = (*db.Store)(nil)

// APIKeyOptions configures the key handlers.
type APIKeyOptions struct {
	// Store is the persistence. Required.
	Store APIKeyStore
	// Prefix starts every secret this server makes (-auth.key-prefix).
	// Required.
	Prefix string
	// Logger receives operational failures. Nil discards them.
	Logger *slog.Logger
	// Now is the clock; nil is time.Now. It is a test seam.
	Now func() time.Time
	// SecondsPerDollar is the price of machine time, as in [CoreOptions].
	SecondsPerDollar int64
}

// APIKeyHandlers serves the key routes.
type APIKeyHandlers struct {
	store  APIKeyStore
	prefix string
	logger *slog.Logger
	now    func() time.Time
	// secondsPerDollar is APIKeyOptions.SecondsPerDollar.
	secondsPerDollar int64
}

// NewAPIKeyHandlers validates options and returns the key handlers. Register
// their routes with [RegisterAPIKeys].
func NewAPIKeyHandlers(options APIKeyOptions) (*APIKeyHandlers, error) {
	if options.Store == nil {
		return nil, errors.New("api: api keys need a store")
	}
	if options.Prefix == "" {
		return nil, errors.New("api: api keys need a key prefix")
	}
	if options.SecondsPerDollar < 0 {
		return nil, errors.New("api: api keys need a price that is not negative")
	}
	logger := options.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	now := options.Now
	if now == nil {
		now = time.Now
	}
	return &APIKeyHandlers{
		store: options.Store, prefix: options.Prefix, logger: logger, now: now, secondsPerDollar: options.SecondsPerDollar,
	}, nil
}

// RegisterAPIKeys adds the key routes to mux. The server owns the middleware
// stack; all of them need a bearer identity.
func RegisterAPIKeys(mux authz.Mux, h *APIKeyHandlers) {
	mux.HandleFunc("GET "+PathAPIKeys, h.list)
	mux.HandleFunc("POST "+PathAPIKeysScoped, h.create)
	mux.HandleFunc("DELETE "+PathAPIKey, h.revoke)
	mux.HandleFunc("POST "+PathAPIKeyRotate, h.rotate)
	mux.HandleFunc("GET "+PathAPIKeyUsage, h.usage)
}

// KeyWalletError is the refusal of a request whose key is bound to an org and
// whose resolved wallet is another one: 403 api_key_org_mismatch. It returns
// nil for a request the key may make: a personal key, or a wallet that is the
// key's org. wallet is the id of the account the request resolved to;
// [WalletResolver.Resolve] calls it with the wallet a request names.
func KeyWalletError(identity auth.Identity, wallet string) *apierr.Error {
	if identity.OrgID == "" || strings.EqualFold(identity.OrgID, wallet) {
		return nil
	}
	return apierr.New(http.StatusForbidden, apierr.CodeAPIKeyOrgMismatch,
		"this API key belongs to one organization and cannot act for another account")
}

// APIKey is one key on the wire. It has no secret member.
type APIKey struct {
	ID             string             `json:"id"`
	Name           string             `json:"name"`
	CredentialLane string             `json:"credentialLane"`
	KeyPrefix      string             `json:"keyPrefix"`
	KeyLastFour    string             `json:"keyLastFour"`
	SandboxID      *string            `json:"sandboxId"`
	CreatedAt      time.Time          `json:"createdAt"`
	LastUsedAt     *time.Time         `json:"lastUsedAt"`
	Usage          APIKeyRequestUsage `json:"usage"`
	Running        *int               `json:"running,omitzero"`
	Cost           *APIKeyCost        `json:"cost,omitzero"`
	Resources      APIKeyResources    `json:"resources"`
	ExpiresAt      *time.Time         `json:"expiresAt"`
	Expired        bool               `json:"expired"`
	ExpiringSoon   bool               `json:"expiringSoon"`
	Scope          APIKeyScopeWire    `json:"scope"`
}

// APIKeyRequestUsage is a key's request count in its window.
type APIKeyRequestUsage struct {
	Requests   int64 `json:"requests"`
	WindowDays int   `json:"windowDays"`
}

// APIKeyCost is what the sandboxes a key created cost this month
// (include=cost).
type APIKeyCost struct {
	Since   time.Time `json:"since"`
	Seconds int64     `json:"seconds"`
	Dollars float64   `json:"dollars"`
}

// APIKeyResources counts what a key created that still exists.
type APIKeyResources struct {
	Total     int `json:"total"`
	Sandboxes int `json:"sandboxes"`
	Agents    int `json:"agents"`
}

// APIKeyScopeWire is a key's scope. Sandboxes and Environments are the string
// "*" or a list of ids.
type APIKeyScopeWire struct {
	ExpiresAt     *time.Time `json:"expiresAt"`
	Actions       []string   `json:"actions"`
	Sandboxes     any        `json:"sandboxes"`
	Environments  any        `json:"environments"`
	Restriction   string     `json:"restriction"`
	Grandfathered bool       `json:"grandfathered"`
}

// APIKeyCatalog is what a key can be made of.
type APIKeyCatalog struct {
	Actions               []string            `json:"actions"`
	Presets               map[string][]string `json:"presets"`
	DefaultTTL            string              `json:"defaultTtl"`
	MaxTTL                string              `json:"maxTtl"`
	ScopedCreationEnabled bool                `json:"scopedCreationEnabled"`
}

// APIKeyListResponse is the GET /api/v1/api-keys response.
type APIKeyListResponse struct {
	SuccessBase
	APIKeys []APIKey      `json:"apiKeys"`
	Catalog APIKeyCatalog `json:"catalog"`
}

// APIKeySecretResponse answers create and rotate, the only responses with a
// secret.
type APIKeySecretResponse struct {
	SuccessBase
	APIKey  APIKey   `json:"apiKey"`
	Secret  string   `json:"secret"`
	APIKeys []APIKey `json:"apiKeys"`
}

// APIKeyRevokeResponse answers a revoke.
type APIKeyRevokeResponse struct {
	SuccessBase
	APIKeys []APIKey `json:"apiKeys"`
}

// APIKeyCreatedResource is a sandbox a key created.
type APIKeyCreatedResource struct {
	Kind      string    `json:"kind"`
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	State     string    `json:"state"`
	CreatedAt time.Time `json:"createdAt"`
}

// APIKeyUsageResponse answers GET /api/v1/api-keys/{apiKeyId}/usage: the key
// as in the list, and what it created.
type APIKeyUsageResponse struct {
	SuccessBase
	APIKey
	CreatedResources []APIKeyCreatedResource `json:"createdResources"`
}

// apiKeyInclude is the include query of a read.
type apiKeyInclude struct {
	running, cost bool
}

// parseAPIKeyInclude reads the include query: running and cost, comma
// separated. Any other value, and any other query parameter, is invalid_query.
func parseAPIKeyInclude(r *http.Request) (apiKeyInclude, *apierr.Error) {
	var inc apiKeyInclude
	values, apiErr := coreParseQuery(r)
	if apiErr != nil {
		return inc, apiErr
	}
	for _, name := range slices.Sorted(maps.Keys(values)) {
		if name != "include" {
			return inc, coreInvalidQuery(name, "unsupported query parameter")
		}
	}
	for _, value := range values["include"] {
		for part := range strings.SplitSeq(value, ",") {
			switch part {
			case "running":
				inc.running = true
			case "cost":
				inc.cost = true
			case "":
			default:
				return inc, coreInvalidQuery("include", "must be running, cost or both, comma separated")
			}
		}
	}
	return inc, nil
}

// apiKeyCaller is the authenticated key of a request.
type apiKeyCaller struct {
	owner    uuid.UUID
	identity auth.Identity
}

// admin reports whether the key may make and manage keys.
func (c apiKeyCaller) admin() bool {
	return slices.Contains(c.identity.Actions, string(authz.All)) ||
		slices.Contains(c.identity.Actions, string(authz.AccountAdmin))
}

// limited reports whether the key is limited to some sandboxes or
// environments. Such a key sees no other key.
func (c apiKeyCaller) limited() bool {
	return c.identity.SandboxIDs != nil || c.identity.EnvironmentIDs != nil
}

// caller reads the authenticated key. An org key is refused: the keys of the
// account are not its to read or change.
func (h *APIKeyHandlers) caller(r *http.Request) (apiKeyCaller, *apierr.Error) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		return apiKeyCaller{}, apiErr
	}
	identity, _ := auth.IdentityFrom(r.Context()) // coreOwner found it
	if identity.OrgID != "" {
		return apiKeyCaller{}, authz.OrgForbiddenError()
	}
	return apiKeyCaller{owner: owner, identity: identity}, nil
}

// requestKeyID is the api_keys row id of the key the request carries, or nil
// for a request without one.
func requestKeyID(r *http.Request) *uuid.UUID {
	identity, ok := auth.IdentityFrom(r.Context())
	if !ok || identity.KeyID == "" {
		return nil
	}
	id, err := uuid.Parse(identity.KeyID)
	if err != nil {
		return nil
	}
	return &id
}

// apiKeyTime is t in UTC, or nil.
func apiKeyTime(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	return new(t.UTC())
}

// idStrings is list as text, nil for nil.
func idStrings(list []uuid.UUID) []string {
	if list == nil {
		return nil
	}
	out := make([]string, len(list))
	for i, id := range list {
		out[i] = id.String()
	}
	return out
}

// keyScope is the scope of a stored key, in the terms of the subset rule.
func keyScope(k db.APIKey) KeyScope {
	return KeyScope{
		Actions:        k.Actions,
		SandboxIDs:     k.SandboxIDs,
		EnvironmentIDs: idStrings(k.EnvironmentIDs),
		ExpiresAt:      k.ExpiresAt,
	}
}

// scopeList is the wire form of a limit: "*" for none, or the ids.
func scopeList(ids []string) any {
	if ids == nil {
		return "*"
	}
	return slices.Clone(ids)
}

// wireKey is the wire form of k with usage u and, for running and cost, what
// meter measured of its sandboxes this month.
func (h *APIKeyHandlers) wireKey(k db.APIKey, u db.APIKeyUsage, meter db.UsageMeter, inc apiKeyInclude) APIKey {
	now := h.now()
	expired := k.Expired(now)
	environments := idStrings(k.EnvironmentIDs)
	restriction := "none"
	if k.SandboxIDs != nil || environments != nil {
		restriction = "limited"
	}
	actions := slices.Clone(k.Actions)
	if actions == nil {
		actions = []string{}
	}
	out := APIKey{
		ID:             k.PublicID,
		Name:           k.Name,
		CredentialLane: k.CredentialLane,
		KeyPrefix:      k.Prefix,
		KeyLastFour:    k.KeyLastFour,
		CreatedAt:      k.CreatedAt.UTC(),
		LastUsedAt:     apiKeyTime(k.LastUsedAt),
		Usage:          APIKeyRequestUsage{Requests: u.Requests, WindowDays: db.APIKeyUsageWindowDays},
		Resources:      APIKeyResources{Total: u.Sandboxes, Sandboxes: u.Sandboxes},
		ExpiresAt:      apiKeyTime(k.ExpiresAt),
		Expired:        expired,
		ExpiringSoon:   k.ExpiresAt != nil && !expired && k.ExpiresAt.Sub(now) <= apiKeyExpiringSoon,
		Scope: APIKeyScopeWire{
			ExpiresAt:     apiKeyTime(k.ExpiresAt),
			Actions:       actions,
			Sandboxes:     scopeList(k.SandboxIDs),
			Environments:  scopeList(environments),
			Restriction:   restriction,
			Grandfathered: k.Grandfathered,
		},
	}
	if inc.running {
		out.Running = new(meter.Open)
	}
	if inc.cost {
		out.Cost = new(APIKeyCost(machineCost(meter, monthStart(now), h.secondsPerDollar)))
	}
	return out
}

// meters reads this month's usage periods of the keys, when inc asks for a
// figure that needs them.
func (h *APIKeyHandlers) meters(ctx context.Context, owner uuid.UUID, keyIDs []uuid.UUID, inc apiKeyInclude) (map[uuid.UUID]db.UsageMeter, error) {
	if !inc.running && !inc.cost {
		return nil, nil
	}
	now := h.now()
	return h.store.APIKeyMeters(ctx, owner, keyIDs, monthStart(now), now)
}

// wireKeys is the wire form of keys, with their usage.
func (h *APIKeyHandlers) wireKeys(ctx context.Context, owner uuid.UUID, keys []db.APIKey, inc apiKeyInclude) ([]APIKey, error) {
	out := make([]APIKey, 0, len(keys))
	if len(keys) == 0 {
		return out, nil
	}
	keyIDs := make([]uuid.UUID, len(keys))
	for i, k := range keys {
		keyIDs[i] = k.ID
	}
	usages, err := h.store.APIKeyUsages(ctx, owner, keyIDs)
	if err != nil {
		return nil, err
	}
	meters, err := h.meters(ctx, owner, keyIDs, inc)
	if err != nil {
		return nil, err
	}
	for _, k := range keys {
		out = append(out, h.wireKey(k, usages[k.ID], meters[k.ID], inc))
	}
	return out, nil
}

// visibleKeys is the list a request may see: the account's keys that are not
// revoked, or none for a key limited to sandboxes or environments.
func (h *APIKeyHandlers) visibleKeys(ctx context.Context, c apiKeyCaller, inc apiKeyInclude) ([]APIKey, error) {
	if c.limited() {
		return []APIKey{}, nil
	}
	rows, err := h.store.APIKeys(ctx, c.owner)
	if err != nil {
		return nil, err
	}
	rows = slices.DeleteFunc(rows, func(k db.APIKey) bool { return k.Revoked() })
	return h.wireKeys(ctx, c.owner, rows, inc)
}

// catalog is the catalog of actions and presets.
func (h *APIKeyHandlers) catalog() APIKeyCatalog {
	actions := authz.Actions()
	names := make([]string, len(actions))
	for i, action := range actions {
		names[i] = string(action)
	}
	return APIKeyCatalog{
		Actions:               names,
		Presets:               apiKeyPresets(),
		DefaultTTL:            catalogDefaultTTL,
		MaxTTL:                catalogMaxTTL,
		ScopedCreationEnabled: true,
	}
}

// list serves GET /api/v1/api-keys.
func (h *APIKeyHandlers) list(w http.ResponseWriter, r *http.Request) {
	c, apiErr := h.caller(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	inc, apiErr := parseAPIKeyInclude(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	keys, err := h.visibleKeys(r.Context(), c, inc)
	if err != nil {
		h.fail(w, r, "list api keys", err)
		return
	}
	apierr.Write(w, http.StatusOK, TypeAPIKeyList,
		APIKeyListResponse{SuccessBase: success(TypeAPIKeyList), APIKeys: keys, Catalog: h.catalog()})
}

// apiKeyCreateInput is a create body that passed validation.
type apiKeyCreateInput struct {
	name           string
	ttl            *time.Duration // nil: never
	actions        []string
	sandboxIDs     []string // nil: all
	environmentIDs []string // nil: all
}

// apiKeyCreateBody holds the members of a create body, undecoded so that
// absent and null differ.
type apiKeyCreateBody struct {
	Name           jsontext.Value `json:"name,omitzero"`
	TTL            jsontext.Value `json:"ttl,omitzero"`
	Preset         jsontext.Value `json:"preset,omitzero"`
	Actions        jsontext.Value `json:"actions,omitzero"`
	SandboxIDs     jsontext.Value `json:"sandboxIds,omitzero"`
	EnvironmentIDs jsontext.Value `json:"environmentIds,omitzero"`
}

// parseAPIKeyCreate reads and validates a create body. Any member it does not
// know is a 400, so that a misspelled limit never makes a key without one.
func parseAPIKeyCreate(r *http.Request) (apiKeyCreateInput, *apierr.Error) {
	in := apiKeyCreateInput{name: defaultAPIKeyName}
	raw, present, apiErr := lifecycleReadBody(r)
	if apiErr != nil {
		return in, apiErr
	}
	if !present {
		return in, coreInvalidJSON("request body must be a JSON object")
	}
	var body apiKeyCreateBody
	if err := json.Unmarshal(raw, &body, json.RejectUnknownMembers(true)); err != nil {
		return in, coreInvalidJSON("request body is not valid JSON or has unknown members")
	}
	if !coreJSONAbsent(body.Name) {
		var name string
		if !coreJSONString(body.Name) || json.Unmarshal(body.Name, &name) != nil {
			return in, coreInvalidName("name must be a string")
		}
		if n := utf8.RuneCountInString(name); n < 1 || n > maxAPIKeyName {
			return in, coreInvalidName("name must be 1 to 100 characters")
		}
		if strings.ContainsFunc(name, apiKeyNameRuneRefused) {
			return in, coreInvalidName("name must not hold control characters")
		}
		in.name = name
	}

	hasPreset, hasActions := !coreJSONAbsent(body.Preset), !coreJSONAbsent(body.Actions)
	switch {
	case hasPreset && hasActions:
		return in, coreInvalidJSON("give either preset or actions, not both")
	case hasPreset:
		var preset string
		if !coreJSONString(body.Preset) || json.Unmarshal(body.Preset, &preset) != nil {
			return in, coreInvalidJSON("preset must be a string")
		}
		actions, ok := APIKeyPreset(preset)
		if !ok {
			return in, coreInvalidJSON("unknown preset; use one of " + strings.Join(APIKeyPresetNames(), ", "))
		}
		in.actions = actions
	case hasActions:
		actions, apiErr := parseAPIKeyActions(body.Actions)
		if apiErr != nil {
			return in, apiErr
		}
		in.actions = actions
	default:
		return in, coreInvalidJSON("preset or actions is required, also when sandboxIds or environmentIds limits the key")
	}

	ttl := DefaultAPIKeyTTL
	in.ttl = &ttl
	if !coreJSONAbsent(body.TTL) {
		var text string
		if !coreJSONString(body.TTL) || json.Unmarshal(body.TTL, &text) != nil {
			return in, coreInvalidJSON("ttl must be a string such as 30d, 24h, 3600 or never")
		}
		parsed, err := ParseAPIKeyTTL(text)
		if err != nil {
			return in, coreInvalidJSON(err.Error())
		}
		in.ttl = parsed
	}

	var err *apierr.Error
	if !coreJSONAbsent(body.SandboxIDs) {
		if in.sandboxIDs, err = parseAPIKeyIDList(body.SandboxIDs, "sandboxIds", nil); err != nil {
			return in, err
		}
	}
	if !coreJSONAbsent(body.EnvironmentIDs) {
		if in.environmentIDs, err = parseAPIKeyIDList(body.EnvironmentIDs, "environmentIds", apiKeyEnvironmentID); err != nil {
			return in, err
		}
	}
	return in, nil
}

// parseAPIKeyActions reads an actions member: a non-empty array of actions of
// the catalog. Repeats are dropped; "*" alone remains when it is present.
func parseAPIKeyActions(raw jsontext.Value) ([]string, *apierr.Error) {
	var actions []string
	if !coreJSONArray(raw) || json.Unmarshal(raw, &actions) != nil || len(actions) == 0 {
		return nil, coreInvalidJSON("actions must be a non-empty array of action names")
	}
	known := authz.Actions()
	for _, action := range actions {
		if !slices.Contains(known, authz.Action(action)) {
			return nil, coreInvalidJSON("unknown action " + quoteForMessage(action))
		}
	}
	if slices.Contains(actions, string(authz.All)) {
		return []string{string(authz.All)}, nil
	}
	return slices.Compact(slices.Sorted(slices.Values(actions))), nil
}

// parseAPIKeyIDList reads a sandboxIds or environmentIds member: a non-empty
// array of non-empty strings, without repeats. normalize, when not nil, gives
// each id its one spelling before the repeats are dropped.
func parseAPIKeyIDList(raw jsontext.Value, field string, normalize func(string) string) ([]string, *apierr.Error) {
	var list []string
	if !coreJSONArray(raw) || json.Unmarshal(raw, &list) != nil || len(list) == 0 || len(list) > maxAPIKeyScopeItems {
		return nil, coreInvalidJSON(field + " must be an array of 1 to 100 ids; leave it out for no limit")
	}
	if slices.Contains(list, "") {
		return nil, coreInvalidJSON(field + " must not hold an empty id")
	}
	if normalize != nil {
		for i, id := range list {
			list[i] = normalize(id)
		}
	}
	return slices.Compact(slices.Sorted(slices.Values(list))), nil
}

// apiKeyEnvironmentID is the one spelling of an environment id: the canonical
// lower-case text of the uuid, so that the subset check and the repeat check
// compare ids and not spellings. Text that is not a uuid stays as it is; it
// cannot name an environment, and the target check answers 404 for it.
func apiKeyEnvironmentID(text string) string {
	id, err := uuid.Parse(text)
	if err != nil {
		return text
	}
	return id.String()
}

// apiKeyNameRuneRefused reports whether a key name may not hold r. A name is
// shown on other people's terminals (bbraft api-key list), so it holds no
// control character: C0 and C1 controls and DEL, the line and paragraph
// separators, and the bidirectional embeddings, overrides and isolates, the
// same set the CLI writes as escapes.
func apiKeyNameRuneRefused(r rune) bool {
	switch {
	case r == '\u2028', r == '\u2029':
		return true
	case r >= '\u202a' && r <= '\u202e', r >= '\u2066' && r <= '\u2069':
		return true
	}
	return unicode.IsControl(r)
}

// quoteForMessage is text shortened and quoted for an error message.
func quoteForMessage(text string) string {
	const longest = 40
	if utf8.RuneCountInString(text) > longest {
		text = string([]rune(text)[:longest]) + "..."
	}
	return `"` + strings.NewReplacer(`"`, `'`, "\n", " ", "\r", " ").Replace(text) + `"`
}

// scopeRefusal is the 403 of a key that asks for more than the key making it
// holds.
func scopeRefusal(dim ScopeDimension) *apierr.Error {
	var refusal *apierr.Error
	switch dim {
	case ScopeSandboxes, ScopeEnvironments:
		refusal = apierr.New(http.StatusForbidden, apierr.CodeAPIKeySandboxForbidden,
			"a key can reach only the sandboxes and environments the key making it reaches")
	case ScopeExpiry:
		refusal = apierr.New(http.StatusForbidden, apierr.CodeAPIKeyActionForbidden,
			"the key's expiry is later than the expiry of the key making it, or it never expires and that key does")
	default:
		refusal = apierr.New(http.StatusForbidden, apierr.CodeAPIKeyActionForbidden,
			"a key can hold only actions the key making it holds")
	}
	return refusal.WithDetail("scope", string(dim))
}

// create serves POST /api/v1/api-keys/scoped.
func (h *APIKeyHandlers) create(w http.ResponseWriter, r *http.Request) {
	c, apiErr := h.caller(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	if !c.admin() {
		apierr.WriteError(w, r, apierr.New(http.StatusForbidden, apierr.CodeAPIKeyActionForbidden,
			"creating a key needs the account.admin action"))
		return
	}
	in, apiErr := parseAPIKeyCreate(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	var expires *time.Time
	if in.ttl != nil {
		expires = new(h.now().Add(*in.ttl).UTC().Truncate(time.Second))
	}
	if dim, ok := ScopeWithin(IdentityScope(c.identity), KeyScope{
		Actions: in.actions, SandboxIDs: in.sandboxIDs, EnvironmentIDs: in.environmentIDs, ExpiresAt: expires,
	}); !ok {
		apierr.WriteError(w, r, scopeRefusal(dim))
		return
	}
	environments, err := h.checkScopeTargets(r.Context(), c.owner, in)
	if err != nil {
		h.fail(w, r, "check api key scope", err)
		return
	}
	key, secret, err := h.store.CreateAPIKey(r.Context(), c.owner, db.NewAPIKey{
		Name:           in.name,
		Prefix:         h.prefix,
		ExpiresAt:      expires,
		Actions:        in.actions,
		SandboxIDs:     in.sandboxIDs,
		EnvironmentIDs: environments,
		ParentKeyID:    requestKeyID(r),
	})
	if err != nil {
		h.fail(w, r, "create api key", err)
		return
	}
	h.writeSecret(w, r, http.StatusCreated, TypeAPIKeyCreated, c, key, secret)
}

// checkScopeTargets proves that the sandboxes and environments a new key is
// limited to exist and are the account's, and returns the environment ids. An
// environment may also be one of the person's orgs' that they may use. One that
// is neither is db.ErrNotFound, as a missing sandbox is.
func (h *APIKeyHandlers) checkScopeTargets(ctx context.Context, owner uuid.UUID, in apiKeyCreateInput) ([]uuid.UUID, error) {
	for _, id := range in.sandboxIDs {
		if !ids.ValidSandbox(id) {
			return nil, db.ErrNotFound
		}
		if _, err := h.store.Sandbox(ctx, owner, id); err != nil {
			return nil, err
		}
	}
	var environments []uuid.UUID
	for _, text := range in.environmentIDs {
		id, err := uuid.Parse(text)
		if err != nil {
			return nil, db.ErrNotFound
		}
		_, err = h.store.Environment(ctx, owner, id)
		if errors.Is(err, db.ErrNotFound) {
			err = h.checkOrgEnvironment(ctx, owner, id)
		}
		if err != nil {
			return nil, err
		}
		environments = append(environments, id)
	}
	return environments, nil
}

// checkOrgEnvironment is nil when id is an environment of one of the person's
// orgs that they may use, and db.ErrNotFound when it is not: an access list
// that leaves them out answers as a missing environment does.
func (h *APIKeyHandlers) checkOrgEnvironment(ctx context.Context, person, id uuid.UUID) error {
	orgs, err := h.store.PersonOrgs(ctx, person)
	if err != nil {
		return err
	}
	for _, org := range orgs {
		env, err := h.store.Environment(ctx, org.ID, id)
		if errors.Is(err, db.ErrNotFound) {
			continue
		}
		if err != nil {
			return err
		}
		if env.Access.Allows(org.Role, person) {
			return nil
		}
		break
	}
	return db.ErrNotFound
}

// writeSecret answers a create or a rotate with the key, its one-time secret
// and the list the caller may see.
func (h *APIKeyHandlers) writeSecret(w http.ResponseWriter, r *http.Request, status int, typ string, c apiKeyCaller, key db.APIKey, secret string) {
	// The secret is already made and shown only here (a rotate has already
	// ended the old one), so a failure of the list, which only repeats what the
	// list route answers, is logged and the list is sent empty: the caller must
	// not lose the secret.
	keys, err := h.visibleKeys(r.Context(), c, apiKeyInclude{})
	if err != nil {
		if r.Context().Err() == nil {
			h.logger.ErrorContext(r.Context(), "api: list api keys after a secret was made failed", "error", coreErrorName(err))
		}
		keys = []APIKey{}
	}
	w.Header().Set("Cache-Control", "no-store")
	apierr.Write(w, status, typ, APIKeySecretResponse{
		SuccessBase: success(typ),
		APIKey:      h.wireKey(key, db.APIKeyUsage{}, db.UsageMeter{}, apiKeyInclude{}),
		Secret:      secret,
		APIKeys:     keys,
	})
}

// manageTarget finds the key a revoke or a rotate names and checks that the
// caller may change it: itself, or a key it could create. It writes the
// answer and reports false when not.
func (h *APIKeyHandlers) manageTarget(w http.ResponseWriter, r *http.Request) (apiKeyCaller, db.APIKey, bool) {
	c, apiErr := h.caller(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return c, db.APIKey{}, false
	}
	id := r.PathValue(ParamAPIKeyID)
	if !apiKeyIDRE.MatchString(id) {
		apierr.WriteError(w, r, coreNotFound())
		return c, db.APIKey{}, false
	}
	if !c.admin() {
		apierr.WriteError(w, r, apierr.New(http.StatusForbidden, apierr.CodeAPIKeyActionForbidden,
			"changing a key needs the account.admin action"))
		return c, db.APIKey{}, false
	}
	target, err := h.store.APIKeyByPublicID(r.Context(), c.owner, id)
	if err != nil {
		h.fail(w, r, "find api key", err)
		return c, db.APIKey{}, false
	}
	if target.ID.String() != c.identity.KeyID {
		if dim, ok := ScopeWithin(IdentityScope(c.identity), keyScope(target)); !ok {
			apierr.WriteError(w, r, scopeRefusal(dim))
			return c, db.APIKey{}, false
		}
	}
	return c, target, true
}

// revoke serves DELETE /api/v1/api-keys/{apiKeyId}.
func (h *APIKeyHandlers) revoke(w http.ResponseWriter, r *http.Request) {
	c, target, ok := h.manageTarget(w, r)
	if !ok {
		return
	}
	if _, err := h.store.RevokeAPIKey(r.Context(), c.owner, target.PublicID); err != nil {
		h.fail(w, r, "revoke api key", err)
		return
	}
	keys, err := h.visibleKeys(r.Context(), c, apiKeyInclude{})
	if err != nil {
		h.fail(w, r, "list api keys", err)
		return
	}
	apierr.Write(w, http.StatusOK, TypeAPIKeyRevoked,
		APIKeyRevokeResponse{SuccessBase: success(TypeAPIKeyRevoked), APIKeys: keys})
}

// rotate serves POST /api/v1/api-keys/{apiKeyId}/rotate.
func (h *APIKeyHandlers) rotate(w http.ResponseWriter, r *http.Request) {
	c, target, ok := h.manageTarget(w, r)
	if !ok {
		return
	}
	if target.CredentialLane == db.CredentialLegacy {
		// The secret of a keys-file key is the file's. A rotate would change the
		// stored digest, and the next start would make a new working row for the
		// file's secret and revoke the rotated one, bringing the old secret back.
		apierr.WriteError(w, r, apierr.New(http.StatusConflict, apierr.CodeConflict,
			"a key of the keys file cannot be rotated here; replace it in the keys file and restart, or revoke it"))
		return
	}
	key, secret, err := h.store.RotateAPIKey(r.Context(), c.owner, target.PublicID, h.prefix)
	if err != nil {
		h.fail(w, r, "rotate api key", err)
		return
	}
	h.writeSecret(w, r, http.StatusOK, TypeAPIKeyRotated, c, key, secret)
}

// usage serves GET /api/v1/api-keys/{apiKeyId}/usage. It works for a revoked
// key of the account. A key limited to sandboxes or environments may read its
// own usage and no other key's.
func (h *APIKeyHandlers) usage(w http.ResponseWriter, r *http.Request) {
	c, apiErr := h.caller(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	inc, apiErr := parseAPIKeyInclude(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	id := r.PathValue(ParamAPIKeyID)
	if !apiKeyIDRE.MatchString(id) {
		apierr.WriteError(w, r, coreNotFound())
		return
	}
	key, err := h.store.APIKeyByPublicID(r.Context(), c.owner, id)
	if err != nil {
		h.fail(w, r, "find api key", err)
		return
	}
	if c.limited() && key.ID.String() != c.identity.KeyID {
		apierr.WriteError(w, r, coreNotFound())
		return
	}
	usages, err := h.store.APIKeyUsages(r.Context(), c.owner, []uuid.UUID{key.ID})
	if err != nil {
		h.fail(w, r, "api key usage", err)
		return
	}
	meters, err := h.meters(r.Context(), c.owner, []uuid.UUID{key.ID}, inc)
	if err != nil {
		h.fail(w, r, "api key usage periods", err)
		return
	}
	created, err := h.store.APIKeyCreated(r.Context(), c.owner, key.ID)
	if err != nil {
		h.fail(w, r, "api key created resources", err)
		return
	}
	resources := make([]APIKeyCreatedResource, len(created))
	for i, sandbox := range created {
		resources[i] = APIKeyCreatedResource{
			Kind: "sandbox", ID: sandbox.ID, Name: sandbox.Name,
			State: string(sandbox.State), CreatedAt: sandbox.CreatedAt.UTC(),
		}
	}
	apierr.Write(w, http.StatusOK, TypeAPIKeyUsage, APIKeyUsageResponse{
		SuccessBase:      success(TypeAPIKeyUsage),
		APIKey:           h.wireKey(key, usages[key.ID], meters[key.ID], inc),
		CreatedResources: resources,
	})
}

// fail writes the answer for a store error. A canceled request gets none.
func (h *APIKeyHandlers) fail(w http.ResponseWriter, r *http.Request, operation string, err error) {
	ctx := r.Context()
	if ctx.Err() != nil {
		return
	}
	var apiErr *apierr.Error
	switch {
	case errors.Is(err, db.ErrNotFound), errors.Is(err, db.ErrKeyRevoked):
		// A revoked key is gone as a credential: it is not found.
		apiErr = coreNotFound()
	case errors.Is(err, db.ErrKeyExpired):
		apiErr = apierr.New(http.StatusConflict, apierr.CodeAPIKeyExpired,
			"the key has expired and cannot be rotated; create a new key")
	default:
		h.logger.ErrorContext(ctx, "api: "+operation+" failed", "error", coreErrorName(err))
		apiErr = coreInternal()
	}
	apierr.WriteError(w, r, apiErr)
}
