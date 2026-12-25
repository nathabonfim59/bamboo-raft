package api

// The AI credentials proxy's switch, its usage and the per-sandbox block of
// /api/v1 (api/bbraft-v1.yaml: getAiProxy, updateAiProxy, getAiUsage,
// getSandboxAiUsage, setSandboxAiAccess). The usage rows are written by
// internal/aiusage; this file reads them. There is no pricing yet: every
// price and every dollar amount is 0.

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// AI proxy route patterns.
const (
	PathAIProxy          = "/api/v1/ai-proxy"
	PathAIUsage          = "/api/v1/ai-usage"
	PathSandboxAIUsage   = "/api/v1/sandboxes/{sandboxId}/ai-usage"
	PathSandboxAIAccess  = "/api/v1/sandboxes/{sandboxId}/ai-access"
	aiUsageDefaultDays   = 30
	aiUsageDaysParam     = "days"
	aiUsageProfileParam  = "profile"
	aiUsageDateFormatStr = "2006-01-02"
	// aiUsageHiddenCredential is the credential of a usage line whose key the
	// caller may not see: a teammate's own.
	aiUsageHiddenCredential = "creator"
)

// Response types of the AI proxy routes. ai_proxy.info and sandbox.ai_usage are
// the v1 API's; the others follow its style and are listed in docs/api.md.
const (
	TypeAIProxyInfo         = "ai_proxy.info"
	TypeAIProxyUpdated      = "ai_proxy.updated"
	TypeAIUsage             = "ai_usage.info"
	TypeSandboxAIUsage      = "sandbox.ai_usage"
	TypeSandboxAIAccessDone = "sandbox.ai_access_updated"
)

// AIUsageStore is the persistence the AI proxy handlers consume. *db.Store
// implements it.
type AIUsageStore interface {
	AIProxySetting(ctx context.Context, owner uuid.UUID) (db.AIProxySetting, error)
	SetAIProxyEnabled(ctx context.Context, owner uuid.UUID, enabled bool) (db.AIProxySetting, error)
	AIProxyGuestURL() string
	ReadAIUsage(ctx context.Context, r db.AIUsageRead) ([]db.AIUsageSandbox, error)
	SandboxAIState(ctx context.Context, owner uuid.UUID, sandboxID string) (db.SandboxAIState, error)
	SetSandboxAIBlocked(ctx context.Context, owner uuid.UUID, sandboxID string, blocked bool) error
	CredentialProfileByRef(ctx context.Context, owner uuid.UUID, ref string) (db.CredentialProfileView, error)
	PersonOrg(ctx context.Context, person, org uuid.UUID) (db.OrgMembership, error)
}

var _ AIUsageStore = (*db.Store)(nil)

// AIUsageOptions configures the AI proxy handlers.
type AIUsageOptions struct {
	// Store is the persistence. Required.
	Store AIUsageStore
	// Logger receives operational failures. Nil discards them.
	Logger *slog.Logger
	// Now is the clock. Nil: time.Now.
	Now func() time.Time
}

// AIUsageHandlers serves the AI proxy routes.
type AIUsageHandlers struct {
	store  AIUsageStore
	logger *slog.Logger
	now    func() time.Time
}

// NewAIUsageHandlers validates options. Register the routes with
// [RegisterAIUsage].
func NewAIUsageHandlers(o AIUsageOptions) (*AIUsageHandlers, error) {
	if o.Store == nil {
		return nil, errors.New("api: ai usage needs a store")
	}
	h := &AIUsageHandlers{store: o.Store, logger: o.Logger, now: o.Now}
	if h.logger == nil {
		h.logger = slog.New(slog.DiscardHandler)
	}
	if h.now == nil {
		h.now = time.Now
	}
	return h, nil
}

func (h *AIUsageHandlers) routes() []environmentRoute {
	routes := []environmentRoute{
		{"GET " + PathAIProxy, h.getProxy},
		{"PUT " + PathAIProxy, h.putProxy},
		{"GET " + PathAIUsage, h.getUsage},
		{"GET " + PathSandboxAIUsage, h.getSandboxUsage},
		{"PUT " + PathSandboxAIAccess, h.putAccess},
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

// AIUsageRoutePatterns returns the patterns [RegisterAIUsage] registers.
func AIUsageRoutePatterns() []string {
	var h *AIUsageHandlers // routes does not read it
	routes := h.routes()
	out := make([]string, len(routes))
	for i, route := range routes {
		out[i] = route.pattern
	}
	return out
}

// RegisterAIUsage adds the AI proxy routes to mux.
func RegisterAIUsage(mux authz.Mux, h *AIUsageHandlers) {
	for _, route := range h.routes() {
		mux.HandleFunc(route.pattern, route.handler)
	}
}

// AIProxyPricing is the price of the proxy. It is 0 in both members: this
// server does not charge.
type AIProxyPricing struct {
	DailyDollars           float64 `json:"dailyDollars"`
	DollarsPer1000Requests float64 `json:"dollarsPer1000Requests"`
}

// AIProxyResponse answers GET and PUT /ai-proxy.
type AIProxyResponse struct {
	SuccessBase
	Success   bool           `json:"success"`
	AccountID string         `json:"accountId"`
	Org       bool           `json:"org"`
	Enabled   bool           `json:"enabled"`
	EnabledAt *time.Time     `json:"enabledAt"`
	Pricing   AIProxyPricing `json:"pricing"`
	// ProxyURL is the base URL sandboxes call; empty when the server's proxy
	// mode is off.
	ProxyURL string `json:"proxyUrl"`
}

// AIUsageTotals are the counters of a row or a sum of rows.
type AIUsageTotals struct {
	Requests         int64 `json:"requests"`
	Errors           int64 `json:"errors"`
	InputTokens      int64 `json:"inputTokens"`
	OutputTokens     int64 `json:"outputTokens"`
	CacheReadTokens  int64 `json:"cacheReadTokens"`
	CacheWriteTokens int64 `json:"cacheWriteTokens"`
}

// AIUsageRowWire is one day, credential and model.
type AIUsageRowWire struct {
	Day        string `json:"day"`
	Credential string `json:"credential"`
	Model      string `json:"model"`
	AIUsageTotals
}

// SandboxAIUsageWire is one sandbox in the account's usage. SandboxID and Name
// are null for the entry that sums the sandboxes that were deleted.
type SandboxAIUsageWire struct {
	SandboxID *string          `json:"sandboxId"`
	Name      *string          `json:"name"`
	Blocked   bool             `json:"blocked"`
	Usage     []AIUsageRowWire `json:"usage"`
	Totals    AIUsageTotals    `json:"totals"`
	Dollars   float64          `json:"dollars"`
}

// AccountAIUsageResponse answers GET /ai-usage.
type AccountAIUsageResponse struct {
	SuccessBase
	AccountID *string              `json:"accountId"`
	ProfileID *string              `json:"profileId"`
	Since     string               `json:"since"`
	Sandboxes []SandboxAIUsageWire `json:"sandboxes"`
	Usage     []AIUsageRowWire     `json:"usage"`
	Totals    AIUsageTotals        `json:"totals"`
	Dollars   float64              `json:"dollars"`
}

// SandboxAIUsageResponse answers GET /sandboxes/{id}/ai-usage.
type SandboxAIUsageResponse struct {
	SuccessBase
	SandboxID           string           `json:"sandboxId"`
	Blocked             bool             `json:"blocked"`
	Proxied             bool             `json:"proxied"`
	CredentialProfileID *string          `json:"credentialProfileId"`
	Since               string           `json:"since"`
	Usage               []AIUsageRowWire `json:"usage"`
	Totals              AIUsageTotals    `json:"totals"`
	Dollars             float64          `json:"dollars"`
}

// SandboxAIAccessResponse answers PUT /sandboxes/{id}/ai-access.
type SandboxAIAccessResponse struct {
	SuccessBase
	Success   bool   `json:"success"`
	SandboxID string `json:"sandboxId"`
	Blocked   bool   `json:"blocked"`
}

func (h *AIUsageHandlers) fail(w http.ResponseWriter, r *http.Request, op string, err error) {
	ctx := r.Context()
	if ctx.Err() != nil {
		return
	}
	if errors.Is(err, db.ErrNotFound) {
		apierr.WriteError(w, r, coreNotFound())
		return
	}
	h.logger.ErrorContext(ctx, "api: ai proxy route failed", "op", op, "error", coreErrorName(err))
	apierr.WriteError(w, r, coreInternal())
}

func (h *AIUsageHandlers) proxyAnswer(owner uuid.UUID, s db.AIProxySetting) AIProxyResponse {
	out := AIProxyResponse{
		Success: true, AccountID: owner.String(), Enabled: s.Enabled, ProxyURL: h.store.AIProxyGuestURL(),
	}
	if s.EnabledAt != nil {
		out.EnabledAt = new(s.EnabledAt.UTC())
	}
	return out
}

func (h *AIUsageHandlers) getProxy(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	s, err := h.store.AIProxySetting(r.Context(), owner)
	if err != nil {
		h.fail(w, r, "read ai proxy", err)
		return
	}
	apierr.Write(w, http.StatusOK, TypeAIProxyInfo, h.proxyAnswer(owner, s))
}

func (h *AIUsageHandlers) putProxy(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	var body struct {
		Enabled *bool `json:"enabled"`
	}
	if apiErr := agentReadBody(r, &body, false); apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	if body.Enabled == nil {
		apierr.WriteError(w, r, coreInvalidJSON("enabled is required"))
		return
	}
	s, err := h.store.SetAIProxyEnabled(r.Context(), owner, *body.Enabled)
	if err != nil {
		h.fail(w, r, "set ai proxy", err)
		return
	}
	apierr.Write(w, http.StatusOK, TypeAIProxyUpdated, h.proxyAnswer(owner, s))
}

// aiUsageSince reads the days of the query and returns the first day included
// (today is day 1), and the first day as text.
func (h *AIUsageHandlers) aiUsageSince(r *http.Request, allowProfile bool) (time.Time, string, *apierr.Error) {
	values, apiErr := coreParseQuery(r)
	if apiErr != nil {
		return time.Time{}, "", apiErr
	}
	for name := range values {
		switch {
		case name == aiUsageDaysParam, name == aiUsageProfileParam && allowProfile:
		default:
			return time.Time{}, "", coreInvalidQuery(name, "unsupported query parameter")
		}
	}
	days := aiUsageDefaultDays
	if v, ok := values[aiUsageDaysParam]; ok {
		if len(v) != 1 {
			return time.Time{}, "", coreInvalidQuery(aiUsageDaysParam, "given more than once")
		}
		n, err := strconv.Atoi(v[0])
		if err != nil || n < 1 || n > db.AIUsageMaxDays {
			return time.Time{}, "", coreInvalidQuery(aiUsageDaysParam, "must be an integer from 1 to "+strconv.Itoa(db.AIUsageMaxDays))
		}
		days = n
	}
	since := db.UTCDay(h.now()).AddDate(0, 0, -(days - 1))
	return since, since.Format(aiUsageDateFormatStr), nil
}

func wireUsageLines(lines []db.AIUsageLine) []AIUsageRowWire {
	out := make([]AIUsageRowWire, len(lines))
	for i, l := range lines {
		out[i] = AIUsageRowWire{Day: l.Day.Format(aiUsageDateFormatStr), Credential: l.Credential, Model: l.Model, AIUsageTotals: wireTotals(l.AIUsageCounters)}
	}
	return out
}

func wireTotals(c db.AIUsageCounters) AIUsageTotals {
	return AIUsageTotals{Requests: c.Requests, Errors: c.Errors, InputTokens: c.InputTokens,
		OutputTokens: c.OutputTokens, CacheReadTokens: c.CacheReadTokens, CacheWriteTokens: c.CacheWriteTokens}
}

// sumLines adds the counters of lines.
func sumLines(lines []db.AIUsageLine) db.AIUsageCounters {
	var total db.AIUsageCounters
	for _, l := range lines {
		total = total.Add(l.AIUsageCounters)
	}
	return total
}

func (h *AIUsageHandlers) getUsage(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	since, sinceText, apiErr := h.aiUsageSince(r, true)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	scope, apiErr := listScope(r, false)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	ctx := r.Context()
	read := db.AIUsageRead{Since: since, Wallet: owner, Scope: scope}
	out := AccountAIUsageResponse{Since: sinceText, Sandboxes: []SandboxAIUsageWire{}, Usage: []AIUsageRowWire{}}
	if ref := r.URL.Query().Get(aiUsageProfileParam); ref != "" {
		// A profile the caller does not manage is a profile that does not exist.
		p, err := h.store.CredentialProfileByRef(ctx, owner, ref)
		if errors.Is(err, db.ErrNotFound) {
			apierr.WriteError(w, r, apierr.New(http.StatusNotFound, apierr.CodeCredentialProfileNotFound, "credential profile not found"))
			return
		}
		if err != nil {
			h.fail(w, r, "read ai usage", err)
			return
		}
		read.Profile = p.ID
		out.ProfileID = new(p.ID.String())
	} else {
		out.AccountID = new(owner.String())
	}
	sandboxes, err := h.store.ReadAIUsage(ctx, read)
	if err != nil {
		h.fail(w, r, "read ai usage", err)
		return
	}
	var all []db.AIUsageLine
	for _, s := range sandboxes {
		ws := SandboxAIUsageWire{Blocked: s.Blocked, Usage: wireUsageLines(s.Lines), Totals: wireTotals(sumLines(s.Lines))}
		if !s.Deleted {
			ws.SandboxID = new(s.SandboxID)
			if !s.Unnamed {
				ws.Name = new(s.Name)
			}
		}
		out.Sandboxes = append(out.Sandboxes, ws)
		for _, l := range s.Lines {
			all = mergeUsageLine(all, l)
		}
	}
	out.Usage = wireUsageLines(all)
	out.Totals = wireTotals(sumLines(all))
	apierr.Write(w, http.StatusOK, TypeAIUsage, out)
}

// mergeUsageLine adds l to lines, summing it into the line of the same day,
// credential and model, so that the account's usage is by day and not by
// sandbox. The order is that of the first sight: days ascend already.
func mergeUsageLine(lines []db.AIUsageLine, l db.AIUsageLine) []db.AIUsageLine {
	for i := range lines {
		if lines[i].Day.Equal(l.Day) && lines[i].Credential == l.Credential && lines[i].Model == l.Model {
			lines[i].AIUsageCounters = lines[i].AIUsageCounters.Add(l.AIUsageCounters)
			return lines
		}
	}
	return append(lines, l)
}

// seesAllKeys reports whether person is told which key paid for every request
// of a sandbox of wallet: on their own account, or as the organization's owner
// or admin. Anyone else is told about their own keys only.
func (h *AIUsageHandlers) seesAllKeys(ctx context.Context, person, wallet uuid.UUID) (bool, error) {
	if person == wallet {
		return true, nil
	}
	membership, err := h.store.PersonOrg(ctx, person, wallet)
	if errors.Is(err, db.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return membership.Role.Manages(), nil
}

func (h *AIUsageHandlers) getSandboxUsage(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	person, apiErr := corePerson(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	since, sinceText, apiErr := h.aiUsageSince(r, false)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	ctx := r.Context()
	id := r.PathValue(ParamSandboxID)
	state, err := h.store.SandboxAIState(ctx, owner, id)
	if err != nil {
		h.fail(w, r, "read sandbox ai state", err)
		return
	}
	sandboxes, err := h.store.ReadAIUsage(ctx, db.AIUsageRead{Since: since, Wallet: owner, Sandbox: id})
	if err != nil {
		h.fail(w, r, "read sandbox ai usage", err)
		return
	}
	all, err := h.seesAllKeys(ctx, person, owner)
	if err != nil {
		h.fail(w, r, "read org membership", err)
		return
	}
	seesKeyOf := func(payer uuid.UUID) bool { return all || payer == person }
	var lines []db.AIUsageLine
	for _, s := range sandboxes {
		for _, l := range s.Lines {
			if !seesKeyOf(l.Payer) {
				l.Credential = aiUsageHiddenCredential
			}
			lines = mergeUsageLine(lines, l)
		}
	}
	// A hidden credential changes where its line sorts.
	slices.SortFunc(lines, func(a, b db.AIUsageLine) int {
		return cmp.Or(a.Day.Compare(b.Day), cmp.Compare(a.Credential, b.Credential), cmp.Compare(a.Model, b.Model))
	})
	out := SandboxAIUsageResponse{
		SandboxID: id, Blocked: state.Blocked, Proxied: state.Proxied, Since: sinceText,
		Usage: wireUsageLines(lines), Totals: wireTotals(sumLines(lines)),
	}
	if state.Profile != uuid.Nil() && seesKeyOf(state.ProfileOwner) {
		out.CredentialProfileID = new(state.Profile.String())
	}
	apierr.Write(w, http.StatusOK, TypeSandboxAIUsage, out)
}

func (h *AIUsageHandlers) putAccess(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	var body struct {
		Blocked *bool `json:"blocked"`
	}
	if apiErr := agentReadBody(r, &body, false); apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	if body.Blocked == nil {
		apierr.WriteError(w, r, coreInvalidJSON("blocked is required"))
		return
	}
	id := r.PathValue(ParamSandboxID)
	if err := h.store.SetSandboxAIBlocked(r.Context(), owner, id, *body.Blocked); err != nil {
		h.fail(w, r, "set sandbox ai access", err)
		return
	}
	apierr.Write(w, http.StatusOK, TypeSandboxAIAccessDone, SandboxAIAccessResponse{Success: true, SandboxID: id, Blocked: *body.Blocked})
}
