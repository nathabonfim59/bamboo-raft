package api

// The catalog side of the agent routes: GET /provider-models, the speed rules
// of a prompt, GET and PUT /api/bbraft/agent-settings and GET /agents/activity.
// The catalog (internal/agentcatalog) is read-only and shared; a model id that
// it does not list is forwarded to its harness, but gets no fast or ultrafast
// tier.

import (
	"errors"
	"maps"
	"net/http"
	"slices"
	"strings"

	"github.com/nathabonfim59/bamboo-raft/internal/agentcatalog"
	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// Paths of the catalog routes.
const (
	PathProviderModels = "/api/v1/provider-models"
	PathAgentsActivity = "/api/v1/agents/activity"
	PathAgentSettings  = "/api/bbraft/agent-settings"
)

// Types of the catalog routes' answers.
const (
	TypeProviderModels = "provider.models"
	TypeAgentActivity  = "agent.activity"
	TypeAgentSettings  = "agent.settings"
)

// ProviderModel is one model of GET /provider-models.
type ProviderModel struct {
	ID               string   `json:"id"`
	Name             string   `json:"name"`
	ReasoningEfforts []string `json:"reasoningEfforts"`
	FastMode         bool     `json:"fastMode"`
	UltrafastMode    bool     `json:"ultrafastMode"`
}

// ProviderEntry is one harness of GET /provider-models.
type ProviderEntry struct {
	// Provider is the canonical name.
	Provider string `json:"provider"`
	// Aliases are the other names a request accepts for it.
	Aliases      []string        `json:"aliases"`
	DefaultModel string          `json:"defaultModel"`
	Models       []ProviderModel `json:"models"`
}

// ProviderModelsResponse answers GET /provider-models.
type ProviderModelsResponse struct {
	SuccessBase
	Providers []ProviderEntry `json:"providers"`
}

func (h *AgentHandlers) providerModels(w http.ResponseWriter, r *http.Request) {
	if _, apiErr := coreOwner(r); apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	list := h.catalog.Providers()
	out := make([]ProviderEntry, len(list))
	for i, p := range list {
		models := make([]ProviderModel, len(p.Models))
		for j, m := range p.Models {
			models[j] = ProviderModel{
				ID: m.ID, Name: m.Name, ReasoningEfforts: m.ReasoningEfforts,
				FastMode: m.FastMode, UltrafastMode: m.UltrafastMode,
			}
		}
		aliases := agentcatalog.Aliases(p.Provider)
		if aliases == nil {
			aliases = []string{}
		}
		out[i] = ProviderEntry{
			Provider: string(p.Provider), Aliases: aliases, DefaultModel: p.DefaultModel, Models: models,
		}
	}
	apierr.Write(w, http.StatusOK, TypeProviderModels, ProviderModelsResponse{Providers: out})
}

// promptSpeed settles the speed of a prompt from its fast and speed fields
// and the account's saved choice.
//
//   - speed must be standard, fast, ultrafast or null.
//   - fast and speed agree when fast is true exactly for fast and ultrafast;
//     otherwise 400 invalid_speed.
//   - With neither field, the saved fast choice of the model applies (true
//     only while the catalog gives the model a fast mode; false is standard).
//   - fast or ultrafast asked by the request needs the tier in the catalog
//     entry of the model: the request's, else the account's default model for
//     the harness (the caller applies it), else the catalog's defaultModel for
//     the harness; with none known, or a model the catalog does not list, 400
//     fast_mode_not_supported or ultrafast_not_supported.
func (h *AgentHandlers) promptSpeed(settings db.AgentSettings, provider agentwire.Provider, model string, fast *bool, speed *string) (agentwire.Speed, *apierr.Error) {
	var want agentwire.Speed
	if speed != nil {
		want = agentwire.Speed(*speed)
		if !want.Valid() {
			return "", apierr.New(http.StatusBadRequest, apierr.CodeInvalidSpeed,
				"speed must be standard, fast, ultrafast or null")
		}
	}
	if fast != nil {
		fromFast := agentwire.SpeedStandard
		if *fast {
			fromFast = agentwire.SpeedFast
		}
		switch {
		case want == "":
			want = fromFast
		case *fast != (want != agentwire.SpeedStandard):
			return "", apierr.New(http.StatusBadRequest, apierr.CodeInvalidSpeed,
				"fast and speed disagree: fast is true exactly for the fast and ultrafast speeds")
		}
	}
	if want == "" {
		// Nothing asked: the saved choice for the model, when it still holds.
		if saved, ok := settings.Fast[model]; ok && model != "" {
			switch {
			case !saved:
				return agentwire.SpeedStandard, nil
			case h.catalog.Supports(provider, model, agentcatalog.TierFast):
				return agentwire.SpeedFast, nil
			}
		}
		return "", nil
	}
	// The model whose tier is checked: the request's (or the account's
	// default, already applied by the caller), else the catalog's default for
	// the harness. With none known, fast and ultrafast are refused.
	checked := model
	if checked == "" {
		checked = h.catalog.DefaultModel(provider)
	}
	if checked == "" && want != agentwire.SpeedStandard {
		code, what := apierr.CodeFastModeNotSupported, "fast mode"
		if want == agentwire.SpeedUltrafast {
			code, what = apierr.CodeUltrafastNotSupported, "ultrafast"
		}
		return "", apierr.New(http.StatusBadRequest, code,
			"no model is known for this prompt, so "+what+" cannot be checked: name a model in the prompt, "+
				"set a default model with PUT /api/bbraft/agent-settings, or set a defaultModel for this harness in the operator's catalog")
	}
	switch want {
	case agentwire.SpeedFast:
		if !h.catalog.Supports(provider, checked, agentcatalog.TierFast) {
			return "", tierRefusal(apierr.CodeFastModeNotSupported, "fast mode",
				h.catalog.WithTier(provider, agentcatalog.TierFast))
		}
	case agentwire.SpeedUltrafast:
		if !h.catalog.Supports(provider, checked, agentcatalog.TierUltrafast) {
			return "", tierRefusal(apierr.CodeUltrafastNotSupported, "ultrafast",
				h.catalog.WithTier(provider, agentcatalog.TierUltrafast))
		}
	}
	return want, nil
}

// tierRefusal is the 400 of a tier the model does not have; the message lists
// the models of the harness that do.
func tierRefusal(code, what string, models []string) *apierr.Error {
	msg := "the model does not have " + what + " (or is not in the catalog)"
	if len(models) == 0 {
		msg += "; no model of this harness has it"
	} else {
		msg += "; models with " + what + ": " + strings.Join(models, ", ")
	}
	return apierr.New(http.StatusBadRequest, code, msg)
}

// AgentSettingsBody is the body of PUT and the answer of GET agent-settings.
type AgentSettingsBody struct {
	// DefaultProvider is the canonical harness name; null when not set.
	DefaultProvider *string `json:"defaultProvider"`
	// DefaultModel is null when not set.
	DefaultModel *string `json:"defaultModel"`
	// Fast says per model id whether the fast mode is wanted.
	Fast map[string]bool `json:"fast"`
}

// AgentSettingsResponse answers GET and PUT agent-settings.
type AgentSettingsResponse struct {
	SuccessBase
	AgentSettingsBody
}

func settingsBody(s db.AgentSettings) AgentSettingsBody {
	fast := s.Fast
	if fast == nil {
		fast = map[string]bool{}
	}
	return AgentSettingsBody{
		DefaultProvider: agentNullable(string(s.DefaultProvider)),
		DefaultModel:    agentNullable(s.DefaultModel),
		Fast:            fast,
	}
}

func (h *AgentHandlers) getSettings(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	s, err := h.store.AgentSettingsOf(r.Context(), owner)
	if err != nil {
		h.agentFail(w, r, "read agent settings", err)
		return
	}
	apierr.Write(w, http.StatusOK, TypeAgentSettings, AgentSettingsResponse{AgentSettingsBody: settingsBody(s)})
}

// putSettings replaces the whole setting. A missing or null defaultProvider,
// defaultModel or fast is unset (the account then gets claude and the model of
// the harness); a provider is any accepted name and is stored canonical. Fast
// true needs a model with a fast mode in some harness's catalog entry; false
// is accepted for any model id.
func (h *AgentHandlers) putSettings(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	var body AgentSettingsBody
	if apiErr := agentReadBody(r, &body, true); apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	in := db.AgentSettings{Owner: owner, Fast: map[string]bool{}}
	if body.DefaultProvider != nil && *body.DefaultProvider != "" {
		p, ok := agentwire.ParseProvider(*body.DefaultProvider)
		if !ok {
			apierr.WriteError(w, r, agentInvalidRequest("defaultProvider is not a known harness"))
			return
		}
		in.DefaultProvider = p
	}
	if body.DefaultModel != nil {
		in.DefaultModel = *body.DefaultModel
	}
	unsupported := false
	for model, on := range body.Fast {
		in.Fast[model] = on
		if on && !h.catalog.SupportsAny(model, agentcatalog.TierFast) {
			unsupported = true
		}
	}
	if unsupported {
		apierr.WriteError(w, r, tierRefusal(apierr.CodeFastModeNotSupported, "fast mode",
			h.catalog.AnyWithTier(agentcatalog.TierFast)))
		return
	}
	if err := h.store.PutAgentSettings(r.Context(), in); err != nil {
		if r.Context().Err() == nil && errors.Is(err, db.ErrInvalidAgentSettings) {
			apierr.WriteError(w, r, agentInvalidRequest("the settings break a limit: a model id is empty, over 256 bytes or has control characters, or there are over 256 fast models"))
			return
		}
		h.agentFail(w, r, "write agent settings", err)
		return
	}
	apierr.Write(w, http.StatusOK, TypeAgentSettings, AgentSettingsResponse{AgentSettingsBody: settingsBody(in)})
}

// ActivityHarness is one harness row of GET /agents/activity.
type ActivityHarness struct {
	// Harness is the v1 activity name ([agentcatalog.ActivityName]).
	Harness    string `json:"harness"`
	Working    int    `json:"working"`
	Sandboxes  int    `json:"sandboxes"`
	Prompts    int    `json:"prompts"`
	LastUsedAt string `json:"lastUsedAt"`
}

// ActivityWorking is a running prompt of GET /agents/activity.
type ActivityWorking struct {
	SandboxID   string `json:"sandboxId"`
	SandboxName string `json:"sandboxName"`
	Harness     string `json:"harness"`
	PromptID    string `json:"promptId"`
	Prompt      string `json:"prompt"`
	StartedAt   string `json:"startedAt"`
}

// ActivityResponse answers GET /agents/activity.
type ActivityResponse struct {
	SuccessBase
	Since     string            `json:"since"`
	Harnesses []ActivityHarness `json:"harnesses"`
	Working   []ActivityWorking `json:"working"`
}

func (h *AgentHandlers) activity(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	values, apiErr := listQuery(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	if len(values) > 0 {
		apierr.WriteError(w, r, coreInvalidQuery(slices.Sorted(maps.Keys(values))[0], "unsupported query parameter"))
		return
	}
	// The answer shows the text of prompts: a conversation is its creator's.
	scope, apiErr := listScope(r, true)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	a, err := h.store.AgentActivityOf(r.Context(), owner, scope, h.now())
	if err != nil {
		h.agentFail(w, r, "read agent activity", err)
		return
	}
	out := ActivityResponse{
		Since:     *agentTime(a.Since),
		Harnesses: make([]ActivityHarness, len(a.Harnesses)),
		Working:   make([]ActivityWorking, len(a.Working)),
	}
	for i, hr := range a.Harnesses {
		out.Harnesses[i] = ActivityHarness{
			Harness: agentcatalog.ActivityName(hr.Provider), Working: hr.Working,
			Sandboxes: hr.Sandboxes, Prompts: hr.Prompts, LastUsedAt: *agentTime(hr.LastUsedAt),
		}
	}
	for i, wk := range a.Working {
		out.Working[i] = ActivityWorking{
			SandboxID: wk.SandboxID, SandboxName: wk.SandboxName, Harness: agentcatalog.ActivityName(wk.Provider),
			PromptID: wk.PromptID, Prompt: wk.Prompt, StartedAt: *agentTime(wk.StartedAt),
		}
	}
	apierr.Write(w, http.StatusOK, TypeAgentActivity, out)
}
