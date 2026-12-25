package api

import (
	"errors"
	"log/slog"
	"math"
	"net/http"
	"net/url"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/machinetype"
	"github.com/nathabonfim59/bamboo-raft/internal/quota"
)

// PathLimits is the route of the account's limits.
const PathLimits = "/api/v1/limits"

// TypeLimitsInfo is the response type of GET /api/v1/limits.
const TypeLimitsInfo = "limits.info"

// NoLimit is the number reported where the v1 API requires an integer limit
// and the account has none.
const NoLimit = math.MaxInt32

// billingActive is the billingStatus of every account: there is no billing, so
// no account is ever held back by it.
const billingActive = "active"

// LimitsResponse is the body of GET /api/v1/limits.
type LimitsResponse struct {
	SuccessBase
	ActiveSandboxes    int      `json:"activeSandboxes"`
	ActiveStates       []string `json:"activeStates"`
	MaxActiveSandboxes int      `json:"maxActiveSandboxes"`
	// CanStart reports whether one more sandbox could be started now.
	CanStart      bool   `json:"canStart"`
	BillingStatus string `json:"billingStatus"`
	// StartBlockedReason says why CanStart is false; null when it is true.
	StartBlockedReason           *string        `json:"startBlockedReason"`
	CurrentLimits                CurrentLimits  `json:"currentLimits"`
	MaxCreationRequestsPerMinute int            `json:"maxCreationRequestsPerMinute"`
	MaxCreationRequestsPerDay    *int           `json:"maxCreationRequestsPerDay"`
	StartLimits                  *StartLimits   `json:"startLimits"`
	Starts                       StartsUsage    `json:"starts"`
	MachineTypes                 []MachineLimit `json:"machineTypes"`
	Unlimited                    bool           `json:"unlimited"`
	// Wallet is always null: there is nothing to pay.
	Wallet *struct{} `json:"wallet"`
	// MaxTTLSeconds is the longest ttlSeconds the profile allows a sandbox;
	// null when it is not capped.
	MaxTTLSeconds *int `json:"maxTtlSeconds"`
	// MaxSnapshots is the most saved snapshots the account may keep; null
	// when it is not capped.
	MaxSnapshots *int `json:"maxSnapshots"`
	// TeamID is the wire id of the org whose limits these are; absent for the
	// personal wallet.
	TeamID string `json:"teamId,omitzero"`
	// TeamRole is the caller's role in that org; present with TeamID.
	TeamRole string `json:"teamRole,omitzero"`
}

// CurrentLimits are the limits that apply to the account.
type CurrentLimits struct {
	ActiveSandboxes         int  `json:"activeSandboxes"`
	CreationRatePerMinute   int  `json:"creationRatePerMinute"`
	CreationRequestsPerHour *int `json:"creationRequestsPerHour"`
	CreationRequestsPerDay  *int `json:"creationRequestsPerDay"`
}

// StartLimits are the caps on sandbox starts. A window without a cap is left
// out.
type StartLimits struct {
	PerMinute int  `json:"perMinute"`
	PerHour   *int `json:"perHour,omitzero"`
	PerDay    *int `json:"perDay,omitzero"`
}

// StartsUsage is what is left of each sliding start window; a window without a
// cap is null.
type StartsUsage struct {
	Unlimited bool         `json:"unlimited"`
	Minute    *StartWindow `json:"minute"`
	Hour      *StartWindow `json:"hour"`
	Day       *StartWindow `json:"day"`
}

// StartWindow is one sliding start window.
type StartWindow struct {
	Limit     int `json:"limit"`
	Used      int `json:"used"`
	Remaining int `json:"remaining"`
}

// MachineLimit says whether the account may start one machine type.
type MachineLimit struct {
	Type      string  `json:"type"`
	Available bool    `json:"available"`
	Reason    *string `json:"reason"`
}

// NewLimitsResponse describes usage.
func NewLimitsResponse(usage quota.Usage) LimitsResponse {
	p := usage.Profile
	out := LimitsResponse{
		SuccessBase:     success(TypeLimitsInfo),
		ActiveSandboxes: usage.Active,
		ActiveStates:    db.ActiveSandboxStates(),
		CanStart:        true,
		BillingStatus:   billingActive,
		Unlimited:       p.Unlimited,
		Starts:          StartsUsage{Unlimited: p.Unlimited},
		MaxTTLSeconds:   p.MaxTTLSeconds,
		MaxSnapshots:    p.MaxSnapshots,
	}
	for _, t := range machinetype.All {
		limit := MachineLimit{Type: t.Name, Available: p.AllowsMachineType(t.Name)}
		if !limit.Available {
			limit.Reason = new("this account's quota profile does not allow it")
		}
		out.MachineTypes = append(out.MachineTypes, limit)
	}
	if p.Unlimited {
		out.MaxActiveSandboxes = NoLimit
		out.MaxCreationRequestsPerMinute = NoLimit
		out.CurrentLimits = CurrentLimits{ActiveSandboxes: NoLimit, CreationRatePerMinute: NoLimit}
		return out
	}
	out.MaxActiveSandboxes = p.ActiveSandboxes
	out.MaxCreationRequestsPerMinute = p.StartsPerMinute
	out.MaxCreationRequestsPerDay = p.StartsPerDay
	out.CurrentLimits = CurrentLimits{
		ActiveSandboxes:         p.ActiveSandboxes,
		CreationRatePerMinute:   p.StartsPerMinute,
		CreationRequestsPerHour: p.StartsPerHour,
		CreationRequestsPerDay:  p.StartsPerDay,
	}
	out.StartLimits = &StartLimits{PerMinute: p.StartsPerMinute, PerHour: p.StartsPerHour, PerDay: p.StartsPerDay}
	var blocked string
	if usage.Active >= p.ActiveSandboxes {
		blocked = "the active sandbox limit is reached"
	}
	for _, w := range usage.Windows() {
		window := &StartWindow{Limit: w.Limit, Used: w.Used, Remaining: w.Remaining()}
		switch w.Name {
		case "minute":
			out.Starts.Minute = window
		case "hour":
			out.Starts.Hour = window
		case "day":
			out.Starts.Day = window
		}
		if window.Remaining == 0 && blocked == "" {
			blocked = "the start limit per " + w.Name + " is reached"
		}
	}
	if blocked != "" {
		out.CanStart = false
		out.StartBlockedReason = &blocked
	}
	return out
}

// LimitsOptions configures [NewLimits].
type LimitsOptions struct {
	Store QuotaReader
	// Wallets picks the wallet a request reads the limits of. Required.
	Wallets *WalletResolver
	// Logger receives failures; nil discards them.
	Logger *slog.Logger
}

// Limits serves the account's limits and describes them on the routes that
// start sandboxes.
type Limits struct {
	store   QuotaReader
	wallets *WalletResolver
	logger  *slog.Logger
}

// NewLimits returns the limits handlers.
func NewLimits(options LimitsOptions) (*Limits, error) {
	if options.Store == nil {
		return nil, errors.New("api: limits handlers need a store")
	}
	if options.Wallets == nil {
		return nil, errors.New("api: limits handlers need a wallet resolver")
	}
	logger := options.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &Limits{store: options.Store, wallets: options.Wallets, logger: logger}, nil
}

// RegisterLimits adds GET /api/v1/limits to mux.
func RegisterLimits(mux authz.Mux, l *Limits) {
	mux.HandleFunc("GET "+PathLimits, l.get)
}

// get serves GET /api/v1/limits: the limits of the wallet a create would bill.
// The wallet is the org or teamId query parameter (teamId wins), else the org
// header, else the key's org, else the active wallet, else personal.
func (l *Limits) get(w http.ResponseWriter, r *http.Request) {
	values, apiErr := coreParseQuery(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	wallet, apiErr := l.wallets.Resolve(r, WalletNames{
		QueryOrg: queryValue(values, "org"), QueryTeamID: queryValue(values, "teamId"),
	})
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	usage, err := l.store.QuotaUsage(r.Context(), wallet.ID)
	if err != nil {
		if r.Context().Err() != nil {
			return
		}
		l.logger.ErrorContext(r.Context(), "api: limits failed", "error", coreErrorName(err))
		apierr.WriteError(w, r, coreInternal())
		return
	}
	response := NewLimitsResponse(usage)
	if wallet.Org != nil {
		response.TeamID, response.TeamRole = wallet.TeamID(), string(wallet.Org.Role)
	}
	apierr.Write(w, http.StatusOK, TypeLimitsInfo, response)
}

// queryValue is the first value of a query parameter, nil when it is absent.
func queryValue(values url.Values, name string) *string {
	if v, ok := values[name]; ok && len(v) > 0 {
		return &v[0]
	}
	return nil
}
