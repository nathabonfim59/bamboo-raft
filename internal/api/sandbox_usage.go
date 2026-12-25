package api

// Machine time: what the usage periods (internal/db/usage_periods.go) become on
// the wire, for GET /sandboxes/{id}/usage, include=cost and include=deletedCost
// on the sandbox list, and include=cost on the API keys. Seconds are billable
// machine-seconds, each machine type's multiplier applied; dollars are those
// seconds at the server's price, and 0 on a server without one.

import (
	"context"
	"math"
	"net/http"
	"strconv"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/machinetype"
)

// PathSandboxUsage is the usage of one sandbox.
const PathSandboxUsage = "/api/v1/sandboxes/{sandboxId}/usage"

// TypeSandboxUsage is the response type of [PathSandboxUsage].
const TypeSandboxUsage = "sandbox.usage"

// Query parameters of [PathSandboxUsage].
const (
	usageSinceParam = "since"
	usageUntilParam = "until"
)

// maxUsageEpoch is the last second of year 9999, the latest a time is written
// as in an answer.
const maxUsageEpoch = 253402300799

// UsageReader reads usage periods. *db.Store implements it; a server whose
// store does not leaves cost out and has no usage route.
type UsageReader interface {
	SandboxUsage(ctx context.Context, owner uuid.UUID, sandboxIDs []string, since, until time.Time) (map[string]db.UsageMeter, error)
	DeletedSandboxUsage(ctx context.Context, owner uuid.UUID, since, until time.Time) (db.UsageMeter, error)
	KeptSandboxUsage(ctx context.Context, owner uuid.UUID, sandboxID string, since, until time.Time) (db.UsageMeter, time.Time, error)
}

var _ UsageReader = (*db.Store)(nil)

// SandboxUsageResponse answers GET /sandboxes/{id}/usage.
type SandboxUsageResponse struct {
	SuccessBase
	SandboxID         string    `json:"sandboxId"`
	SandboxType       string    `json:"sandboxType"`
	BillingMultiplier float64   `json:"billingMultiplier"`
	Since             time.Time `json:"since"`
	Until             time.Time `json:"until"`
	Seconds           int64     `json:"seconds"`
	Dollars           float64   `json:"dollars"`
	SecondsPerDollar  int64     `json:"secondsPerDollar"`
	Running           bool      `json:"running"`
}

// billableSeconds is the meter's machine time, each type at its multiplier,
// rounded down once. A type this build does not know counts as it is.
func billableSeconds(m db.UsageMeter) int64 {
	var total float64
	for name, seconds := range m.Seconds {
		multiplier := 1.0
		if t, ok := machinetype.Lookup(name); ok {
			multiplier = t.BillingMultiplier
		}
		total += seconds * multiplier
	}
	// The multiplier 50/9 has no exact value: 9 seconds of it must count 50.
	return int64(math.Floor(total + 1e-6))
}

// dollarsFor is the price of seconds, to the millionth of a dollar; 0 without a
// price.
func dollarsFor(seconds, secondsPerDollar int64) float64 {
	if secondsPerDollar <= 0 {
		return 0
	}
	return math.Round(float64(seconds)/float64(secondsPerDollar)*1e6) / 1e6
}

// monthStart is the first moment of now's calendar month in UTC, where the
// month's figures start.
func monthStart(now time.Time) time.Time {
	utc := now.UTC()
	return time.Date(utc.Year(), utc.Month(), 1, 0, 0, 0, 0, time.UTC)
}

// machineCost is the cost member of a figure measured from since.
func machineCost(m db.UsageMeter, since time.Time, secondsPerDollar int64) Cost {
	seconds := billableSeconds(m)
	return Cost{Since: since, Seconds: seconds, Dollars: dollarsFor(seconds, secondsPerDollar)}
}

// includeCost sets what include= asks of this month's machine time: cost on each
// view, and on the answer that of the wallet's deleted sandboxes. A key limited
// to some sandboxes or environments gets no figure for the deleted ones, which
// its limit cannot be checked against.
func (h *coreHandlers) includeCost(ctx context.Context, owner uuid.UUID, inc SandboxIncludes, views []Sandbox, rows []db.Sandbox, out *SandboxListResponse) error {
	reader, ok := h.store.(UsageReader)
	if !ok || !inc.Cost && !inc.DeletedCost {
		return nil
	}
	now := h.now()
	since := monthStart(now)
	if inc.Cost && len(rows) > 0 {
		ids := make([]string, len(rows))
		for i, row := range rows {
			ids[i] = row.ID
		}
		meters, err := reader.SandboxUsage(ctx, owner, ids, since, now)
		if err != nil {
			return err
		}
		for i, row := range rows {
			views[i].Cost = new(machineCost(meters[row.ID], since, h.secondsPerDollar))
		}
	}
	if identity, _ := auth.IdentityFrom(ctx); inc.DeletedCost && !keyLimited(identity) {
		meter, err := reader.DeletedSandboxUsage(ctx, owner, since, now)
		if err != nil {
			return err
		}
		out.DeletedCost = new(machineCost(meter, since, h.secondsPerDollar))
	}
	return nil
}

// usageTime reads a since or until value: ISO 8601 (a time with its offset, or a
// date, which is its first moment in UTC) or Unix epoch seconds.
func usageTime(value string) (time.Time, bool) {
	if seconds, err := strconv.ParseInt(value, 10, 64); err == nil {
		if seconds < 0 || seconds > maxUsageEpoch {
			return time.Time{}, false
		}
		return time.Unix(seconds, 0).UTC(), true
	}
	for _, layout := range []string{time.RFC3339Nano, time.DateOnly} {
		if t, err := time.Parse(layout, value); err == nil {
			return t.UTC(), true
		}
	}
	return time.Time{}, false
}

// usageWindow reads the since and until of the query. A zero time is one the
// request left out.
func usageWindow(r *http.Request) (since, until time.Time, apiErr *apierr.Error) {
	values, apiErr := coreParseQuery(r)
	if apiErr != nil {
		return since, until, apiErr
	}
	for name, given := range values {
		var into *time.Time
		switch name {
		case usageSinceParam:
			into = &since
		case usageUntilParam:
			into = &until
		default:
			return since, until, coreInvalidQuery(name, "unsupported query parameter")
		}
		if len(given) != 1 {
			return since, until, coreInvalidQuery(name, "given more than once")
		}
		t, ok := usageTime(given[0])
		if !ok {
			return since, until, coreInvalidQuery(name, "must be an ISO 8601 time or Unix epoch seconds")
		}
		*into = t
	}
	return since, until, nil
}

// sandboxUsage serves GET /api/v1/sandboxes/{sandboxId}/usage: the machine time
// of one sandbox inside a window, from its creation to now unless the query says
// otherwise. A since older than the retention of usage periods is raised, and the
// answer says from when it measured.
func (h *coreHandlers) sandboxUsage(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	since, until, apiErr := usageWindow(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	id := r.PathValue(ParamSandboxID)
	row, err := h.store.Sandbox(r.Context(), owner, id)
	if err != nil {
		if apiErr := h.storeFailure(r.Context(), "get sandbox usage", err); apiErr != nil {
			apierr.WriteError(w, r, apiErr)
		}
		return
	}
	now := h.now().UTC()
	if until.IsZero() || until.After(now) {
		until = now
	}
	if since.IsZero() {
		since = row.CreatedAt.UTC()
	}
	if since.After(until) {
		apierr.WriteError(w, r, coreInvalidQuery(usageSinceParam, "is after until"))
		return
	}
	// The route exists only over a store that is a UsageReader.
	meter, since, err := h.store.(UsageReader).KeptSandboxUsage(r.Context(), owner, id, since, until)
	if err != nil {
		if apiErr := h.storeFailure(r.Context(), "read sandbox usage", err); apiErr != nil {
			apierr.WriteError(w, r, apiErr)
		}
		return
	}
	size, ok := machinetype.Lookup(row.MachineType)
	if !ok {
		size = machinetype.Type{Name: row.MachineType, BillingMultiplier: 1}
	}
	seconds := billableSeconds(meter)
	apierr.Write(w, http.StatusOK, TypeSandboxUsage, SandboxUsageResponse{
		SandboxID: id, SandboxType: size.Name, BillingMultiplier: size.BillingMultiplier,
		Since: since, Until: until, Seconds: seconds, Dollars: dollarsFor(seconds, h.secondsPerDollar),
		SecondsPerDollar: h.secondsPerDollar, Running: meter.Open > 0,
	})
}
