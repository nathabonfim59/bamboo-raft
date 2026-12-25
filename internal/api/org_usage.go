package api

// Machine time by member: what each person's sandboxes of an org used, from the
// usage periods, which outlive both the sandbox and the membership. The store
// decides whose entries the caller gets.

import (
	"net/http"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// MemberUsageInfo is one person's machine time in an org. Of someone who left it
// holds the account id and the figures: Name is null.
type MemberUsageInfo struct {
	ID      string  `json:"id"`
	Name    *string `json:"name"`
	Former  bool    `json:"former"`
	Seconds int64   `json:"seconds"`
	Dollars float64 `json:"dollars"`
}

// OrgUsageResponse answers GET /api/bbraft/orgs/{org}/usage.
type OrgUsageResponse struct {
	SuccessBase
	OrgID            string            `json:"orgId"`
	Since            time.Time         `json:"since"`
	Until            time.Time         `json:"until"`
	SecondsPerDollar int64             `json:"secondsPerDollar"`
	Members          []MemberUsageInfo `json:"members"`
}

// orgUsage serves GET /api/bbraft/orgs/{org}/usage, from the start of this month
// (UTC) to now unless the query says otherwise. The figures cover sandboxes a
// limited key cannot reach, so such a key is refused.
func (h *MemberHandlers) orgUsage(w http.ResponseWriter, r *http.Request) {
	person, org, ok := h.request(w, r, h.writer)
	if !ok {
		return
	}
	since, until, apiErr := usageWindow(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	now := h.now().UTC()
	if until.IsZero() || until.After(now) {
		until = now
	}
	if since.IsZero() {
		since = monthStart(now)
	}
	if since.After(until) {
		apierr.WriteError(w, r, coreInvalidQuery(usageSinceParam, "is after until"))
		return
	}
	usage, since, err := h.store.OrgUsage(r.Context(), person, org, since, until)
	if err != nil {
		h.fail(w, r, "read org usage", err)
		return
	}
	response := OrgUsageResponse{
		SuccessBase: success(TypeOrgUsage), OrgID: db.OrgWireID(org), Since: since, Until: until,
		SecondsPerDollar: h.secondsPerDollar, Members: []MemberUsageInfo{},
	}
	for _, m := range usage {
		info := MemberUsageInfo{ID: m.ID.String(), Former: m.Former, Seconds: billableSeconds(m.Meter)}
		if !m.Former {
			info.Name = new(m.Name)
		}
		info.Dollars = dollarsFor(info.Seconds, h.secondsPerDollar)
		response.Members = append(response.Members, info)
	}
	apierr.Write(w, http.StatusOK, TypeOrgUsage, response)
}
