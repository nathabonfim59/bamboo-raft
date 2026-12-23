package api_test

import (
	"net/http"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// TestCoreHealthCompat: get and list always carry health, healthReason and
// degradedSince, and both an ok and a degraded sandbox validate.
func TestCoreHealthCompat(t *testing.T) {
	validators := coreCompatValidators(t)
	since := coreCompatTime.Add(-time.Minute)
	sinceText := since.UTC().Format(time.RFC3339Nano)

	for _, tc := range []struct {
		name                          string
		state                         db.SandboxState
		degraded                      *db.Degradation
		wantHealth                    string
		wantReason, wantDegradedSince any
	}{
		{name: "ok", state: db.StateReady, wantHealth: "ok"},
		{name: "ok while stopped", state: db.StateArchived, wantHealth: "ok"},
		{
			name: "degraded", state: db.StateRunning,
			degraded:   &db.Degradation{Reason: "network_unreachable", Since: since},
			wantHealth: "degraded", wantReason: "network_unreachable", wantDegradedSince: sinceText,
		},
		{
			name: "degraded without a reason", state: db.StateIdle,
			degraded:   &db.Degradation{Since: since},
			wantHealth: "degraded", wantDegradedSince: sinceText,
		},
		// The database clears health when the machine goes; a row that
		// still had it must not report it.
		{
			name: "no machine, no degradation", state: db.StateArchived,
			degraded:   &db.Degradation{Reason: "network_unreachable", Since: since},
			wantHealth: "ok",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := coreCompatSandbox()
			row.State = tc.state
			row.Degraded = tc.degraded
			handlers := coreHydrationHandlers(t, coreHydrationStore(row), nil)

			get := coreCompatRequest(http.MethodGet, api.PathSandbox, "", coreCompatOwner)
			get.SetPathValue(api.ParamSandboxID, row.ID)
			list := coreCompatRequest(http.MethodGet, api.PathSandboxes, "", coreCompatOwner)
			for operation, fetch := range map[string]func() map[string]any{
				"get": func() map[string]any {
					rec := coreCompatServe(handlers.GetSandbox, get)
					coreCompatAssert(t, validators, "get", http.StatusOK, rec)
					return coreHydrationSandboxJSON(t, rec)
				},
				"list": func() map[string]any {
					rec := coreCompatServe(handlers.ListSandboxes, list)
					coreCompatAssert(t, validators, "sandboxes", http.StatusOK, rec)
					return coreHydrationSandboxJSON(t, rec)
				},
			} {
				sandbox := fetch()
				for field, want := range map[string]any{
					"health": tc.wantHealth, "healthReason": tc.wantReason, "degradedSince": tc.wantDegradedSince,
				} {
					if got, present := sandbox[field]; !present || got != want {
						t.Errorf("%s: %s = %v (present=%t), want %v", operation, field, got, present, want)
					}
				}
			}
		})
	}
}
