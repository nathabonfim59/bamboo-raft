package api

// POST /api/v1/environments/{environmentId}/upgrade: moves the caller's sandboxes
// of this environment (in an org, those they made) to its latest version. The running ones get it at once, the
// stopped ones when they next resume. The answer has numbers only (what became of
// one sandbox is an event of it) and takes up to about two minutes: the request
// waits for the jobs that put the new version in force (internal/envupgrade).
//
// The accepted work does not depend on the request: a client that goes away, or
// an API process that dies, leaves the jobs to run, and a repeat of the request
// counts only what is still older than the target.

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"io"
	"net/http"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/envupgrade"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

// MaxUpgradeAgentIDs is the most sandbox ids one upgrade request may name.
const MaxUpgradeAgentIDs = 1000

// EnvironmentUpgrader runs an upgrade request. *envupgrade.Runner implements it.
type EnvironmentUpgrader interface {
	Run(ctx context.Context, req db.UpgradeRequest, accepted func(db.UpgradeAccepted)) (envupgrade.Result, error)
}

var _ EnvironmentUpgrader = (*envupgrade.Runner)(nil)

// EnvironmentUpgradeResponse answers the upgrade route. Upgraded is the sum of
// UpgradedLive and UpgradedStopped; LatestVersionID is the version they were moved
// to.
type EnvironmentUpgradeResponse struct {
	SuccessBase
	Success         bool   `json:"success"`
	Upgraded        int    `json:"upgraded"`
	UpgradedLive    int    `json:"upgradedLive"`
	UpgradedStopped int    `json:"upgradedStopped"`
	Failed          int    `json:"failed"`
	LatestVersionID string `json:"latestVersionId"`
}

// upgradeBody is the optional request body.
type upgradeBody struct {
	AgentIDs jsontext.Value `json:"agentIds,omitzero"`
}

// parseUpgradeBody reads the optional body: none, or an object whose agentIds is
// absent or null (every sandbox) or a list of at most 1000 well formed sandbox
// ids. given reports that a list was sent, which may be empty.
func parseUpgradeBody(r *http.Request) (agentIDs []string, given bool, _ *apierr.Error) {
	if r.Body == nil {
		return nil, false, nil
	}
	raw, err := io.ReadAll(http.MaxBytesReader(nil, r.Body, MaxJSONBodyBytes))
	if err != nil {
		return nil, false, coreInvalidJSON("request body could not be read")
	}
	if len(raw) == 0 {
		return nil, false, nil
	}
	if apiErr := coreRequireJSONMedia(r); apiErr != nil {
		return nil, false, apiErr
	}
	if !coreJSONObject(raw) {
		return nil, false, coreInvalidJSON("request body must be a JSON object")
	}
	var body upgradeBody
	if apiErr := environmentDecode(raw, &body); apiErr != nil {
		return nil, false, apiErr
	}
	if len(body.AgentIDs) == 0 || string(body.AgentIDs) == "null" {
		return nil, false, nil
	}
	if err := json.Unmarshal(body.AgentIDs, &agentIDs); err != nil || agentIDs == nil {
		return nil, false, coreInvalidJSON("agentIds must be a list of sandbox ids")
	}
	if len(agentIDs) > MaxUpgradeAgentIDs {
		return nil, false, coreInvalidJSON("agentIds names more than 1000 sandboxes")
	}
	for _, id := range agentIDs {
		if !ids.ValidSandbox(id) {
			return nil, false, coreInvalidJSON("agentIds must be a list of sandbox ids")
		}
	}
	return agentIDs, true, nil
}

// upgrade serves POST /api/v1/environments/{environmentId}/upgrade.
func (h *EnvironmentHandlers) upgrade(w http.ResponseWriter, r *http.Request) {
	owner, id, apiErr := environmentTarget(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	agentIDs, given, apiErr := parseUpgradeBody(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	if h.upgrader == nil {
		apierr.WriteError(w, r, coreNotFound())
		return
	}
	// The accepted work goes on without the client.
	ctx := context.WithoutCancel(r.Context())
	// The record of the change is written when the work is accepted: it exists
	// whatever becomes of the wait.
	req := db.UpgradeRequest{Owner: owner, Environment: id, AgentIDs: agentIDs, AgentIDsGiven: given}
	// In an org, whatever their role, a caller upgrades their own sandboxes.
	if user := requestEnvUser(r); user != nil {
		req.CreatedBy = user.person
	}
	res, err := h.upgrader.Run(ctx, req, func(acc db.UpgradeAccepted) {
		h.audit(ctx, owner, id, acc.Target.Number, "environment.upgrade", "")
	})
	switch {
	case errors.Is(err, db.ErrNotFound), errors.Is(err, db.ErrUnknownAgent):
		apierr.WriteError(w, r, coreNotFound())
		return
	case db.IsLockTimeout(err):
		apierr.WriteError(w, r, sandboxBusy(ctx, h.logger, "upgrade environment"))
		return
	case err != nil:
		h.fail(w, r, "upgrade environment", err)
		return
	}
	apierr.Write(w, http.StatusOK, TypeEnvironmentUpgraded, EnvironmentUpgradeResponse{
		SuccessBase: success(TypeEnvironmentUpgraded), Success: true,
		Upgraded: res.Upgraded(), UpgradedLive: res.Live, UpgradedStopped: res.Stopped, Failed: res.Failed,
		LatestVersionID: res.Target.ID.String(),
	})
}
