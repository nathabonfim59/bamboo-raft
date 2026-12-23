package cli

import (
	"context"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// dataRetentionPatchTimeout bounds a PATCH of the retention settings. Enabling
// zero data retention queues the account's archived sandboxes before the server
// answers, which it gives up on after 30 seconds.
const dataRetentionPatchTimeout = 90 * time.Second

// confirmHeader is the header every irreversible delete carries: the exact id
// of what is deleted.
const confirmHeader = "X-Ascii-Confirm-Delete"

// dataRetentionRequest is the body of PATCH /account/data-retention: exactly one
// of the three settings. Confirmation is the phrase of enabling, and is only
// ever put into this body.
type dataRetentionRequest struct {
	Enabled       *bool  `json:"enabled,omitzero"`
	SnapshotsOff  *bool  `json:"snapshotsOff,omitzero"`
	MonitoringOff *bool  `json:"monitoringOff,omitzero"`
	Confirmation  string `json:"confirmation,omitzero"`
}

// confirmedDelete is the header of a delete: it always carries the id that is in
// the path, never another value.
func confirmedDelete(id string) http.Header {
	header := http.Header{}
	header.Set(confirmHeader, id)
	return header
}

// DeleteSnapshot implements APIClient.
func (c *Client) DeleteSnapshot(ctx context.Context, id string) (api.DeletionOperationResponse, error) {
	var out api.DeletionOperationResponse
	path := "/api/v1/snapshots/" + url.PathEscape(id)
	err := c.do(ctx, http.MethodDelete, path, nil, confirmedDelete(id), nil, &out, api.TypeSnapshotDeleting)
	return out, err
}

// DeleteSandboxSnapshots implements APIClient.
func (c *Client) DeleteSandboxSnapshots(ctx context.Context, sandboxID string) (api.DeletionOperationListResponse, error) {
	var out api.DeletionOperationListResponse
	path := "/api/v1/sandboxes/" + url.PathEscape(sandboxID) + "/snapshots"
	err := c.do(ctx, http.MethodDelete, path, nil, confirmedDelete(sandboxID), nil, &out, api.TypeSnapshotDeleting)
	return out, err
}

// DeletionSteps implements APIClient.
func (c *Client) DeletionSteps(ctx context.Context, operationID string) (api.DeletionStepsResponse, error) {
	var out api.DeletionStepsResponse
	path := strings.Replace(api.PathDeletionSteps, "{operationId}", url.PathEscape(operationID), 1)
	err := c.do(ctx, http.MethodGet, path, nil, nil, nil, &out, api.TypeDeletionSteps)
	return out, err
}

// DataRetention implements APIClient.
func (c *Client) DataRetention(ctx context.Context) (api.DataRetentionResponse, error) {
	var out api.DataRetentionResponse
	err := c.do(ctx, http.MethodGet, api.PathDataRetention, nil, nil, nil, &out, api.TypeDataRetentionInfo)
	return out, err
}

// UpdateDataRetention implements APIClient.
func (c *Client) UpdateDataRetention(ctx context.Context, req dataRetentionRequest) (api.DataRetentionResponse, error) {
	var out api.DataRetentionResponse
	err := c.doLimits(ctx, callLimits{timeout: dataRetentionPatchTimeout}, http.MethodPatch, api.PathDataRetention, nil, nil, req, &out, api.TypeDataRetentionUpdated)
	return out, err
}

// DataRetentionImpact implements APIClient.
func (c *Client) DataRetentionImpact(ctx context.Context) (api.DataRetentionImpactResponse, error) {
	var out api.DataRetentionImpactResponse
	err := c.do(ctx, http.MethodGet, api.PathDataRetentionImpact, nil, nil, nil, &out, api.TypeDataRetentionImpact)
	return out, err
}

// DataRetentionOperations implements APIClient.
func (c *Client) DataRetentionOperations(ctx context.Context, query url.Values) (api.DataRetentionOperationsResponse, error) {
	var out api.DataRetentionOperationsResponse
	err := c.do(ctx, http.MethodGet, api.PathDataRetentionOperations, query, nil, nil, &out, api.TypeDataRetentionOperations)
	return out, err
}
