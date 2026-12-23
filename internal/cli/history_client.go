package cli

import (
	"context"
	"net/http"
	"net/url"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// Bounds of the calls that read a sandbox's history and processes. A page of
// output is at most 1 MiB, which base64 makes about 1.4 MiB; a live process list
// has up to 500 commands of 1000 characters, each of which may be escaped in JSON
// at up to six bytes a character.
const (
	historyResponseBytes   = 8 << 20
	processesResponseBytes = 16 << 20
)

// historyPath returns the path of one sandbox's history route.
func historyPath(sandboxID string, rest ...string) string {
	path := "/api/v1/sandboxes/" + url.PathEscape(sandboxID) + "/command-history"
	for _, part := range rest {
		path += "/" + url.PathEscape(part)
	}
	return path
}

// CommandHistory implements APIClient.
func (c *Client) CommandHistory(ctx context.Context, sandboxID string, query url.Values) (api.CommandListResponse, error) {
	var out api.CommandListResponse
	err := c.doLimits(ctx, callLimits{maxBytes: historyResponseBytes}, http.MethodGet, historyPath(sandboxID), query, nil, nil, &out, api.TypeCommandList)
	return out, err
}

// CommandHistoryItem implements APIClient.
func (c *Client) CommandHistoryItem(ctx context.Context, sandboxID, commandID string) (api.CommandInfoResponse, error) {
	var out api.CommandInfoResponse
	err := c.doLimits(ctx, callLimits{maxBytes: historyResponseBytes}, http.MethodGet, historyPath(sandboxID, commandID), nil, nil, nil, &out, api.TypeCommandInfo)
	return out, err
}

// CommandHistoryLogs implements APIClient. The answer holds the user's own
// output: it is only ever written to standard output by `history output`.
func (c *Client) CommandHistoryLogs(ctx context.Context, sandboxID, commandID string, query url.Values) (api.CommandLogsResponse, error) {
	var out api.CommandLogsResponse
	err := c.doLimits(ctx, callLimits{maxBytes: historyResponseBytes}, http.MethodGet, historyPath(sandboxID, commandID, "logs"), query, nil, nil, &out, api.TypeCommandLogs)
	return out, err
}

// SandboxProcesses implements APIClient.
func (c *Client) SandboxProcesses(ctx context.Context, sandboxID string) (api.ProcessListResponse, error) {
	var out api.ProcessListResponse
	path := "/api/v1/sandboxes/" + url.PathEscape(sandboxID) + "/processes"
	// A live list asks the guest for up to 10 s; give the whole call a little more.
	err := c.doLimits(ctx, callLimits{timeout: 2 * time.Minute, maxBytes: processesResponseBytes}, http.MethodGet, path, nil, nil, nil, &out, api.TypeProcessList)
	return out, err
}
