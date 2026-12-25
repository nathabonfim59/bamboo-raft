package cli

import (
	"context"
	"net/http"
	"net/url"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// SandboxUsage implements APIClient. GET /api/v1/sandboxes/{id}/usage answers
// sandbox.usage.
func (c *Client) SandboxUsage(ctx context.Context, id string, query url.Values) (api.SandboxUsageResponse, error) {
	var out api.SandboxUsageResponse
	path := "/api/v1/sandboxes/" + url.PathEscape(id) + "/usage"
	err := c.do(ctx, http.MethodGet, path, query, nil, nil, &out, api.TypeSandboxUsage)
	return out, err
}
