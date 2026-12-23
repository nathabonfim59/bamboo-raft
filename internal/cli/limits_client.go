package cli

import (
	"context"
	"net/http"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// Limits implements APIClient. GET /api/v1/limits answers limits.info.
func (c *Client) Limits(ctx context.Context) (api.LimitsResponse, error) {
	var out api.LimitsResponse
	err := c.do(ctx, http.MethodGet, api.PathLimits, nil, nil, nil, &out, api.TypeLimitsInfo)
	return out, err
}
