package cli

import (
	"context"
	"net/http"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// telemetryPutTimeout bounds a PUT /telemetry. The server saves the destination
// and then makes one test export of its own, which it gives up on after
// about a minute.
const telemetryPutTimeout = 90 * time.Second

// telemetryRequest is the body of PUT /telemetry. The header values are only
// ever put into this body.
type telemetryRequest struct {
	Endpoint string            `json:"endpoint"`
	Headers  map[string]string `json:"headers,omitzero"`
}

// Telemetry implements APIClient.
func (c *Client) Telemetry(ctx context.Context) (api.TelemetryResponse, error) {
	var out api.TelemetryResponse
	err := c.do(ctx, http.MethodGet, api.PathTelemetry, nil, nil, nil, &out, api.TypeTelemetryInfo)
	return out, err
}

// SetTelemetry implements APIClient.
func (c *Client) SetTelemetry(ctx context.Context, req telemetryRequest) (api.TelemetrySetResponse, error) {
	var out api.TelemetrySetResponse
	err := c.doLimits(ctx, callLimits{timeout: telemetryPutTimeout}, http.MethodPut, api.PathTelemetry, nil, nil, req, &out, api.TypeTelemetryUpdated)
	return out, err
}

// DeleteTelemetry implements APIClient.
func (c *Client) DeleteTelemetry(ctx context.Context) (api.TelemetryResponse, error) {
	var out api.TelemetryResponse
	err := c.do(ctx, http.MethodDelete, api.PathTelemetry, nil, nil, nil, &out, api.TypeTelemetryInfo)
	return out, err
}
