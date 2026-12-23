package cli

import (
	"context"
	"net/http"
	"net/url"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// memoryExtPath is the extension path of a sandbox's memory snapshot.
func memoryExtPath(id string) string {
	return "/api/bbraft/sandboxes/" + url.PathEscape(id)
}

// SuspendSandbox implements APIClient: the v1 stop's request and answers, for
// a stop that keeps the guest's memory (extension route).
func (c *Client) SuspendSandbox(ctx context.Context, id string, force bool) (api.SandboxActionResponse, error) {
	var out api.SandboxActionResponse
	var body any
	if force {
		body = api.StopSandboxRequest{Force: new(true)}
	}
	err := c.do(ctx, http.MethodPost, memoryExtPath(id)+"/suspend", nil, nil, body, &out,
		api.TypeSandboxStopping, api.TypeSandboxStopped)
	return out, err
}

// SandboxMemory implements APIClient.
func (c *Client) SandboxMemory(ctx context.Context, id string) (api.SandboxMemoryResponse, error) {
	var out api.SandboxMemoryResponse
	err := c.do(ctx, http.MethodGet, memoryExtPath(id)+"/memory", nil, nil, nil, &out, api.TypeSandboxMemory)
	return out, err
}

// EraseSandboxMemory implements APIClient. Erasing is idempotent.
func (c *Client) EraseSandboxMemory(ctx context.Context, id string) (api.SandboxMemoryResponse, error) {
	var out api.SandboxMemoryResponse
	err := c.do(ctx, http.MethodDelete, memoryExtPath(id)+"/memory", nil, nil, nil, &out, api.TypeSandboxMemory)
	return out, err
}
