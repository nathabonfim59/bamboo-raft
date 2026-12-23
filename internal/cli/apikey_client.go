package cli

import (
	"context"
	"net/http"
	"net/url"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// APIKeyCreateRequest is the body of POST /api/v1/api-keys/scoped. Members
// left empty are left out of the body, so the server's defaults apply.
type APIKeyCreateRequest struct {
	Name           string   `json:"name,omitzero"`
	TTL            string   `json:"ttl,omitzero"`
	Preset         string   `json:"preset,omitzero"`
	Actions        []string `json:"actions,omitzero"`
	SandboxIDs     []string `json:"sandboxIds,omitzero"`
	EnvironmentIDs []string `json:"environmentIds,omitzero"`
}

// apiKeyPath returns the v1 path of one key.
func apiKeyPath(id string) string {
	return api.PathAPIKeys + "/" + url.PathEscape(id)
}

// ListAPIKeys implements APIClient. The answer never carries a secret.
func (c *Client) ListAPIKeys(ctx context.Context) (api.APIKeyListResponse, error) {
	var out api.APIKeyListResponse
	err := c.do(ctx, http.MethodGet, api.PathAPIKeys, nil, nil, nil, &out, api.TypeAPIKeyList)
	return out, err
}

// CreateAPIKey implements APIClient. The answer carries the new key's secret,
// which no later read returns.
func (c *Client) CreateAPIKey(ctx context.Context, req APIKeyCreateRequest) (api.APIKeySecretResponse, error) {
	var out api.APIKeySecretResponse
	err := c.do(ctx, http.MethodPost, api.PathAPIKeysScoped, nil, nil, req, &out, api.TypeAPIKeyCreated)
	return out, err
}

// RotateAPIKey implements APIClient. The answer carries the new secret, which
// no later read returns.
func (c *Client) RotateAPIKey(ctx context.Context, id string) (api.APIKeySecretResponse, error) {
	var out api.APIKeySecretResponse
	err := c.do(ctx, http.MethodPost, apiKeyPath(id)+"/rotate", nil, nil, nil, &out, api.TypeAPIKeyRotated)
	return out, err
}

// RevokeAPIKey implements APIClient.
func (c *Client) RevokeAPIKey(ctx context.Context, id string) (api.APIKeyRevokeResponse, error) {
	var out api.APIKeyRevokeResponse
	err := c.do(ctx, http.MethodDelete, apiKeyPath(id), nil, nil, nil, &out, api.TypeAPIKeyRevoked)
	return out, err
}

// APIKeyUsage implements APIClient.
func (c *Client) APIKeyUsage(ctx context.Context, id string) (api.APIKeyUsageResponse, error) {
	var out api.APIKeyUsageResponse
	err := c.do(ctx, http.MethodGet, apiKeyPath(id)+"/usage", nil, nil, nil, &out, api.TypeAPIKeyUsage)
	return out, err
}
