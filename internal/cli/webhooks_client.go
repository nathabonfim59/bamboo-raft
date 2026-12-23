package cli

import (
	"context"
	"net/http"
	"net/url"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// WebhookCreateRequest is the body of POST /api/v1/webhooks.
type WebhookCreateRequest struct {
	Name   string   `json:"name,omitzero"`
	URL    string   `json:"url"`
	Events []string `json:"events"`
}

// webhookPath returns the v1 path of one webhook.
func webhookPath(id string) string {
	return api.PathWebhooks + "/" + url.PathEscape(id)
}

// CreateWebhook implements APIClient. The answer carries the signing secret,
// which no later read returns.
func (c *Client) CreateWebhook(ctx context.Context, req WebhookCreateRequest) (api.WebhookSecretResponse, error) {
	var out api.WebhookSecretResponse
	err := c.do(ctx, http.MethodPost, api.PathWebhooks, nil, nil, req, &out, api.TypeWebhookCreated)
	return out, err
}

// ListWebhooks implements APIClient. The listing never carries secrets.
func (c *Client) ListWebhooks(ctx context.Context) (api.WebhookListResponse, error) {
	var out api.WebhookListResponse
	err := c.do(ctx, http.MethodGet, api.PathWebhooks, nil, nil, nil, &out, api.TypeWebhookList)
	return out, err
}

// RotateWebhookSecret implements APIClient. The answer carries the new signing
// secret, which no later read returns.
func (c *Client) RotateWebhookSecret(ctx context.Context, id string) (api.WebhookSecretResponse, error) {
	var out api.WebhookSecretResponse
	err := c.do(ctx, http.MethodPost, webhookPath(id)+"/rotate", nil, nil, nil, &out, api.TypeWebhookSecretRotated)
	return out, err
}

// DeleteWebhook implements APIClient.
func (c *Client) DeleteWebhook(ctx context.Context, id string) (api.WebhookDeleteResponse, error) {
	var out api.WebhookDeleteResponse
	err := c.do(ctx, http.MethodDelete, webhookPath(id), nil, nil, nil, &out, api.TypeWebhookDeleted)
	return out, err
}
