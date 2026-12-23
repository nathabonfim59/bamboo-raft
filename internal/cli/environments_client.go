package cli

import (
	"context"
	"net/http"
	"net/url"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// Bounds of the calls that read or write environments. The environments are
// answered whole, in plain text, with no paging (a single environment may hold
// 10 MiB, see internal/api), and the upgrade and the secrets push wait for the
// running sandboxes (about 95 s and 2 minutes on the server).
const (
	environmentResponseBytes = 32 << 20
	environmentWaitTimeout   = 150 * time.Second
)

// environmentListResponse is the 200 answer of GET and POST /environments.
type environmentListResponse struct {
	api.SuccessBase
	Environments []api.SandboxEnvironment `json:"environments"`
}

// environmentRepoWrite is one entry of the `repositories` member of an
// environment update. Every member is sent, so that a script that is cleared or
// a setupBlocking that is false is not mistaken for "left out".
type environmentRepoWrite struct {
	RepositoryID  string `json:"repositoryId"`
	BaseBranch    string `json:"baseBranch"`
	SetupScript   string `json:"setupScript"`
	SetupBlocking bool   `json:"setupBlocking"`
}

// environmentUpdateRequest is the body of PUT /environments/{id}: a partial
// update, so every member is a pointer that stays out when it is nil.
type environmentUpdateRequest struct {
	Name                   *string                 `json:"name,omitzero"`
	IsDefault              *bool                   `json:"isDefault,omitzero"`
	SafeForThirdParties    *bool                   `json:"safeForThirdParties,omitzero"`
	PassGithub             *bool                   `json:"passGithub,omitzero"`
	PassSecrets            *bool                   `json:"passSecrets,omitzero"`
	PassSandboxCredentials *bool                   `json:"passSandboxCredentials,omitzero"`
	PassAgentsCredentials  *bool                   `json:"passAgentsCredentials,omitzero"`
	EnvContents            *string                 `json:"envContents,omitzero"`
	Repositories           *[]environmentRepoWrite `json:"repositories,omitzero"`
}

// secretsRequest is the body of POST /secrets: a full replacement.
type secretsRequest struct {
	EnvContents string           `json:"envContents"`
	SecretFiles []api.SecretFile `json:"secretFiles"`
}

// gitCredentialRequest is the body of POST /api/bbraft/git-credentials. The
// token is only ever put into this body.
type gitCredentialRequest struct {
	Host     string `json:"host"`
	Username string `json:"username,omitzero"`
	Token    string `json:"token"`
}

// gitCredentialListResponse answers GET /api/bbraft/git-credentials.
type gitCredentialListResponse struct {
	api.SuccessBase
	GitCredentials []api.GitCredentialEntry `json:"gitCredentials"`
}

// gitCredentialSavedResponse answers POST /api/bbraft/git-credentials.
type gitCredentialSavedResponse struct {
	api.SuccessBase
	GitCredential api.GitCredentialEntry `json:"gitCredential"`
}

// gitCredentialDeletedResponse answers DELETE /api/bbraft/git-credentials/{id}.
type gitCredentialDeletedResponse struct {
	api.SuccessBase
	Success bool   `json:"success"`
	ID      string `json:"id"`
}

// repositoryRegisteredResponse answers POST /api/bbraft/repositories.
type repositoryRegisteredResponse struct {
	api.SuccessBase
	Repository api.Repository `json:"repository"`
}

// environmentPath returns the path of one environment's route.
func environmentPath(id string, rest ...string) string {
	path := api.PathEnvironments + "/" + url.PathEscape(id)
	for _, part := range rest {
		path += "/" + part
	}
	return path
}

// envReadLimits are the bounds of a call whose answer holds environments.
func envReadLimits() callLimits { return callLimits{maxBytes: environmentResponseBytes} }

// ListEnvironments implements APIClient. The answer holds every environment's
// contents in plain text.
func (c *Client) ListEnvironments(ctx context.Context) (environmentListResponse, error) {
	var out environmentListResponse
	err := c.doLimits(ctx, envReadLimits(), http.MethodGet, api.PathEnvironments, nil, nil, nil, &out, api.TypeEnvironmentList)
	return out, err
}

// CreateEnvironment implements APIClient. The answer is the full list.
func (c *Client) CreateEnvironment(ctx context.Context, name string) (environmentListResponse, error) {
	var out environmentListResponse
	body := struct {
		Name string `json:"name"`
	}{name}
	err := c.doLimits(ctx, envReadLimits(), http.MethodPost, api.PathEnvironments, nil, nil, body, &out, api.TypeEnvironmentList)
	return out, err
}

// UpdateEnvironment implements APIClient. The answer holds the environment's
// contents in plain text.
func (c *Client) UpdateEnvironment(ctx context.Context, id string, req environmentUpdateRequest) (api.EnvironmentResponse, error) {
	var out api.EnvironmentResponse
	err := c.doLimits(ctx, envReadLimits(), http.MethodPut, environmentPath(id), nil, nil, req, &out, api.TypeEnvironmentUpdated)
	return out, err
}

// DeleteEnvironment implements APIClient.
func (c *Client) DeleteEnvironment(ctx context.Context, id string) (api.EnvironmentResponse, error) {
	var out api.EnvironmentResponse
	err := c.doLimits(ctx, envReadLimits(), http.MethodDelete, environmentPath(id), nil, nil, nil, &out, api.TypeEnvironmentDeleted)
	return out, err
}

// UpgradeEnvironment implements APIClient. agentIDs nil selects every sandbox
// on an older version; the request then has no body.
func (c *Client) UpgradeEnvironment(ctx context.Context, id string, agentIDs []string) (api.EnvironmentUpgradeResponse, error) {
	var out api.EnvironmentUpgradeResponse
	var body any
	if agentIDs != nil {
		body = struct {
			AgentIDs []string `json:"agentIds"`
		}{agentIDs}
	}
	err := c.doLimits(ctx, callLimits{timeout: environmentWaitTimeout}, http.MethodPost, environmentPath(id, "upgrade"), nil, nil, body, &out, api.TypeEnvironmentUpgraded)
	return out, err
}

// SetEnvironmentVar implements APIClient. The value is only in the body.
func (c *Client) SetEnvironmentVar(ctx context.Context, id, key, value string) (api.EnvironmentChangeResponse, error) {
	var out api.EnvironmentChangeResponse
	body := struct {
		Value string `json:"value"`
	}{value}
	err := c.do(ctx, http.MethodPut, environmentPath(id, "vars", url.PathEscape(key)), nil, nil, body, &out, api.TypeEnvironmentChanged)
	return out, err
}

// DeleteEnvironmentVar implements APIClient.
func (c *Client) DeleteEnvironmentVar(ctx context.Context, id, key string) (api.EnvironmentChangeResponse, error) {
	var out api.EnvironmentChangeResponse
	err := c.do(ctx, http.MethodDelete, environmentPath(id, "vars", url.PathEscape(key)), nil, nil, nil, &out, api.TypeEnvironmentChanged)
	return out, err
}

// SetEnvironmentSecretFile implements APIClient. The contents are only in the body.
func (c *Client) SetEnvironmentSecretFile(ctx context.Context, id string, file api.SecretFile) (api.EnvironmentChangeResponse, error) {
	var out api.EnvironmentChangeResponse
	err := c.do(ctx, http.MethodPut, environmentPath(id, "secret-files"), nil, nil, file, &out, api.TypeEnvironmentChanged)
	return out, err
}

// DeleteEnvironmentSecretFile implements APIClient.
func (c *Client) DeleteEnvironmentSecretFile(ctx context.Context, id, path string) (api.EnvironmentChangeResponse, error) {
	var out api.EnvironmentChangeResponse
	query := url.Values{"path": {path}}
	err := c.do(ctx, http.MethodDelete, environmentPath(id, "secret-files"), query, nil, nil, &out, api.TypeEnvironmentChanged)
	return out, err
}

// AddEnvironmentRepo implements APIClient. A nil branch leaves the API default.
func (c *Client) AddEnvironmentRepo(ctx context.Context, id, repositoryID string, baseBranch *string) (api.EnvironmentChangeResponse, error) {
	var out api.EnvironmentChangeResponse
	body := struct {
		RepositoryID string  `json:"repositoryId"`
		BaseBranch   *string `json:"baseBranch,omitzero"`
	}{repositoryID, baseBranch}
	err := c.do(ctx, http.MethodPost, environmentPath(id, "repos"), nil, nil, body, &out, api.TypeEnvironmentChanged)
	return out, err
}

// DeleteEnvironmentRepo implements APIClient.
func (c *Client) DeleteEnvironmentRepo(ctx context.Context, id, repositoryID string) (api.EnvironmentChangeResponse, error) {
	var out api.EnvironmentChangeResponse
	err := c.do(ctx, http.MethodDelete, environmentPath(id, "repos", url.PathEscape(repositoryID)), nil, nil, nil, &out, api.TypeEnvironmentChanged)
	return out, err
}

// GetSecrets implements APIClient. The answer holds the default environment's
// contents in plain text.
func (c *Client) GetSecrets(ctx context.Context) (api.SecretsResponse, error) {
	var out api.SecretsResponse
	err := c.doLimits(ctx, envReadLimits(), http.MethodGet, api.PathSecrets, nil, nil, nil, &out, api.TypeSecretsInfo)
	return out, err
}

// SetSecrets implements APIClient: a full replacement, which waits for the
// push to the running sandboxes.
func (c *Client) SetSecrets(ctx context.Context, req secretsRequest) (api.SecretsResponse, error) {
	var out api.SecretsResponse
	lim := callLimits{timeout: environmentWaitTimeout, maxBytes: environmentResponseBytes}
	err := c.doLimits(ctx, lim, http.MethodPost, api.PathSecrets, nil, nil, req, &out, api.TypeSecretsUpdated)
	return out, err
}

// ListRepos implements APIClient.
func (c *Client) ListRepos(ctx context.Context, query url.Values) (api.ReposListResponse, error) {
	var out api.ReposListResponse
	err := c.doLimits(ctx, envReadLimits(), http.MethodGet, api.PathReposListing, query, nil, nil, &out, api.TypeReposList)
	return out, err
}

// ListGitCredentials implements APIClient. The answer holds no token.
func (c *Client) ListGitCredentials(ctx context.Context) (gitCredentialListResponse, error) {
	var out gitCredentialListResponse
	err := c.do(ctx, http.MethodGet, api.PathGitCredentials, nil, nil, nil, &out, api.TypeGitCredentialsList)
	return out, err
}

// PutGitCredential implements APIClient. The token is only in the request body.
func (c *Client) PutGitCredential(ctx context.Context, req gitCredentialRequest) (gitCredentialSavedResponse, error) {
	var out gitCredentialSavedResponse
	err := c.do(ctx, http.MethodPost, api.PathGitCredentials, nil, nil, req, &out, api.TypeGitCredentialSaved)
	return out, err
}

// DeleteGitCredential implements APIClient.
func (c *Client) DeleteGitCredential(ctx context.Context, id string) (gitCredentialDeletedResponse, error) {
	var out gitCredentialDeletedResponse
	err := c.do(ctx, http.MethodDelete, api.PathGitCredentials+"/"+url.PathEscape(id), nil, nil, nil, &out, api.TypeGitCredentialDeleted)
	return out, err
}

// RegisterRepository implements APIClient.
func (c *Client) RegisterRepository(ctx context.Context, repoURL string) (repositoryRegisteredResponse, error) {
	var out repositoryRegisteredResponse
	body := struct {
		URL string `json:"url"`
	}{repoURL}
	err := c.do(ctx, http.MethodPost, api.PathRepositories, nil, nil, body, &out, api.TypeRepositoryRegistered)
	return out, err
}
