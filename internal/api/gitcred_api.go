package api

// Git credentials and registered repositories, the extension routes of
// api/bbraft-ext.yaml:
//
//	GET    /api/bbraft/git-credentials         list: no token, no length, no prefix
//	POST   /api/bbraft/git-credentials         put one (a second one for a host replaces it)
//	DELETE /api/bbraft/git-credentials/{id}
//	POST   /api/bbraft/repositories            register a repository by https URL
//
// A token enters through the POST body and leaves only through the git-credential
// route of a sandbox (gitcred_route.go) and the repository sync (repolisting.go).
// Nothing here writes it to a log, an error or an answer.

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// Route patterns of the git credential and repository extensions.
const (
	PathGitCredentials = "/api/bbraft/git-credentials"
	PathGitCredential  = "/api/bbraft/git-credentials/{credentialId}"
	PathRepositories   = "/api/bbraft/repositories"
)

// ParamCredentialID is the path parameter naming a git credential.
const ParamCredentialID = "credentialId"

// Codes of the git credential routes and of GET /repos.
const (
	// CodeInvalidGitCredential: a git credential's host, user name or token is
	// not acceptable (400). The message names the field, never its value.
	CodeInvalidGitCredential = "invalid_git_credential"
	// CodeGitCredentialRejected: GitHub refused the account's stored token (409).
	CodeGitCredentialRejected = "git_credential_rejected"
	// CodeGitHubRateLimited: GitHub's rate limit (503 with Retry-After).
	CodeGitHubRateLimited = "github_rate_limited"
	// CodeGitHubUnavailable: GitHub could not be reached or answered something
	// unusable (502, retryable).
	CodeGitHubUnavailable = "github_unavailable"
)

// Response types of the git credential routes.
const (
	TypeGitCredentialsList   = "git_credentials.list"
	TypeGitCredentialSaved   = "git_credential.saved"
	TypeGitCredentialDeleted = "git_credential.deleted"
	TypeRepositoryRegistered = "repository.registered"
)

// DefaultGitUsername is the user name of a credential that gives none: the one
// GitHub (and most hosts that take access tokens) accept with a token as the
// password.
const DefaultGitUsername = "x-access-token"

// maxGitCredentialBody bounds the body of a git credential request: a token is
// at most 4096 bytes.
const maxGitCredentialBody = 16 << 10

// GitCredentialStore is the persistence of git credentials and registered
// repositories. *db.Store implements it.
type GitCredentialStore interface {
	PutGitCredential(ctx context.Context, owner uuid.UUID, host, username, token string) (db.GitCredential, error)
	GitCredentials(ctx context.Context, owner uuid.UUID) ([]db.GitCredential, error)
	DeleteGitCredential(ctx context.Context, owner, id uuid.UUID) error
	UpsertRepository(ctx context.Context, p db.UpsertRepositoryParams) (db.Repository, error)
}

var _ GitCredentialStore = (*db.Store)(nil)

// GitCredentialOptions configures the git credential routes.
type GitCredentialOptions struct {
	// Store is required.
	Store GitCredentialStore
	// Logger receives failures. It never receives a token. Nil discards.
	Logger *slog.Logger
}

// GitCredentialHandlers serves the git credential and repository routes.
type GitCredentialHandlers struct {
	store  GitCredentialStore
	logger *slog.Logger
}

// NewGitCredentialHandlers validates options. Register the routes with
// [RegisterGitCredentials].
func NewGitCredentialHandlers(o GitCredentialOptions) (*GitCredentialHandlers, error) {
	if o.Store == nil {
		return nil, errors.New("api: git credentials need a store")
	}
	logger := o.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &GitCredentialHandlers{store: o.Store, logger: logger}, nil
}

// RegisterGitCredentials adds the routes to mux. The server owns the
// middleware stack (bearer, no-store).
func RegisterGitCredentials(mux authz.Mux, h *GitCredentialHandlers) {
	mux.HandleFunc("GET "+PathGitCredentials, h.list)
	mux.HandleFunc("POST "+PathGitCredentials, h.put)
	mux.HandleFunc("DELETE "+PathGitCredential, h.delete)
	mux.HandleFunc("POST "+PathRepositories, h.registerRepository)
}

// GitCredentialEntry is a git credential on the wire. It has no token, no length
// of it and no prefix of it.
type GitCredentialEntry struct {
	ID        string    `json:"id"`
	Host      string    `json:"host"`
	Username  string    `json:"username"`
	CreatedAt time.Time `json:"createdAt"`
	UpdatedAt time.Time `json:"updatedAt"`
}

func newGitCredentialEntry(c db.GitCredential) GitCredentialEntry {
	return GitCredentialEntry{
		ID: c.ID.String(), Host: c.Host, Username: c.Username,
		CreatedAt: c.CreatedAt.UTC(), UpdatedAt: c.UpdatedAt.UTC(),
	}
}

// fail answers a storage failure. A canceled request writes nothing.
func (h *GitCredentialHandlers) fail(w http.ResponseWriter, r *http.Request, operation string, err error) {
	if r.Context().Err() != nil {
		return
	}
	if errors.Is(err, db.ErrNotFound) {
		apierr.WriteError(w, r, coreNotFound())
		return
	}
	h.logger.ErrorContext(r.Context(), "api: "+operation+" failed", "error", coreErrorName(err))
	apierr.WriteError(w, r, coreInternal())
}

// audit records one change of a credential: the account, the credential, its
// host and what happened. It never holds the token, the user name or the text of
// an error, and it is written only for a change that was made.
func (h *GitCredentialHandlers) audit(ctx context.Context, owner, credential uuid.UUID, host, change string) {
	attrs := []any{"audit", true, "owner", owner.String(), "credential", credential.String(), "change", change}
	if host != "" {
		attrs = append(attrs, "host", host)
	}
	h.logger.InfoContext(ctx, "api: git credential changed", attrs...)
}

// list serves GET /api/bbraft/git-credentials.
func (h *GitCredentialHandlers) list(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	rows, err := h.store.GitCredentials(r.Context(), owner)
	if err != nil {
		h.fail(w, r, "list git credentials", err)
		return
	}
	entries := make([]GitCredentialEntry, len(rows))
	for i, c := range rows {
		entries[i] = newGitCredentialEntry(c)
	}
	apierr.Write(w, http.StatusOK, TypeGitCredentialsList, struct {
		GitCredentials []GitCredentialEntry `json:"gitCredentials"`
	}{entries})
}

// gitcredPutRequest is the body of POST /api/bbraft/git-credentials.
type gitcredPutRequest struct {
	Host     string `json:"host"`
	Username string `json:"username"`
	Token    string `json:"token"`
}

// gitcredReadObject reads a small JSON object body. The refusals are fixed texts:
// the body may hold a token, so nothing of it is quoted.
func gitcredReadObject(r *http.Request, limit int, example string) ([]byte, *apierr.Error) {
	if apiErr := coreRequireJSONMedia(r); apiErr != nil {
		return nil, apiErr
	}
	raw, present, err := coreReadCreateBody(r)
	if err != nil || !present || len(raw) > limit || !coreJSONObject(raw) {
		return nil, coreInvalidJSON("request body must be a JSON object like " + example)
	}
	return raw, nil
}

// put serves POST /api/bbraft/git-credentials.
func (h *GitCredentialHandlers) put(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	const example = `{"host":"github.com","username":"x-access-token","token":"..."}`
	raw, apiErr := gitcredReadObject(r, maxGitCredentialBody, example)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	var syntax struct {
		Host     jsontext.Value `json:"host,omitzero"`
		Username jsontext.Value `json:"username,omitzero"`
		Token    jsontext.Value `json:"token,omitzero"`
	}
	var req gitcredPutRequest
	if json.Unmarshal(raw, &syntax, json.RejectUnknownMembers(true)) != nil ||
		gitcredString(syntax.Host, &req.Host) || gitcredString(syntax.Username, &req.Username) || gitcredString(syntax.Token, &req.Token) {
		apierr.WriteError(w, r, coreInvalidJSON("request body must be a JSON object like "+example))
		return
	}
	if req.Username == "" {
		req.Username = DefaultGitUsername
	}
	saved, err := h.store.PutGitCredential(r.Context(), owner, req.Host, req.Username, req.Token)
	switch {
	case errors.Is(err, environments.ErrInvalidHost):
		apierr.WriteError(w, r, invalidGitCredential("host must be a git host name with an optional port, such as github.com"))
	case errors.Is(err, environments.ErrInvalidGitUsername):
		apierr.WriteError(w, r, invalidGitCredential("username must be 1 to 255 characters without control characters"))
	case errors.Is(err, environments.ErrInvalidGitToken):
		apierr.WriteError(w, r, invalidGitCredential("token must be 1 to 4096 printable ASCII characters without spaces"))
	case err != nil:
		h.fail(w, r, "put git credential", err)
	default:
		change := "git_credential.save"
		if saved.UpdatedAt.After(saved.CreatedAt) {
			change = "git_credential.replace" // a new credential has one time for both
		}
		h.audit(r.Context(), owner, saved.ID, saved.Host, change)
		apierr.Write(w, http.StatusOK, TypeGitCredentialSaved, struct {
			GitCredential GitCredentialEntry `json:"gitCredential"`
		}{newGitCredentialEntry(saved)})
	}
}

// gitcredString decodes v, which must be absent or a JSON string, into dst. It
// reports true when v is something else (a number, null, an object).
func gitcredString(v jsontext.Value, dst *string) (bad bool) {
	if len(v) == 0 {
		return false
	}
	return json.Unmarshal(v, dst) != nil
}

func invalidGitCredential(message string) *apierr.Error {
	return apierr.New(http.StatusBadRequest, CodeInvalidGitCredential, message)
}

// delete serves DELETE /api/bbraft/git-credentials/{credentialId}. An id that
// is not a credential of the account, whatever it looks like, is 404.
func (h *GitCredentialHandlers) delete(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	id, err := uuid.Parse(r.PathValue(ParamCredentialID))
	if err != nil {
		apierr.WriteError(w, r, coreNotFound())
		return
	}
	// The host is read first: the record names it, and a delete does not return it.
	var host string
	rows, err := h.store.GitCredentials(r.Context(), owner)
	if err != nil {
		h.fail(w, r, "delete git credential", err)
		return
	}
	for _, c := range rows {
		if c.ID == id {
			host = c.Host
		}
	}
	if err := h.store.DeleteGitCredential(r.Context(), owner, id); err != nil {
		h.fail(w, r, "delete git credential", err)
		return
	}
	h.audit(r.Context(), owner, id, host, "git_credential.delete")
	apierr.Write(w, http.StatusOK, TypeGitCredentialDeleted, struct {
		Success bool   `json:"success"`
		ID      string `json:"id"`
	}{true, id.String()})
}

// registerRepository serves POST /api/bbraft/repositories: it stores a
// repository by its https URL, for hosts that have no listing. The server does
// not connect to the URL.
func (h *GitCredentialHandlers) registerRepository(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	const example = `{"url":"https://git.example.com/owner/name"}`
	raw, apiErr := gitcredReadObject(r, 8<<10, example)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	var req struct {
		URL jsontext.Value `json:"url,omitzero"`
	}
	var url string
	if json.Unmarshal(raw, &req, json.RejectUnknownMembers(true)) != nil || len(req.URL) == 0 || gitcredString(req.URL, &url) {
		apierr.WriteError(w, r, coreInvalidJSON("request body must be a JSON object like "+example))
		return
	}
	repo, err := h.store.UpsertRepository(r.Context(), db.UpsertRepositoryParams{Owner: owner, URL: url})
	if errors.Is(err, environments.ErrInvalidRepositoryURL) {
		apierr.WriteError(w, r, apierr.New(http.StatusBadRequest, apierr.CodeInvalidURL,
			"url must be an https repository URL such as https://host/owner/name, without user info, query or fragment"))
		return
	}
	if err != nil {
		h.fail(w, r, "register repository", err)
		return
	}
	apierr.Write(w, http.StatusOK, TypeRepositoryRegistered, struct {
		Repository Repository `json:"repository"`
	}{NewRepository(repo)})
}
