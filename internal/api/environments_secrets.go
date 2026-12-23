package api

// /secrets and POST /repos work on the account's default environment, which
// they create as `base` when the account has none, like the list does.

import (
	"context"
	"encoding/json/jsontext"
	"net/http"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// SecretsPushed counts the running sandboxes a POST /secrets update reached. The
// member is left out of an answer when the server could not find out.
type SecretsPushed struct {
	Updated int `json:"updated"`
	Failed  int `json:"failed"`
}

// SecretsResponse answers GET and POST /secrets. EnvironmentID is the id of the
// default environment's latest version, SubenvironmentID the id of the
// environment itself. The contents are the owner's, in plain text.
type SecretsResponse struct {
	SuccessBase
	Success          *bool          `json:"success,omitzero"`
	EnvironmentID    string         `json:"environmentId"`
	SubenvironmentID string         `json:"subenvironmentId"`
	EnvContents      string         `json:"envContents"`
	SecretFiles      []SecretFile   `json:"secretFiles"`
	Pushed           *SecretsPushed `json:"pushed,omitzero"`
}

// RepositorySelectionResponse answers POST /repos.
type RepositorySelectionResponse struct {
	SuccessBase
	Success              bool                 `json:"success"`
	EnvironmentID        string               `json:"environmentId"`
	SubenvironmentID     string               `json:"subenvironmentId"`
	SelectedRepositories []SelectedRepository `json:"selectedRepositories"`
}

// getSecrets serves GET /api/v1/secrets.
func (h *EnvironmentHandlers) getSecrets(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	ctx := r.Context()
	env, err := h.store.DefaultEnvironment(ctx, owner)
	if err != nil {
		h.fail(w, r, "get secrets", err)
		return
	}
	v, cfg, err := h.store.EnvironmentVersionConfig(ctx, owner, env.LatestVersionID)
	if err != nil {
		h.fail(w, r, "get secrets", err)
		return
	}
	apierr.Write(w, http.StatusOK, TypeSecretsInfo, SecretsResponse{
		SuccessBase: success(TypeSecretsInfo), EnvironmentID: v.ID.String(), SubenvironmentID: env.ID.String(),
		EnvContents: cfg.EnvContents, SecretFiles: wireSecretFiles(cfg.SecretFiles),
	})
}

// setSecrets serves POST /api/v1/secrets: a full replacement of the default
// environment's variables and secret files; an omitted member is empty.
func (h *EnvironmentHandlers) setSecrets(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	raw, apiErr := environmentReadObject(r, MaxSecretsBodyBytes)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	var body struct {
		EnvContents jsontext.Value `json:"envContents,omitzero"`
		SecretFiles jsontext.Value `json:"secretFiles,omitzero"`
	}
	if apiErr := environmentDecode(raw, &body); apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	var (
		text  string
		files []environments.SecretFile
	)
	if !coreJSONAbsent(body.EnvContents) {
		if text, apiErr = jsonString(body.EnvContents, "envContents"); apiErr != nil {
			apierr.WriteError(w, r, apiErr)
			return
		}
	}
	if !coreJSONAbsent(body.SecretFiles) {
		if files, apiErr = parseSecretFiles(body.SecretFiles, "secretFiles"); apiErr != nil {
			apierr.WriteError(w, r, apiErr)
			return
		}
	}
	ctx := r.Context()
	// The default is chosen inside the transaction of the edit.
	res, err := h.store.EditDefaultEnvironment(ctx, owner, db.EnvironmentEdit{
		Config: func(c *environments.Config) error {
			c.EnvContents = text
			c.SecretFiles = files
			return nil
		},
	})
	if err != nil {
		h.fail(w, r, "set secrets", err)
		return
	}
	env := res.Environment
	h.audit(ctx, owner, env.ID, res.Version.Number, "secrets.replace", "")
	pushed := h.push(ctx, owner, res.Environment, res.Version)
	_, cfg, err := h.store.EnvironmentVersionConfig(ctx, owner, res.Version.ID)
	if err != nil {
		h.fail(w, r, "set secrets", err)
		return
	}
	ok := true
	apierr.Write(w, http.StatusOK, TypeSecretsUpdated, SecretsResponse{
		SuccessBase: success(TypeSecretsUpdated), Success: &ok,
		EnvironmentID: res.Version.ID.String(), SubenvironmentID: env.ID.String(),
		EnvContents: cfg.EnvContents, SecretFiles: wireSecretFiles(cfg.SecretFiles),
		Pushed: pushed,
	})
}

// push sends the committed version to the running sandboxes. It runs after the
// commit and outside every transaction; whatever happens, the answer stays 200. A
// nil result (no pusher, or a count nobody could read) leaves `pushed` out of the
// answer: absent means "the server could not find out", never zeros.
func (h *EnvironmentHandlers) push(ctx context.Context, owner uuid.UUID, env db.Environment, version db.EnvironmentVersion) *SecretsPushed {
	if h.pusher == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), secretsPushTimeout)
	defer cancel()
	res := h.pusher.PushSecrets(ctx, owner, env, version)
	if !res.Known {
		return nil
	}
	return &SecretsPushed{Updated: res.Updated, Failed: res.Failed}
}

// selectRepository serves POST /api/v1/repos: select one repository on the
// default environment, or set its base branch when it is already selected.
func (h *EnvironmentHandlers) selectRepository(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	repositoryID, branch, apiErr := parseRepositorySelection(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	ctx := r.Context()
	has, err := h.store.HasGitCredential(ctx, owner)
	if err != nil {
		h.fail(w, r, "select repository", err)
		return
	}
	if !has {
		apierr.WriteError(w, r, apierr.New(http.StatusConflict, apierr.CodeConflict, MessageNoGitCredential))
		return
	}
	if _, err := h.store.Repository(ctx, owner, repositoryID); err != nil {
		h.fail(w, r, "select repository", err)
		return
	}
	res, err := h.store.EditDefaultEnvironment(ctx, owner, db.EnvironmentEdit{
		Config: func(c *environments.Config) error {
			selectRepositoryIn(c, repositoryID, branch)
			return nil
		},
	})
	if err != nil {
		h.fail(w, r, "select repository", err)
		return
	}
	env := res.Environment
	h.audit(ctx, owner, env.ID, res.Version.Number, "repository.select", "")
	_, cfg, err := h.store.EnvironmentVersionConfig(ctx, owner, res.Version.ID)
	if err != nil {
		h.fail(w, r, "select repository", err)
		return
	}
	selected, err := h.selectedRepositories(ctx, owner, cfg.Repositories)
	if err != nil {
		h.fail(w, r, "select repository", err)
		return
	}
	apierr.Write(w, http.StatusOK, TypeReposUpdated, RepositorySelectionResponse{
		SuccessBase: success(TypeReposUpdated), Success: true,
		EnvironmentID: res.Version.ID.String(), SubenvironmentID: env.ID.String(),
		SelectedRepositories: selected,
	})
}
