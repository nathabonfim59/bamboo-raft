package api

// Single-item changes of an environment: one variable, one secret file, one
// repository. Each takes the environment's row lock, reads the latest version,
// changes the one item and writes the next version, even when nothing differs;
// 20 concurrent changes make 20 versions and lose none.

import (
	"encoding/json/jsontext"
	"errors"
	"net/http"
	"slices"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// change runs one single-item change and writes the version it made. variable is
// the name an audit record carries, "" for kinds that have none.
func (h *EnvironmentHandlers) change(w http.ResponseWriter, r *http.Request, owner, id uuid.UUID, kind, variable string, fn func(*environments.Config) error) {
	version, err := h.store.ChangeEnvironmentAs(r.Context(), environmentWriter(r, owner), owner, id, fn)
	if err != nil {
		h.fail(w, r, "change environment", err)
		return
	}
	h.audit(r.Context(), owner, id, version.Number, kind, variable)
	apierr.Write(w, http.StatusOK, TypeEnvironmentChanged, EnvironmentChangeResponse{
		SuccessBase: success(TypeEnvironmentChanged), Success: true,
		VersionID: version.ID.String(), VersionNumber: version.Number,
	})
}

// dotenvError turns an error of the dotenv text editor into a validation error
// that names no content.
func dotenvError(err error) error {
	if pe, ok := errors.AsType[*environments.ParseError](err); ok {
		return &environments.ValidationError{Field: "envContents", Rule: "the stored text does not parse: " + pe.Reason}
	}
	if errors.Is(err, environments.ErrInvalidVarValue) {
		return &environments.ValidationError{Field: "value", Rule: "contains NUL or is not valid UTF-8"}
	}
	if errors.Is(err, environments.ErrInvalidVarName) {
		return &environments.ValidationError{Field: "key", Rule: "not a variable name"}
	}
	return err
}

// variableKey reads the variable name of the path. For a delete a name that is
// not one cannot exist (404); for a set it is a 400.
func variableKey(r *http.Request, set bool) (string, *apierr.Error) {
	key := r.PathValue(ParamVariableKey)
	if environments.ValidVarName(key) {
		return key, nil
	}
	if set {
		return "", apierr.New(http.StatusBadRequest, apierr.CodeInvalidEnvironment, "key: not a variable name")
	}
	return "", coreNotFound()
}

// setVariable serves PUT /api/v1/environments/{environmentId}/vars/{key}.
func (h *EnvironmentHandlers) setVariable(w http.ResponseWriter, r *http.Request) {
	owner, id, apiErr := environmentTarget(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	key, apiErr := variableKey(r, true)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	value, apiErr := parseVariableValue(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	h.change(w, r, owner, id, "variable.set", key, func(c *environments.Config) error {
		text, err := environments.SetVar(c.EnvContents, key, value)
		if err != nil {
			return dotenvError(err)
		}
		c.EnvContents = text
		return nil
	})
}

// parseVariableValue reads {value} of a variable change.
func parseVariableValue(r *http.Request) (string, *apierr.Error) {
	raw, apiErr := environmentReadObject(r, MaxJSONBodyBytes)
	if apiErr != nil {
		return "", apiErr
	}
	var body struct {
		Value jsontext.Value `json:"value,omitzero"`
	}
	if apiErr := environmentDecode(raw, &body); apiErr != nil {
		return "", apiErr
	}
	if coreJSONAbsent(body.Value) {
		return "", coreInvalidJSON("value is required")
	}
	return jsonString(body.Value, "value")
}

// deleteVariable serves DELETE /api/v1/environments/{environmentId}/vars/{key}.
func (h *EnvironmentHandlers) deleteVariable(w http.ResponseWriter, r *http.Request) {
	owner, id, apiErr := environmentTarget(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	key, apiErr := variableKey(r, false)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	h.change(w, r, owner, id, "variable.delete", key, func(c *environments.Config) error {
		vars, err := environments.Parse(c.EnvContents)
		if err != nil {
			return dotenvError(err)
		}
		if _, ok := vars[key]; !ok {
			return errEnvironmentItemNotFound
		}
		text, err := environments.RemoveVar(c.EnvContents, key)
		if err != nil {
			return dotenvError(err)
		}
		c.EnvContents = text
		return nil
	})
}

// setSecretFile serves PUT /api/v1/environments/{environmentId}/secret-files.
func (h *EnvironmentHandlers) setSecretFile(w http.ResponseWriter, r *http.Request) {
	owner, id, apiErr := environmentTarget(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	raw, apiErr := environmentReadObject(r, MaxSecretFileBodyBytes)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	var body struct {
		Path     jsontext.Value `json:"path,omitzero"`
		Contents jsontext.Value `json:"contents,omitzero"`
	}
	if apiErr := environmentDecode(raw, &body); apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	if coreJSONAbsent(body.Path) || coreJSONAbsent(body.Contents) {
		apierr.WriteError(w, r, coreInvalidJSON("path and contents are required"))
		return
	}
	file := environments.SecretFile{}
	if file.Path, apiErr = jsonString(body.Path, "path"); apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	if file.Contents, apiErr = jsonString(body.Contents, "contents"); apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	h.change(w, r, owner, id, "file.set", "", func(c *environments.Config) error {
		if i := slices.IndexFunc(c.SecretFiles, func(f environments.SecretFile) bool { return sameSecretPath(f.Path, file.Path) }); i >= 0 {
			c.SecretFiles[i] = file
		} else {
			c.SecretFiles = append(c.SecretFiles, file)
		}
		return nil
	})
}

// deleteSecretFile serves DELETE /api/v1/environments/{environmentId}/secret-files?path=.
func (h *EnvironmentHandlers) deleteSecretFile(w http.ResponseWriter, r *http.Request) {
	owner, id, apiErr := environmentTarget(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	values, apiErr := coreParseQuery(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	filePath := values.Get("path")
	if !values.Has("path") || filePath == "" {
		apierr.WriteError(w, r, coreInvalidQuery("path", "path is required"))
		return
	}
	h.change(w, r, owner, id, "file.delete", "", func(c *environments.Config) error {
		i := slices.IndexFunc(c.SecretFiles, func(f environments.SecretFile) bool { return sameSecretPath(f.Path, filePath) })
		if i < 0 {
			return errEnvironmentItemNotFound
		}
		c.SecretFiles = slices.Delete(c.SecretFiles, i, i+1)
		return nil
	})
}

// selectRepositoryIn adds the repository to c, or sets its base branch when it
// is already there (its setup script stays).
func selectRepositoryIn(c *environments.Config, id uuid.UUID, branch string) {
	if i := slices.IndexFunc(c.Repositories, func(s environments.Repository) bool { return s.RepositoryID == id }); i >= 0 {
		c.Repositories[i].BaseBranch = branch
		return
	}
	c.Repositories = append(c.Repositories, environments.Repository{RepositoryID: id, BaseBranch: branch})
}

// parseRepositorySelection reads {repositoryId, baseBranch} of POST /repos and
// POST /environments/{id}/repos. The branch is "main" when it is left out.
func parseRepositorySelection(r *http.Request) (uuid.UUID, string, *apierr.Error) {
	raw, apiErr := environmentReadObject(r, MaxJSONBodyBytes)
	if apiErr != nil {
		return uuid.Nil(), "", apiErr
	}
	var body struct {
		RepositoryID jsontext.Value `json:"repositoryId,omitzero"`
		BaseBranch   jsontext.Value `json:"baseBranch,omitzero"`
	}
	if apiErr := environmentDecode(raw, &body); apiErr != nil {
		return uuid.Nil(), "", apiErr
	}
	if coreJSONAbsent(body.RepositoryID) {
		return uuid.Nil(), "", coreInvalidJSON("repositoryId is required")
	}
	idText, apiErr := jsonString(body.RepositoryID, "repositoryId")
	if apiErr != nil {
		return uuid.Nil(), "", apiErr
	}
	branch, apiErr := optionalString(body.BaseBranch, "baseBranch")
	if apiErr != nil {
		return uuid.Nil(), "", apiErr
	}
	name := environments.DefaultBaseBranch
	if branch != nil {
		name = *branch
	}
	if rule := environments.BranchRule(name); rule != "" {
		return uuid.Nil(), "", apierr.New(http.StatusBadRequest, apierr.CodeInvalidEnvironment, "baseBranch: "+rule)
	}
	id, apiErr := parseRepositoryID(idText)
	if apiErr != nil {
		return uuid.Nil(), "", apiErr
	}
	return id, name, nil
}

// addRepository serves POST /api/v1/environments/{environmentId}/repos.
func (h *EnvironmentHandlers) addRepository(w http.ResponseWriter, r *http.Request) {
	owner, id, apiErr := environmentTarget(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	repositoryID, branch, apiErr := parseRepositorySelection(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	if _, err := h.store.Repository(r.Context(), owner, repositoryID); err != nil {
		h.fail(w, r, "add repository", err)
		return
	}
	h.change(w, r, owner, id, "repository.add", "", func(c *environments.Config) error {
		selectRepositoryIn(c, repositoryID, branch)
		return nil
	})
}

// removeRepository serves DELETE /api/v1/environments/{environmentId}/repos/{repositoryId}.
func (h *EnvironmentHandlers) removeRepository(w http.ResponseWriter, r *http.Request) {
	owner, id, apiErr := environmentTarget(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	repositoryID, apiErr := parseRepositoryID(r.PathValue(ParamRepositoryID))
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	h.change(w, r, owner, id, "repository.remove", "", func(c *environments.Config) error {
		i := slices.IndexFunc(c.Repositories, func(s environments.Repository) bool { return s.RepositoryID == repositoryID })
		if i < 0 {
			return errEnvironmentItemNotFound
		}
		c.Repositories = slices.Delete(c.Repositories, i, i+1)
		return nil
	})
}
