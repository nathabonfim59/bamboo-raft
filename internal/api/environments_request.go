package api

// Request parsing of the environment routes. Members are read undecoded
// (jsontext.Value) so that an absent member and a null differ: a member the v1
// document gives no null is a 400 when it is null. Nothing here echoes a value
// into an error: the messages name the member only.

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path"
	"slices"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// environmentReadObject reads the required JSON object body of a request, at
// most limit bytes. A body cut short, over the limit or of another shape is a
// 400 invalid_json that says so without quoting it.
func environmentReadObject(r *http.Request, limit int64) (jsontext.Value, *apierr.Error) {
	if r.Body == nil {
		return nil, coreInvalidJSON("request body must be a JSON object")
	}
	raw, err := io.ReadAll(http.MaxBytesReader(nil, r.Body, limit))
	if err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			return nil, coreInvalidJSON(fmt.Sprintf("request body is larger than %d MiB", limit>>20))
		}
		return nil, coreInvalidJSON("request body could not be read")
	}
	if len(raw) == 0 {
		return nil, coreInvalidJSON("request body must be a JSON object")
	}
	if apiErr := coreRequireJSONMedia(r); apiErr != nil {
		return nil, apiErr
	}
	if !coreJSONObject(raw) {
		return nil, coreInvalidJSON("request body must be a JSON object")
	}
	return raw, nil
}

// environmentDecode decodes raw into dst, refusing unknown members and
// duplicate names, without echoing what failed.
func environmentDecode(raw jsontext.Value, dst any) *apierr.Error {
	if err := json.Unmarshal(raw, dst, json.RejectUnknownMembers(true)); err != nil {
		return coreInvalidJSON("request body is not valid JSON, has a member of the wrong type, or has unknown members")
	}
	return nil
}

// jsonString decodes a member that must be a JSON string.
func jsonString(raw jsontext.Value, member string) (string, *apierr.Error) {
	var s string
	if !coreJSONString(raw) || json.Unmarshal(raw, &s) != nil {
		return "", coreInvalidJSON(member + " must be a string")
	}
	return s, nil
}

// optionalString decodes a member that is absent or a string; null is refused.
func optionalString(raw jsontext.Value, member string) (*string, *apierr.Error) {
	if coreJSONAbsent(raw) {
		return nil, nil
	}
	s, apiErr := jsonString(raw, member)
	if apiErr != nil {
		return nil, apiErr
	}
	return &s, nil
}

// optionalBool decodes a member that is absent or a boolean; null is refused.
func optionalBool(raw jsontext.Value, member string) (*bool, *apierr.Error) {
	if coreJSONAbsent(raw) {
		return nil, nil
	}
	var b bool
	if !coreJSONBool(raw) || json.Unmarshal(raw, &b) != nil {
		return nil, coreInvalidJSON(member + " must be a boolean")
	}
	return &b, nil
}

// parseSecretFiles decodes an array of {path, contents}.
func parseSecretFiles(raw jsontext.Value, member string) ([]environments.SecretFile, *apierr.Error) {
	if !coreJSONArray(raw) {
		return nil, coreInvalidJSON(member + " must be an array")
	}
	var items []struct {
		Path     jsontext.Value `json:"path"`
		Contents jsontext.Value `json:"contents"`
	}
	if apiErr := environmentDecode(raw, &items); apiErr != nil {
		return nil, coreInvalidJSON(member + " must be an array of {path, contents} objects")
	}
	if err := environments.ValidateSecretFileCount(len(items)); err != nil {
		if ve, ok := errors.AsType[*environments.ValidationError](err); ok {
			return nil, environmentValidationError(ve)
		}
		return nil, coreInternal()
	}
	files := make([]environments.SecretFile, len(items))
	for i, item := range items {
		p, apiErr := jsonString(item.Path, fmt.Sprintf("%s[%d].path", member, i))
		if apiErr != nil {
			return nil, apiErr
		}
		c, apiErr := jsonString(item.Contents, fmt.Sprintf("%s[%d].contents", member, i))
		if apiErr != nil {
			return nil, apiErr
		}
		files[i] = environments.SecretFile{Path: p, Contents: c}
	}
	return files, nil
}

// parseRepositoryID reads a repository id. One that is not a UUID cannot exist:
// it is the 404 an unknown repository gets.
func parseRepositoryID(s string) (uuid.UUID, *apierr.Error) {
	id, err := uuid.Parse(s)
	if err != nil || id == uuid.Nil() {
		return uuid.Nil(), coreNotFound()
	}
	return id, nil
}

// parseRepositories decodes the repositories array of an environment update.
func parseRepositories(raw jsontext.Value) ([]environments.Repository, *apierr.Error) {
	const member = "repositories"
	if !coreJSONArray(raw) {
		return nil, coreInvalidJSON(member + " must be an array")
	}
	var items []struct {
		RepositoryID  jsontext.Value `json:"repositoryId"`
		BaseBranch    jsontext.Value `json:"baseBranch,omitzero"`
		SetupScript   jsontext.Value `json:"setupScript,omitzero"`
		SetupBlocking jsontext.Value `json:"setupBlocking,omitzero"`
	}
	if apiErr := environmentDecode(raw, &items); apiErr != nil {
		return nil, coreInvalidJSON(member + " must be an array of repository objects")
	}
	// Before the items are read and before any lookup: a body of 10 MiB holds
	// more than a hundred thousand of them.
	if err := environments.ValidateRepositoryCount(len(items)); err != nil {
		if ve, ok := errors.AsType[*environments.ValidationError](err); ok {
			return nil, environmentValidationError(ve)
		}
		return nil, coreInternal()
	}
	repos := make([]environments.Repository, len(items))
	for i, item := range items {
		field := func(m string) string { return fmt.Sprintf("%s[%d].%s", member, i, m) }
		idText, apiErr := jsonString(item.RepositoryID, field("repositoryId"))
		if apiErr != nil {
			return nil, apiErr
		}
		branch, apiErr := optionalString(item.BaseBranch, field("baseBranch"))
		if apiErr != nil {
			return nil, apiErr
		}
		script, apiErr := optionalString(item.SetupScript, field("setupScript"))
		if apiErr != nil {
			return nil, apiErr
		}
		blocking, apiErr := optionalBool(item.SetupBlocking, field("setupBlocking"))
		if apiErr != nil {
			return nil, apiErr
		}
		id, apiErr := parseRepositoryID(idText)
		if apiErr != nil {
			return nil, apiErr
		}
		repo := environments.Repository{RepositoryID: id}
		if branch != nil {
			repo.BaseBranch = *branch
		}
		if script != nil {
			repo.SetupScript = *script
		}
		repo.SetupBlocking = blocking != nil && *blocking
		repos[i] = repo
	}
	return repos, nil
}

// parseEnvironmentCreate reads the name of POST /environments.
func parseEnvironmentCreate(r *http.Request) (string, *apierr.Error) {
	raw, apiErr := environmentReadObject(r, MaxJSONBodyBytes)
	if apiErr != nil {
		return "", apiErr
	}
	var body struct {
		Name jsontext.Value `json:"name,omitzero"`
	}
	if apiErr := environmentDecode(raw, &body); apiErr != nil {
		return "", apiErr
	}
	if coreJSONAbsent(body.Name) {
		return "", coreInvalidName("name is required")
	}
	name, apiErr := jsonString(body.Name, "name")
	if apiErr != nil {
		return "", coreInvalidName("name must be a string")
	}
	if apiErr := validateEnvironmentName(name); apiErr != nil {
		return "", apiErr
	}
	return name, nil
}

// validateEnvironmentName applies the name rules of an environment.
func validateEnvironmentName(name string) *apierr.Error {
	err := environments.ValidateName(name)
	if err == nil {
		return nil
	}
	if ve, ok := errors.AsType[*environments.ValidationError](err); ok {
		return environmentValidationError(ve)
	}
	return coreInvalidName("name is not valid")
}

// environmentUpdate is a parsed PUT /environments/{id} body: what the request
// says, and nothing of what it leaves out. A nil member keeps the stored value;
// a given list replaces the stored one whole.
type environmentUpdate struct {
	name               *string
	makeDefault        bool
	refuseUnsetDefault bool
	answerSafety       bool

	safe, github, secrets, sandboxCredentials, agentsCredentials *bool

	// proxyAI is proxyAiCredentials: with safeForThirdParties, placeholders of
	// the AI credentials proxy instead of nothing. True needs proxy mode.
	proxyAI *bool

	// profileGiven says the request has a credentialProfileId member: profileRef
	// is its id or name, or nil for null (the owner's default). profileID is the
	// resolved id (uuid.Nil for null); the handler sets it before the edit.
	profileGiven bool
	profileRef   *string
	profileID    uuid.UUID

	envContents  *string
	secretFiles  *[]environments.SecretFile
	repositories *[]environments.Repository
}

// hasConfig reports whether the update touches the configuration (a flag or a
// content), which is what writes a version.
func (u environmentUpdate) hasConfig() bool {
	return u.safe != nil || u.github != nil || u.secrets != nil || u.sandboxCredentials != nil ||
		u.agentsCredentials != nil || u.proxyAI != nil || u.profileGiven || u.envContents != nil || u.secretFiles != nil || u.repositories != nil
}

// apply sets what the update says on c.
func (u environmentUpdate) apply(c *environments.Config) {
	if u.safe != nil {
		c.SafeForThirdParties = *u.safe
	}
	if u.github != nil {
		c.PassGithub = *u.github
	}
	if u.secrets != nil {
		c.PassSecrets = *u.secrets
	}
	if u.sandboxCredentials != nil {
		c.PassSandboxCredentials = *u.sandboxCredentials
	}
	if u.agentsCredentials != nil {
		c.PassAgentsCredentials = *u.agentsCredentials
	}
	if u.proxyAI != nil {
		c.ProxyAICredentials = *u.proxyAI
	}
	if u.profileGiven {
		c.CredentialProfileID = u.profileID
	}
	if u.envContents != nil {
		c.EnvContents = *u.envContents
	}
	if u.secretFiles != nil {
		c.SecretFiles = slices.Clone(*u.secretFiles)
	}
	if u.repositories != nil {
		c.Repositories = slices.Clone(*u.repositories)
	}
}

// parseEnvironmentUpdate reads and checks one PUT body. Member types come
// first, then the members this server refuses for now (a credential profile,
// the AI proxy, access), then the name.
func parseEnvironmentUpdate(r *http.Request) (environmentUpdate, *apierr.Error) {
	var u environmentUpdate
	raw, apiErr := environmentReadObject(r, MaxEnvironmentBodyBytes)
	if apiErr != nil {
		return u, apiErr
	}
	var body struct {
		Name                   jsontext.Value `json:"name,omitzero"`
		IsDefault              jsontext.Value `json:"isDefault,omitzero"`
		SafeForThirdParties    jsontext.Value `json:"safeForThirdParties,omitzero"`
		PassGithub             jsontext.Value `json:"passGithub,omitzero"`
		PassSecrets            jsontext.Value `json:"passSecrets,omitzero"`
		PassSandboxCredentials jsontext.Value `json:"passSandboxCredentials,omitzero"`
		PassAgentsCredentials  jsontext.Value `json:"passAgentsCredentials,omitzero"`
		CredentialProfileID    jsontext.Value `json:"credentialProfileId,omitzero"`
		ProxyAICredentials     jsontext.Value `json:"proxyAiCredentials,omitzero"`
		Access                 jsontext.Value `json:"access,omitzero"`
		EnvContents            jsontext.Value `json:"envContents,omitzero"`
		SecretFiles            jsontext.Value `json:"secretFiles,omitzero"`
		Repositories           jsontext.Value `json:"repositories,omitzero"`
	}
	if apiErr := environmentDecode(raw, &body); apiErr != nil {
		return u, apiErr
	}
	var isDefault *bool
	for _, f := range []struct {
		dst  **bool
		raw  jsontext.Value
		name string
	}{
		{&isDefault, body.IsDefault, "isDefault"},
		{&u.safe, body.SafeForThirdParties, "safeForThirdParties"},
		{&u.github, body.PassGithub, "passGithub"},
		{&u.secrets, body.PassSecrets, "passSecrets"},
		{&u.sandboxCredentials, body.PassSandboxCredentials, "passSandboxCredentials"},
		{&u.agentsCredentials, body.PassAgentsCredentials, "passAgentsCredentials"},
		{&u.proxyAI, body.ProxyAICredentials, "proxyAiCredentials"},
	} {
		if *f.dst, apiErr = optionalBool(f.raw, f.name); apiErr != nil {
			return u, apiErr
		}
	}
	if u.name, apiErr = optionalString(body.Name, "name"); apiErr != nil {
		return u, apiErr
	}
	if u.envContents, apiErr = optionalString(body.EnvContents, "envContents"); apiErr != nil {
		return u, apiErr
	}
	if !coreJSONAbsent(body.SecretFiles) {
		files, apiErr := parseSecretFiles(body.SecretFiles, "secretFiles")
		if apiErr != nil {
			return u, apiErr
		}
		u.secretFiles = &files
	}
	if !coreJSONAbsent(body.Repositories) {
		repos, apiErr := parseRepositories(body.Repositories)
		if apiErr != nil {
			return u, apiErr
		}
		u.repositories = &repos
	}
	if apiErr := environmentRefusals(body.Access); apiErr != nil {
		return u, apiErr
	}
	if !coreJSONAbsent(body.CredentialProfileID) {
		u.profileGiven = true
		if string(coreJSONTrim(body.CredentialProfileID)) != "null" {
			if !coreJSONString(body.CredentialProfileID) {
				return u, coreInvalidJSON("credentialProfileId must be a string or null")
			}
			ref, apiErr := optionalString(body.CredentialProfileID, "credentialProfileId")
			if apiErr != nil {
				return u, apiErr
			}
			u.profileRef = ref
		}
	}
	if u.name != nil {
		if apiErr := validateEnvironmentName(*u.name); apiErr != nil {
			return u, apiErr
		}
	}
	if isDefault != nil {
		u.makeDefault = *isDefault
		u.refuseUnsetDefault = !*isDefault
	}
	u.answerSafety = u.safe != nil
	return u, nil
}

// environmentRefusals answers the members of an update that name what this
// server does not have yet: access (organizations). proxyAiCredentials is read
// with the other flags; its true needs the server's proxy mode, which the
// handler knows.
func environmentRefusals(access jsontext.Value) *apierr.Error {
	if !coreJSONAbsent(access) {
		if !coreJSONObject(access) {
			return coreInvalidJSON("access must be an object")
		}
		return apierr.New(http.StatusBadRequest, apierr.CodeInvalidAccess, "access is not supported yet")
	}
	return nil
}

// sameSecretPath reports whether two secret file paths name the same file.
func sameSecretPath(a, b string) bool { return path.Clean(a) == path.Clean(b) }
