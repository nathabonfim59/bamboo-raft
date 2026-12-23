package cli

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/credprofiles"
)

// The `bbraft ai` commands call the credential profile routes of the v1 API
// (api/bbraft-v1.yaml). They go through the raw NewRequest/Do of the client, as
// the agent commands do, so APIClient itself does not grow. No answer of these
// routes holds a secret value, and no request body is ever part of an error.

// aiKeyRequest is the body of PUT /credential-profiles/{profile}/keys/{credential}
// and POST /credential-profiles/{profile}/accounts/{credential}. The value is
// only ever put into this body.
type aiKeyRequest struct {
	Value       string `json:"value"`
	KeepCurrent bool   `json:"keepCurrent,omitzero"`
}

// aiCustomAPIRequest is the body of PUT /credential-profiles/{profile}/custom-apis/{name}.
type aiCustomAPIRequest struct {
	Value   string `json:"value"`
	BaseURL string `json:"baseUrl"`
}

// aiCreateRequest is the body of POST /credential-profiles.
type aiCreateRequest struct {
	Name     string `json:"name"`
	Org      string `json:"org,omitzero"`
	CopyFrom string `json:"copyFrom,omitzero"`
}

// aiUpdateRequest is the body of PUT /credential-profiles/{profile}.
type aiUpdateRequest struct {
	Name      *string `json:"name,omitzero"`
	IsDefault *bool   `json:"isDefault,omitzero"`
}

// aiProfilePath returns the path of a profile route: ref is an id or a name.
func aiProfilePath(ref string, rest ...string) string {
	path := api.PathCredentialProfiles
	if ref == "" {
		return path
	}
	path += "/" + url.PathEscape(ref)
	for _, part := range rest {
		path += "/" + url.PathEscape(part)
	}
	return path
}

// aiListProfiles reads the profiles the caller can use.
func aiListProfiles(ctx context.Context, client APIClient) (api.CredentialProfileListResponse, error) {
	var out api.CredentialProfileListResponse
	err := agentCall(ctx, client, http.MethodGet, aiProfilePath(""), nil, nil, &out, api.TypeCredentialProfileList)
	return out, err
}

// aiProfileCall calls a route that answers with one profile.
func aiProfileCall(ctx context.Context, client APIClient, method, path string, body any) (api.CredentialProfileResponse, error) {
	var out api.CredentialProfileResponse
	err := agentCall(ctx, client, method, path, nil, body, &out, api.TypeCredentialProfileCreated, api.TypeCredentialProfileUpdated)
	return out, err
}

// aiAccountsCall calls a route that answers with the accounts of one credential.
func aiAccountsCall(ctx context.Context, client APIClient, method, path string, body any) (api.CredentialAccountsResponse, error) {
	var out api.CredentialAccountsResponse
	err := agentCall(ctx, client, method, path, nil, body, &out, api.TypeCredentialAccountList)
	return out, err
}

// aiDefaultProfile returns the owner's default profile, the one a command uses
// when it names none.
func aiDefaultProfile(ctx context.Context, client APIClient) (api.CredentialProfileWire, error) {
	list, err := aiListProfiles(ctx, client)
	if err != nil {
		return api.CredentialProfileWire{}, err
	}
	for _, p := range list.Profiles {
		if p.IsDefault {
			return p, nil
		}
	}
	return api.CredentialProfileWire{}, &CLIError{Code: "credential_profile_not_found", Message: "you have no default credential profile yet: create one with bbraft ai profile new"}
}

// aiProfileRef returns the profile a command works on: the one named by
// --profile (an id or a name, sent as it is), or the owner's default.
func aiProfileRef(ctx context.Context, client APIClient, named string) (string, error) {
	if named != "" {
		return named, nil
	}
	p, err := aiDefaultProfile(ctx, client)
	if err != nil {
		return "", err
	}
	return p.ID, nil
}

// aiResolveAccount picks one account of a credential by what the user typed:
// its id, its number in the list (1 is the first), or the last characters of its
// key as the list shows them. A reference that fits several accounts or none is
// refused; the error names none of the keys.
func aiResolveAccount(accounts []api.CredentialAccountWire, ref string) (api.CredentialAccountWire, int, error) {
	notFound := &CLIError{Code: "not_found", Message: fmt.Sprintf("no account %q: see bbraft ai accounts", ref)}
	if ref == "" {
		return api.CredentialAccountWire{}, 0, notFound
	}
	for i, acc := range accounts {
		if acc.ID == ref {
			return acc, i + 1, nil
		}
	}
	if n, err := strconv.Atoi(ref); err == nil && len(ref) <= 2 {
		if n >= 1 && n <= len(accounts) {
			return accounts[n-1], n, nil
		}
		return api.CredentialAccountWire{}, 0, notFound
	}
	tail := strings.TrimPrefix(ref, "…")
	if tail == "" {
		return api.CredentialAccountWire{}, 0, notFound
	}
	var matches []int
	for i, acc := range accounts {
		if strings.HasSuffix(acc.Label, tail) {
			matches = append(matches, i)
		}
	}
	switch len(matches) {
	case 0:
		return api.CredentialAccountWire{}, 0, notFound
	case 1:
		return accounts[matches[0]], matches[0] + 1, nil
	}
	return api.CredentialAccountWire{}, 0, &CLIError{Code: "ambiguous", Message: fmt.Sprintf("%q fits %d accounts: use the number of the account in bbraft ai accounts", ref, len(matches))}
}

// aiFail turns the refusals of the credential routes into messages that say what
// to do. The API's status and code are kept; only the message changes. Any other
// error is returned as it is. credential names the credential the command was
// about, and may be empty.
func aiFail(err error, profile, credential string) error {
	apiErr, ok := errors.AsType[*APIError](err)
	if !ok {
		return err
	}
	out := *apiErr
	switch apiErr.Code {
	case apierr.CodeNotAnAPIKey:
		out.Message = fmt.Sprintf("%s is a sign-in or cloud credential, not an API key, and this server never stores those: set an API key (for example anthropic-api-key), or pass your own token into the sandbox with an environment secret or sign in inside it", credential)
	case apierr.CodeInUse:
		out.Message = fmt.Sprintf("an environment still names the credential profile %s: point the environment at another profile, then delete this one", profile)
	case apierr.CodeIsDefault:
		out.Message = fmt.Sprintf("%s is your default credential profile: make another one the default first (bbraft ai profile default NAME)", profile)
	case apierr.CodeCredentialProfileNotFound:
		out.Message = "no such credential profile: see bbraft ai profiles"
	default:
		if apiErr.Status == http.StatusNotFound {
			out.Message = "not found: no such credential profile, account or custom API (see bbraft ai profiles)"
		}
	}
	return &out
}

// aiCredentialIDs is every credential id of the v1 API; aiKeyIDs is the ones
// that hold an API key.
func aiCredentialIDs() []string { return credprofiles.IDs() }

func aiKeyIDs() []string { return credprofiles.APIKeyIDs() }

// aiCheckCredential refuses an id that is not in the v1 enum before any request.
func aiCheckCredential(id string) error {
	if credprofiles.KindOf(id) == credprofiles.KindUnknown {
		return &UsageError{Err: fmt.Errorf("CREDENTIAL %q is not a credential id: one of %s", id, strings.Join(aiCredentialIDs(), ", "))}
	}
	return nil
}

// aiProfileNames returns the names of the profiles for completion, each with a
// marker of the default.
func aiProfileNames(list []api.CredentialProfileWire) []string {
	out := make([]string, 0, len(list))
	for _, p := range list {
		note := "profile"
		if p.IsDefault {
			note = "default profile"
		}
		out = append(out, p.Name+"\t"+note)
	}
	slices.Sort(out)
	return out
}
