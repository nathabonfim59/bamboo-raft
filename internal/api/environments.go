package api

// Environment endpoints of /api/v1: the list, create, update and delete of an
// environment (this file), its single-item changes (environments_items.go), and
// /secrets and POST /repos, which work on the default environment
// (environments_secrets.go). The contents of an environment (variables, secret
// files, setup scripts) are secrets that whoever may write them reads back in
// plain text (a member of an org who may only use an environment reads them
// empty, environments_access.go): every answer of these routes, errors included, carries Cache-Control:
// no-store, and nothing here puts a content in a log line, an error or an audit
// record. An audit record names the environment, the version number and the kind
// of change, and for a variable its name.

import (
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// Environment route patterns.
const (
	PathEnvironments           = "/api/v1/environments"
	PathEnvironment            = "/api/v1/environments/{environmentId}"
	PathEnvironmentUpgrade     = "/api/v1/environments/{environmentId}/upgrade"
	PathEnvironmentVar         = "/api/v1/environments/{environmentId}/vars/{key}"
	PathEnvironmentSecretFiles = "/api/v1/environments/{environmentId}/secret-files"
	PathEnvironmentRepos       = "/api/v1/environments/{environmentId}/repos"
	PathEnvironmentRepo        = "/api/v1/environments/{environmentId}/repos/{repositoryId}"
	PathSecrets                = "/api/v1/secrets"
	PathSelectRepo             = "/api/v1/repos"
)

// Path parameter names of the environment routes.
const (
	ParamEnvironmentID = "environmentId"
	ParamVariableKey   = "key"
	ParamRepositoryID  = "repositoryId"
)

// Environment response types.
const (
	TypeEnvironmentList     = "environments.list"
	TypeEnvironmentUpdated  = "environment.updated"
	TypeEnvironmentDeleted  = "environment.deleted"
	TypeEnvironmentChanged  = "environment.changed"
	TypeEnvironmentUpgraded = "environment.upgraded"
	TypeSecretsInfo         = "secrets.info"
	TypeSecretsUpdated      = "secrets.updated"
	TypeReposUpdated        = "repos.updated"
)

// Request body limits. A body is read whole, so these are also what one request
// can hold in memory (about three times over while it is decoded).
//
// The limits of a configuration are 1 MiB of variables, 2 MiB of secret files
// and 20 setup scripts of 64 KiB (1.25 MiB), with paths and branches about
// 130 KiB: 4.4 MiB of text. JSON writes a newline, a quote, a backslash or a tab
// as two bytes, so ordinary text, even every byte of it escaped this way, fits
// in twice that, 8.8 MiB: a whole environment may be 10 MiB. One secret file is
// 2 MiB of contents and a 1 KiB path, twice over: 5 MiB. POST /secrets holds the
// variables and the files, 3 MiB and 128 paths, twice over: 7 MiB. Text of
// control characters, which JSON writes in six bytes, can exceed them and is
// refused. Every other body of these routes keeps [MaxJSONBodyBytes].
const (
	MaxEnvironmentBodyBytes = 10 << 20
	MaxSecretFileBodyBytes  = 5 << 20
	MaxSecretsBodyBytes     = 7 << 20
)

// MaxEnvironmentVersionsListed bounds the versions an environment answer lists,
// newest first: every change adds one, and an answer must not grow with them.
const MaxEnvironmentVersionsListed = 100

// secretsPushTimeout bounds the push of a saved configuration to the running
// sandboxes. It runs after the commit and cannot turn the answer into an error.
const secretsPushTimeout = 2 * time.Minute

// errEnvironmentItemNotFound means the variable, secret file or repository a
// change names is not in the environment.
var errEnvironmentItemNotFound = errors.New("api: environment item not found")

// EnvironmentStore is the owner-scoped persistence the environment handlers
// consume. *db.Store implements it.
type EnvironmentStore interface {
	ListEnvironments(ctx context.Context, owner uuid.UUID) ([]db.Environment, error)
	DefaultEnvironment(ctx context.Context, owner uuid.UUID) (db.Environment, error)
	// The writes name who makes them: the store checks an organization member's
	// role again in the transaction that writes.
	CreateEnvironmentAs(ctx context.Context, actor, owner uuid.UUID, name string, access *db.ResourceAccessUpdate) (db.Environment, error)
	DeleteEnvironmentAs(ctx context.Context, actor, owner, id uuid.UUID) (db.Environment, error)
	EditEnvironmentAs(ctx context.Context, actor, owner, id uuid.UUID, edit db.EnvironmentEdit) (db.EnvironmentEditResult, error)
	EditDefaultEnvironment(ctx context.Context, owner uuid.UUID, edit db.EnvironmentEdit) (db.EnvironmentEditResult, error)
	ChangeEnvironmentAs(ctx context.Context, actor, owner, id uuid.UUID, fn func(*environments.Config) error) (db.EnvironmentVersion, error)
	EnvironmentVersions(ctx context.Context, owner, environment uuid.UUID, limit int) ([]db.EnvironmentVersion, error)
	EnvironmentVersionConfig(ctx context.Context, owner, versionID uuid.UUID) (db.EnvironmentVersion, environments.Config, error)
	Repository(ctx context.Context, owner, id uuid.UUID) (db.Repository, error)
	RepositoriesByID(ctx context.Context, owner uuid.UUID, ids []uuid.UUID) ([]db.Repository, error)
	RepositoriesPresent(ctx context.Context, owner uuid.UUID, ids []uuid.UUID) (map[uuid.UUID]db.Repository, error)
	HasGitCredential(ctx context.Context, owner uuid.UUID) (bool, error)
}

var (
	_ EnvironmentStore = (*db.Store)(nil)
	_ EnvironmentUsage = (*db.Store)(nil)
)

// EnvironmentUsage counts the sandboxes pinned to the versions of an
// environment. *db.Store implements it; without one every count is 0.
type EnvironmentUsage interface {
	// SandboxCounts returns, by version id, how many of the owner's active
	// sandboxes are pinned to each version of the environment. A version that is
	// absent has none. One query per call.
	SandboxCounts(ctx context.Context, owner, environment uuid.UUID) (map[uuid.UUID]int, error)
}

// SecretsPushResult counts the running sandboxes a saved configuration reached.
// The zero value is "not known": Known is set only when the counts were read, so
// a pusher that forgets it can never be taken for "nothing was left behind".
type SecretsPushResult struct {
	// Known says that Updated and Failed are counts the server read.
	Known   bool
	Updated int
	Failed  int
}

// SecretsPusher sends the default environment's new version to the running
// sandboxes that use it. It runs after the version is committed and has no
// error: what it could not do is counted in Failed, and when even the count could
// not be read the result is not Known and the answer has no `pushed`. Without a
// pusher the answer has no `pushed` either: absent is "not known", never 0 and 0.
type SecretsPusher interface {
	PushSecrets(ctx context.Context, owner uuid.UUID, environment db.Environment, version db.EnvironmentVersion) SecretsPushResult
}

// EnvironmentOptions configures the environment handlers.
type EnvironmentOptions struct {
	// Store is the persistence. Required.
	Store EnvironmentStore
	// Usage counts the sandboxes of a version. Nil counts none.
	Usage EnvironmentUsage
	// Pusher pushes /secrets updates. Nil pushes nothing.
	Pusher SecretsPusher
	// Upgrader serves the upgrade route. Nil: the route answers 404.
	Upgrader EnvironmentUpgrader
	// Profiles resolves the credentialProfileId of an update (an id or a name).
	// Nil: every non-null credentialProfileId answers 404.
	Profiles EnvironmentProfiles
	// ProxyMode says whether the server's AI proxy mode is on (a guest URL and a
	// placeholder key). Nil: off, and proxyAiCredentials true answers 400
	// ai_proxy_off. The stored value is shown whatever the mode.
	ProxyMode func() bool
	// Logger receives operational failures and the audit records. Nil discards
	// them.
	Logger *slog.Logger
}

// EnvironmentProfiles finds the credential profile an environment update names.
// *db.Store implements it.
type EnvironmentProfiles interface {
	CredentialProfileByRef(ctx context.Context, owner uuid.UUID, ref string) (db.CredentialProfileView, error)
}

var _ EnvironmentProfiles = (*db.Store)(nil)

// EnvironmentHandlers serves the environment, secrets and repository
// selection routes.
type EnvironmentHandlers struct {
	store    EnvironmentStore
	usage    EnvironmentUsage
	pusher   SecretsPusher
	upgrader EnvironmentUpgrader
	profiles EnvironmentProfiles
	proxyOn  func() bool
	logger   *slog.Logger
}

// NewEnvironmentHandlers validates options and returns the handlers. Register
// their routes with [RegisterEnvironments].
func NewEnvironmentHandlers(options EnvironmentOptions) (*EnvironmentHandlers, error) {
	if options.Store == nil {
		return nil, errors.New("api: environments need a store")
	}
	logger := options.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &EnvironmentHandlers{store: options.Store, usage: options.Usage, pusher: options.Pusher, upgrader: options.Upgrader, profiles: options.Profiles, proxyOn: options.ProxyMode, logger: logger}, nil
}

type environmentRoute struct {
	pattern string
	handler http.HandlerFunc
}

// routes lists every route with the handler that serves it. Every handler is
// wrapped so that its answers, errors included, are no-store.
func (h *EnvironmentHandlers) routes() []environmentRoute {
	routes := []environmentRoute{
		{"GET " + PathEnvironments, h.list},
		{"POST " + PathEnvironments, h.create},
		{"PUT " + PathEnvironment, h.update},
		{"DELETE " + PathEnvironment, h.delete},
		{"POST " + PathEnvironmentUpgrade, h.upgrade},
		{"PUT " + PathEnvironmentVar, h.setVariable},
		{"DELETE " + PathEnvironmentVar, h.deleteVariable},
		{"PUT " + PathEnvironmentSecretFiles, h.setSecretFile},
		{"DELETE " + PathEnvironmentSecretFiles, h.deleteSecretFile},
		{"POST " + PathEnvironmentRepos, h.addRepository},
		{"DELETE " + PathEnvironmentRepo, h.removeRepository},
		{"GET " + PathSecrets, h.getSecrets},
		{"POST " + PathSecrets, h.setSecrets},
		{"POST " + PathSelectRepo, h.selectRepository},
	}
	for i := range routes {
		next := routes[i].handler
		routes[i].handler = func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", "no-store")
			next(w, r)
		}
	}
	return routes
}

// EnvironmentRoutePatterns returns the ServeMux patterns [RegisterEnvironments]
// registers, so that a test can walk them.
func EnvironmentRoutePatterns() []string {
	var h *EnvironmentHandlers // routes does not read it
	routes := h.routes()
	patterns := make([]string, len(routes))
	for i, route := range routes {
		patterns[i] = route.pattern
	}
	return patterns
}

// RegisterEnvironments adds the environment routes to mux. The server owns the
// middleware stack; all of them need a bearer identity. GET /repos is not here.
func RegisterEnvironments(mux authz.Mux, h *EnvironmentHandlers) {
	for _, route := range h.routes() {
		mux.HandleFunc(route.pattern, route.handler)
	}
}

// SecretFile is one secret file on the wire.
type SecretFile struct {
	Path     string `json:"path"`
	Contents string `json:"contents"`
}

// EnvironmentVersionSummary is one entry of an environment's version history.
type EnvironmentVersionSummary struct {
	ID            string    `json:"id"`
	VersionNumber int       `json:"versionNumber"`
	SandboxCount  int       `json:"sandboxCount"`
	CreatedAt     time.Time `json:"createdAt"`
}

// SandboxEnvironment is one environment on the wire: its latest version's
// flags and contents (secrets, in plain text for whoever may write it: the
// owner of a personal one, the owner and admins of an org's). A member of an org
// gets envContents and the contents of the secret files empty, with the paths.
// credentialProfileId is the id of the profile it names, null for the owner's
// default.
type SandboxEnvironment struct {
	ID                     string                      `json:"id"`
	Name                   string                      `json:"name"`
	IsDefault              bool                        `json:"isDefault"`
	LatestVersionID        string                      `json:"latestVersionId"`
	LatestVersionNumber    int                         `json:"latestVersionNumber"`
	SafetyAnsweredAt       *time.Time                  `json:"safetyAnsweredAt"`
	SafeForThirdParties    bool                        `json:"safeForThirdParties"`
	PassGithub             bool                        `json:"passGithub"`
	PassSecrets            bool                        `json:"passSecrets"`
	PassSandboxCredentials bool                        `json:"passSandboxCredentials"`
	PassAgentsCredentials  bool                        `json:"passAgentsCredentials"`
	CredentialProfileID    *string                     `json:"credentialProfileId"`
	ProxyAICredentials     bool                        `json:"proxyAiCredentials"`
	EnvContents            string                      `json:"envContents"`
	SecretFiles            []SecretFile                `json:"secretFiles"`
	SelectedRepositories   []SelectedRepository        `json:"selectedRepositories"`
	Versions               []EnvironmentVersionSummary `json:"versions"`
	Access                 ResourceAccess              `json:"access"`
}

// EnvironmentResponse answers an update or a delete of one environment.
type EnvironmentResponse struct {
	SuccessBase
	Success     bool               `json:"success"`
	Environment SandboxEnvironment `json:"environment"`
}

// EnvironmentChangeResponse answers a change of one variable, file or
// repository.
type EnvironmentChangeResponse struct {
	SuccessBase
	Success       bool   `json:"success"`
	VersionID     string `json:"versionId"`
	VersionNumber int    `json:"versionNumber"`
}

// wireSecretFiles converts files to their wire form; the result is never nil.
func wireSecretFiles(files []environments.SecretFile) []SecretFile {
	out := make([]SecretFile, len(files))
	for i, f := range files {
		out[i] = SecretFile{Path: f.Path, Contents: f.Contents}
	}
	return out
}

// selectedRepositories joins the repositories a configuration selects with the
// stored repositories. A selection whose repository is gone is left out.
func (h *EnvironmentHandlers) selectedRepositories(ctx context.Context, owner uuid.UUID, selected []environments.Repository) ([]SelectedRepository, error) {
	out := make([]SelectedRepository, 0, len(selected))
	if len(selected) == 0 {
		return out, nil
	}
	ids := make([]uuid.UUID, len(selected))
	for i, s := range selected {
		ids[i] = s.RepositoryID
	}
	present, err := h.store.RepositoriesPresent(ctx, owner, ids)
	if err != nil {
		return nil, err
	}
	for _, s := range selected {
		if r, ok := present[s.RepositoryID]; ok {
			out = append(out, NewSelectedRepository(r, s))
		}
	}
	return out, nil
}

// environmentWire opens one version of an environment and builds its wire form.
// The version is given, never "the latest again", so that the flags, the number
// and the contents of one entry belong together. With hide, the variables and
// the contents of the secret files are left empty: what a member of an org who
// may only use the environment reads.
func (h *EnvironmentHandlers) environmentWire(ctx context.Context, owner uuid.UUID, e db.Environment, versionID uuid.UUID, hide bool) (SandboxEnvironment, error) {
	v, cfg, err := h.store.EnvironmentVersionConfig(ctx, owner, versionID)
	if err != nil {
		return SandboxEnvironment{}, err
	}
	versions, err := h.store.EnvironmentVersions(ctx, owner, e.ID, MaxEnvironmentVersionsListed)
	if err != nil {
		return SandboxEnvironment{}, err
	}
	var counts map[uuid.UUID]int
	if h.usage != nil {
		if counts, err = h.usage.SandboxCounts(ctx, owner, e.ID); err != nil {
			return SandboxEnvironment{}, err
		}
	}
	selected, err := h.selectedRepositories(ctx, owner, cfg.Repositories)
	if err != nil {
		return SandboxEnvironment{}, err
	}
	out := SandboxEnvironment{
		ID:                     e.ID.String(),
		Name:                   e.Name,
		IsDefault:              e.IsDefault,
		LatestVersionID:        v.ID.String(),
		LatestVersionNumber:    v.Number,
		SafeForThirdParties:    cfg.SafeForThirdParties,
		PassGithub:             cfg.PassGithub,
		PassSecrets:            cfg.PassSecrets,
		PassSandboxCredentials: cfg.PassSandboxCredentials,
		PassAgentsCredentials:  cfg.PassAgentsCredentials,
		ProxyAICredentials:     cfg.ProxyAICredentials,
		EnvContents:            cfg.EnvContents,
		SecretFiles:            wireSecretFiles(cfg.SecretFiles),
		SelectedRepositories:   selected,
		Versions:               make([]EnvironmentVersionSummary, len(versions)),
		Access:                 wireResourceAccess(e.Access),
	}
	if hide {
		out.EnvContents = ""
		for i := range out.SecretFiles {
			out.SecretFiles[i].Contents = ""
		}
		// A setup script may carry a secret too.
		for i := range out.SelectedRepositories {
			out.SelectedRepositories[i].SetupScript = ""
		}
	}
	if e.SafetyAnsweredAt != nil {
		out.SafetyAnsweredAt = new(e.SafetyAnsweredAt.UTC())
	}
	if cfg.CredentialProfileID != uuid.Nil() {
		out.CredentialProfileID = new(cfg.CredentialProfileID.String())
	}
	for i, ver := range versions {
		out.Versions[i] = EnvironmentVersionSummary{
			ID: ver.ID.String(), VersionNumber: ver.Number, SandboxCount: counts[ver.ID], CreatedAt: ver.CreatedAt.UTC(),
		}
	}
	return out, nil
}

// target reads the authenticated owner and the environment id of the path. An
// id that is not a UUID cannot exist.
func environmentTarget(r *http.Request) (uuid.UUID, uuid.UUID, *apierr.Error) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		return uuid.Nil(), uuid.Nil(), apiErr
	}
	id, err := uuid.Parse(r.PathValue(ParamEnvironmentID))
	if err != nil || id == uuid.Nil() {
		return uuid.Nil(), uuid.Nil(), coreNotFound()
	}
	return owner, id, nil
}

// list serves GET /api/v1/environments.
func (h *EnvironmentHandlers) list(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	envs, err := h.store.ListEnvironments(r.Context(), owner)
	if err != nil {
		h.fail(w, r, "list environments", err)
		return
	}
	// A member of an org does not see what its access list leaves them out of.
	if user := requestEnvUser(r); user != nil {
		envs = slices.DeleteFunc(envs, func(e db.Environment) bool { return !user.allows(e) })
	}
	h.writeList(w, r, owner, keyEnvironments(r, envs))
}

// writeList answers with the environments, opening and encoding one at a time:
// an account can have many, each with 3 MiB of contents, and the answer must not
// hold them all. Everything that can fail with an error answer comes before the
// status line (the first environment is opened first); a failure after it aborts
// the connection, so that the client never takes a short answer for a whole one.
func (h *EnvironmentHandlers) writeList(w http.ResponseWriter, r *http.Request, owner uuid.UUID, envs []db.Environment) {
	ctx := r.Context()
	hide := !requestEnvUser(r).manages()
	encode := func(e db.Environment) ([]byte, error) {
		wire, err := h.environmentWire(ctx, owner, e, e.LatestVersionID, hide)
		if err != nil {
			return nil, err
		}
		return json.Marshal(wire)
	}
	var first []byte
	if len(envs) > 0 {
		var err error
		if first, err = encode(envs[0]); err != nil {
			h.fail(w, r, "list environments", err)
			return
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	h.writeOrAbort(ctx, w, []byte(`{"ok":true,"type":"`+TypeEnvironmentList+`","environments":[`))
	for i, e := range envs {
		raw := first
		first = nil
		if i > 0 {
			var err error
			if raw, err = encode(e); err != nil {
				h.abort(ctx, "list environments", err)
			}
			h.writeOrAbort(ctx, w, []byte{','})
		}
		h.writeOrAbort(ctx, w, raw)
	}
	h.writeOrAbort(ctx, w, []byte(`]}`))
}

func (h *EnvironmentHandlers) writeOrAbort(ctx context.Context, w http.ResponseWriter, p []byte) {
	if _, err := w.Write(p); err != nil {
		h.abort(ctx, "write environments", err)
	}
}

// abort ends a response that has begun and cannot go on. net/http closes the
// connection without a log line for this panic value.
func (h *EnvironmentHandlers) abort(ctx context.Context, operation string, err error) {
	if ctx.Err() == nil {
		h.logger.ErrorContext(ctx, "api: "+operation+" failed after the answer began", "error", coreErrorName(err))
	}
	panic(http.ErrAbortHandler)
}

// create serves POST /api/v1/environments.
func (h *EnvironmentHandlers) create(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	name, access, apiErr := parseEnvironmentCreate(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	env, err := h.store.CreateEnvironmentAs(r.Context(), environmentWriter(r, owner), owner, name, access)
	if errors.Is(err, db.ErrNameTaken) {
		apierr.WriteError(w, r, apierr.New(http.StatusConflict, apierr.CodeConflict, "an environment with this name already exists"))
		return
	}
	if err != nil {
		h.fail(w, r, "create environment", err)
		return
	}
	h.audit(r.Context(), owner, env.ID, env.LatestVersionNumber, "environment.create", "")
	envs, err := h.store.ListEnvironments(r.Context(), owner)
	if err != nil {
		h.fail(w, r, "create environment", err)
		return
	}
	h.writeList(w, r, owner, envs)
}

// update serves PUT /api/v1/environments/{environmentId}: a partial update.
func (h *EnvironmentHandlers) update(w http.ResponseWriter, r *http.Request) {
	owner, id, apiErr := environmentTarget(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	update, apiErr := parseEnvironmentUpdate(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	ctx := r.Context()
	if update.proxyAI != nil && *update.proxyAI && (h.proxyOn == nil || !h.proxyOn()) {
		apierr.WriteError(w, r, apierr.New(http.StatusBadRequest, apierr.CodeAIProxyOff,
			"the AI credentials proxy is off on this server; proxyAiCredentials cannot be true"))
		return
	}
	if update.repositories != nil {
		// Unknown and foreign repositories are 404 like the environment is.
		ids := make([]uuid.UUID, len(*update.repositories))
		for i, repo := range *update.repositories {
			ids[i] = repo.RepositoryID
		}
		if _, err := h.store.RepositoriesByID(ctx, owner, ids); err != nil {
			h.fail(w, r, "update environment", err)
			return
		}
	}
	if update.profileGiven && update.profileRef != nil {
		var found db.CredentialProfileView
		var err error
		// An org has no credential profiles, so none can be named; asking the
		// store would make it the org's default profile.
		if h.profiles != nil && requestEnvUser(r) == nil {
			found, err = h.profiles.CredentialProfileByRef(ctx, owner, *update.profileRef)
		} else {
			err = db.ErrNotFound
		}
		if errors.Is(err, db.ErrNotFound) {
			apierr.WriteError(w, r, apierr.New(http.StatusNotFound, apierr.CodeCredentialProfileNotFound, "credential profile not found"))
			return
		}
		if err != nil {
			h.fail(w, r, "update environment", err)
			return
		}
		update.profileID = found.ID
	}
	edit := db.EnvironmentEdit{
		Name:               update.name,
		MakeDefault:        update.makeDefault,
		RefuseUnsetDefault: update.refuseUnsetDefault,
		AnswerSafety:       update.answerSafety,
		Access:             update.access,
	}
	if update.hasConfig() {
		edit.Config = func(c *environments.Config) error {
			update.apply(c)
			return nil
		}
	}
	res, err := h.store.EditEnvironmentAs(ctx, environmentWriter(r, owner), owner, id, edit)
	switch {
	case errors.Is(err, db.ErrNameTaken):
		apierr.WriteError(w, r, apierr.New(http.StatusBadRequest, apierr.CodeInvalidName, "name: another environment already has this name"))
		return
	case errors.Is(err, db.ErrEnvironmentIsDefault):
		apierr.WriteError(w, r, apierr.New(http.StatusBadRequest, apierr.CodeInvalidEnvironment,
			"isDefault: this is the default environment; make another one the default instead"))
		return
	case errors.Is(err, db.ErrCredentialProfileGone):
		apierr.WriteError(w, r, apierr.New(http.StatusNotFound, apierr.CodeCredentialProfileNotFound, "credential profile not found"))
		return
	case err != nil:
		h.fail(w, r, "update environment", err)
		return
	}
	// The change is committed: its record comes before anything that can fail.
	h.audit(ctx, owner, id, res.Version.Number, updateKind(update, res), "")
	wire, err := h.environmentWire(ctx, owner, res.Environment, res.Version.ID, !requestEnvUser(r).manages())
	if err != nil {
		h.fail(w, r, "update environment", err)
		return
	}
	h.writeEnvironment(w, TypeEnvironmentUpdated, wire)
}

// updateKind names what an update did, for the audit record.
func updateKind(u environmentUpdate, res db.EnvironmentEditResult) string {
	kind := "environment.update"
	if res.NewVersion {
		kind += ".version"
	}
	if u.name != nil {
		kind += ".rename"
	}
	if u.makeDefault {
		kind += ".default"
	}
	if u.answerSafety {
		kind += ".safety"
	}
	if u.access != nil {
		kind += ".access"
	}
	return kind
}

// delete serves DELETE /api/v1/environments/{environmentId}.
func (h *EnvironmentHandlers) delete(w http.ResponseWriter, r *http.Request) {
	owner, id, apiErr := environmentTarget(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	ctx := r.Context()
	env, err := h.store.DeleteEnvironmentAs(ctx, environmentWriter(r, owner), owner, id)
	switch {
	case errors.Is(err, db.ErrEnvironmentIsDefault), errors.Is(err, db.ErrLastEnvironment):
		apierr.WriteError(w, r, apierr.New(http.StatusConflict, apierr.CodeIsDefault,
			"the default environment, and the last one, cannot be deleted; make another one the default first"))
		return
	case err != nil:
		h.fail(w, r, "delete environment", err)
		return
	}
	// The change is committed: its record comes before anything that can fail.
	h.audit(ctx, owner, id, env.LatestVersionNumber, "environment.delete", "")
	wire, err := h.environmentWire(ctx, owner, env, env.LatestVersionID, !requestEnvUser(r).manages())
	if err != nil {
		h.fail(w, r, "delete environment", err)
		return
	}
	h.writeEnvironment(w, TypeEnvironmentDeleted, wire)
}

func (h *EnvironmentHandlers) writeEnvironment(w http.ResponseWriter, typ string, wire SandboxEnvironment) {
	apierr.Write(w, http.StatusOK, typ, EnvironmentResponse{SuccessBase: success(typ), Success: true, Environment: wire})
}

// audit records one change. It names the account, the environment, the version
// number and the kind of change, and for a variable its name: no content.
func (h *EnvironmentHandlers) audit(ctx context.Context, owner, environment uuid.UUID, version int, kind, variable string) {
	attrs := []any{"audit", true, "owner", owner.String(), "environment", environment.String(), "version", version, "change", kind}
	if variable != "" {
		attrs = append(attrs, "variable", variable)
	}
	h.logger.InfoContext(ctx, "api: environment changed", attrs...)
}

// fail writes the answer for a store error that has no special meaning for the
// operation. A canceled request gets none.
func (h *EnvironmentHandlers) fail(w http.ResponseWriter, r *http.Request, operation string, err error) {
	ctx := r.Context()
	if ctx.Err() != nil {
		return
	}
	var apiErr *apierr.Error
	switch {
	case errors.Is(err, db.ErrNotFound), errors.Is(err, errEnvironmentItemNotFound):
		apiErr = coreNotFound()
	case errors.Is(err, db.ErrNotOrgMember):
		// The org was deleted, or the caller left it, while the request ran.
		apiErr = notOrgMember()
	case errors.Is(err, db.ErrOrgRole):
		// The caller's role changed while the request ran.
		apiErr = accessOrgRole()
	default:
		if ae, ok := errors.AsType[*db.AccessError](err); ok {
			apiErr = invalidAccess("access: " + ae.Reason)
			break
		}
		if ve, ok := errors.AsType[*environments.ValidationError](err); ok {
			apiErr = environmentValidationError(ve)
			break
		}
		h.logger.ErrorContext(ctx, "api: "+operation+" failed", "error", coreErrorName(err))
		apiErr = coreInternal()
	}
	apierr.WriteError(w, r, apiErr)
}

// environmentValidationError is the 400 for a refused configuration. The error
// names the field and the rule (and a variable's name), never a value.
func environmentValidationError(ve *environments.ValidationError) *apierr.Error {
	message := ve.Field + ": " + ve.Rule
	if ve.Variable != "" {
		message = ve.Field + ": variable " + ve.Variable + ": " + ve.Rule
	}
	if ve.Field == "name" {
		return apierr.New(http.StatusBadRequest, apierr.CodeInvalidName, message)
	}
	return apierr.New(http.StatusBadRequest, apierr.CodeInvalidEnvironment, message)
}
