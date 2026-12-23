package api

// GET /api/v1/repos: the repositories the account can select for its
// environments, in groups, and the repositories the default environment
// selects.
//
// The account must have a git credential, else 409 conflict. The listing comes
// from the GitHub API when the account has a credential for github.com; the
// repositories registered by URL (hosts without a listing) are in groups of
// their own. Without `sync` the stored rows answer; `sync=true`, or no stored
// GitHub listing yet, asks GitHub first (repolisting_sync.go). An account
// without a github.com credential never causes a request to GitHub, `sync=true`
// included. A failed sync is an error (below), never stale rows presented as
// fresh, and the stored listing stays what it was.
//
// The groups: one per GitHub account (its login, type and avatar from the
// listing), and one per other host (type Host, the host as its login). A page
// holds consecutive repositories, so a group can continue on the next page, as
// another installation entry of the same login.
//
// The order is group (GitHub accounts, then hosts), full name, id; `sort` picks
// the direction and defaults to desc, as every list of the v1 API does. The
// cursor is a position (group, full name, id), not an offset: repositories that
// change between two pages neither repeat nor hide the ones after the cursor.

import (
	"context"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
	"github.com/nathabonfim59/bamboo-raft/internal/githubapi"
)

// PathReposListing is the route of GET /repos.
const PathReposListing = "/api/v1/repos"

// TypeReposList is the type of the 200 answer.
const TypeReposList = "repos.list"

// MaxRepoQuery bounds the q parameter of GET /repos, in bytes; the CLI applies
// the same bound before it asks.
const MaxRepoQuery = 200

// maxRepoCursor bounds the cursor parameter, in characters, before it is
// decoded.
const maxRepoCursor = 4096

// Types of an installation that is not a GitHub account of a known type.
const (
	installationTypeHost    = "Host"
	installationTypeUnknown = "Unknown"
)

// RepoListingStore is the persistence of the listing. *db.Store implements it.
type RepoListingStore interface {
	RepoSyncStore
	GitCredentials(ctx context.Context, owner uuid.UUID) ([]db.GitCredential, error)
	HasGitHubListing(ctx context.Context, owner uuid.UUID) (bool, error)
	ListRepositoryGroups(ctx context.Context, owner uuid.UUID, p db.ListRepositoryGroupsParams) ([]db.RepositoryListing, *db.RepositoryGroupCursor, error)
	DefaultEnvironment(ctx context.Context, owner uuid.UUID) (db.Environment, error)
	EnvironmentVersionConfig(ctx context.Context, owner, versionID uuid.UUID) (db.EnvironmentVersion, environments.Config, error)
	RepositoriesPresent(ctx context.Context, owner uuid.UUID, ids []uuid.UUID) (map[uuid.UUID]db.Repository, error)
}

var _ RepoListingStore = (*db.Store)(nil)

// RepoListingOptions configures GET /repos.
type RepoListingOptions struct {
	// Store is required.
	Store RepoListingStore
	// GitHub lists the repositories of a token. Nil means the GitHub API.
	GitHub RepoLister
	// BaseContext is the context a sync runs under: it ends with the server. Nil
	// means context.Background().
	BaseContext context.Context
	// Cooldown is how long a successful sync answers the next from the stored
	// rows; zero means [DefaultSyncCooldown].
	Cooldown time.Duration
	// Now is the clock of the cooldown. A test seam.
	Now func() time.Time
	// Logger receives failures; never a token. Nil discards.
	Logger *slog.Logger
}

// RepoListing serves GET /repos.
type RepoListing struct {
	store  RepoListingStore
	syncer *repoSyncer
	logger *slog.Logger
}

// NewRepoListing validates options. Register the route with
// [RegisterRepoListing].
func NewRepoListing(o RepoListingOptions) (*RepoListing, error) {
	if o.Store == nil {
		return nil, errors.New("api: the repository listing needs a store")
	}
	if o.GitHub == nil {
		o.GitHub = githubapi.New()
	}
	if o.BaseContext == nil {
		o.BaseContext = context.Background()
	}
	if o.Cooldown == 0 {
		o.Cooldown = DefaultSyncCooldown
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.Logger == nil {
		o.Logger = slog.New(slog.DiscardHandler)
	}
	return &RepoListing{
		store:  o.Store,
		logger: o.Logger,
		syncer: newRepoSyncer(o.BaseContext, o.Store, o.GitHub, o.Logger, o.Cooldown, o.Now),
	}, nil
}

// RegisterRepoListing adds GET /repos to mux.
func RegisterRepoListing(mux authz.Mux, h *RepoListing) {
	mux.HandleFunc("GET "+PathReposListing, h.list)
}

// Wait blocks until every sync that was started has ended. The server calls it
// after it cancelled the base context and before it closes the store.
func (h *RepoListing) Wait() { h.syncer.wait() }

// RepositoryInstallation is one group of the listing (schema
// RepositoryInstallation of the v1 document).
type RepositoryInstallation struct {
	// Type is Organization or User for a GitHub account, Unknown when the group
	// has only repositories registered by URL, and Host for a host other than
	// github.com.
	Type             string       `json:"type"`
	AccountLogin     string       `json:"accountLogin"`
	AccountAvatarURL *string      `json:"accountAvatarUrl"`
	Repositories     []Repository `json:"repositories"`
}

// ReposListResponse is the 200 envelope of GET /repos.
type ReposListResponse struct {
	SuccessBase
	// EnvironmentID is the id of the default environment's latest version,
	// SubenvironmentID the id of the default environment.
	EnvironmentID        string                   `json:"environmentId"`
	SubenvironmentID     *string                  `json:"subenvironmentId"`
	Installations        []RepositoryInstallation `json:"installations"`
	SelectedRepositories []SelectedRepository     `json:"selectedRepositories"`
	PageInfo             PageInfo                 `json:"pageInfo"`
}

// reposQuery is the validated query of GET /repos.
type reposQuery struct {
	sync       bool
	limit      int
	descending bool
	q          string
	selected   *bool
	after      *db.RepositoryGroupCursor
}

// parseReposQuery reads and checks the query. Unknown parameters are refused,
// as in every list of the API; the messages name the parameter, never its value.
func parseReposQuery(r *http.Request) (reposQuery, *apierr.Error) {
	values, apiErr := coreParseQuery(r)
	if apiErr != nil {
		return reposQuery{}, apiErr
	}
	q := reposQuery{limit: 100, descending: true}
	for name, vs := range values {
		if len(vs) != 1 {
			return q, coreInvalidQuery(name, "must be given once")
		}
		v := vs[0]
		switch name {
		case "sync", "selected":
			b, err := strconv.ParseBool(v)
			if err != nil || (v != "true" && v != "false") {
				return q, coreInvalidQuery(name, "must be true or false")
			}
			if name == "sync" {
				q.sync = b
			} else {
				q.selected = &b
			}
		case "limit":
			n, err := strconv.Atoi(v)
			if err != nil || n < 1 || n > 200 {
				return q, coreInvalidQuery(name, "must be an integer from 1 to 200")
			}
			q.limit = n
		case "sort":
			if v != "asc" && v != "desc" {
				return q, coreInvalidQuery(name, "must be asc or desc")
			}
			q.descending = v == "desc"
		case "q":
			if len(v) > MaxRepoQuery {
				return q, coreInvalidQuery(name, "must be at most 200 bytes")
			}
			if !repoText(v) {
				return q, coreInvalidQuery(name, "must be valid UTF-8 without NUL")
			}
			q.q = v
		case "cursor":
			if v != "" {
				c, ok := decodeRepoCursor(v)
				if !ok {
					return q, coreInvalidQuery(name, "is not valid")
				}
				q.after = &c
			}
		default:
			return q, coreInvalidQuery(name, "is not supported")
		}
	}
	return q, nil
}

// repoText reports whether s is text the database can hold: valid UTF-8 and no
// NUL. Anything else is refused as a bad query instead of failing in a query.
func repoText(s string) bool {
	return utf8.ValidString(s) && strings.IndexByte(s, 0) < 0
}

// repoCursor is the wire form of a [db.RepositoryGroupCursor].
type repoCursor struct {
	Kind int       `json:"g"`
	Key  string    `json:"k"`
	Name string    `json:"f"`
	ID   uuid.UUID `json:"i"`
}

func encodeRepoCursor(c db.RepositoryGroupCursor) string {
	raw, _ := json.Marshal(repoCursor{Kind: c.GroupKind, Key: c.GroupKey, Name: c.FullName, ID: c.ID})
	return base64.RawURLEncoding.EncodeToString(raw)
}

func decodeRepoCursor(s string) (db.RepositoryGroupCursor, bool) {
	if len(s) > maxRepoCursor {
		return db.RepositoryGroupCursor{}, false
	}
	raw, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil || len(raw) > 2048 {
		return db.RepositoryGroupCursor{}, false
	}
	var c repoCursor
	if json.Unmarshal(raw, &c, json.RejectUnknownMembers(true)) != nil ||
		(c.Kind != db.GroupGitHubAccount && c.Kind != db.GroupHost) || c.Key == "" || c.Name == "" || !repoText(c.Key) || !repoText(c.Name) {
		return db.RepositoryGroupCursor{}, false
	}
	return db.RepositoryGroupCursor{GroupKind: c.Kind, GroupKey: c.Key, FullName: c.Name, ID: c.ID}, true
}

// list serves GET /api/v1/repos.
func (h *RepoListing) list(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	q, apiErr := parseReposQuery(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	ctx := r.Context()
	creds, err := h.store.GitCredentials(ctx, owner)
	if err != nil {
		h.fail(w, r, "list git credentials", err)
		return
	}
	if len(creds) == 0 {
		apierr.WriteError(w, r, coreConflict(MessageNoGitCredential))
		return
	}
	// Only an account with a github.com credential ever causes a request to GitHub.
	for _, c := range creds {
		if c.Host != db.GitHubHost {
			continue
		}
		need := q.sync
		if !need {
			has, err := h.store.HasGitHubListing(ctx, owner)
			if err != nil {
				h.fail(w, r, "check github listing", err)
				return
			}
			need = !has
		}
		if need {
			if err := h.syncer.sync(ctx, owner, c); err != nil {
				h.syncFailed(w, r, err)
				return
			}
		}
		break
	}

	env, err := h.store.DefaultEnvironment(ctx, owner)
	if err != nil {
		h.fail(w, r, "read default environment", err)
		return
	}
	// One version for both the id in the answer and the selection: versions never
	// change, so a change or a delete after the read above cannot split them.
	_, cfg, err := h.store.EnvironmentVersionConfig(ctx, owner, env.LatestVersionID)
	if err != nil {
		h.fail(w, r, "read default environment", err)
		return
	}
	selectedIDs := make([]uuid.UUID, len(cfg.Repositories))
	for i, s := range cfg.Repositories {
		selectedIDs[i] = s.RepositoryID
	}
	params := db.ListRepositoryGroupsParams{Query: q.q, After: q.after, Descending: q.descending, Limit: q.limit}
	if q.selected != nil {
		params.IDs = selectedIDs
		params.Filter = db.RepositoriesNotIn
		if *q.selected {
			params.Filter = db.RepositoriesIn
		}
	}
	rows, next, err := h.store.ListRepositoryGroups(ctx, owner, params)
	if err != nil {
		h.fail(w, r, "list repositories", err)
		return
	}
	present, err := h.store.RepositoriesPresent(ctx, owner, selectedIDs)
	if err != nil {
		h.fail(w, r, "read selected repositories", err)
		return
	}
	selected := []SelectedRepository{}
	for _, s := range cfg.Repositories {
		// An id that is gone is skipped, as the start of a sandbox skips it.
		if repo, ok := present[s.RepositoryID]; ok {
			selected = append(selected, NewSelectedRepository(repo, s))
		}
	}
	var cursor *string
	if next != nil {
		cursor = new(encodeRepoCursor(*next))
	}
	apierr.Write(w, http.StatusOK, TypeReposList, ReposListResponse{
		SuccessBase:          success(TypeReposList),
		EnvironmentID:        env.LatestVersionID.String(),
		SubenvironmentID:     new(env.ID.String()),
		Installations:        installations(rows),
		SelectedRepositories: selected,
		PageInfo:             NewPageInfo(cursor, q.limit),
	})
}

// installations cuts a page into its groups: a new installation starts where the
// kind or the key of the group changes.
func installations(rows []db.RepositoryListing) []RepositoryInstallation {
	out := []RepositoryInstallation{}
	var kind int
	var key string
	for i, row := range rows {
		if i == 0 || row.GroupKind != kind || row.GroupKey != key {
			kind, key = row.GroupKind, row.GroupKey
			in := RepositoryInstallation{AccountLogin: row.GroupLogin, Repositories: []Repository{}}
			switch {
			case row.GroupKind == db.GroupHost:
				in.Type = installationTypeHost
			case row.GroupType != nil && *row.GroupType != "":
				in.Type = *row.GroupType
				in.AccountAvatarURL = row.GroupAvatarURL
			default:
				in.Type = installationTypeUnknown
				in.AccountAvatarURL = row.GroupAvatarURL
			}
			out = append(out, in)
		}
		last := &out[len(out)-1]
		last.Repositories = append(last.Repositories, NewRepository(row.Repository))
	}
	return out
}

// fail answers a storage failure. A canceled request writes nothing.
func (h *RepoListing) fail(w http.ResponseWriter, r *http.Request, operation string, err error) {
	if r.Context().Err() != nil {
		return
	}
	h.logger.ErrorContext(r.Context(), "api: "+operation+" failed", "error", coreErrorName(err))
	apierr.WriteError(w, r, coreInternal())
}

// syncFailed answers the failure of a sync. Each way GitHub can fail has its
// own answer, none of them quotes anything GitHub said:
//
//	token refused (401, or 403 that is not a rate limit)  409 git_credential_rejected
//	rate limit                                            503 github_rate_limited, Retry-After
//	unreachable, timeout, 5xx, oversize or bad answer     502 github_unavailable, retryable
func (h *RepoListing) syncFailed(w http.ResponseWriter, r *http.Request, err error) {
	if r.Context().Err() != nil {
		return
	}
	if e, ok := errors.AsType[*githubapi.Error](err); ok {
		switch e.Kind {
		case githubapi.KindRejected:
			apierr.WriteError(w, r, apierr.New(http.StatusConflict, CodeGitCredentialRejected,
				"GitHub refused the stored github.com token; replace it with POST /api/bbraft/git-credentials"))
		case githubapi.KindRateLimited:
			secs := int(e.RetryAfter / time.Second)
			apiErr := apierr.New(http.StatusServiceUnavailable, CodeGitHubRateLimited,
				"GitHub's rate limit for the stored token is used up").Retryable(true).RetryAfterSeconds(secs)
			apiErr.RetryAfter = secs
			apierr.WriteError(w, r, apiErr)
		default:
			apierr.WriteError(w, r, apierr.New(http.StatusBadGateway, CodeGitHubUnavailable,
				"GitHub could not be reached or answered unusably; try again").Retryable(true))
		}
		return
	}
	if errors.Is(err, errSyncSuperseded) {
		apierr.WriteError(w, r, coreConflict("the git credential changed while the repositories were listed; try again").Retryable(true))
		return
	}
	if errors.Is(err, db.ErrNotFound) {
		// The credential was deleted while the sync started.
		apierr.WriteError(w, r, coreConflict(MessageNoGitCredential))
		return
	}
	h.fail(w, r, "repository sync", err)
}
