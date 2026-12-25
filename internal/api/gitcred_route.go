package api

// POST /api/bbraft/sandboxes/{sandboxId}/git-credential: the answer to git's
// credential helper inside a sandbox (D8). It is a security boundary: the caller
// is a process in a VM, and the answer is the account's git token.
//
// The request comes only through the guest-call channel, which authenticates
// with no API key: the identity is the owner of the sandbox the node stamped on
// the call, and its key id is [GuestCallKeyID]. An API key, also the owner's,
// gets 404, and the route is not even mounted on the bearer stack (see
// roles.go). The token is handed out only when ALL of these hold:
//
//   - the protocol is https;
//   - the sandbox is pinned to an environment version (a sandbox created by an
//     older server, or one that has no pin, gets nothing) and noEnv is off;
//   - that version passes git access by [environments.Config.Effective] (the
//     version's flags decide, nothing else: safeForThirdParties withholds), and
//     so does the latest version of the same environment, which is not deleted.
//     Giving is pinned, taking away acts at once: an owner who turns git off, says
//     "safe for third parties" or deletes the environment ends it for the
//     sandboxes that already run, with their next call;
//   - the host, in canonical form ([environments.CanonicalHost]: host[:port],
//     lower case, :443 dropped), is exactly the host of a credential of the
//     sandbox's owner. A trailing dot, user info, blanks, another port or another
//     name is another host or invalid, and is refused.
//
// Every refusal, also a body that does not parse, is the same ordinary error
// envelope with one status and one message (404 not_found): code in the VM learns
// nothing from the answer, so it cannot probe for hosts or flags. The only other
// answer is 429 when the sandbox asks too often, which says nothing about
// credentials. The route does not exist while no [GitCredentialPins] is wired.
//
// Two limits of it. A token that was handed out is out: only its host can revoke
// it. And the repositories an environment selects do not limit it: the token
// reaches whatever its host lets it reach.
//
// The token is in the 200 answer and nowhere else: not in an error, not in a log
// line, not in the audit line (sandbox, host, credential id). The pump's own
// audit line names the route pattern, never the body.

import (
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// PathSandboxGitCredential is the route a sandbox's credential helper calls.
const PathSandboxGitCredential = "/api/bbraft/sandboxes/{sandboxId}/git-credential"

// TypeGitCredential is the type of the 200 answer.
const TypeGitCredential = "git_credential"

// GuestCallKeyID is the key id of a guest call's identity. The pump sets
// guestcalls.GuestCallKeyID; a test of the server package asserts they are equal.
const GuestCallKeyID = "guest-call"

// Defaults of the per-sandbox limit on this route. git asks once or twice per
// remote, and a module download or submodules ask dozens of times at once, so a
// refused call would break a clone that is legitimate.
const (
	DefaultGitCredentialBurst = 100
	DefaultGitCredentialRate  = 5.0 // calls per second, per sandbox
	// gitCredentialMaxBody is the largest request body read.
	gitCredentialMaxBody = 8 << 10
	// gitCredentialMaxSandboxes bounds the limiter's table.
	gitCredentialMaxSandboxes = 10000
)

// GitCredentialPins reads what a sandbox is pinned to. Without one the
// credential route is not registered. *db.Store implements it.
type GitCredentialPins interface {
	// SandboxGitPin returns the pinned and the latest version of the live
	// sandbox's environment. [db.ErrNotFound] when the sandbox is not the owner's
	// or is gone, has noEnv or no pin, or its environment is deleted.
	SandboxGitPin(ctx context.Context, owner uuid.UUID, sandboxID string) (db.GitPin, error)
}

// GitCredentialRouteStore is what the route reads. *db.Store implements it.
type GitCredentialRouteStore interface {
	// GitCredentialForHost returns the credential and its decrypted token.
	GitCredentialForHost(ctx context.Context, owner uuid.UUID, host string) (db.GitCredential, string, error)
}

var (
	_ GitCredentialPins       = (*db.Store)(nil)
	_ GitCredentialRouteStore = (*db.Store)(nil)
)

// GitCredentialRouteOptions configures the route.
type GitCredentialRouteOptions struct {
	// Pins reads what a sandbox is pinned to. Nil means the route is not served.
	Pins  GitCredentialPins
	Store GitCredentialRouteStore
	// Logger receives the audit line and failures; never a token. Nil discards.
	Logger *slog.Logger
	// Burst and Rate (calls per second) are the per-sandbox limit; zero means
	// the defaults.
	Burst int
	Rate  float64
	// Now is the clock of the limit; nil means time.Now. A test seam.
	Now func() time.Time
}

// GitCredentialRoute serves the credential route.
type GitCredentialRoute struct {
	pins   GitCredentialPins
	store  GitCredentialRouteStore
	logger *slog.Logger
	limit  *gitcredLimiter
}

// NewGitCredentialRoute validates options. It returns a nil route and no error
// when no Pins is given: [RegisterGitCredentialRoute] then adds nothing.
func NewGitCredentialRoute(o GitCredentialRouteOptions) (*GitCredentialRoute, error) {
	if o.Pins == nil {
		return nil, nil
	}
	if o.Store == nil {
		return nil, errors.New("api: the git credential route needs a store")
	}
	if o.Burst < 0 || o.Rate < 0 {
		return nil, errors.New("api: negative git credential limit")
	}
	logger := o.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	burst, rate := o.Burst, o.Rate
	if burst == 0 {
		burst = DefaultGitCredentialBurst
	}
	if rate == 0 {
		rate = DefaultGitCredentialRate
	}
	now := o.Now
	if now == nil {
		now = time.Now
	}
	return &GitCredentialRoute{
		pins: o.Pins, store: o.Store, logger: logger,
		limit: &gitcredLimiter{burst: float64(burst), rate: rate, now: now, buckets: map[string]*gitcredBucket{}},
	}, nil
}

// RegisterGitCredentialRoute adds the route to mux, unless rt is nil.
func RegisterGitCredentialRoute(mux authz.Mux, rt *GitCredentialRoute) {
	if rt != nil {
		mux.HandleFunc("POST "+PathSandboxGitCredential, rt.serve)
	}
}

// gitCredentialAnswer is the 200 body. Its fields are the contract with the
// guest's credential helper.
type gitCredentialAnswer struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

// gitcredRefuse is the one answer to every refusal.
func gitcredRefuse(w http.ResponseWriter, r *http.Request) {
	apierr.WriteError(w, r, coreNotFound())
}

// serve answers one call.
func (rt *GitCredentialRoute) serve(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	identity, ok := auth.IdentityFrom(r.Context())
	if !ok || identity.KeyID != GuestCallKeyID {
		gitcredRefuse(w, r)
		return
	}
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		gitcredRefuse(w, r)
		return
	}
	sandboxID := r.PathValue(ParamSandboxID)
	if !rt.limit.allow(sandboxID) {
		apierr.WriteError(w, r, rateLimitedGitCredential())
		return
	}
	host, ok := readGitCredentialRequest(r)
	if !ok {
		gitcredRefuse(w, r)
		return
	}
	ctx := r.Context()
	pin, err := rt.pins.SandboxGitPin(ctx, owner, sandboxID)
	if err != nil {
		rt.failed(ctx, "pin", err)
		gitcredRefuse(w, r)
		return
	}
	if !passesGit(pin.Pinned) || !passesGit(pin.Latest) {
		gitcredRefuse(w, r)
		return
	}
	// The credential is the environment's owner's: in an organization that can be
	// the person who made the sandbox.
	cred, token, err := rt.store.GitCredentialForHost(ctx, pin.Pinned.OwnerID, host)
	if err != nil {
		rt.failed(ctx, "credential", err)
		gitcredRefuse(w, r)
		return
	}
	rt.logger.InfoContext(ctx, "git credential handed out",
		"sandbox_id", sandboxID, "host", cred.Host, "credential_id", cred.ID.String())
	apierr.Write(w, http.StatusOK, TypeGitCredential, gitCredentialAnswer{Username: cred.Username, Password: token})
}

// passesGit reports whether a sandbox of the version may use git.
func passesGit(v db.EnvironmentVersion) bool {
	return environments.Config{
		SafeForThirdParties:    v.SafeForThirdParties,
		PassGithub:             v.PassGithub,
		PassSecrets:            v.PassSecrets,
		PassSandboxCredentials: v.PassSandboxCredentials,
		PassAgentsCredentials:  v.PassAgentsCredentials,
	}.Effective().Github
}

// failed logs a failure that is not an ordinary "there is none": the name of
// the error type only, which holds no token.
func (rt *GitCredentialRoute) failed(ctx context.Context, step string, err error) {
	if errors.Is(err, db.ErrNotFound) || ctx.Err() != nil {
		return
	}
	rt.logger.ErrorContext(ctx, "api: git credential lookup failed", "step", step, "error", coreErrorName(err))
}

// readGitCredentialRequest reads git's request and returns the canonical host.
// It reports false for a protocol other than https, a host that is not valid, or
// a body that is not the agreed JSON object. Unknown members are ignored; path is
// only checked to be a string, and used for nothing.
func readGitCredentialRequest(r *http.Request) (host string, ok bool) {
	raw, present, err := coreReadCreateBody(r)
	if err != nil || !present || len(raw) > gitCredentialMaxBody {
		return "", false
	}
	var req struct {
		Protocol string  `json:"protocol"`
		Host     string  `json:"host"`
		Path     *string `json:"path"`
	}
	if json.Unmarshal(raw, &req) != nil || req.Protocol != "https" {
		return "", false
	}
	host, err = environments.CanonicalHost(req.Host)
	if err != nil {
		return "", false
	}
	return host, true
}

// rateLimitedGitCredential carries its hint in the body: a guest call's answer has
// no headers of the server.
func rateLimitedGitCredential() *apierr.Error {
	e := apierr.New(http.StatusTooManyRequests, apierr.CodeRateLimited, "too many requests").
		Retryable(true).RetryAfterSeconds(1)
	e.RetryAfter = 1
	return e
}

// gitcredLimiter is a token bucket per sandbox, in memory, bounded. A refused
// call counts like any other: it takes a token.
type gitcredLimiter struct {
	burst, rate float64
	now         func() time.Time

	mu      sync.Mutex
	buckets map[string]*gitcredBucket
}

type gitcredBucket struct {
	tokens float64
	last   time.Time
}

// allow takes a token of the sandbox's bucket, if it has one.
func (l *gitcredLimiter) allow(sandboxID string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	b := l.buckets[sandboxID]
	if b == nil {
		if len(l.buckets) >= gitCredentialMaxSandboxes {
			l.evictIdle(now)
			if len(l.buckets) >= gitCredentialMaxSandboxes {
				return false // fail closed: every sandbox of the table is busy
			}
		}
		b = &gitcredBucket{tokens: l.burst, last: now}
		l.buckets[sandboxID] = b
	}
	b.tokens = min(l.burst, b.tokens+now.Sub(b.last).Seconds()*l.rate)
	b.last = now
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

// evictIdle forgets the buckets that have refilled completely: they behave as a
// new one.
func (l *gitcredLimiter) evictIdle(now time.Time) {
	for id, b := range l.buckets {
		if b.tokens+now.Sub(b.last).Seconds()*l.rate >= l.burst {
			delete(l.buckets, id)
		}
	}
}
