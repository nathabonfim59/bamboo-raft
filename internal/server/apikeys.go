package server

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// API key timing defaults.
const (
	// DefaultAPIKeyLookupTimeout bounds the key lookup made before a request
	// reaches a handler. A slow database fails the request safely instead
	// of hanging it or silently answering 401.
	DefaultAPIKeyLookupTimeout = 2 * time.Second
	// DefaultKeyUseFlushEvery is how often the api role writes the key use
	// it counted (last use and requests per day).
	DefaultKeyUseFlushEvery = 10 * time.Second
	// DefaultKeyRecheckEvery is how often an open command stream or process
	// attach reads its key again, and a teammate's whether they may still use the
	// sandbox, so a revoke or an unshare ends it within 15 seconds.
	DefaultKeyRecheckEvery = 10 * time.Second
	// keyUseFinalFlushTimeout bounds the last flush at shutdown.
	keyUseFinalFlushTimeout = 5 * time.Second
)

// APIKeyTiming overrides the api role's key intervals. It is a test seam:
// zero keeps each default, and no flag or variable sets it.
type APIKeyTiming struct {
	// FlushEvery replaces DefaultKeyUseFlushEvery.
	FlushEvery time.Duration
	// RecheckEvery replaces DefaultKeyRecheckEvery.
	RecheckEvery time.Duration
}

// APIAuthStore is the key persistence the api role needs. *db.Store
// implements it.
type APIAuthStore interface {
	EnsureAccount(ctx context.Context, name string) (db.Account, error)
	EnsureAPIKey(ctx context.Context, accountID uuid.UUID, name, prefix string, keySHA256 [32]byte) (db.APIKey, error)
	RevokeLegacyKeysExcept(ctx context.Context, keep [][32]byte) ([]db.APIKey, error)
	APIKeyByDigest(ctx context.Context, keySHA256 [32]byte) (db.APIKey, error)
	APIKeyByID(ctx context.Context, id uuid.UUID) (db.APIKey, error)
	RecordKeyUse(ctx context.Context, uses map[uuid.UUID]db.KeyUse) error
	PersonOrg(ctx context.Context, person, org uuid.UUID) (db.OrgMembership, error)
}

// apiKeyAuth authenticates every bearer request with one lookup of its key
// in the database, so a revoke or an expiry applies to the next request.
// Nothing is cached; key use is counted in memory and written in batches.
type apiKeyAuth struct {
	store         APIAuthStore
	prefix        string
	log           *slog.Logger
	now           func() time.Time
	lookupTimeout time.Duration
	uses          *keyUseRecorder
	watch         *auth.KeyWatch
}

// bootstrapAuth writes the configured keys as legacy api_keys rows with
// their owner accounts, revokes every legacy row whose key is no longer in
// the file, then returns the request authenticator. A key revoked in the
// database stays revoked: it is logged by its configured name and public id
// and gets 401 like any other refused key. The raw key never reaches this
// function: auth.Keys hashed it at load time.
func bootstrapAuth(ctx context.Context, store APIAuthStore, keys *auth.Keys, prefix string, log *slog.Logger, timing APIKeyTiming) (*apiKeyAuth, error) {
	if store == nil {
		return nil, errors.New("server: auth bootstrap needs a store")
	}
	if keys == nil {
		return nil, errors.New("server: auth bootstrap needs loaded keys")
	}
	records := keys.Records()
	for _, record := range records {
		account, err := store.EnsureAccount(ctx, record.Owner)
		if err != nil {
			return nil, fmt.Errorf("server: ensure account: %w", err)
		}
		key, err := store.EnsureAPIKey(ctx, account.ID, record.ID, prefix, record.Digest)
		if errors.Is(err, db.ErrKeyRevoked) {
			log.WarnContext(ctx, "api: a configured api key is revoked and stays refused",
				"key_name", record.ID, "key", key.PublicID)
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("server: ensure api key %q: %w", record.ID, err)
		}
	}
	// A file key that left the file stops working, as it did when file keys
	// lived only in memory; keys made through the API are not file keys.
	keep := make([][32]byte, len(records))
	for i, record := range records {
		keep[i] = record.Digest
	}
	removed, err := store.RevokeLegacyKeysExcept(ctx, keep)
	if err != nil {
		return nil, fmt.Errorf("server: revoke removed file keys: %w", err)
	}
	for _, key := range removed {
		log.WarnContext(ctx, "api: an api key removed from the keys file is revoked",
			"key_name", key.Name, "key", key.PublicID)
	}
	a := &apiKeyAuth{
		store:         store,
		prefix:        prefix,
		log:           log,
		now:           time.Now,
		lookupTimeout: DefaultAPIKeyLookupTimeout,
		uses: &keyUseRecorder{
			store:   store,
			log:     log,
			every:   positiveOr(timing.FlushEvery, DefaultKeyUseFlushEvery),
			pending: make(map[uuid.UUID]db.KeyUse),
		},
	}
	recheck := positiveOr(timing.RecheckEvery, DefaultKeyRecheckEvery)
	a.watch = &auth.KeyWatch{
		Checker: a,
		Every:   recheck,
		Timeout: min(recheck, DefaultAPIKeyLookupTimeout),
		Log:     log,
	}
	return a, nil
}

// positiveOr returns d when it is positive, def otherwise.
func positiveOr(d, def time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	return def
}

// Middleware requires Authorization: Bearer <key> and authenticates the key
// with one SELECT by its digest, then a constant-time compare of the stored
// digest. A missing, malformed, unknown or revoked key is 401 unauthorized,
// always the same answer and always after the same single query (a token
// without the configured prefix never reaches the database); an expired
// key is 403 api_key_expired, and a key whose account or org is suspended is
// 403 org_suspended. A database failure is a safe 500 before any
// effect, never a 401. The request's identity carries the key's scope, and
// a [auth.KeyWatch] that long-lived responses use to check the key again.
// The request path never writes: use is counted for the next flush.
func (a *apiKeyAuth) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token, ok := auth.BearerToken(r)
		if !ok || !strings.HasPrefix(token, a.prefix) {
			auth.Unauthorized(w, r)
			return
		}
		digest := sha256.Sum256([]byte(token))
		ctx, cancel := context.WithTimeout(r.Context(), a.lookupTimeout)
		key, err := a.store.APIKeyByDigest(ctx, digest)
		cancel()
		if err != nil && !errors.Is(err, db.ErrNotFound) {
			if r.Context().Err() != nil {
				return // client gone; no response bytes
			}
			a.log.ErrorContext(r.Context(), "api: api key lookup failed", "error", safeErrorName(err))
			apierr.WriteError(w, r, apierr.New(http.StatusInternalServerError, apierr.CodeInternal, "internal server error"))
			return
		}
		// An unknown key compares against a zero digest, so both refusals
		// run the same compare.
		match := subtle.ConstantTimeCompare(key.KeySHA256[:], digest[:]) == 1
		if err != nil || !match || key.Revoked() {
			auth.Unauthorized(w, r)
			return
		}
		now := a.now()
		if key.Expired(now) {
			apierr.WriteError(w, r, auth.KeyEndedError(auth.ErrKeyExpired, false))
			return
		}
		if key.Suspended {
			apierr.WriteError(w, r, auth.KeyEndedError(auth.ErrSuspended, false))
			return
		}
		a.uses.record(key.ID, now)
		ctx = auth.WithIdentity(r.Context(), keyIdentity(key))
		ctx = auth.WithKeyWatch(ctx, a.watch)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// keyIdentity is the principal of a request made with key.
func keyIdentity(key db.APIKey) auth.Identity {
	identity := auth.Identity{
		Owner:       key.AccountID.String(),
		KeyID:       key.ID.String(),
		KeyPublicID: key.PublicID,
		Actions:     slices.Clone(key.Actions),
		SandboxIDs:  slices.Clone(key.SandboxIDs),
	}
	if key.EnvironmentIDs != nil {
		identity.EnvironmentIDs = make([]string, len(key.EnvironmentIDs))
		for i, id := range key.EnvironmentIDs {
			identity.EnvironmentIDs[i] = id.String()
		}
	}
	if key.OrgID != nil {
		identity.OrgID = key.OrgID.String()
	}
	if key.ExpiresAt != nil {
		identity.ExpiresAt = *key.ExpiresAt
	}
	return identity
}

// CheckKey implements auth.KeyChecker for open streams: one lookup by key
// id, and one of the membership when wallet is not the key's own account. A
// key whose row is gone counts as revoked.
func (a *apiKeyAuth) CheckKey(ctx context.Context, keyID, wallet string) error {
	id, err := uuid.Parse(keyID)
	if err != nil {
		return errors.New("server: identity key id is not a uuid")
	}
	key, err := a.store.APIKeyByID(ctx, id)
	switch {
	case errors.Is(err, db.ErrNotFound):
		return auth.ErrKeyRevoked
	case err != nil:
		return fmt.Errorf("server: re-check api key: %s", safeErrorName(err))
	case key.Revoked():
		return auth.ErrKeyRevoked
	case key.Expired(a.now()):
		return auth.ErrKeyExpired
	case key.Suspended:
		return auth.ErrSuspended
	case wallet == key.AccountID.String():
		return nil
	}
	org, err := uuid.Parse(wallet)
	if err != nil {
		return errors.New("server: identity owner is not a uuid")
	}
	membership, err := a.store.PersonOrg(ctx, key.AccountID, org)
	switch {
	case errors.Is(err, db.ErrNotFound):
		return auth.ErrMembershipEnded
	case err != nil:
		return fmt.Errorf("server: re-check membership: %s", safeErrorName(err))
	case membership.SuspendedAt != nil:
		return auth.ErrSuspended
	}
	return nil
}

// keyUseStore is the one write of key use.
type keyUseStore interface {
	RecordKeyUse(ctx context.Context, uses map[uuid.UUID]db.KeyUse) error
}

// keyUseRecorder counts the requests of each key in memory and writes them
// in batches, so the request path never writes. It belongs to one api role:
// run starts with the role and its final flush ends it. The map holds at
// most one entry per key: a failed flush merges its batch back into the
// keys' entries and the next tick tries again. Counts merged across a UTC
// midnight count for the later day.
type keyUseRecorder struct {
	store keyUseStore
	log   *slog.Logger
	every time.Duration

	mu      sync.Mutex
	pending map[uuid.UUID]db.KeyUse
}

// record counts one request of key id at at.
func (u *keyUseRecorder) record(id uuid.UUID, at time.Time) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.pending[id] = mergeKeyUse(u.pending[id], db.KeyUse{LastUsed: at, Requests: 1})
}

// mergeKeyUse adds two counts of one key.
func mergeKeyUse(a, b db.KeyUse) db.KeyUse {
	last := a.LastUsed
	if b.LastUsed.After(last) {
		last = b.LastUsed
	}
	return db.KeyUse{LastUsed: last, Requests: a.Requests + b.Requests}
}

// flush writes what was counted since the last flush. On failure the batch
// goes back into the pending counts, merged per key, and the error is
// logged by class only (no key material) and returned.
func (u *keyUseRecorder) flush(ctx context.Context) error {
	u.mu.Lock()
	batch := u.pending
	u.pending = make(map[uuid.UUID]db.KeyUse, len(batch))
	u.mu.Unlock()
	if len(batch) == 0 {
		return nil
	}
	err := u.store.RecordKeyUse(ctx, batch)
	if err == nil {
		return nil
	}
	u.mu.Lock()
	for id, use := range batch {
		u.pending[id] = mergeKeyUse(u.pending[id], use)
	}
	u.mu.Unlock()
	u.log.WarnContext(ctx, "api: api key use flush failed; kept for the next one",
		"keys", len(batch), "error", safeErrorName(err))
	return err
}

// run flushes every u.every until ctx ends, then flushes once more under a
// bounded context of its own. ctx should end only after the role's last
// request has returned, so the final flush holds every count.
func (u *keyUseRecorder) run(ctx context.Context) {
	ticker := time.NewTicker(u.every)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			final, cancel := context.WithTimeout(context.WithoutCancel(ctx), keyUseFinalFlushTimeout)
			_ = u.flush(final) // logged by flush
			cancel()
			return
		case <-ticker.C:
			_ = u.flush(ctx) // logged by flush; kept for the next tick
		}
	}
}
