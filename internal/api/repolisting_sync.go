package api

// The sync behind GET /repos: it asks GitHub which repositories the account's
// github.com token can see and writes them to the repositories table.
//
//   - No lock and no transaction is held while GitHub is asked. The database is
//     touched before (the token) and after (one batch, one transaction).
//   - At most one sync of an account runs at any time, whatever happens to its
//     credential, and at most [maxRunningSyncs] run in the process. Callers that
//     arrive while the account's sync runs wait for it, each with its own
//     context, so a caller that goes away leaves the fetch running for the
//     others (and, once it runs, also when nobody waits: its result is kept for
//     the next call). A sync that is only waiting for a place ends when its last
//     caller goes away.
//   - A credential is told from its replacement by its updatedAt. A call with a
//     newer credential than the running sync's cancels that sync, waits until it
//     has ended and then runs; it never gets the result of the old token. The
//     callers of the cancelled sync do not see the cancellation: they read the
//     current credential and join (or start) the sync for it, three tries at
//     most. A call with an older credential than the running sync's joins it.
//     The sync's credential is the one whose token it really read.
//   - The fetch runs under its own context (not the first caller's), which ends
//     with the server, with its cancellation, or [syncTimeout] after it got its
//     place: time spent waiting for a place is not time of the sync.
//   - Two syncs of one account in two api processes are harmless: the writes are
//     idempotent upserts in one order (url_key), and nothing is deleted.
//   - A sync that succeeded in the last [DefaultSyncCooldown] answers the next
//     one from the stored rows. A failure of GitHub is remembered too, so that
//     one account whose token GitHub refuses cannot make the server ask again for
//     every call (all accounts leave from one address): a rate limit until its
//     Retry-After is over, a refused token and an unavailable GitHub for
//     [failureMemo]. During that time the same error is answered from memory,
//     with the rest of the wait. A storage error or a cancelled context is never
//     remembered. A replaced token is another credential and is tried at once:
//     so every save of a credential allows one new request to GitHub, also when
//     the same token is saved again.
//   - The memory holds one entry per account, at most [maxSyncMemo] entries. When
//     it is full, the entry that ends first goes: it is the one that protects
//     GitHub for the shortest time. This cannot be used to get around the
//     limits above: the running syncs and the places are kept apart from the
//     memory and are never evicted, and one account cannot push out another's
//     entry by saving credentials again and again, because a new credential
//     replaces its own entry.
//   - A failed sync writes nothing: the stored listing stays what it was.

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/githubapi"
)

const (
	// DefaultSyncCooldown is how long a successful sync of one credential answers
	// the next sync from the stored rows.
	DefaultSyncCooldown = 10 * time.Second
	// syncTimeout bounds one sync from the moment it has its place, the database
	// writes included.
	syncTimeout = githubapi.ListTimeout + 30*time.Second
	// maxSyncMemo bounds the memory of recent results: one entry per account.
	maxSyncMemo = 1024
	// maxRunningSyncs is how many syncs run at once in the process.
	maxRunningSyncs = 8
	// failureMemo is how long a refused token and an unavailable GitHub are
	// remembered.
	failureMemo = 30 * time.Second
	// maxSyncTries is how many times a call whose sync was cancelled for a newer
	// credential looks for the sync of the current one.
	maxSyncTries = 3
)

// errSyncSuperseded is the answer of a call whose credential was replaced again
// and again while it waited.
var errSyncSuperseded = errors.New("api: the git credential changed while the listing was read")

// RepoLister is what a sync needs from GitHub. *githubapi.Client implements it.
type RepoLister interface {
	ListRepositories(ctx context.Context, token string) (repos []githubapi.Repository, truncated bool, err error)
}

var _ RepoLister = (*githubapi.Client)(nil)

// RepoSyncStore is what a sync reads and writes.
type RepoSyncStore interface {
	GitCredentialForHost(ctx context.Context, owner uuid.UUID, host string) (db.GitCredential, string, error)
	UpsertListedRepositories(ctx context.Context, owner uuid.UUID, repos []db.ListedRepository) (written, skipped int, err error)
}

// syncKey identifies one credential as it is now.
type syncKey struct {
	credID    uuid.UUID
	updatedAt int64 // UnixNano
}

func keyOf(c db.GitCredential) syncKey {
	return syncKey{credID: c.ID, updatedAt: c.UpdatedAt.UnixNano()}
}

// newer reports whether k is a later state of the account's credential than o.
func (k syncKey) newer(o syncKey) bool { return k.updatedAt > o.updatedAt }

// syncFlight is the one sync of an account. Every field but done and err is
// guarded by the syncer's mu; err is written before done is closed.
type syncFlight struct {
	done   chan struct{}
	err    error
	cancel context.CancelFunc
	// key is the credential whose token the sync uses: the caller's until the
	// token was read, then the one that was read when that is newer.
	key     syncKey
	waiters int
	// started: the sync has its place.
	started bool
	// retired: the sync was cancelled for a newer credential, or abandoned by its
	// last caller before it had a place. A call never joins it.
	retired    bool
	superseded bool
}

// memoEntry is what is remembered of the last result for an account.
type memoEntry struct {
	key   syncKey
	until time.Time
	// err is the failure to answer; nil for a success.
	err *githubapi.Error
}

// repoSyncer runs the syncs. Its state is its own: nothing is shared between
// two of them.
type repoSyncer struct {
	store    RepoSyncStore
	lister   RepoLister
	logger   *slog.Logger
	base     context.Context
	cooldown time.Duration
	timeout  time.Duration
	now      func() time.Time
	// slots has one place per running sync.
	slots chan struct{}

	wg      sync.WaitGroup
	mu      sync.Mutex
	flights map[uuid.UUID]*syncFlight
	memo    map[uuid.UUID]memoEntry
}

func newRepoSyncer(base context.Context, store RepoSyncStore, lister RepoLister, logger *slog.Logger, cooldown time.Duration, now func() time.Time) *repoSyncer {
	return &repoSyncer{
		store: store, lister: lister, logger: logger, base: base, cooldown: cooldown, now: now,
		timeout: syncTimeout, slots: make(chan struct{}, maxRunningSyncs),
		flights: map[uuid.UUID]*syncFlight{}, memo: map[uuid.UUID]memoEntry{},
	}
}

// wait blocks until every sync that was started has ended.
func (s *repoSyncer) wait() { s.wg.Wait() }

// sync makes sure the account's listing is fresh for the credential: it joins the
// account's running sync, starts one, or returns at once when the result of one
// is still remembered. The error is a [*githubapi.Error], the caller's context
// error when ctx ended first, [errSyncSuperseded], or a storage error.
func (s *repoSyncer) sync(ctx context.Context, owner uuid.UUID, cred db.GitCredential) error {
	for retries := 0; ; {
		key := keyOf(cred)
		s.mu.Lock()
		if ok, err := s.remembered(owner, key); ok {
			s.mu.Unlock()
			return err
		}
		f := s.flights[owner]
		if f != nil && (f.retired || key.newer(f.key)) {
			// Never join a cancelled sync. A newer credential cancels the running one
			// and goes after it has ended.
			if !f.retired {
				f.retired, f.superseded = true, true
				f.cancel()
			}
			s.mu.Unlock()
			select {
			case <-f.done:
				continue
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if f == nil {
			f = s.start(owner, key)
		}
		f.waiters++
		s.mu.Unlock()

		select {
		case <-f.done:
		case <-ctx.Done():
			s.leave(owner, f)
			return ctx.Err()
		}
		s.mu.Lock()
		superseded := f.superseded
		s.mu.Unlock()
		if !superseded || f.err == nil {
			return f.err
		}
		// The sync of the token this call came with was cancelled for a newer one:
		// look for the current credential.
		if retries++; retries >= maxSyncTries {
			return errSyncSuperseded
		}
		current, _, err := s.store.GitCredentialForHost(ctx, owner, db.GitHubHost)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("api: read the github credential: %w", err)
		}
		cred = current
	}
}

// start makes the account's flight. mu is held.
func (s *repoSyncer) start(owner uuid.UUID, key syncKey) *syncFlight {
	ctx, cancel := context.WithCancel(s.base)
	f := &syncFlight{done: make(chan struct{}), cancel: cancel, key: key}
	s.flights[owner] = f
	s.wg.Go(func() {
		defer cancel()
		s.run(ctx, owner, f)
	})
	return f
}

// leave is a caller that stops waiting for f. A sync that has no place yet and
// no caller left ends; one that runs goes on.
func (s *repoSyncer) leave(owner uuid.UUID, f *syncFlight) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f.waiters--
	if f.waiters == 0 && !f.started && !f.retired {
		f.retired = true
		if s.flights[owner] == f {
			delete(s.flights, owner)
		}
		f.cancel()
	}
}

// run is one sync: it waits for a place, then fetches, under the flight's own
// context.
func (s *repoSyncer) run(ctx context.Context, owner uuid.UUID, f *syncFlight) {
	select {
	case s.slots <- struct{}{}:
	case <-ctx.Done():
		s.finish(owner, f, nil, cmp.Or(ctx.Err(), context.Canceled), false)
		return
	}
	s.mu.Lock()
	if f.retired || ctx.Err() != nil {
		// Abandoned, cancelled or ended with the server while it waited for its place.
		s.mu.Unlock()
		<-s.slots
		s.finish(owner, f, nil, cmp.Or(ctx.Err(), context.Canceled), false)
		return
	}
	f.started = true
	s.mu.Unlock()

	fctx, cancel := context.WithTimeout(ctx, s.timeout)
	used, err := s.fetch(fctx, owner, f)
	cancelled := fctx.Err() == context.Canceled
	cancel()
	s.finish(owner, f, &used, err, !cancelled)
	<-s.slots
}

// finish ends the flight: it is removed (when it is still the account's),
// its result is remembered when remember says so, and the callers are woken.
func (s *repoSyncer) finish(owner uuid.UUID, f *syncFlight, used *db.GitCredential, err error, remember bool) {
	s.mu.Lock()
	if s.flights[owner] == f {
		delete(s.flights, owner)
	}
	if remember && used != nil && used.ID != uuid.Nil() {
		s.remember(owner, keyOf(*used), err)
	}
	f.err = err
	s.mu.Unlock()
	close(f.done)
}

// fetch reads the token, asks GitHub and writes what it answered. It returns the
// credential whose token it used.
func (s *repoSyncer) fetch(ctx context.Context, owner uuid.UUID, f *syncFlight) (db.GitCredential, error) {
	cred, token, err := s.store.GitCredentialForHost(ctx, owner, db.GitHubHost)
	if err != nil {
		return db.GitCredential{}, fmt.Errorf("api: read the github credential: %w", err)
	}
	// The token read may be newer than the one the first caller came with: the
	// flight is the sync of the credential it uses, so that a call with that
	// credential joins it instead of cancelling it.
	s.mu.Lock()
	if k := keyOf(cred); k.newer(f.key) {
		f.key = k
	}
	s.mu.Unlock()
	repos, truncated, err := s.lister.ListRepositories(ctx, token)
	if err != nil {
		if e, ok := errors.AsType[*githubapi.Error](err); ok {
			s.logger.WarnContext(ctx, "api: repository sync failed", "kind", int(e.Kind), "github_status", e.Status)
		}
		return cred, err
	}
	listed := make([]db.ListedRepository, len(repos))
	for i, r := range repos {
		listed[i] = db.ListedRepository{
			URL: r.URL, GithubID: r.ID, Description: r.Description, Private: r.Private, Permissions: r.Permissions,
			PushedAt: r.PushedAt, AccountLogin: r.AccountLogin, AccountType: r.AccountType, AccountAvatarURL: r.AccountAvatarURL,
		}
	}
	written, skipped, err := s.store.UpsertListedRepositories(ctx, owner, listed)
	if err != nil {
		return cred, fmt.Errorf("api: write the repository listing: %w", err)
	}
	s.logger.InfoContext(ctx, "api: repository sync done", "repositories", written, "skipped", skipped, "truncated", truncated)
	return cred, nil
}

// remembered answers a call from memory: ok when the account's last result is
// still held for this credential (or for a newer one, when the call's is stale),
// with nil for a success or a copy of the failure with the rest of its wait. mu
// is held.
func (s *repoSyncer) remembered(owner uuid.UUID, key syncKey) (ok bool, err error) {
	e, found := s.memo[owner]
	if !found {
		return false, nil
	}
	now := s.now()
	if !now.Before(e.until) {
		delete(s.memo, owner)
		return false, nil
	}
	if e.key != key && !e.key.newer(key) {
		return false, nil // another token, and a newer one: tried at once
	}
	if e.err == nil {
		return true, nil
	}
	cp := *e.err
	if cp.Kind == githubapi.KindRateLimited {
		// The rest of the wait, rounded up, at least a second.
		cp.RetryAfter = max(time.Second, (e.until.Sub(now)+time.Second-1)/time.Second*time.Second)
	}
	return true, &cp
}

// remember keeps the result of a sync that used the credential key: a success
// for the cooldown, a failure of GitHub for its wait. Other errors are not kept.
// mu is held.
func (s *repoSyncer) remember(owner uuid.UUID, key syncKey, err error) {
	now := s.now()
	e := memoEntry{key: key}
	switch ge, isGitHub := errors.AsType[*githubapi.Error](err); {
	case err == nil:
		if s.cooldown <= 0 {
			return
		}
		e.until = now.Add(s.cooldown)
	case isGitHub && ge.Kind == githubapi.KindRateLimited:
		e.until, e.err = now.Add(ge.RetryAfter), &githubapi.Error{Kind: ge.Kind, Status: ge.Status, RetryAfter: ge.RetryAfter}
	case isGitHub:
		e.until, e.err = now.Add(failureMemo), &githubapi.Error{Kind: ge.Kind, Status: ge.Status}
	default:
		return
	}
	old, has := s.memo[owner]
	if has && old.key.newer(key) {
		return // the result of a token that was replaced meanwhile
	}
	if !has && len(s.memo) >= maxSyncMemo {
		s.evict(now)
	}
	s.memo[owner] = e
}

// evict makes room: the expired entries go, and when every entry is fresh, the
// one that ends first. mu is held.
func (s *repoSyncer) evict(now time.Time) {
	var first uuid.UUID
	var firstUntil time.Time
	have := false
	for owner, e := range s.memo {
		if !now.Before(e.until) {
			delete(s.memo, owner)
			continue
		}
		if !have || e.until.Before(firstUntil) {
			first, firstUntil, have = owner, e.until, true
		}
	}
	if len(s.memo) >= maxSyncMemo && have {
		delete(s.memo, first)
	}
}
