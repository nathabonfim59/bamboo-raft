package api

// The repository syncer on its own: one running sync per account, a cap for the
// process, what a failure leaves behind. The fakes block on channels and the
// context, never on time; the clock is a fake. No test needs PostgreSQL.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/githubapi"
)

// rsClock is a clock that only moves when told to.
type rsClock struct {
	mu sync.Mutex
	t  time.Time
}

func newRSClock() *rsClock { return &rsClock{t: time.Unix(1_800_000_000, 0)} }

func (c *rsClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *rsClock) advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

// rsStore is the fake of RepoSyncStore: one github.com credential per account.
type rsStore struct {
	mu      sync.Mutex
	creds   map[uuid.UUID]rsCred
	upserts int
	nextAt  int64
}

type rsCred struct {
	cred  db.GitCredential
	token string
}

func newRSStore() *rsStore { return &rsStore{creds: map[uuid.UUID]rsCred{}} }

// put saves the account's credential: the same id, a later updatedAt, and the
// token, which names the account before the colon.
func (s *rsStore) put(owner uuid.UUID, token string) db.GitCredential {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextAt++
	id := uuid.NewV7()
	if old, ok := s.creds[owner]; ok {
		id = old.cred.ID
	}
	c := db.GitCredential{ID: id, OwnerID: owner, Host: db.GitHubHost, Username: "u",
		CreatedAt: time.Unix(1_700_000_000, 0), UpdatedAt: time.Unix(1_700_000_000, s.nextAt)}
	s.creds[owner] = rsCred{c, token}
	return c
}

func (s *rsStore) remove(owner uuid.UUID) {
	s.mu.Lock()
	delete(s.creds, owner)
	s.mu.Unlock()
}

func (s *rsStore) GitCredentialForHost(_ context.Context, owner uuid.UUID, _ string) (db.GitCredential, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	c, ok := s.creds[owner]
	if !ok {
		return db.GitCredential{}, "", db.ErrNotFound
	}
	return c.cred, c.token, nil
}

func (s *rsStore) UpsertListedRepositories(context.Context, uuid.UUID, []db.ListedRepository) (int, int, error) {
	s.mu.Lock()
	s.upserts++
	s.mu.Unlock()
	return 0, 0, nil
}

// rsLister is the fake of RepoLister. hold, when set, decides what a call does
// (it blocks until it is told or its context ends); without it a call succeeds
// at once.
type rsLister struct {
	mu       sync.Mutex
	calls    int
	running  int
	maxTotal int
	// perAccount counts the running calls of each account: the token's part
	// before the colon.
	perAccount map[string]int
	maxAccount int
	started    map[string]bool
	deadlines  map[string]time.Time
	hold       func(ctx context.Context, token string) error
}

func newRSLister() *rsLister {
	return &rsLister{perAccount: map[string]int{}, started: map[string]bool{}, deadlines: map[string]time.Time{}}
}

func (l *rsLister) ListRepositories(ctx context.Context, token string) ([]githubapi.Repository, bool, error) {
	account, _, _ := strings.Cut(token, ":")
	l.mu.Lock()
	l.calls++
	l.running++
	l.maxTotal = max(l.maxTotal, l.running)
	l.perAccount[account]++
	l.maxAccount = max(l.maxAccount, l.perAccount[account])
	l.started[token] = true
	if d, ok := ctx.Deadline(); ok {
		l.deadlines[token] = d
	}
	hold := l.hold
	l.mu.Unlock()
	defer func() {
		l.mu.Lock()
		l.running--
		l.perAccount[account]--
		l.mu.Unlock()
	}()
	if hold != nil {
		if err := hold(ctx, token); err != nil {
			return nil, false, err
		}
	}
	return nil, false, nil
}

func (l *rsLister) snapshot() (calls, running, maxTotal, maxAccount int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.calls, l.running, l.maxTotal, l.maxAccount
}

func (l *rsLister) hasStarted(token string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.started[token]
}

func (l *rsLister) deadline(token string) time.Time {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.deadlines[token]
}

// rsGate holds every call until it is opened or its context ends.
func rsGate(release <-chan struct{}) func(context.Context, string) error {
	return func(ctx context.Context, _ string) error {
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// rsWait polls cond until it holds. The wait is bounded and condition-based.
func rsWait(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("gave up waiting for %s", what)
		}
		time.Sleep(200 * time.Microsecond)
	}
}

type rsHarness struct {
	t      *testing.T
	s      *repoSyncer
	store  *rsStore
	lister *rsLister
	clock  *rsClock
}

func newRSHarness(t *testing.T) *rsHarness {
	t.Helper()
	return newRSHarnessCtx(t, t.Context())
}

func newRSHarnessCtx(t *testing.T, base context.Context) *rsHarness {
	t.Helper()
	h := &rsHarness{t: t, store: newRSStore(), lister: newRSLister(), clock: newRSClock()}
	h.s = newRepoSyncer(base, h.store, h.lister, slog.New(slog.DiscardHandler), DefaultSyncCooldown, h.clock.now)
	t.Cleanup(h.s.wait)
	return h
}

func (h *rsHarness) flights() int {
	h.s.mu.Lock()
	defer h.s.mu.Unlock()
	return len(h.s.flights)
}

func (h *rsHarness) memoLen() int {
	h.s.mu.Lock()
	defer h.s.mu.Unlock()
	return len(h.s.memo)
}

// waiters is the number of callers waiting for the account's flight.
func (h *rsHarness) waiters(owner uuid.UUID) int {
	h.s.mu.Lock()
	defer h.s.mu.Unlock()
	if f := h.s.flights[owner]; f != nil {
		return f.waiters
	}
	return 0
}

// call runs one sync in a goroutine and returns the channel of its error.
func (h *rsHarness) call(ctx context.Context, owner uuid.UUID, c db.GitCredential) <-chan error {
	out := make(chan error, 1)
	go func() { out <- h.s.sync(ctx, owner, c) }()
	return out
}

func rsResult(t *testing.T, what string, ch <-chan error) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(10 * time.Second):
		t.Fatalf("%s did not return", what)
		return nil
	}
}

func rsOwner() uuid.UUID { return uuid.NewV7() }

// A: at most one sync of an account runs at any time, whatever happens to its
// credential. 200 rounds of "save the credential, list": every round cancels the
// sync of the one before and goes after it ended.
func TestSyncerOneRunningSyncPerAccount(t *testing.T) {
	h := newRSHarness(t)
	release := make(chan struct{})
	h.lister.hold = rsGate(release)
	owner := rsOwner()
	const rounds = 200
	results := make([]<-chan error, rounds)
	for i := range rounds {
		token := fmt.Sprintf("acct:%03d", i)
		results[i] = h.call(t.Context(), owner, h.store.put(owner, token))
		rsWait(t, "round "+token+" to run", func() bool { return h.lister.hasStarted(token) })
	}
	close(release)
	for i, ch := range results {
		err := rsResult(t, fmt.Sprintf("round %d", i), ch)
		if err != nil && !errors.Is(err, errSyncSuperseded) {
			t.Fatalf("round %d: %v (a caller must never see the cancellation of the sync of an old token)", i, err)
		}
		if i == rounds-1 && err != nil {
			t.Fatalf("the last round: %v", err)
		}
	}
	h.s.wait()
	_, running, _, maxAccount := h.lister.snapshot()
	if maxAccount != 1 {
		t.Fatalf("%d syncs of one account ran at once", maxAccount)
	}
	if running != 0 || h.flights() != 0 {
		t.Fatalf("after the end: %d running, %d flights", running, h.flights())
	}
}

// A: at most maxRunningSyncs syncs run in the process, however many accounts ask.
func TestSyncerCapOfRunningSyncs(t *testing.T) {
	h := newRSHarness(t)
	release := make(chan struct{})
	h.lister.hold = rsGate(release)
	const accounts = 20
	owners := make([]uuid.UUID, accounts)
	results := make([]<-chan error, accounts)
	for i := range accounts {
		owners[i] = rsOwner()
		results[i] = h.call(t.Context(), owners[i], h.store.put(owners[i], fmt.Sprintf("a%02d:t", i)))
	}
	rsWait(t, "every account to have a sync", func() bool { return h.flights() == accounts })
	rsWait(t, "the places to be taken", func() bool {
		_, running, _, _ := h.lister.snapshot()
		return running == maxRunningSyncs
	})
	for range 1000 {
		runtime.Gosched() // let a flight that should not run, run
	}
	if _, running, maxTotal, _ := h.lister.snapshot(); running != maxRunningSyncs || maxTotal != maxRunningSyncs {
		t.Fatalf("%d running, at most %d at once, want %d", running, maxTotal, maxRunningSyncs)
	}
	close(release)
	for i, ch := range results {
		if err := rsResult(t, fmt.Sprintf("account %d", i), ch); err != nil {
			t.Fatalf("account %d: %v", i, err)
		}
	}
	h.s.wait()
	calls, running, maxTotal, _ := h.lister.snapshot()
	if calls != accounts || running != 0 || maxTotal > maxRunningSyncs || h.flights() != 0 {
		t.Fatalf("%d calls, %d running, at most %d at once, %d flights", calls, running, maxTotal, h.flights())
	}
}

// fill takes every place with an account of its own and returns what releases
// them.
func (h *rsHarness) fill(t *testing.T) (release func()) {
	t.Helper()
	gate := make(chan struct{})
	h.lister.mu.Lock()
	h.lister.hold = func(ctx context.Context, token string) error {
		if strings.HasPrefix(token, "busy") {
			return rsGate(gate)(ctx, token)
		}
		return nil
	}
	h.lister.mu.Unlock()
	for i := range maxRunningSyncs {
		owner := rsOwner()
		h.call(t.Context(), owner, h.store.put(owner, fmt.Sprintf("busy%d:t", i)))
	}
	rsWait(t, "the places to be taken", func() bool {
		_, running, _, _ := h.lister.snapshot()
		return running == maxRunningSyncs
	})
	var once sync.Once
	release = func() { once.Do(func() { close(gate) }) }
	t.Cleanup(release)
	return release
}

// A call that finds no place waits with its own context; when it gives up it
// leaves nothing behind, no flight and no goroutine, and the account can ask
// again at once.
func TestSyncerQueuedCallerThatGivesUpLeavesNothing(t *testing.T) {
	h := newRSHarness(t)
	release := h.fill(t)
	owner := rsOwner()
	cred := h.store.put(owner, "queued:t")
	ctx, cancel := context.WithCancel(t.Context())
	ch := h.call(ctx, owner, cred)
	rsWait(t, "the call to wait", func() bool { return h.waiters(owner) == 1 })
	cancel()
	if err := rsResult(t, "the call", ch); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
	if h.flights() != maxRunningSyncs {
		t.Fatalf("%d flights, want the %d that run: the abandoned one is still there", h.flights(), maxRunningSyncs)
	}
	release()
	h.s.wait() // returns: the abandoned flight left no goroutine
	if h.lister.hasStarted("queued:t") {
		t.Fatal("an abandoned sync asked GitHub")
	}
	// The account asks again at once, with a place now.
	if err := h.s.sync(t.Context(), owner, cred); err != nil || !h.lister.hasStarted("queued:t") {
		t.Fatalf("the next call: %v", err)
	}
}

// A queued sync with a caller left stays: the caller that went away does not end
// it for the one that waits.
func TestSyncerQueuedSyncStaysForTheCallerThatWaits(t *testing.T) {
	h := newRSHarness(t)
	release := h.fill(t)
	owner := rsOwner()
	cred := h.store.put(owner, "queued:t")
	ctx, cancel := context.WithCancel(t.Context())
	gone := h.call(ctx, owner, cred)
	stays := h.call(t.Context(), owner, cred)
	rsWait(t, "both calls to wait", func() bool { return h.waiters(owner) == 2 })
	cancel()
	if err := rsResult(t, "the caller that goes", gone); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
	release()
	if err := rsResult(t, "the caller that stays", stays); err != nil {
		t.Fatalf("err = %v", err)
	}
	if !h.lister.hasStarted("queued:t") {
		t.Fatal("the sync did not run")
	}
}

// A call answered from memory does not wait for a place: a finished sync of
// another account is used while every place is taken.
func TestSyncerMemoryIsAnsweredWhileEveryPlaceIsTaken(t *testing.T) {
	h := newRSHarness(t)
	owner := rsOwner()
	cred := h.store.put(owner, "done:t")
	if err := h.s.sync(t.Context(), owner, cred); err != nil {
		t.Fatal(err)
	}
	h.fill(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := h.s.sync(ctx, owner, cred); err != nil {
		t.Fatalf("the remembered success: %v", err)
	}
}

// The timeout of a sync starts when it has its place, not while it is queued.
func TestSyncerTimeoutStartsAtThePlace(t *testing.T) {
	h := newRSHarness(t)
	h.s.timeout = time.Hour
	release := h.fill(t)
	owner := rsOwner()
	ch := h.call(t.Context(), owner, h.store.put(owner, "queued:t"))
	rsWait(t, "the call to wait", func() bool { return h.waiters(owner) == 1 })
	freed := time.Now()
	release()
	if err := rsResult(t, "the call", ch); err != nil {
		t.Fatal(err)
	}
	if d := h.lister.deadline("queued:t"); !d.After(freed.Add(h.s.timeout)) {
		t.Fatalf("the deadline is %s after the places were freed, want the whole %s: the time of the queue counted", d.Sub(freed), h.s.timeout)
	}
}

// The shutdown frees every sync that waits for a place, and wait returns. A sync
// that gets a place while the shutdown is still reaching it may start; it ends
// with its context.
func TestSyncerShutdownWithQueuedSyncs(t *testing.T) {
	base, stop := context.WithCancel(t.Context())
	defer stop()
	h := newRSHarnessCtx(t, base)
	h.fill(t)
	h.lister.mu.Lock()
	h.lister.hold = rsGate(make(chan struct{})) // a call ends only with its context
	h.lister.mu.Unlock()
	var chans []<-chan error
	for i := range 5 {
		owner := rsOwner()
		chans = append(chans, h.call(t.Context(), owner, h.store.put(owner, fmt.Sprintf("queued%d:t", i))))
	}
	rsWait(t, "the calls to wait", func() bool { return h.flights() == maxRunningSyncs+5 })
	stop()
	h.s.wait()
	for i, ch := range chans {
		if err := rsResult(t, fmt.Sprintf("queued call %d", i), ch); !errors.Is(err, context.Canceled) {
			t.Fatalf("queued call %d: %v, want the end of the server", i, err)
		}
	}
	if _, running, _, _ := h.lister.snapshot(); running != 0 || h.flights() != 0 {
		t.Fatalf("after the shutdown: %d running, %d flights", running, h.flights())
	}
}

// A call with a newer credential cancels the sync of the old token and goes after
// it ended; the callers of the cancelled sync get the sync of the new token, not
// the cancellation.
func TestSyncerNewerCredentialCancelsTheOldSync(t *testing.T) {
	h := newRSHarness(t)
	release := make(chan struct{})
	h.lister.hold = rsGate(release)
	owner := rsOwner()
	old := h.store.put(owner, "acct:old")
	oldCaller := h.call(t.Context(), owner, old)
	rsWait(t, "the old sync to run", func() bool { return h.lister.hasStarted("acct:old") })

	newer := h.store.put(owner, "acct:new")
	newCaller := h.call(t.Context(), owner, newer)
	rsWait(t, "the new sync to run", func() bool { return h.lister.hasStarted("acct:new") })
	if _, _, _, maxAccount := h.lister.snapshot(); maxAccount != 1 {
		t.Fatalf("%d syncs of the account ran at once", maxAccount)
	}
	close(release)
	for name, ch := range map[string]<-chan error{"the caller of the old token": oldCaller, "the caller of the new token": newCaller} {
		if err := rsResult(t, name, ch); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	if calls, _, _, _ := h.lister.snapshot(); calls != 2 {
		t.Fatalf("%d fetches, want the old one and the new one", calls)
	}
}

// The old token's sync is cancelled, so the new one does not wait for it to run
// into its timeout: the old fetch here only ends with its context.
func TestSyncerOldSyncIsCancelledNotWaitedFor(t *testing.T) {
	h := newRSHarness(t)
	h.s.timeout = time.Hour
	h.lister.hold = func(ctx context.Context, token string) error {
		if token == "acct:old" {
			<-ctx.Done() // never ends by itself
			return ctx.Err()
		}
		return nil
	}
	owner := rsOwner()
	oldCaller := h.call(t.Context(), owner, h.store.put(owner, "acct:old"))
	rsWait(t, "the old sync to run", func() bool { return h.lister.hasStarted("acct:old") })
	if err := h.s.sync(t.Context(), owner, h.store.put(owner, "acct:new")); err != nil {
		t.Fatal(err)
	}
	if err := rsResult(t, "the caller of the old token", oldCaller); err != nil {
		t.Fatalf("the caller of the old token: %v", err)
	}
}

// A credential that is deleted while the old caller waits: it sees that, not the
// cancellation.
func TestSyncerCredentialDeletedMeanwhile(t *testing.T) {
	h := newRSHarness(t)
	h.lister.hold = rsGate(make(chan struct{}))
	owner := rsOwner()
	old := h.store.put(owner, "acct:old")
	oldCaller := h.call(t.Context(), owner, old)
	rsWait(t, "the old sync to run", func() bool { return h.lister.hasStarted("acct:old") })
	newer := h.store.put(owner, "acct:new")
	h.store.remove(owner)
	newCaller := h.call(t.Context(), owner, newer)
	for name, ch := range map[string]<-chan error{"old": oldCaller, "new": newCaller} {
		if err := rsResult(t, name, ch); !errors.Is(err, db.ErrNotFound) {
			t.Fatalf("%s caller: %v, want the missing credential", name, err)
		}
	}
	if h.memoLen() != 0 || h.flights() != 0 {
		t.Fatalf("%d remembered, %d flights", h.memoLen(), h.flights())
	}
}

// A call that read the credential before it was replaced (older key) arrives
// while the sync of the newer one runs: it joins it, and never cancels it.
func TestSyncerOlderCredentialJoinsTheNewerSync(t *testing.T) {
	h := newRSHarness(t)
	release := make(chan struct{})
	h.lister.hold = rsGate(release)
	owner := rsOwner()
	old := h.store.put(owner, "acct:old")
	newer := h.store.put(owner, "acct:new")
	first := h.call(t.Context(), owner, newer)
	rsWait(t, "the sync to run", func() bool { return h.lister.hasStarted("acct:new") })
	stale := h.call(t.Context(), owner, old)
	rsWait(t, "the stale call to join", func() bool { return h.waiters(owner) == 2 })
	close(release)
	for name, ch := range map[string]<-chan error{"first": first, "stale": stale} {
		if err := rsResult(t, name, ch); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	if calls, _, _, _ := h.lister.snapshot(); calls != 1 {
		t.Fatalf("%d fetches", calls)
	}
}

// The key of a flight follows the token it really read: a caller that came with
// the old credential starts a sync that reads the newer token; a call with the
// newer credential joins it instead of cancelling a sync that already uses its
// token. Its result is remembered under the newer credential.
func TestSyncerFlightKeyFollowsTheTokenRead(t *testing.T) {
	h := newRSHarness(t)
	release := make(chan struct{})
	h.lister.hold = rsGate(release)
	owner := rsOwner()
	old := h.store.put(owner, "acct:old")
	newer := h.store.put(owner, "acct:new") // saved after the first caller read its credential
	first := h.call(t.Context(), owner, old)
	rsWait(t, "the sync to run", func() bool { return h.lister.hasStarted("acct:new") })
	second := h.call(t.Context(), owner, newer)
	rsWait(t, "the second call to join", func() bool { return h.waiters(owner) == 2 })
	close(release)
	for name, ch := range map[string]<-chan error{"first": first, "second": second} {
		if err := rsResult(t, name, ch); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	if calls, _, _, _ := h.lister.snapshot(); calls != 1 {
		t.Fatalf("%d fetches: the call with the newer credential cancelled a sync that used its token", calls)
	}
	// Remembered under the credential whose token was used.
	if err := h.s.sync(t.Context(), owner, newer); err != nil {
		t.Fatal(err)
	}
	if calls, _, _, _ := h.lister.snapshot(); calls != 1 {
		t.Fatalf("%d fetches: the success was not remembered for the credential used", calls)
	}
}

// A caller whose credential was replaced again and again gets a conflict, not the
// cancellation: its sync is cancelled by a newer credential three times.
func TestSyncerGivesUpAfterThreeSupersedes(t *testing.T) {
	h := newRSHarness(t)
	release := make(chan struct{})
	h.lister.hold = rsGate(release)
	owner := rsOwner()
	caller := h.call(t.Context(), owner, h.store.put(owner, "acct:0"))
	rsWait(t, "the first sync to run", func() bool { return h.lister.hasStarted("acct:0") })
	var others []<-chan error
	for i := 1; i <= maxSyncTries; i++ {
		token := fmt.Sprintf("acct:%d", i)
		others = append(others, h.call(t.Context(), owner, h.store.put(owner, token)))
		rsWait(t, "sync "+token+" to run", func() bool { return h.lister.hasStarted(token) })
		// Every caller waits for the sync that runs: the one that came with the
		// first credential, and each of the others.
		// The first caller has given up when its third sync is cancelled.
		want := i + 1
		if i == maxSyncTries {
			want = i
		}
		rsWait(t, "the callers to wait", func() bool { return h.waiters(owner) == want })
	}
	if err := rsResult(t, "the first caller", caller); !errors.Is(err, errSyncSuperseded) {
		t.Fatalf("err = %v", err)
	}
	close(release)
	for i, ch := range others {
		if err := rsResult(t, fmt.Sprintf("caller %d", i+1), ch); err != nil {
			t.Fatalf("caller %d: %v", i+1, err)
		}
	}
}

// B: one request for a hundred calls, and the rest of the wait afterwards.
func TestSyncerRemembersFailures(t *testing.T) {
	for _, tc := range []struct {
		name string
		fail *githubapi.Error
		wait time.Duration
	}{
		{"rate limit", &githubapi.Error{Kind: githubapi.KindRateLimited, Status: 429, RetryAfter: 90 * time.Second}, 90 * time.Second},
		{"token refused", &githubapi.Error{Kind: githubapi.KindRejected, Status: 401}, failureMemo},
		{"github unavailable", &githubapi.Error{Kind: githubapi.KindUnavailable, Status: 502}, failureMemo},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newRSHarness(t)
			h.lister.hold = func(context.Context, string) error { return tc.fail }
			owner := rsOwner()
			cred := h.store.put(owner, "acct:t")
			for i := range 100 {
				err := h.s.sync(t.Context(), owner, cred)
				e, ok := errors.AsType[*githubapi.Error](err)
				if !ok || e.Kind != tc.fail.Kind || e.Status != tc.fail.Status {
					t.Fatalf("call %d: %v", i, err)
				}
			}
			if calls, _, _, _ := h.lister.snapshot(); calls != 1 {
				t.Fatalf("%d requests for 100 calls", calls)
			}
			// Just before the end of the wait it is still answered from memory.
			h.clock.advance(tc.wait - time.Millisecond)
			if err := h.s.sync(t.Context(), owner, cred); err == nil {
				t.Fatal("no error just before the end")
			}
			if calls, _, _, _ := h.lister.snapshot(); calls != 1 {
				t.Fatalf("%d requests just before the end", calls)
			}
			// At its end GitHub is asked again.
			h.clock.advance(time.Millisecond)
			h.s.sync(t.Context(), owner, cred)
			if calls, _, _, _ := h.lister.snapshot(); calls != 2 {
				t.Fatalf("%d requests just after the end", calls)
			}
		})
	}
}

// The rest of a rate limit's wait is rounded up and at least a second; the
// remembered error is a copy and does not change the first one.
func TestSyncerRateLimitRestOfTheWait(t *testing.T) {
	h := newRSHarness(t)
	first := &githubapi.Error{Kind: githubapi.KindRateLimited, Status: 403, RetryAfter: 90 * time.Second}
	h.lister.hold = func(context.Context, string) error { return first }
	owner := rsOwner()
	cred := h.store.put(owner, "acct:t")
	for _, tc := range []struct {
		more time.Duration // the clock moves by this much before the call
		want time.Duration
	}{
		{0, 90 * time.Second},
		{30 * time.Second, 60 * time.Second},
		{500 * time.Millisecond, 60 * time.Second},               // 59.5 s left
		{time.Millisecond, 60 * time.Second},                     // 59.499 s left
		{58*time.Second + 400*time.Millisecond, 2 * time.Second}, // 1.099 s left
		{time.Second, 1 * time.Second},                           // 0.099 s left
	} {
		h.clock.advance(tc.more)
		e, ok := errors.AsType[*githubapi.Error](h.s.sync(t.Context(), owner, cred))
		if !ok || e.RetryAfter != tc.want {
			t.Fatalf("after %s more: %+v, want a wait of %s", tc.more, e, tc.want)
		}
	}
	if first.RetryAfter != 90*time.Second {
		t.Fatal("the error of GitHub's answer was changed")
	}
}

// Errors of ours are not remembered: a storage error, a cancelled context.
func TestSyncerDoesNotRememberOurOwnErrors(t *testing.T) {
	h := newRSHarness(t)
	var calls atomic.Int64
	h.lister.hold = func(context.Context, string) error {
		calls.Add(1)
		return errors.New("write failed")
	}
	owner := rsOwner()
	cred := h.store.put(owner, "acct:t")
	for range 5 {
		if err := h.s.sync(t.Context(), owner, cred); err == nil {
			t.Fatal("no error")
		}
	}
	if calls.Load() != 5 || h.memoLen() != 0 {
		t.Fatalf("%d requests, %d remembered", calls.Load(), h.memoLen())
	}
}

// A replaced token has its own key and is tried at once; a call with the older
// credential is answered with the result of the newer.
func TestSyncerReplacedTokenIsTriedAtOnce(t *testing.T) {
	h := newRSHarness(t)
	fail := &githubapi.Error{Kind: githubapi.KindRejected, Status: 401}
	h.lister.hold = func(context.Context, string) error { return fail }
	owner := rsOwner()
	old := h.store.put(owner, "acct:old")
	if err := h.s.sync(t.Context(), owner, old); err == nil {
		t.Fatal("no error")
	}
	newer := h.store.put(owner, "acct:new")
	h.lister.hold = nil // the new token works
	if err := h.s.sync(t.Context(), owner, newer); err != nil {
		t.Fatalf("the replaced token: %v", err)
	}
	if calls, _, _, _ := h.lister.snapshot(); calls != 2 {
		t.Fatalf("%d requests: the new token was not tried at once", calls)
	}
	// Late call of the replaced token: the result of the newer one answers it.
	if err := h.s.sync(t.Context(), owner, old); err != nil {
		t.Fatalf("the late call: %v", err)
	}
	if calls, _, _, _ := h.lister.snapshot(); calls != 2 {
		t.Fatalf("%d requests", calls)
	}
}

// Another account's failure never answers a call of this one.
func TestSyncerFailureIsPerAccount(t *testing.T) {
	h := newRSHarness(t)
	h.lister.hold = func(_ context.Context, token string) error {
		if strings.HasPrefix(token, "bad") {
			return &githubapi.Error{Kind: githubapi.KindRejected, Status: 401}
		}
		return nil
	}
	bad, good := rsOwner(), rsOwner()
	if err := h.s.sync(t.Context(), bad, h.store.put(bad, "bad:t")); err == nil {
		t.Fatal("no error")
	}
	if err := h.s.sync(t.Context(), good, h.store.put(good, "good:t")); err != nil {
		t.Fatalf("another account: %v", err)
	}
}

// The memory is bounded, also when every entry is fresh: the entry that ends
// first goes, the newest stays.
func TestSyncerMemoryIsBounded(t *testing.T) {
	h := newRSHarness(t)
	h.lister.hold = func(context.Context, string) error {
		return &githubapi.Error{Kind: githubapi.KindUnavailable, Status: 502}
	}
	const accounts = 2*maxSyncMemo + 10
	owners := make([]uuid.UUID, accounts)
	creds := make([]db.GitCredential, accounts)
	for i := range accounts {
		owners[i] = rsOwner()
		creds[i] = h.store.put(owners[i], fmt.Sprintf("a%d:t", i))
		h.s.sync(t.Context(), owners[i], creds[i])
		h.clock.advance(time.Millisecond) // every entry ends at another time, none has ended
		if n := h.memoLen(); n > maxSyncMemo {
			t.Fatalf("%d entries after %d accounts", n, i+1)
		}
	}
	if h.memoLen() != maxSyncMemo {
		t.Fatalf("%d entries, want the bound %d", h.memoLen(), maxSyncMemo)
	}
	before, _, _, _ := h.lister.snapshot()
	h.s.sync(t.Context(), owners[accounts-1], creds[accounts-1]) // the newest is still there
	if after, _, _, _ := h.lister.snapshot(); after != before {
		t.Fatal("the newest entry was dropped")
	}
	h.s.sync(t.Context(), owners[0], creds[0]) // the one that ended first is gone
	if after, _, _, _ := h.lister.snapshot(); after != before+1 {
		t.Fatal("the entry that ends first was kept")
	}
}

// One account that saves its credential again and again keeps one entry and
// pushes nobody out.
func TestSyncerOneAccountCannotPushOthersOut(t *testing.T) {
	h := newRSHarness(t)
	h.lister.hold = func(context.Context, string) error {
		return &githubapi.Error{Kind: githubapi.KindUnavailable, Status: 502}
	}
	victim := rsOwner()
	victimCred := h.store.put(victim, "victim:t")
	h.s.sync(t.Context(), victim, victimCred)
	noisy := rsOwner()
	for i := range 2 * maxSyncMemo {
		h.s.sync(t.Context(), noisy, h.store.put(noisy, fmt.Sprintf("noisy:%d", i)))
		h.clock.advance(time.Millisecond)
	}
	if n := h.memoLen(); n != 2 {
		t.Fatalf("%d entries, want one per account", n)
	}
	before, _, _, _ := h.lister.snapshot()
	h.s.sync(t.Context(), victim, victimCred)
	if after, _, _, _ := h.lister.snapshot(); after != before {
		t.Fatal("the other account's entry was pushed out")
	}
}

// Through the route: a hundred calls after a rate limit are one request, and the
// answer carries the rest of the wait in Retry-After and in the body.
func TestReposRateLimitAnsweredFromMemory(t *testing.T) {
	rh := newRLHarness(t, true)
	rh.store.listed = true
	rh.gh.setErr(&githubapi.Error{Kind: githubapi.KindRateLimited, Status: 429, RetryAfter: 90 * time.Second})
	for i := range 100 {
		rec := rh.get("sync=true")
		if rec.Code != 503 || rec.Header().Get("Retry-After") != "90" {
			t.Fatalf("call %d: %d, Retry-After %q", i, rec.Code, rec.Header().Get("Retry-After"))
		}
	}
	if rh.gh.calls.Load() != 1 {
		t.Fatalf("%d requests for 100 calls", rh.gh.calls.Load())
	}
	rh.now.Add(31)
	rec := rh.get("sync=true")
	if rec.Code != 503 || rec.Header().Get("Retry-After") != "59" || !strings.Contains(rec.Body.String(), `"retryAfterSeconds":59`) {
		t.Fatalf("%d, Retry-After %q, %s", rec.Code, rec.Header().Get("Retry-After"), rec.Body)
	}
	if rh.gh.calls.Load() != 1 {
		t.Fatalf("%d requests", rh.gh.calls.Load())
	}
	rh.now.Add(59)
	rh.gh.setErr(nil)
	if rec := rh.get("sync=true"); rec.Code != 200 || rh.gh.calls.Load() != 2 {
		t.Fatalf("after the wait: %d, %d requests", rec.Code, rh.gh.calls.Load())
	}
	noToken(t, "the logs", rh.logs.String())
}

// A conflict, not a 500, for a call whose credential changed under it three times.
func TestReposSupersededIsAConflict(t *testing.T) {
	rh := newRLHarness(t, true)
	rh.store.listed = true
	rec := httptest.NewRecorder()
	rh.h.syncFailed(rec, coreTestRequest("GET", PathReposListing, nil, coreTestOwner), errSyncSuperseded)
	if rec.Code != 409 || !strings.Contains(rec.Body.String(), "changed") {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
}
