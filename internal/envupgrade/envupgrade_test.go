package envupgrade_test

// The runner against a fake store: no database, short times. A fake "worker" is a
// function that moves jobs from queued to running to done, or does not exist.

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/envupgrade"
)

// fakeStore keeps the state of the jobs of one accepted request.
type fakeStore struct {
	mu        sync.Mutex
	acceptErr error
	accepted  db.UpgradeRequest
	jobs      []uuid.UUID
	queued    int
	running   int
	withdrawn int
	polls     int
	outcomes  int
	counts    db.UpgradeCounts
	// onOutcome runs when the final count is asked for.
	onOutcome func(f *fakeStore)
	// outcomeCtxErr is the state of the context of the final count.
	outcomeCtxErr error
	withdrawCtx   error
	// answered is what the last accept returned; outcomeErr fails the count.
	answered   db.UpgradeAccepted
	outcomeErr error
}

func (f *fakeStore) AcceptEnvironmentUpgrade(_ context.Context, req db.UpgradeRequest) (db.UpgradeAccepted, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.acceptErr != nil {
		return db.UpgradeAccepted{}, f.acceptErr
	}
	f.accepted = req
	f.answered = db.UpgradeAccepted{
		Target: db.EnvironmentVersion{ID: uuid.NewV7(), Number: 3}, Selected: []string{"bx_a"}, JobIDs: f.jobs,
	}
	return f.answered, nil
}

func (f *fakeStore) UpgradeJobsPending(ctx context.Context, _ []uuid.UUID) (int, int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.polls++
	return f.queued, f.running, ctx.Err()
}

func (f *fakeStore) WithdrawUpgradeJobs(ctx context.Context, _ []uuid.UUID) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.withdrawCtx = ctx.Err()
	f.withdrawn += f.queued
	n := f.queued
	f.queued = 0
	return int64(n), nil
}

func (f *fakeStore) UpgradeOutcome(ctx context.Context, _ uuid.UUID, _ []string, _ db.EnvironmentVersion) (db.UpgradeCounts, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.outcomes++
	f.outcomeCtxErr = ctx.Err()
	if f.onOutcome != nil {
		f.onOutcome(f)
	}
	if f.outcomeErr != nil {
		return db.UpgradeCounts{}, f.outcomeErr
	}
	return f.counts, nil
}

func (f *fakeStore) set(fn func(*fakeStore)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fn(f)
}

func jobs(n int) []uuid.UUID {
	out := make([]uuid.UUID, n)
	for i := range out {
		out[i] = uuid.NewV7()
	}
	return out
}

func newRunner(t *testing.T, s envupgrade.Store) *envupgrade.Runner {
	t.Helper()
	r, err := envupgrade.New(envupgrade.Options{
		Store: s, StartWithin: 100 * time.Millisecond, Budget: 100 * time.Millisecond,
		Slack: 20 * time.Millisecond, Poll: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// TestRunNoWorker: with no lifecycle worker alive every job is withdrawn at the
// start deadline and every sandbox counts as failed. The answer takes the start
// deadline and not the budget.
func TestRunNoWorker(t *testing.T) {
	f := &fakeStore{jobs: jobs(3), queued: 3, counts: db.UpgradeCounts{Failed: 3}}
	start := time.Now()
	res, err := newRunner(t, f).Run(t.Context(), db.UpgradeRequest{Owner: uuid.NewV7()}, nil)
	took := time.Since(start)
	if err != nil {
		t.Fatal(err)
	}
	if res.Failed != 3 || res.Upgraded() != 0 {
		t.Fatalf("%+v", res)
	}
	if f.withdrawn != 3 {
		t.Fatalf("%d jobs withdrawn, want 3", f.withdrawn)
	}
	if took < 90*time.Millisecond || took > 100*time.Millisecond+150*time.Millisecond {
		t.Fatalf("answered after %v, want about the start deadline", took)
	}
	if f.accepted.StartWithin != 100*time.Millisecond {
		t.Fatalf("the accept got a start deadline of %v", f.accepted.StartWithin)
	}
}

// TestRunAnswersAsSoonAsTheJobsAreDone: no waiting for deadlines, and the count is
// one query.
func TestRunAnswersAsSoonAsTheJobsAreDone(t *testing.T) {
	f := &fakeStore{jobs: jobs(2), queued: 2, counts: db.UpgradeCounts{Live: 2}}
	go func() {
		time.Sleep(20 * time.Millisecond)
		f.set(func(f *fakeStore) { f.queued, f.running = 0, 2 })
		time.Sleep(20 * time.Millisecond)
		f.set(func(f *fakeStore) { f.running = 0 })
	}()
	start := time.Now()
	res, err := newRunner(t, f).Run(t.Context(), db.UpgradeRequest{Owner: uuid.NewV7()}, nil)
	if err != nil || res.Live != 2 || res.Upgraded() != 2 {
		t.Fatalf("%+v, %v", res, err)
	}
	if time.Since(start) > 150*time.Millisecond {
		t.Fatalf("took %v", time.Since(start))
	}
	if f.outcomes != 1 || f.withdrawn != 0 {
		t.Fatalf("%d counts, %d withdrawn", f.outcomes, f.withdrawn)
	}
}

// TestRunBeginnedJobsGetTheirBudget: a job that began before the start deadline is
// waited for until its budget is over, and not past it; a queued one is withdrawn
// at the start deadline.
func TestRunBegunJobsGetTheirBudget(t *testing.T) {
	f := &fakeStore{jobs: jobs(2), queued: 1, running: 1, counts: db.UpgradeCounts{Live: 1, Failed: 1}}
	start := time.Now()
	res, err := newRunner(t, f).Run(t.Context(), db.UpgradeRequest{Owner: uuid.NewV7()}, nil)
	took := time.Since(start)
	if err != nil || res.Live != 1 || res.Failed != 1 {
		t.Fatalf("%+v, %v", res, err)
	}
	if f.withdrawn != 1 {
		t.Fatalf("%d withdrawn", f.withdrawn)
	}
	// start 100 + budget 100 + slack 20
	if took < 200*time.Millisecond || took > 320*time.Millisecond {
		t.Fatalf("answered after %v, want start+budget+slack", took)
	}
}

// TestRunNothingToDo: no job, no wait, one count.
func TestRunNothingToDo(t *testing.T) {
	f := &fakeStore{counts: db.UpgradeCounts{Stopped: 4}}
	start := time.Now()
	res, err := newRunner(t, f).Run(t.Context(), db.UpgradeRequest{Owner: uuid.NewV7()}, nil)
	if err != nil || res.Stopped != 4 || res.Upgraded() != 4 {
		t.Fatalf("%+v, %v", res, err)
	}
	if f.polls != 0 || time.Since(start) > 50*time.Millisecond {
		t.Fatalf("%d polls, %v", f.polls, time.Since(start))
	}
}

// TestRunClientGone: a cancelled request withdraws what no worker began, at once,
// and still counts, on contexts that are not cancelled.
func TestRunClientGone(t *testing.T) {
	f := &fakeStore{jobs: jobs(2), queued: 2, counts: db.UpgradeCounts{Failed: 2}}
	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(20*time.Millisecond, cancel)
	start := time.Now()
	res, err := newRunner(t, f).Run(ctx, db.UpgradeRequest{Owner: uuid.NewV7()}, nil)
	if err != nil || res.Failed != 2 {
		t.Fatalf("%+v, %v", res, err)
	}
	if time.Since(start) > 90*time.Millisecond {
		t.Fatalf("took %v after the client went", time.Since(start))
	}
	if f.withdrawn != 2 || f.withdrawCtx != nil || f.outcomeCtxErr != nil {
		t.Fatalf("withdrawn %d, withdraw ctx %v, count ctx %v", f.withdrawn, f.withdrawCtx, f.outcomeCtxErr)
	}
}

// TestRunAcceptErrors: an accept that fails writes nothing, waits for nothing and
// counts nothing; its error comes back as it is.
func TestRunAcceptErrors(t *testing.T) {
	for _, want := range []error{db.ErrNotFound, db.ErrUnknownAgent, errors.New("lock timeout")} {
		f := &fakeStore{acceptErr: want}
		_, err := newRunner(t, f).Run(t.Context(), db.UpgradeRequest{Owner: uuid.NewV7()}, nil)
		if !errors.Is(err, want) || f.polls != 0 || f.outcomes != 0 {
			t.Errorf("%v: err %v, %d polls, %d counts", want, err, f.polls, f.outcomes)
		}
	}
}

// TestRunPollsRarely: a wait of the whole start deadline is a handful of queries,
// not a busy loop, with the default poll.
func TestRunPollsRarely(t *testing.T) {
	f := &fakeStore{jobs: jobs(500), queued: 500}
	r, err := envupgrade.New(envupgrade.Options{Store: f, StartWithin: 1200 * time.Millisecond, Budget: 10 * time.Millisecond, Slack: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Run(t.Context(), db.UpgradeRequest{Owner: uuid.NewV7()}, nil); err != nil {
		t.Fatal(err)
	}
	if f.polls > 6 {
		t.Fatalf("%d polls in 1.2 s with the default poll", f.polls)
	}
}

func TestNewRefuses(t *testing.T) {
	if _, err := envupgrade.New(envupgrade.Options{}); err == nil {
		t.Error("no store accepted")
	}
	if _, err := envupgrade.New(envupgrade.Options{Store: &fakeStore{}, Budget: -1}); err == nil {
		t.Error("a negative duration accepted")
	}
}

// TestRunCallsAccepted: the callback is called exactly once, with what the store
// answered, after the accept and before the first look at the jobs; also when the
// count fails afterwards and when ctx is canceled; never when the accept fails.
func TestRunCallsAccepted(t *testing.T) {
	type seen struct {
		calls int
		got   db.UpgradeAccepted
		polls int // polls of the jobs when it was called
	}
	run := func(t *testing.T, f *fakeStore, ctx context.Context) (seen, error) {
		t.Helper()
		var s seen
		_, err := newRunner(t, f).Run(ctx, db.UpgradeRequest{Owner: uuid.NewV7()}, func(acc db.UpgradeAccepted) {
			f.mu.Lock()
			defer f.mu.Unlock()
			s.calls++
			s.got = acc
			s.polls = f.polls
		})
		return s, err
	}
	same := func(t *testing.T, f *fakeStore, s seen) {
		t.Helper()
		if s.calls != 1 {
			t.Fatalf("called %d times, want once", s.calls)
		}
		if s.got.Target.ID != f.answered.Target.ID || s.got.Target.Number != 3 || !slices.Equal(s.got.Selected, f.answered.Selected) ||
			!slices.Equal(s.got.JobIDs, f.answered.JobIDs) {
			t.Fatalf("got %+v, the store answered %+v", s.got, f.answered)
		}
		if s.polls != 0 {
			t.Fatalf("called after %d polls of the jobs, want before the first", s.polls)
		}
	}

	t.Run("with jobs", func(t *testing.T) {
		f := &fakeStore{jobs: jobs(2), queued: 2, counts: db.UpgradeCounts{Failed: 2}}
		s, err := run(t, f, t.Context())
		if err != nil {
			t.Fatal(err)
		}
		same(t, f, s)
	})
	t.Run("without jobs", func(t *testing.T) {
		f := &fakeStore{counts: db.UpgradeCounts{Stopped: 1}}
		s, err := run(t, f, t.Context())
		if err != nil {
			t.Fatal(err)
		}
		same(t, f, s)
	})
	t.Run("the count fails", func(t *testing.T) {
		f := &fakeStore{jobs: jobs(1), queued: 1, outcomeErr: errors.New("connection reset")}
		s, err := run(t, f, t.Context())
		if err == nil {
			t.Fatal("the count failed and Run did not")
		}
		same(t, f, s)
	})
	t.Run("canceled", func(t *testing.T) {
		f := &fakeStore{jobs: jobs(2), queued: 2, counts: db.UpgradeCounts{Failed: 2}}
		ctx, cancel := context.WithCancel(t.Context())
		time.AfterFunc(20*time.Millisecond, cancel)
		s, err := run(t, f, ctx)
		if err != nil {
			t.Fatal(err)
		}
		same(t, f, s)
	})
	t.Run("the accept fails", func(t *testing.T) {
		for _, want := range []error{db.ErrNotFound, db.ErrUnknownAgent} {
			f := &fakeStore{acceptErr: want}
			s, err := run(t, f, t.Context())
			if !errors.Is(err, want) || s.calls != 0 {
				t.Errorf("%v: err %v, called %d times", want, err, s.calls)
			}
		}
	})
}
