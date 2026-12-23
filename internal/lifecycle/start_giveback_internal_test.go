package lifecycle

// Starts that clone give their worker back (start_giveback.go). The queue is in
// memory and applies db.ClaimFilter as job_claim_filter.go's SQL does; that SQL
// has its own test in internal/db.

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// queueStore is a job queue in memory.
type queueStore struct {
	Store // every other call would panic

	mu   sync.Mutex
	jobs []*queueJob
}

type queueJob struct {
	job   db.Job
	state string // queued, running, done
}

func (q *queueStore) add(kind db.JobKind, owner uuid.UUID) db.Job {
	q.mu.Lock()
	defer q.mu.Unlock()
	j := db.Job{ID: uuid.NewV7(), Kind: kind, OwnerID: owner, MaxAttempts: 5}
	q.jobs = append(q.jobs, &queueJob{job: j, state: "queued"})
	return j
}

func (q *queueStore) ClaimJob(ctx context.Context, worker string, lease time.Duration) (db.Job, error) {
	return q.ClaimJobFiltered(ctx, worker, lease, db.ClaimFilter{})
}

func (q *queueStore) ClaimJobFiltered(_ context.Context, _ string, _ time.Duration, f db.ClaimFilter) (db.Job, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, j := range q.jobs {
		k := j.job.Kind
		switch {
		case j.state != "queued",
			len(f.Only) > 0 && !slices.Contains(f.Only, k),
			slices.Contains(f.Except, k),
			slices.Contains(f.NotOfKinds, k) && slices.Contains(f.NotOf, j.job.OwnerID):
			continue
		}
		j.state = "running"
		j.job.Attempts++
		j.job.LeaseToken = uuid.NewV7()
		return j.job, nil
	}
	return db.Job{}, db.ErrNoJobs
}

func (q *queueStore) end(id uuid.UUID) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, j := range q.jobs {
		if j.job.ID == id {
			j.state = "done"
		}
	}
	return nil
}

func (q *queueStore) RenewJobLease(context.Context, uuid.UUID, string, uuid.UUID, time.Duration) error {
	return nil
}

func (q *queueStore) CompleteJob(_ context.Context, id uuid.UUID, _ string, _ uuid.UUID) error {
	return q.end(id)
}

func (q *queueStore) RetryJob(_ context.Context, id uuid.UUID, _ string, _ uuid.UUID, _ time.Duration, _ string) error {
	return q.end(id)
}

func (q *queueStore) FailJob(_ context.Context, id uuid.UUID, _ string, _ uuid.UUID, _ string) error {
	return q.end(id)
}

// queued counts the queued jobs of an account that no claim has touched.
func (q *queueStore) queued(owner uuid.UUID) int {
	q.mu.Lock()
	defer q.mu.Unlock()
	n := 0
	for _, j := range q.jobs {
		if j.job.OwnerID == owner && j.state == "queued" && j.job.Attempts == 0 {
			n++
		}
	}
	return n
}

// noDial is the Dial of a worker whose handlers call no node.
func noDial(string) (NodeClient, io.Closer, error) {
	return nil, nil, errors.New("no node in this test")
}

// giveBackRig is a worker with two main loops whose starts begin to clone and
// hang, and whose stops end at once.
type giveBackRig struct {
	w       *Worker
	q       *queueStore
	mu      sync.Mutex
	started map[uuid.UUID]int // starts that began to clone, per account
	stopped []uuid.UUID       // stop jobs that ran
	release chan struct{}     // ends the hanging clones
}

func newGiveBackRig(t *testing.T) *giveBackRig {
	t.Helper()
	r := &giveBackRig{q: &queueStore{}, started: map[uuid.UUID]int{}, release: make(chan struct{})}
	start := func(ctx context.Context, job db.Job, lease *Lease) error {
		lease.giveBack()
		r.mu.Lock()
		r.started[job.OwnerID]++
		r.mu.Unlock()
		select {
		case <-r.release:
		case <-ctx.Done():
		}
		return nil
	}
	var err error
	r.w, err = New(Options{
		Store:  r.q,
		Dial:   noDial,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Handlers: map[db.JobKind]Handler{
			db.JobResume:    start,
			db.JobProvision: start,
			db.JobStop: func(_ context.Context, job db.Job, _ *Lease) error {
				r.mu.Lock()
				r.stopped = append(r.stopped, job.ID)
				r.mu.Unlock()
				return nil
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// run starts n main loops until the test ends.
func (r *giveBackRig) run(t *testing.T, n int) {
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	t.Cleanup(func() {
		cancel()
		ended := make(chan struct{})
		go func() {
			wg.Wait()
			r.w.cloning.running.Wait()
			close(ended)
		}()
		select {
		case <-ended:
		case <-time.After(5 * time.Second):
			t.Error("the loops or the starts did not end with their context")
		}
	})
	for range n {
		wg.Go(func() {
			for ctx.Err() == nil {
				worked, err := r.w.processNextGiving(ctx)
				if err != nil && ctx.Err() == nil {
					t.Errorf("a loop: %v", err)
				}
				if !worked {
					time.Sleep(time.Millisecond)
				}
			}
		})
	}
}

// eventually waits up to 5 s for cond.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		if cond() {
			return
		}
	}
	t.Fatalf("not after 5 s: %s", what)
}

func (r *giveBackRig) startedOf(owner uuid.UUID) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.started[owner]
}

func (r *giveBackRig) ran(stop db.Job) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Contains(r.stopped, stop.ID)
}

// TestCloningStartsGiveBack: account A has 8 starts hanging in their clones and 20
// more waiting. With two workers, B's start begins at once, a stop of one of A's
// sandboxes runs, and A's 20 stay queued without an attempt until one of its
// clones ends.
func TestCloningStartsGiveBack(t *testing.T) {
	r := newGiveBackRig(t)
	a, b := uuid.NewV7(), uuid.NewV7()
	for range 28 {
		r.q.add(db.JobResume, a)
	}
	r.run(t, 2)
	eventually(t, "8 of A's starts clone", func() bool { return r.startedOf(a) == 8 })
	r.q.add(db.JobProvision, b)
	stop := r.q.add(db.JobStop, a)
	eventually(t, "B's start begins", func() bool { return r.startedOf(b) == 1 })
	eventually(t, "the stop of A's sandbox runs", func() bool { return r.ran(stop) })
	time.Sleep(20 * time.Millisecond) // the loops look again and again meanwhile
	if got := r.startedOf(a); got != 8 {
		t.Fatalf("A has %d starts cloning, want 8", got)
	}
	if got := r.q.queued(a); got != 20 {
		t.Fatalf("%d of A's starts are queued without an attempt, want 20", got)
	}
	r.release <- struct{}{} // one of A's clones ends
	eventually(t, "the next of A's starts", func() bool { return r.startedOf(a) == 9 })
	if got := r.q.queued(a); got != 19 {
		t.Fatalf("%d of A's starts queued after one ended, want 19", got)
	}
}

// TestCloningStartsProcessFull: with the process's room taken, no start is
// claimed, of any account; other jobs are.
func TestCloningStartsProcessFull(t *testing.T) {
	r := newGiveBackRig(t)
	r.w.cloning.max = 3
	accounts := []uuid.UUID{uuid.NewV7(), uuid.NewV7(), uuid.NewV7(), uuid.NewV7()}
	for _, a := range accounts {
		r.q.add(db.JobResume, a)
	}
	r.run(t, 1)
	eventually(t, "three starts clone", func() bool {
		n := 0
		for _, a := range accounts {
			n += r.startedOf(a)
		}
		return n == 3
	})
	stop := r.q.add(db.JobStop, accounts[0])
	eventually(t, "the stop runs", func() bool { return r.ran(stop) })
	if got := r.q.queued(accounts[3]); got != 1 {
		t.Fatalf("the fourth account's start was claimed: %d queued", got)
	}
}

// TestCloningStartsFilter: what the main loops leave out.
func TestCloningStartsFilter(t *testing.T) {
	c := newCloningStarts()
	c.max, c.per = 3, 2
	a, b := uuid.NewV7(), uuid.NewV7()
	base := db.ClaimFilter{Except: []db.JobKind{db.JobEnvironment}}
	if f := c.filter(base); f.NotOf != nil || !slices.Equal(f.Except, base.Except) {
		t.Fatalf("nothing cloning: %+v", f)
	}
	c.reserve(a)
	if f := c.filter(base); f.NotOf != nil {
		t.Fatalf("one of a's two: %+v", f)
	}
	c.reserve(a)
	f := c.filter(base)
	if !slices.Equal(f.NotOf, []uuid.UUID{a}) || !slices.Equal(f.NotOfKinds, startKinds) || !slices.Equal(f.Except, base.Except) {
		t.Fatalf("an account with its share: %+v", f)
	}
	c.reserve(b)
	f = c.filter(base)
	if !slices.Contains(f.Except, db.JobProvision) || !slices.Contains(f.Except, db.JobResume) || !slices.Contains(f.Except, db.JobEnvironment) {
		t.Fatalf("a full process: %+v", f)
	}
	if len(base.Except) != 1 {
		t.Fatal("filter changed its argument")
	}
	c.done(a)
	if f := c.filter(base); f.NotOf != nil || slices.Contains(f.Except, db.JobResume) {
		t.Fatalf("after one of a's ended: %+v", f)
	}
	var none *cloningStarts
	if none.filter(base).NotOf != nil {
		t.Fatal("a Worker without the counter")
	}
}

// TestCloningStartsKeepWorker: a start that does not clone runs on its worker to
// the end, as before, and counts only while it runs.
func TestCloningStartsKeepWorker(t *testing.T) {
	var logs bytes.Buffer
	q := &queueStore{}
	ended := make(chan struct{})
	w, err := New(Options{
		Store:  q,
		Dial:   noDial,
		Logger: slog.New(slog.NewTextHandler(&logs, nil)),
		Handlers: map[db.JobKind]Handler{db.JobResume: func(context.Context, db.Job, *Lease) error {
			close(ended)
			return nil
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	q.add(db.JobResume, uuid.NewV7())
	worked, err := w.processNextGiving(t.Context())
	if !worked || err != nil {
		t.Fatalf("%v %v", worked, err)
	}
	select {
	case <-ended:
	default:
		t.Fatal("the call returned before the start ended")
	}
	if w.cloning.total != 0 {
		t.Fatal("a start that did not clone was counted")
	}
}
