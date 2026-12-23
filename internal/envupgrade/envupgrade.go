// Package envupgrade is the flow of one request that moves sandboxes to a newer
// version of their environment: POST /api/v1/environments/{id}/upgrade, and the
// hot push of POST /api/v1/secrets.
//
// It accepts the request in one transaction (stopped sandboxes move, a
// sandbox.environment job is queued for each running one), waits for the jobs
// with one aggregate query per poll, withdraws the jobs that no worker has begun
// when the start deadline passes, and counts what the rows say. It holds no
// state between requests and shares nothing with the lifecycle role but
// PostgreSQL: with no worker alive every job is withdrawn and every running
// sandbox counts as failed.
//
// # Time
//
// The answer takes at most StartWithin + Budget + Slack. A job begins only before
// StartWithin and records its outcome only within Budget of its begin, both by
// the database's clock (the jobs enforce it), so a sandbox the answer counted as
// failed is not moved afterwards: its late job is a repair.
//
// # What may be logged
//
// Counts. No sandbox id list, no variable, no path.
package envupgrade

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// Default times of a request: the start deadline, the budget of a begun job and
// the slack between. Their sum is the longest answer.
const (
	DefaultStartWithin = 50 * time.Second
	DefaultBudget      = 40 * time.Second
	DefaultSlack       = 5 * time.Second
	DefaultPoll        = 500 * time.Millisecond
)

// Store is the part of *db.Store a request uses.
type Store interface {
	AcceptEnvironmentUpgrade(ctx context.Context, req db.UpgradeRequest) (db.UpgradeAccepted, error)
	UpgradeJobsPending(ctx context.Context, jobs []uuid.UUID) (queued, running int, err error)
	WithdrawUpgradeJobs(ctx context.Context, jobs []uuid.UUID) (int64, error)
	UpgradeOutcome(ctx context.Context, owner uuid.UUID, ids []string, target db.EnvironmentVersion) (db.UpgradeCounts, error)
}

var _ Store = (*db.Store)(nil)

// Options are the times of a runner; zero selects the default. Tests pass
// milliseconds.
type Options struct {
	Store  Store
	Logger *slog.Logger
	// StartWithin is how long a job may wait for a worker before it is withdrawn.
	StartWithin time.Duration
	// Budget is how long a begun job may take; the runner waits for it that long
	// after the start deadline.
	Budget time.Duration
	// Slack is added to the wait for a begun job.
	Slack time.Duration
	// Poll is how often the runner asks how many jobs are left.
	Poll time.Duration
}

// Runner runs requests.
type Runner struct {
	store                            Store
	log                              *slog.Logger
	startWithin, budget, slack, poll time.Duration
}

// New returns a runner.
func New(o Options) (*Runner, error) {
	if o.Store == nil {
		return nil, errors.New("envupgrade: a store is required")
	}
	if o.StartWithin < 0 || o.Budget < 0 || o.Slack < 0 || o.Poll < 0 {
		return nil, errors.New("envupgrade: durations must not be negative")
	}
	log := o.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	r := &Runner{store: o.Store, log: log, startWithin: o.StartWithin, budget: o.Budget, slack: o.Slack, poll: o.Poll}
	if r.startWithin == 0 {
		r.startWithin = DefaultStartWithin
	}
	if r.budget == 0 {
		r.budget = DefaultBudget
	}
	if r.slack == 0 {
		r.slack = DefaultSlack
	}
	if r.poll == 0 {
		r.poll = DefaultPoll
	}
	return r, nil
}

// Result is the answer of a request: numbers only. Which sandbox failed, and why,
// is an event of that sandbox.
type Result struct {
	// Target is the version the sandboxes were moved to.
	Target db.EnvironmentVersion
	// Live and Stopped are the selected sandboxes that are on the target or newer,
	// running or stopped when the answer was counted. Failed are the others.
	Live, Stopped, Failed int
}

// Upgraded is the sum of Live and Stopped.
func (r Result) Upgraded() int { return r.Live + r.Stopped }

// Run accepts req and waits. The errors are those of the accept
// ([db.ErrNotFound], [db.ErrUnknownAgent], a lock timeout) with nothing written, or
// of the database while waiting: then the accepted work is not undone, and what
// no worker begins by its start deadline is never begun.
//
// accepted, when not nil, is called as soon as the accept has succeeded and before
// the wait, so that whatever must be recorded about accepted work exists even if
// the wait or the count fails.
//
// Cancelling ctx stops the wait early: the jobs that have not begun are
// withdrawn at once and the answer counts what the rows say then.
func (r *Runner) Run(ctx context.Context, req db.UpgradeRequest, accepted func(db.UpgradeAccepted)) (Result, error) {
	req.StartWithin = r.startWithin
	acc, err := r.store.AcceptEnvironmentUpgrade(ctx, req)
	if err != nil {
		return Result{}, err
	}
	if accepted != nil {
		accepted(acc)
	}
	began := time.Now()
	r.wait(ctx, acc.JobIDs, began)
	// A cancelled request still counts: the work is accepted.
	cctx := context.WithoutCancel(ctx)
	cctx, cancel := context.WithTimeout(cctx, 10*time.Second)
	defer cancel()
	counts, err := r.store.UpgradeOutcome(cctx, req.Owner, acc.Selected, acc.Target)
	if err != nil {
		return Result{}, err
	}
	r.log.InfoContext(ctx, "environment upgrade counted", "environment", req.Environment.String(),
		"selected", len(acc.Selected), "jobs", len(acc.JobIDs), "live", counts.Live, "stopped", counts.Stopped, "failed", counts.Failed)
	return Result{Target: acc.Target, Live: counts.Live, Stopped: counts.Stopped, Failed: counts.Failed}, nil
}

// wait returns when no job is left, when the begun ones had their budget after the
// start deadline, or when ctx ends, and has withdrawn what was not begun by then.
func (r *Runner) wait(ctx context.Context, jobs []uuid.UUID, began time.Time) {
	if len(jobs) == 0 {
		return
	}
	startBy := began.Add(r.startWithin)
	end := startBy.Add(r.budget + r.slack)
	withdrawn := false
	withdraw := func() {
		wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		if _, err := r.store.WithdrawUpgradeJobs(wctx, jobs); err != nil {
			r.log.WarnContext(ctx, "environment upgrade withdraw failed", "reason", "database")
		}
		withdrawn = true
	}
	for {
		if ctx.Err() != nil {
			if !withdrawn {
				withdraw()
			}
			return
		}
		queued, running, err := r.store.UpgradeJobsPending(ctx, jobs)
		if err != nil {
			if ctx.Err() == nil {
				r.log.WarnContext(ctx, "environment upgrade wait failed", "reason", "database")
			}
			if !withdrawn {
				withdraw()
			}
			return
		}
		now := time.Now()
		switch {
		case queued+running == 0:
			return
		case !withdrawn && !now.Before(startBy):
			withdraw()
			continue
		case !now.Before(end):
			return
		}
		next := end
		if !withdrawn {
			next = startBy
		}
		sleep := min(r.poll, max(time.Until(next), time.Millisecond))
		t := time.NewTimer(sleep)
		select {
		case <-ctx.Done():
			t.Stop()
		case <-t.C:
		}
	}
}
