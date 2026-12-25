package server

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agents"
	"github.com/nathabonfim59/bamboo-raft/internal/cmdlog"
	"github.com/nathabonfim59/bamboo-raft/internal/cmdlog/collector"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore"
	"github.com/nathabonfim59/bamboo-raft/internal/scheduler"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
	"github.com/nathabonfim59/bamboo-raft/internal/server/nodegateway"
)

// Timing of the logs role's upkeep.
const (
	// logsSweepEvery is how often open command rows that nobody will finish
	// are looked for (cmdlog.SweepOnce).
	logsSweepEvery = 5 * time.Minute
	// logsRetentionEvery is how often finished records past their retention are
	// deleted.
	logsRetentionEvery = time.Hour
	// logsFirstAfter is the wait before the first sweep after the role starts.
	logsFirstAfter = time.Minute

	// logsMainConns is the most connections of the logs role's main pool: the
	// collector uses up to 8 per node, and the mover and the sweeps share it.
	logsMainConns = 32
	// logsLeaseConns is the most connections of the lease handle: three short
	// calls per followed node every 10 seconds need few.
	logsLeaseConns = 4
)

// roleLogsLeases names the logs role's second store handle, the one that only
// holds the collector leases. It is a value for the [StoreOpener] and cannot be
// selected with -roles.
const roleLogsLeases config.Role = "logs-leases"

// poolSize is the most connections the pool of a role's store gets unless the
// database URL says otherwise; 0 keeps pgxpool's default.
func poolSize(role config.Role) int32 {
	switch role {
	case config.RoleLogs:
		return logsMainConns
	case roleLogsLeases:
		return logsLeaseConns
	case roleAgentDispatch:
		return agents.DispatchConns
	case roleAgentStream:
		return agents.StreamHubConns
	}
	return 0
}

// poolIdle is how long a connection of a role's store handle may stay idle;
// 0 keeps pgxpool's default. The event streams' handle gives its connections
// back soon after a burst of streams.
func poolIdle(role config.Role) time.Duration {
	if role == roleAgentStream {
		return agents.StreamHubConnIdle
	}
	return 0
}

// leaseStore is the collector's store: everything goes to the main handle but
// the three lease calls, which have a handle of their own. The collector uses
// up to eight connections per node; if its appends used every connection of
// one pool, a lease renewal would wait behind them and the lease would be lost.
type leaseStore struct {
	*db.Store
	leases *db.Store
}

var _ collector.Store = leaseStore{}

// AcquireCollector takes the lease through the lease handle.
func (s leaseStore) AcquireCollector(ctx context.Context, nodeID, holder string, ttl time.Duration) (db.CollectorLease, error) {
	return s.leases.AcquireCollector(ctx, nodeID, holder, ttl)
}

// RenewCollector renews the lease through the lease handle.
func (s leaseStore) RenewCollector(ctx context.Context, nodeID string, token uuid.UUID, ttl time.Duration) (time.Time, error) {
	return s.leases.RenewCollector(ctx, nodeID, token, ttl)
}

// ReleaseCollector ends the lease through the lease handle.
func (s leaseStore) ReleaseCollector(ctx context.Context, nodeID string, token uuid.UUID) error {
	return s.leases.ReleaseCollector(ctx, nodeID, token)
}

// runLogs starts the role that moves command output from the nodes into the
// store (the collector and its spool mover), gives up on command rows nobody
// will finish and deletes records past their retention. It runs until ctx ends
// and then returns within the collector's drain (about 10 s). objects is the
// object store, nil when none is configured; the role then keeps small
// segments in Postgres only.
//
// It opens two store handles: the main one and one for the collector leases.
// With a log sink (nil without one) it also ships lifecycle events and, with
// -logs.loki-output, stored command output (logsink.go).
func runLogs(ctx context.Context, cfg *config.Config, logger *slog.Logger, openStore StoreOpener, objects objstore.Store, sink *logSink) error {
	store, err := openStore(ctx, config.RoleLogs)
	if err != nil {
		return err
	}
	// Both run after every goroutine below has returned.
	defer store.Close()
	leases, err := openStore(ctx, roleLogsLeases)
	if err != nil {
		return err
	}
	defer leases.Close()

	gatewayTLS, err := gatewayClientTLS(ctx, &cfg.Node)
	if err != nil {
		return err
	}
	factory := nodegateway.NewClientFactory(cfg.Node.GatewayDial, cfg.Node.GatewayToken, gatewayTLS)
	var (
		outputSink collector.OutputSink // nil: no copy of output
		tracker    *sinkTracker
	)
	if sink != nil && sink.cfg.Output {
		tracker = newSinkTracker(sink.sink, store, sinkOutputWindow, logger)
		outputSink = sinkOutput{sink: sink.sink, tracker: tracker}
	}
	c, err := collector.New(collector.Options{
		Nodes: func(ctx context.Context) ([]string, error) {
			nodes, err := store.Nodes(ctx)
			if err != nil {
				return nil, err
			}
			return collector.NodesWithOutput(nodes, time.Now(), scheduler.DefaultFreshWithin), nil
		},
		Dial: func(nodeID string) (collector.NodeClient, error) {
			client, err := factory.Dial(nodeID)
			if err != nil {
				return nil, err // a nil interface, never a typed nil
			}
			return client, nil
		},
		Store:           leaseStore{Store: store, leases: leases},
		Objects:         objects,
		Logger:          logger,
		HourlyBudget:    cfg.Logs.HourlyBudgetBytes(),
		SpoolInstallCap: cfg.Logs.SpoolMaxBytes(),
		Sink:            outputSink,
		SinkWindow:      sinkOutputWindow,
	})
	if err != nil {
		return err
	}

	giveUp, err := cmdlog.NewGiveUp(cmdlog.GiveUpOptions{
		Store:       store,
		FreshWithin: scheduler.DefaultFreshWithin,
		Dial: func(nodeID string) (cmdlog.GiveUpNode, error) {
			client, err := factory.Dial(nodeID)
			if err != nil {
				return nil, err // a nil interface, never a typed nil
			}
			return client, nil
		},
	})
	if err != nil {
		return err
	}

	upkeep := logsUpkeep{
		store:          store,
		giveUp:         giveUp,
		log:            logger,
		maxTimeout:     sweepMaxTimeout(cfg),
		commandAge:     time.Duration(cfg.Logs.CommandRetentionDays) * 24 * time.Hour,
		processAge:     time.Duration(cfg.Logs.ProcessRetentionHours) * time.Hour,
		agentAge:       time.Duration(cfg.Logs.AgentResultRetentionDays) * 24 * time.Hour,
		usageAge:       time.Duration(cfg.Logs.UsageRetentionDays) * 24 * time.Hour,
		firstAfter:     logsFirstAfter,
		sweepEvery:     logsSweepEvery,
		retentionEvery: logsRetentionEvery,
	}
	upkeep.samples = store // the 7 days of process samples (logs_monitor.go)
	poller, err := newProcessPoller(store, factory, logger)
	if err != nil {
		return err
	}
	upkeepCtx, stopUpkeep := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Go(func() { upkeep.run(upkeepCtx) })
	wg.Go(func() { _ = poller.Run(upkeepCtx) }) // returns nil when upkeepCtx ends
	if sink != nil {
		wg.Go(func() { shipEvents(upkeepCtx, store, sink.sink, logger, sinkEventPoll) })
	}
	if tracker != nil {
		// It outlives the collector's drain: the last pushes get their bound.
		wg.Go(func() { tracker.run(upkeepCtx) })
	}
	// Returns nil when ctx ends, after the drain; an error only for a second
	// call. The stores close after it and the sweeps have returned.
	err = c.Run(ctx)
	stopUpkeep()
	wg.Wait()
	return err
}

// logsUpkeepStore is what the sweeps use of *db.Store.
type logsUpkeepStore interface {
	cmdlog.SweepStore
	TryLockOutputJob(ctx context.Context, job db.OutputJob) (release func(), locked bool, err error)
	DeleteExpiredCommands(ctx context.Context, p db.RetentionParams) (db.RetentionResult, error)
	PruneOutputUsage(ctx context.Context, cutoff time.Time) (int64, error)
	PruneUsagePeriods(ctx context.Context, cutoff time.Time, batch int) (int64, error)
	SweepAgentToolResults(ctx context.Context, p db.AgentSweepParams) (db.AgentSweepResult, error)
	EraseExpiredAgentData(ctx context.Context, batch, maxBatches int) (db.AgentEraseResult, error)
}

var _ logsUpkeepStore = (*db.Store)(nil)

// logsGiveUp is [cmdlog.GiveUp], which ends the output that no node will deliver.
type logsGiveUp interface {
	Round(ctx context.Context, p cmdlog.SweepParams) (cmdlog.GiveUpResult, error)
}

// logsUpkeep is the logs role's periodic work besides the collector: the sweep
// of open command rows, the one of undelivered output and the retention sweep.
// Nothing it logs holds output, command text or the text of a store error.
type logsUpkeep struct {
	store  logsUpkeepStore
	giveUp logsGiveUp
	log    *slog.Logger
	now    func() time.Time // nil: time.Now
	// samples expires the process samples; nil leaves them.
	samples processSampleSweeper

	// maxTimeout is the configured -commands.stream-max-seconds, or the setup
	// scripts' limit when that is larger (sweepMaxTimeout): the sweep must judge
	// by it, not by the default of 7200 s.
	maxTimeout time.Duration
	// commandAge and processAge are the retentions.
	commandAge, processAge time.Duration
	// agentAge is how long a sandbox has no new agent event before its tool
	// results over 1 KB are replaced (-logs.agent-result-retention-days).
	agentAge time.Duration
	// usageAge is how long a closed usage period is kept
	// (-logs.usage-retention-days); 0 keeps them.
	usageAge time.Duration

	firstAfter, sweepEvery, retentionEvery time.Duration
}

func (u logsUpkeep) clock() time.Time {
	if u.now != nil {
		return u.now()
	}
	return time.Now()
}

// run does the sweeps, each on its own, until ctx ends: the one that asks nodes
// must not hold up the others.
func (u logsUpkeep) run(ctx context.Context) {
	var wg sync.WaitGroup
	wg.Go(func() { repeat(ctx, u.firstAfter, u.sweepEvery, u.sweepRecords) })
	wg.Go(func() { repeat(ctx, u.firstAfter, u.sweepEvery, u.sweepOutput) })
	wg.Go(func() { repeat(ctx, u.firstAfter, u.retentionEvery, u.retention) })
	wg.Go(func() { repeat(ctx, u.firstAfter, u.retentionEvery, u.agentRetention) })
	wg.Wait()
}

// repeat calls fn after first and then every interval until ctx ends.
func repeat(ctx context.Context, first, interval time.Duration, fn func(context.Context)) {
	timer := time.NewTimer(first)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		fn(ctx)
		timer.Reset(interval)
	}
}

// sweepRecords moves the open command rows that nobody will finish to lost.
// It needs no lock: it is safe to run from several servers at once.
func (u logsUpkeep) sweepRecords(ctx context.Context) {
	res, err := cmdlog.SweepOnce(ctx, u.store, cmdlog.SweepParams{Now: u.clock(), MaxTimeout: u.maxTimeout})
	if res.Lost > 0 {
		u.log.InfoContext(ctx, "logs: command records given up as lost", "count", res.Lost)
	}
	if err != nil && ctx.Err() == nil {
		u.log.WarnContext(ctx, "logs: record sweep failed", "error", logsErrorKind(err))
	}
}

// sweepOutput ends the output of captured commands that no node will deliver any
// more. Like sweepRecords it needs no lock.
func (u logsUpkeep) sweepOutput(ctx context.Context) {
	res, err := u.giveUp.Round(ctx, cmdlog.SweepParams{Now: u.clock(), MaxTimeout: u.maxTimeout})
	if res.Ended > 0 {
		u.log.InfoContext(ctx, "logs: output given up as lost", "commands", res.Ended)
	}
	if ctx.Err() != nil {
		return
	}
	if res.Nodes > 0 {
		u.log.WarnContext(ctx, "logs: nodes did not say whether they hold output", "nodes", res.Nodes, "commands", res.Unanswered)
	}
	if res.Locked > 0 {
		u.log.WarnContext(ctx, "logs: output sweep left locked commands", "commands", res.Locked)
	}
	if err != nil {
		u.log.WarnContext(ctx, "logs: output sweep failed", "error", logsErrorKind(err))
	}
}

// retention deletes the records past their retention, the old output usage rows
// and the closed usage periods past theirs. One instance at a time: another
// server's sweep that holds the lock makes this one skip.
func (u logsUpkeep) retention(ctx context.Context) {
	release, locked, err := u.store.TryLockOutputJob(ctx, db.OutputRetention)
	if err != nil {
		if ctx.Err() == nil {
			u.log.WarnContext(ctx, "logs: retention lock failed", "error", logsErrorKind(err))
		}
		return
	}
	if !locked {
		return
	}
	defer release()

	now := u.clock()
	u.expireSamples(ctx, now)
	u.expireUsagePeriods(ctx, now)
	res, err := u.store.DeleteExpiredCommands(ctx, db.RetentionParams{
		Now: now, CommandAge: u.commandAge, ProcessAge: u.processAge,
	})
	if res.Commands > 0 {
		u.log.InfoContext(ctx, "logs: command records past their retention deleted",
			"commands", res.Commands, "segments", res.Segments)
	}
	if err != nil && ctx.Err() == nil {
		u.log.WarnContext(ctx, "logs: retention sweep failed", "error", logsErrorKind(err))
		return
	}
	if _, err := u.store.PruneOutputUsage(ctx, now.Add(-db.OutputUsageKeep)); err != nil && ctx.Err() == nil {
		u.log.WarnContext(ctx, "logs: usage prune failed", "error", logsErrorKind(err))
	}
}

// expireUsagePeriods deletes the closed usage periods past their retention. It
// runs under the lock of retention and fails on its own.
func (u logsUpkeep) expireUsagePeriods(ctx context.Context, now time.Time) {
	if u.usageAge <= 0 {
		return
	}
	n, err := u.store.PruneUsagePeriods(ctx, now.Add(-u.usageAge), 0)
	if n > 0 {
		u.log.InfoContext(ctx, "logs: usage periods past their retention deleted", "periods", n)
	}
	if err != nil && ctx.Err() == nil {
		u.log.WarnContext(ctx, "logs: usage period prune failed", "error", logsErrorKind(err))
	}
}

// agentRetention replaces the tool results over 1 KB of the sandboxes that have
// had no new agent event for the retention period, and erases the agent rows of
// the sandboxes whose stored data expired, both in small batches. One instance
// at a time. Nothing it logs holds a prompt or a result: counts only.
func (u logsUpkeep) agentRetention(ctx context.Context) {
	release, locked, err := u.store.TryLockOutputJob(ctx, db.OutputAgentRetention)
	if err != nil {
		if ctx.Err() == nil {
			u.log.WarnContext(ctx, "logs: agent retention lock failed", "error", logsErrorKind(err))
		}
		return
	}
	if !locked {
		return
	}
	defer release()

	swept, err := u.store.SweepAgentToolResults(ctx, db.AgentSweepParams{Now: u.clock(), Age: u.agentAge})
	if swept.Events > 0 || swept.More {
		u.log.InfoContext(ctx, "logs: agent tool results past their retention replaced",
			"events", swept.Events, "sandboxes", swept.Sandboxes, "more", swept.More)
	}
	if err != nil && ctx.Err() == nil {
		u.log.WarnContext(ctx, "logs: agent tool result sweep failed", "error", logsErrorKind(err))
	}
	erased, err := u.store.EraseExpiredAgentData(ctx, 0, 0)
	if erased.Rows > 0 || erased.More {
		u.log.InfoContext(ctx, "logs: agent data of sandboxes with expired data erased",
			"rows", erased.Rows, "sandboxes", erased.Sandboxes, "more", erased.More)
	}
	if err != nil && ctx.Err() == nil {
		u.log.WarnContext(ctx, "logs: agent data erasure failed", "error", logsErrorKind(err))
	}
}

// logsErrorKind names a store error for a log line without its text, which
// may echo SQL or a connection string.
func logsErrorKind(err error) string {
	if db.IsLockTimeout(err) {
		return "lock_timeout"
	}
	return safeErrorName(err)
}
