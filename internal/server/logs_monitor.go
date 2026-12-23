package server

// The logs role's process monitoring: the poller of the nodes' process samples
// (internal/procsample) and the expiry of the samples after 7 days. The role
// already has one owner per node for its output; the poller needs none, because
// a claim in the database lets one server poll a node per round.

import (
	"context"
	"log/slog"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/procsample"
	"github.com/nathabonfim59/bamboo-raft/internal/scheduler"
	"github.com/nathabonfim59/bamboo-raft/internal/server/nodegateway"
)

// processSampleSweeper is what the retention sweep uses of *db.Store for the
// process samples.
type processSampleSweeper interface {
	DeleteExpiredProcessSamples(ctx context.Context, cutoff time.Time, batch int) (int64, error)
}

var _ processSampleSweeper = (*db.Store)(nil)

// processNodes lists the nodes that can answer SandboxStats and are connected.
func processNodes(nodes []db.Node, now time.Time) []string {
	cutoff := now.Add(-scheduler.DefaultFreshWithin)
	var out []string
	for _, n := range nodes {
		if n.Has(db.FeatureProcesses) && !n.LastSeenAt.Before(cutoff) {
			out = append(out, n.ID)
		}
	}
	return out
}

// newProcessPoller builds the poller of the logs role on its main store.
func newProcessPoller(store *db.Store, factory *nodegateway.ClientFactory, logger *slog.Logger) (*procsample.Poller, error) {
	return procsample.New(procsample.Options{
		Nodes: func(ctx context.Context) ([]string, error) {
			nodes, err := store.Nodes(ctx)
			if err != nil {
				return nil, err
			}
			return processNodes(nodes, time.Now()), nil
		},
		Dial: func(nodeID string) (procsample.Client, error) {
			client, err := factory.Dial(nodeID)
			if err != nil {
				return nil, err // a nil interface, never a typed nil
			}
			return client, nil
		},
		Store:  store,
		Logger: logger,
	})
}

// expireSamples deletes the process samples older than 7 days. It runs under
// the output-retention lock, so one server at a time does.
func (u logsUpkeep) expireSamples(ctx context.Context, now time.Time) {
	if u.samples == nil {
		return
	}
	n, err := u.samples.DeleteExpiredProcessSamples(ctx, now.Add(-db.ProcessSampleKeep), db.DefaultProcessSampleBatch)
	if n > 0 {
		u.log.InfoContext(ctx, "logs: process samples past their retention deleted", "samples", n)
	}
	if err != nil && ctx.Err() == nil {
		u.log.WarnContext(ctx, "logs: process sample expiry failed", "error", logsErrorKind(err))
	}
}
