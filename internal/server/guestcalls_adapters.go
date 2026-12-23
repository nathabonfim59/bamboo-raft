package server

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/scheduler"
	"github.com/nathabonfim59/bamboo-raft/internal/server/guestcalls"
	"github.com/nathabonfim59/bamboo-raft/internal/server/nodegateway"
)

// newGuestCallPump builds the api role's guest-call pump: streams to every
// node placement would consider fresh, through the gateway, with calls
// served on handler (the protected routes without the bearer stack).
func newGuestCallPump(store *db.Store, factory *nodegateway.ClientFactory, handler http.Handler, logger *slog.Logger) (*guestcalls.Pump, error) {
	return guestcalls.New(guestcalls.Options{
		Nodes: func(ctx context.Context) ([]string, error) {
			nodes, err := store.Nodes(ctx)
			if err != nil {
				return nil, err
			}
			return freshNodeIDs(nodes, time.Now(), scheduler.DefaultFreshWithin), nil
		},
		// Link changes are seen by the nodehub role only; its inventory write
		// announces them through the database.
		Changes: func(ctx context.Context, changed func(nodeID string)) {
			store.ListenNodes(ctx, logger, changed)
		},
		Dial: func(nodeID string) (guestcalls.GuestCallsClient, error) {
			client, err := factory.Dial(nodeID)
			if err != nil {
				return nil, err // never a typed nil in the interface
			}
			return client, nil
		},
		Owner: func(ctx context.Context, sandboxID string) (string, string, error) {
			owner, nodeID, err := store.GuestCallTarget(ctx, sandboxID)
			if err != nil {
				return "", "", err
			}
			return owner.String(), nodeID, nil
		},
		Handler: handler,
		Logger:  logger,
	})
}

// freshNodeIDs returns the ids of the nodes seen within freshWithin of now,
// the freshness rule placement applies (scheduler.DefaultFreshWithin).
func freshNodeIDs(nodes []db.Node, now time.Time, freshWithin time.Duration) []string {
	cutoff := now.Add(-freshWithin)
	var ids []string
	for _, n := range nodes {
		if !n.LastSeenAt.Before(cutoff) {
			ids = append(ids, n.ID)
		}
	}
	return ids
}
