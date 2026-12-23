package db

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
)

// NodesChannel is the NOTIFY channel on which [Store.UpsertNodeInfo] announces
// the id of a node that is back: it is new, or was marked gone or not observed
// for longer than [NodeBackAfter].
const NodesChannel = "bbraft_nodes"

// NodeBackAfter is how long a node must have gone without an observation for
// the next one to be announced. It is above the interval between two inventory
// rounds, so that a connected node is not announced again and again, and below
// the time after which readers stop using a node, so that no return is missed.
const NodeBackAfter = time.Minute

// The waits between attempts to listen again.
const (
	minNodesListenRetry = time.Second
	maxNodesListenRetry = 30 * time.Second
)

// ListenNodes calls changed with a node's id when the node is back (see
// [NodesChannel]), until ctx ends. Any role may use it. It holds one dedicated
// connection, so that no pool slot is blocked, and connects again by itself.
//
// Notifications sent while nobody listens are lost. Therefore it calls changed
// with an empty id, meaning any node, each time it has started to listen: the
// caller then looks at the nodes itself. Nothing announces a node that goes
// away. changed must not block.
func (s *Store) ListenNodes(ctx context.Context, log *slog.Logger, changed func(nodeID string)) {
	retry := minNodesListenRetry
	for {
		s.listenNodes(ctx, func(nodeID string) {
			retry = minNodesListenRetry
			changed(nodeID)
		})
		if ctx.Err() != nil {
			return
		}
		// Without the error: it can carry connection details.
		log.WarnContext(ctx, "db: not listening for node changes; retrying", "retry_in", retry)
		select {
		case <-ctx.Done():
			return
		case <-time.After(retry):
		}
		retry = min(2*retry, maxNodesListenRetry)
	}
}

// listenNodes is ListenNodes for the life of one connection.
func (s *Store) listenNodes(ctx context.Context, changed func(nodeID string)) {
	conn, err := pgx.ConnectConfig(ctx, s.pool.Config().ConnConfig)
	if err != nil {
		return
	}
	defer closeConn(conn)
	if _, err := conn.Exec(ctx, "LISTEN "+NodesChannel); err != nil {
		return
	}
	changed("")
	for {
		notification, err := conn.WaitForNotification(ctx)
		if err != nil {
			return
		}
		changed(notification.Payload)
	}
}
