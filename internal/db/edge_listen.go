package db

import (
	"context"

	"github.com/jackc/pgx/v5"
)

// ListenEdgeRoutes holds one dedicated connection LISTENing on
// [EdgeRoutesChannel], so that no pool slot is blocked. It calls listening
// once the subscription is in effect, then changed with each notification's
// payload: a subdomain, or empty. It blocks until ctx ends or the connection
// fails and always returns a non-nil error. Notifications sent while nobody
// listens are lost, so a caller that resubscribes must discard what it cached.
func (s *Store) ListenEdgeRoutes(ctx context.Context, listening func(), changed func(subdomain string)) error {
	conn, err := pgx.ConnectConfig(ctx, s.pool.Config().ConnConfig)
	if err != nil {
		return fmtError("listen edge routes connect", err)
	}
	defer closeConn(conn)
	if _, err := conn.Exec(ctx, "LISTEN "+EdgeRoutesChannel); err != nil {
		return fmtError("listen edge routes", err)
	}
	listening()
	for {
		notification, err := conn.WaitForNotification(ctx)
		if err != nil {
			return fmtError("edge route notification", err)
		}
		changed(notification.Payload)
	}
}
