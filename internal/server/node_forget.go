package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/scheduler"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
)

// nodeForgetStore is what `node forget` needs of the database.
type nodeForgetStore interface {
	ForgetNode(ctx context.Context, nodeID string, freshWithin, lostAfter time.Duration) (time.Time, error)
}

// ForgetNode runs `bbraft-server node forget`: the operator declares a node
// destroyed with its disks. Every deletion's node step that waits for it ends
// with evidence of kind forgotten, and the node's link is refused from then
// on. It is refused while the node is connected or was up within the
// node-loss grace. The log line holds the node id and the time only.
func ForgetNode(ctx context.Context, cfg *config.Forget, logger *slog.Logger) error {
	store, err := db.Open(ctx, cfg.DatabaseURL, db.Secrets{})
	if err != nil {
		return err
	}
	defer store.Close()
	return forgetNode(ctx, store, cfg, logger)
}

func forgetNode(ctx context.Context, store nodeForgetStore, cfg *config.Forget, logger *slog.Logger) error {
	at, err := store.ForgetNode(ctx, cfg.NodeID, scheduler.DefaultFreshWithin,
		time.Duration(cfg.NodeLostSeconds)*time.Second)
	switch {
	case errors.Is(err, db.ErrNotFound):
		return fmt.Errorf("node forget: no node %q", cfg.NodeID)
	case errors.Is(err, db.ErrNodeLinked):
		return fmt.Errorf("node forget: node %q is connected or was up within the node-loss grace; stop it and wait", cfg.NodeID)
	case err != nil:
		return fmt.Errorf("node forget: %w", err)
	}
	logger.Info("node forgotten", "node", cfg.NodeID, "at", at.UTC())
	return nil
}
