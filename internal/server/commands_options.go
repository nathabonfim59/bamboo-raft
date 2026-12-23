package server

import (
	"log/slog"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
)

// commandsOptions are the options of the command handlers of one api process:
// the dependencies it was given and the limits its configuration sets. The
// memory budget of synchronous answers is made here, once, from
// -commands.sync-memory-mib, and shared by every handler built from the result.
func commandsOptions(cfg *config.Config, store *db.Store, clients api.NodeClientFactory, logger *slog.Logger) api.CommandsOptions {
	return api.CommandsOptions{
		Lookup:           callEnvTargets{store: store},
		Clients:          clients,
		Store:            store,
		Records:          store,
		Logger:           logger,
		StreamMaxSeconds: cfg.Commands.StreamMaxSeconds,
		SyncMemory:       api.NewCommandMemoryBudget(int64(cfg.Commands.SyncMemoryMiB)<<20, logger),
	}
}
