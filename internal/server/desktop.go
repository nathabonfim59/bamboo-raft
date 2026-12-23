package server

import (
	"log/slog"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
)

// newAPIDesktop builds the api role's desktop endpoint from the edge
// settings and the same token key hosted ports use.
func newAPIDesktop(cfg *config.Config, store api.DesktopStore, clients api.NodeClientFactory, logger *slog.Logger) (*api.Desktop, error) {
	key, err := DerivePortTokenKey(cfg.Secrets.MasterKey)
	if err != nil {
		return nil, err
	}
	return api.NewDesktop(api.DesktopOptions{
		Store:    store,
		Clients:  clients,
		Domain:   cfg.Edge.Domain,
		URLPort:  cfg.Edge.URLPort,
		TokenKey: key[:],
		Logger:   logger,
	})
}
