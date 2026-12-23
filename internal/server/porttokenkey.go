package server

import (
	"crypto/hkdf"
	"crypto/sha256"
	"fmt"
	"log/slog"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
)

// newAPIHosting builds the api role's port hosting from the edge settings.
func newAPIHosting(cfg *config.Config, store api.HostedPortStore, logger *slog.Logger) (*api.Hosting, error) {
	key, err := DerivePortTokenKey(cfg.Secrets.MasterKey)
	if err != nil {
		return nil, err
	}
	return api.NewHosting(api.HostingOptions{
		Store:    store,
		Domain:   cfg.Edge.Domain,
		URLPort:  cfg.Edge.URLPort,
		TokenKey: key[:],
		Logger:   logger,
	})
}

// portTokenKeyInfo is the fixed HKDF context. Every access URL handed out
// depends on it: changing it changes every port token.
const portTokenKeyInfo = "bbraft/port-token/v1"

// DerivePortTokenKey derives the key of hosted-port and desktop access tokens
// from the installation master key with HKDF-SHA256 under its own context. It
// is deterministic across API instances, so every one of them hands out the
// same token for a port. The result is key material: never log it or send it
// to a guest or node.
func DerivePortTokenKey(master [32]byte) ([32]byte, error) {
	var key [32]byte
	raw, err := hkdf.Key(sha256.New, master[:], nil, portTokenKeyInfo, len(key))
	if err != nil {
		return key, fmt.Errorf("server: derive port token key: %w", err)
	}
	copy(key[:], raw)
	return key, nil
}
