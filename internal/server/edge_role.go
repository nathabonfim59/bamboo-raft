package server

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/edge"
	"github.com/nathabonfim59/bamboo-raft/internal/edge/portconn"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
	"github.com/nathabonfim59/bamboo-raft/internal/server/nodegateway"
)

// errEdgeNoCertificate stops an edge that is meant to serve TLS and has
// nothing to serve it with: it never falls back to plain HTTP.
var errEdgeNoCertificate = errors.New("server: edge: no TLS certificate source")

// runEdge starts the role that serves the public names of hosted ports. It has
// its own store handle and reaches nodes only through its own internal gateway
// client factory.
func runEdge(ctx context.Context, cfg *config.Config, logger *slog.Logger, options Options, openStore StoreOpener, shutdownTimeout time.Duration) error {
	if cfg.Edge.TLSMode != config.EdgeTLSOff && !edgeOwnsCertificate(cfg.Edge.TLSMode) && options.EdgeCertificate == nil {
		logger.Error("server: edge has no TLS certificate source; set -edge.tls-mode to acme or static, or to off to serve plain HTTP on a loopback -edge.listen")
		return errEdgeNoCertificate
	}
	store, err := openStore(ctx, config.RoleEdge)
	if err != nil {
		return err
	}
	defer store.Close()

	stopCertificates, err := startEdgeCertificates(ctx, cfg, logger, store, &options)
	if err != nil {
		return err
	}
	defer stopCertificates()

	gatewayTLS, err := gatewayClientTLS(ctx, &cfg.Node)
	if err != nil {
		return err
	}
	factory := nodegateway.NewClientFactory(cfg.Node.GatewayDial, cfg.Node.GatewayToken, gatewayTLS)
	dialer := options.EdgeDialer
	if dialer == nil {
		ports, err := newEdgePortDialer(factory, logger)
		if err != nil {
			return err
		}
		// Runs once serveEdge has returned, so after the HTTP server and every
		// connection it was proxying.
		defer func() {
			if err := ports.Close(); err != nil {
				logger.Warn("server: edge: closing node connections failed", "error", safeErrorName(err))
			}
		}()
		dialer = ports
	}
	return serveEdge(ctx, cfg, logger, options, edge.Options{
		Routes:  store,
		Changes: store,
		Dialer:  dialer,
	}, shutdownTimeout)
}

// serveEdge serves the edge on its listener until ctx ends. deps carries the
// role's store and dialer; the settings come from cfg.
func serveEdge(ctx context.Context, cfg *config.Config, logger *slog.Logger, options Options, deps edge.Options, shutdownTimeout time.Duration) error {
	deps.Domain = cfg.Edge.Domain
	deps.URLPort = cfg.Edge.URLPort
	deps.APIHost = cfg.Edge.APIHost
	deps.APIUpstream = cfg.Edge.APIUpstream
	deps.Logger = logger
	if cfg.Edge.TLSMode != config.EdgeTLSOff {
		if options.EdgeCertificate == nil {
			return errEdgeNoCertificate
		}
		deps.GetCertificate = options.EdgeCertificate
	}
	front, err := edge.New(deps)
	if err != nil {
		return fmt.Errorf("server: edge: %w", err)
	}
	listener, err := roleListener(ctx, options.Listeners.Edge, cfg.Edge.Listen)
	if err != nil {
		return err
	}
	tlsConfig := front.TLSConfig()
	if tlsConfig != nil {
		listener = tls.NewListener(listener, tlsConfig)
	}

	// The cache listener lives as long as the HTTP server.
	cacheCtx, stopCache := context.WithCancel(ctx)
	var cache sync.WaitGroup
	cache.Go(func() { _ = front.Run(cacheCtx) }) // Run only returns nil
	defer cache.Wait()
	defer stopCache()

	tracker := newRequestTracker()
	requestCtx, cancelRequests := context.WithCancel(ctx)
	defer cancelRequests()
	return serveHTTP(ctx, logger, &http.Server{
		Handler: tracker.wrap(front.Handler()),
		// A clone: serving adjusts it, and the listener holds the original.
		// It is what turns HTTP/2 on for an already wrapped listener.
		TLSConfig:         tlsConfig.Clone(),
		ReadHeaderTimeout: httpReadHeaderTimeout,
		IdleTimeout:       httpIdleTimeout,
		MaxHeaderBytes:    httpMaxHeaderBytes,
		BaseContext:       func(net.Listener) context.Context { return requestCtx },
		ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
	}, listener, tracker, cancelRequests, shutdownTimeout)
}

// newEdgePortDialer returns the edge's way into sandboxes: port connections
// over the internal node gateway. The caller closes it.
func newEdgePortDialer(factory *nodegateway.ClientFactory, logger *slog.Logger) (*portconn.Dialer, error) {
	ports, err := portconn.New(portconn.Options{
		Clients: func(nodeID string) (portconn.OpenPortClient, error) {
			client, err := factory.Dial(nodeID)
			if err != nil {
				// Not the client: a typed nil would pass for one.
				return nil, err
			}
			return client, nil
		},
		Logger: logger,
	})
	if err != nil {
		return nil, fmt.Errorf("server: edge: %w", err)
	}
	return ports, nil
}
