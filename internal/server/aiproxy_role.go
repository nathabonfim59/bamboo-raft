package server

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/aiproxy"
	"github.com/nathabonfim59/bamboo-raft/internal/aiusage"
	"github.com/nathabonfim59/bamboo-raft/internal/outbound"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
)

// runAIProxy starts the AI credentials proxy role on its own listener. It has
// its own store handle (the placeholder lookup, the opened keys and the usage
// table) and reaches nothing else of the server. Usage is added up in memory
// and written every few seconds; the last write happens after the listener
// has stopped, so a request that ends during shutdown is still counted.
func runAIProxy(ctx context.Context, cfg *config.Config, logger *slog.Logger, options Options, openStore StoreOpener, shutdownTimeout time.Duration) error {
	store, err := openStore(ctx, config.RoleAIProxy)
	if err != nil {
		return err
	}
	defer store.Close()

	usage, err := aiusage.New(aiusage.Options{Store: store, Logger: logger})
	if err != nil {
		return fmt.Errorf("server: aiproxy: %w", err)
	}
	// The buffer outlives the listener: it stops only after serveHTTP has
	// returned, and its last write runs before the store closes.
	usageCtx, stopUsage := context.WithCancel(context.WithoutCancel(ctx))
	usageDone := make(chan error, 1)
	go func() { usageDone <- usage.Run(usageCtx) }()
	defer func() {
		stopUsage()
		if err := <-usageDone; err != nil {
			logger.Error("server: aiproxy: last usage write failed", "error", err)
		}
	}()

	proxyOptions := aiproxy.Options{
		Store:   store,
		Sink:    aiUsageSink{buffer: usage},
		Logger:  logger,
		Origins: cfg.AIProxy.TestOrigins,

		AllowPrivateCustomAPIs: cfg.AIProxy.AllowPrivateCustomAPIs,
	}
	if cfg.AIProxy.AllowPrivateCustomAPIs {
		// Only the transport, as the proxy's own default: a stream outlives any
		// client timeout. The dial still refuses loopback, link-local, metadata,
		// unspecified and multicast addresses.
		proxyOptions.CustomTransport = outbound.NewClient(outbound.Options{
			Rules:   outbound.Rules{AllowPrivateNetworks: true},
			Timeout: 30 * time.Second,
		}).Transport
		logger.Info("server: aiproxy: custom APIs may reach private networks (-" + config.AIProxyAllowPrivateCustomAPIsFlag + ")")
	}
	if len(cfg.AIProxy.TestOrigins) > 0 {
		logger.Warn("server: aiproxy: -"+config.AIProxyTestOriginsFlag+" is set (tests only): provider routes go to test origins",
			"origins", aiProxyTestOriginList(cfg.AIProxy.TestOrigins))
	}
	proxy, err := aiproxy.New(proxyOptions)
	if err != nil {
		return fmt.Errorf("server: aiproxy: %w", err)
	}
	listener, err := roleListener(ctx, options.Listeners.AIProxy, cfg.AIProxy.Listen)
	if err != nil {
		return err
	}
	if cfg.AIProxy.TLSCertFile != "" {
		if listener, err = tlsListener(listener, cfg.AIProxy.TLSCertFile, cfg.AIProxy.TLSKeyFile); err != nil {
			return err
		}
	}

	tracker := newRequestTracker()
	requestCtx, cancelRequests := context.WithCancel(ctx)
	defer cancelRequests()
	// No ReadTimeout or WriteTimeout: a streamed answer lasts as long as the
	// provider streams. The proxy bounds each stream by its idle timeout.
	return serveHTTP(ctx, logger, &http.Server{
		Handler:           tracker.wrap(aiProxyHandler(proxy, cfg.AIProxy.TestOrigins)),
		ReadHeaderTimeout: httpReadHeaderTimeout,
		IdleTimeout:       httpIdleTimeout,
		MaxHeaderBytes:    httpMaxHeaderBytes,
		BaseContext:       func(net.Listener) context.Context { return requestCtx },
		ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
	}, listener, tracker, cancelRequests, shutdownTimeout)
}

// aiUsageSink hands the proxy's per-request usage to the usage buffer.
type aiUsageSink struct{ buffer *aiusage.Buffer }

// Record implements [aiproxy.Sink]. Who pays is whose keys were used: in an
// organization's sandbox that can be the person who made it.
func (s aiUsageSink) Record(u aiproxy.Usage) {
	s.buffer.Record(aiusage.Usage{
		SandboxID:        u.SandboxID,
		Owner:            u.Owner,
		WalletOwner:      u.ProfileOwner,
		Profile:          u.Profile,
		Credential:       u.Credential,
		Model:            u.Model,
		Errored:          u.Error,
		InputTokens:      u.Input,
		OutputTokens:     u.Output,
		CacheReadTokens:  u.CacheRead,
		CacheWriteTokens: u.CacheWrite,
	})
}

// aiProxyTestOriginList lists the test origins as sorted prefix=host:port
// entries: the URLs have no path or user information, so nothing else shows.
func aiProxyTestOriginList(origins map[string]string) []string {
	out := make([]string, 0, len(origins))
	for _, prefix := range slices.Sorted(maps.Keys(origins)) {
		host := origins[prefix]
		if u, err := url.Parse(origins[prefix]); err == nil {
			host = u.Host
		}
		out = append(out, prefix+"="+host)
	}
	return out
}

// aiProxyHandler answers GET /healthz and passes every other request to the
// proxy. No provider route prefix is "healthz", so the two never collide. The
// answer is "ok", plus one warning line for as long as test origins are set. It
// is not a ServeMux: the proxy reads the escaped path as it came, which a mux
// would clean and redirect.
func aiProxyHandler(proxy http.Handler, testOrigins map[string]string) http.Handler {
	var warning string
	if len(testOrigins) > 0 {
		prefixes := slices.Sorted(maps.Keys(testOrigins))
		warning = "warning: -" + config.AIProxyTestOriginsFlag + " is set (tests only): " + strings.Join(prefixes, ",") + "\n"
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if (r.Method == http.MethodGet || r.Method == http.MethodHead) && r.URL.Path == HealthPath {
			if warning == "" {
				health(w, r)
				return
			}
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			w.Header().Set("Cache-Control", "no-store")
			w.WriteHeader(http.StatusOK)
			if r.Method == http.MethodGet {
				_, _ = w.Write([]byte("ok\n" + warning))
			}
			return
		}
		proxy.ServeHTTP(w, r)
	})
}
