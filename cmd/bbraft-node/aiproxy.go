package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"strconv"
	"sync"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/node/aiforward"
)

const (
	// defaultAIProxyPort is the gateway port guests reach the relay on.
	defaultAIProxyPort = 8480

	minAIProxyIdle, maxAIProxyIdle = 10 * time.Second, time.Hour
	minAIProxyDial, maxAIProxyDial = time.Second, time.Minute
	maxAIProxyConns                = 65535
)

// aiproxyFlags are the -node.aiproxy-* options. The forward is off unless
// forward is set.
type aiproxyFlags struct {
	forward      string
	port         uint
	serverName   string
	caFile       string
	maxConns     uint
	maxPerSource uint
	idleTimeout  time.Duration
	dialTimeout  time.Duration
	tls          *tls.Config // built by checkAIProxy; nil without a CA file
}

// registerAIProxyFlags declares the flags on fs.
func registerAIProxyFlags(fs *flag.FlagSet, a *aiproxyFlags) {
	fs.StringVar(&a.forward, "node.aiproxy-forward", "",
		"host:port of the AI proxy; the node then listens on its bridge gateway at node.aiproxy-port and relays guests there over TLS; empty (default) turns it off; tap mode only (env BBRAFT_NODE_AIPROXY_FORWARD)")
	fs.UintVar(&a.port, "node.aiproxy-port", defaultAIProxyPort,
		"TCP port on the bridge gateway address guests reach the relay on, 1024..65535 (env BBRAFT_NODE_AIPROXY_PORT)")
	fs.StringVar(&a.serverName, "node.aiproxy-server-name", "",
		"certificate name verified against the AI proxy and sent as SNI; empty uses the host part of node.aiproxy-forward, so set it when that is an IP (env BBRAFT_NODE_AIPROXY_SERVER_NAME)")
	fs.StringVar(&a.caFile, "node.aiproxy-ca-file", "",
		"PEM CA bundle that signed the AI proxy certificate, for a private CA; empty uses the system roots; verification is never off (env BBRAFT_NODE_AIPROXY_CA_FILE)")
	fs.UintVar(&a.maxConns, "node.aiproxy-max-conns", aiforward.DefaultMaxConns,
		"concurrent relayed connections per node; one over it is closed at once (env BBRAFT_NODE_AIPROXY_MAX_CONNS)")
	fs.UintVar(&a.maxPerSource, "node.aiproxy-max-conns-per-source", aiforward.DefaultMaxPerSource,
		"concurrent relayed connections per guest address, at most node.aiproxy-max-conns (env BBRAFT_NODE_AIPROXY_MAX_CONNS_PER_SOURCE)")
	fs.DurationVar(&a.idleTimeout, "node.aiproxy-idle-timeout", aiforward.DefaultIdleTimeout,
		fmt.Sprintf("a relayed connection with no byte in either direction this long is closed, %s..%s (env BBRAFT_NODE_AIPROXY_IDLE_TIMEOUT)", minAIProxyIdle, maxAIProxyIdle))
	fs.DurationVar(&a.dialTimeout, "node.aiproxy-dial-timeout", aiforward.DefaultDialTimeout,
		fmt.Sprintf("bound on connecting and the TLS handshake to the AI proxy, %s..%s (env BBRAFT_NODE_AIPROXY_DIAL_TIMEOUT)", minAIProxyDial, maxAIProxyDial))
}

// aiproxyDependents are the flags that mean nothing without the forward.
var aiproxyDependents = [...]string{
	"node.aiproxy-port",
	"node.aiproxy-server-name",
	"node.aiproxy-ca-file",
	"node.aiproxy-max-conns",
	"node.aiproxy-max-conns-per-source",
	"node.aiproxy-idle-timeout",
	"node.aiproxy-dial-timeout",
}

// checkAIProxy syntax-checks the flags and builds the TLS configuration. Which
// network mode may carry the forward is networking()'s job.
func checkAIProxy(o *options) error {
	a := &o.aiproxy
	if a.forward == "" {
		for _, name := range aiproxyDependents {
			if o.supplied[name] {
				return fmt.Errorf("-%s needs -node.aiproxy-forward", name)
			}
		}
		return nil
	}
	host, port, err := net.SplitHostPort(a.forward)
	if err != nil || host == "" {
		return fmt.Errorf("-node.aiproxy-forward %q is not host:port", a.forward)
	}
	if n, err := strconv.ParseUint(port, 10, 16); err != nil || n == 0 {
		return fmt.Errorf("-node.aiproxy-forward %q: %q is not a port in 1..65535", a.forward, port)
	}
	if _, err := netip.ParseAddr(host); err == nil && a.serverName == "" {
		return fmt.Errorf("-node.aiproxy-forward %q is an IP address: set -node.aiproxy-server-name to the name on its certificate", a.forward)
	}
	if a.port < minForwardPort || a.port > 65535 {
		return fmt.Errorf("-node.aiproxy-port %d is outside %d..65535", a.port, minForwardPort)
	}
	if a.maxConns < 1 || a.maxConns > maxAIProxyConns {
		return fmt.Errorf("-node.aiproxy-max-conns %d is outside 1..%d", a.maxConns, maxAIProxyConns)
	}
	if a.maxPerSource < 1 || a.maxPerSource > a.maxConns {
		return fmt.Errorf("-node.aiproxy-max-conns-per-source %d is outside 1..node.aiproxy-max-conns (%d)", a.maxPerSource, a.maxConns)
	}
	if a.idleTimeout < minAIProxyIdle || a.idleTimeout > maxAIProxyIdle {
		return fmt.Errorf("-node.aiproxy-idle-timeout %s is outside %s..%s", a.idleTimeout, minAIProxyIdle, maxAIProxyIdle)
	}
	if a.dialTimeout < minAIProxyDial || a.dialTimeout > maxAIProxyDial {
		return fmt.Errorf("-node.aiproxy-dial-timeout %s is outside %s..%s", a.dialTimeout, minAIProxyDial, maxAIProxyDial)
	}
	if a.caFile != "" {
		b, err := readCAFile(a.caFile)
		if err != nil {
			return err
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(b) {
			return fmt.Errorf("node.aiproxy-ca-file %s holds no PEM CERTIFICATE block", a.caFile)
		}
		a.tls = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	}
	return nil
}

// minForwardPort is the lowest forward port; nodenet enforces the same floor.
const minForwardPort = 1024

// startAIProxy listens on addr (the bridge gateway and the forward port) and
// relays guests to the proxy until the returned stop runs. It does nothing
// when the forward is off.
func startAIProxy(ctx context.Context, a *aiproxyFlags, gateway netip.Addr, log *slog.Logger) (stop func(), err error) {
	if a.forward == "" {
		return func() {}, nil
	}
	relay, err := aiforward.New(aiforward.Config{
		Listen:       net.JoinHostPort(gateway.String(), strconv.FormatUint(uint64(a.port), 10)),
		Upstream:     a.forward,
		ServerName:   a.serverName,
		TLS:          a.tls,
		MaxConns:     int(a.maxConns),
		MaxPerSource: int(a.maxPerSource),
		IdleTimeout:  a.idleTimeout,
		DialTimeout:  a.dialTimeout,
		Log:          log,
	})
	if err != nil {
		return nil, fmt.Errorf("ai proxy forward: %w", err)
	}
	ln, err := relay.Listen(ctx)
	if err != nil {
		return nil, fmt.Errorf("ai proxy forward: %w", err)
	}
	rctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Go(func() {
		if err := relay.Serve(rctx, ln); err != nil {
			log.Error("ai proxy forward stopped", "err", err)
		}
	})
	log.Info("ai proxy forward listening",
		"listen", ln.Addr().String(), "upstream", a.forward,
		"max_conns", a.maxConns, "max_conns_per_source", a.maxPerSource,
		"idle_timeout", a.idleTimeout, "dial_timeout", a.dialTimeout)
	return func() {
		cancel()
		wg.Wait()
		s := relay.Stats()
		log.Info("ai proxy forward closed", "accepted", s.Accepted, "refused", s.Refused, "dial_failed", s.DialFailed)
	}, nil
}

var errAIProxyUserMode = errors.New("-node.aiproxy-forward cannot be combined with -node.network-mode=user: the relay listens on the bridge gateway, which the dev/test user fallback does not have")
