// Package edge serves the public HTTPS names of hosted ports.
//
// A request for <subdomain>-<port>.<domain>, <subdomain>-desktop.<domain> or
// <subdomain>-browser.<domain> is matched to a sandbox by its current subdomain, passes the access gate
// unless the route is public, and is reverse proxied (WebSocket upgrades
// included) over a connection from a [PortDialer]. A request for the API's own
// host name is passed to the api role instead.
//
// The gate takes the route's access token from the _token query parameter or
// from a cookie. A browser navigation with the parameter (a GET or HEAD with
// Sec-Fetch-Mode: navigate or, without that header, an Accept naming text/html)
// is redirected to the same address without it, with the token in the cookie.
// Any other request with the parameter is proxied directly.
//
// The desktop and browser hosts are gated differently, see view.go: their URL
// carries an open ticket in the fragment, a page of the edge presents it, and
// a ?_token query is refused there.
//
// Access tokens and the cookie that carries them are credentials: the edge
// never logs them and never forwards them into a sandbox.
//
// Sandboxes share one domain, so browsers treat them as the same site and send
// a port's cookie even when another sandbox's page makes the request. An
// upgrade or write (not GET, HEAD or OPTIONS) admitted by cookie or by token is
// therefore refused when its Origin, "null" included, is not one of that
// sandbox's names.
package edge

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/edge/portconn"
)

// DesktopPort is the port of a sandbox's desktop web server, on the sandbox's
// loopback.
//
// P5: the node reports the real port through EnsureDesktop; dial that one once
// the desktop API provides it.
const DesktopPort uint32 = 6080

// BrowserPort is the port of a sandbox's browser-only view web server, on the
// sandbox's loopback.
const BrowserPort uint32 = 6081

// DefaultCacheTTL is how long a looked-up route is trusted without a change
// notification.
const DefaultCacheTTL = 2 * time.Second

// The failures a [PortDialer] reports, possibly wrapped. Any other error is
// treated like [ErrUpstreamRefused]. They are the port transport's own values
// (package portconn).
var (
	// ErrSandboxNotRunning means the sandbox cannot take connections (503).
	ErrSandboxNotRunning = portconn.ErrSandboxNotRunning
	// ErrUpstreamRefused means nothing accepted the connection (502).
	ErrUpstreamRefused = portconn.ErrUpstreamRefused
	// ErrUpstreamTimeout means connecting did not finish in time (504).
	ErrUpstreamTimeout = portconn.ErrUpstreamTimeout
	// ErrTooManyStreams means the sandbox has its maximum of open
	// connections (503).
	ErrTooManyStreams = portconn.ErrTooManyStreams
)

// PortDialer opens one TCP connection to a port of a running sandbox.
type PortDialer interface {
	// DialPort connects to port of sandboxID on nodeID. localhost selects the
	// sandbox's loopback instead of its network address. ctx bounds only the
	// opening: the returned connection must stay usable after ctx ends, like
	// one from [net.Dialer.DialContext].
	DialPort(ctx context.Context, nodeID, sandboxID string, port uint32, localhost bool) (net.Conn, error)
}

// RouteStore resolves hosted names. *db.Store satisfies it. Every method
// answers [db.ErrNotFound] for a route or ticket that does not exist.
type RouteStore interface {
	EdgeRoute(ctx context.Context, subdomain string, port int) (db.EdgeRoute, error)
	EdgeDesktopRoute(ctx context.Context, subdomain string) (db.EdgeRoute, error)
	EdgeBrowserRoute(ctx context.Context, subdomain string) (db.EdgeRoute, error)
	// EdgeOpenTicket looks up an open ticket of the view on subdomain by the
	// SHA-256 of the ticket. It is never cached: a ticket must stop working
	// the moment its epoch moves or its person loses the use of the sandbox.
	EdgeOpenTicket(ctx context.Context, subdomain string, ticketSHA256 []byte) (db.OpenTicket, error)
	// EdgeViewAccess reports whether person may still use the view kind of the
	// sandbox at epoch: the re-check of an open view request.
	EdgeViewAccess(ctx context.Context, sandboxID string, person uuid.UUID, kind db.ViewKind, epoch uint) (bool, error)
}

// RouteChanges announces changed routes. *db.Store satisfies it.
type RouteChanges interface {
	// ListenEdgeRoutes calls listening once changes are being observed, then
	// changed with the subdomain of every changed route (which may be empty).
	// It blocks until ctx ends or the subscription is lost, and always returns
	// a non-nil error.
	ListenEdgeRoutes(ctx context.Context, listening func(), changed func(subdomain string)) error
}

// Options configure [New].
type Options struct {
	// Domain is the lowercase domain hosted ports are served under, such as
	// on.example.com. Required.
	Domain string
	// URLPort is the port written into hosted URLs, and so the port of a
	// sandbox's own origins; zero is 443. Requests are accepted whatever port
	// their Host names.
	URLPort int
	// Routes resolves hosted names. Required.
	Routes RouteStore
	// Changes drops cached routes as soon as they change; see [Server.Run].
	// Nil relies on CacheTTL alone.
	Changes RouteChanges
	// Dialer reaches ports inside sandboxes. Required.
	Dialer PortDialer
	// APIHost is the lowercase host name of the API, passed through to
	// APIUpstream without a gate. Empty disables the passthrough.
	APIHost string
	// APIUpstream is the host:port of the api role's plain HTTP listener.
	// Required with APIHost.
	APIUpstream string
	// GetCertificate picks the TLS certificate of a connection. Nil makes
	// [Server.TLSConfig] nil: the caller serves plain HTTP.
	GetCertificate func(*tls.ClientHelloInfo) (*tls.Certificate, error)
	// Logger receives operational and access logs. Nil discards them.
	Logger *slog.Logger
	// Now is the clock of the route cache and the access log. Nil is
	// [time.Now].
	Now func() time.Time
	// CacheTTL bounds how long a route is cached. Zero is [DefaultCacheTTL].
	CacheTTL time.Duration

	// watchEvery is the time between two checks of an open request; zero is
	// accessWatchEvery. Only tests set it.
	watchEvery time.Duration
}

// Server is the edge's HTTP side. It is safe for concurrent use.
type Server struct {
	domain         string
	urlPort        int
	apiHost        string
	cache          *routeCache
	routes         RouteStore
	changes        RouteChanges
	dialer         PortDialer
	dialTimeout    time.Duration
	getCertificate func(*tls.ClientHelloInfo) (*tls.Certificate, error)
	logger         *slog.Logger
	now            func() time.Time
	watches        *accessWatches

	ports          *httputil.ReverseProxy
	portsTransport *http.Transport
	api            *httputil.ReverseProxy
	apiTransport   *http.Transport
}

// New returns a Server. It does no I/O.
func New(o Options) (*Server, error) {
	switch {
	case o.Domain == "":
		return nil, errors.New("edge: a domain is required")
	case o.Routes == nil:
		return nil, errors.New("edge: a route store is required")
	case o.Dialer == nil:
		return nil, errors.New("edge: a port dialer is required")
	case o.APIHost != "" && o.APIUpstream == "":
		return nil, errors.New("edge: an API host needs an API upstream")
	case o.URLPort < 0 || o.URLPort > 65535:
		return nil, fmt.Errorf("edge: URL port %d is out of range", o.URLPort)
	case o.CacheTTL < 0:
		return nil, errors.New("edge: the cache TTL must not be negative")
	}
	s := &Server{
		domain:         o.Domain,
		urlPort:        cmp.Or(o.URLPort, defaultURLPort),
		apiHost:        o.APIHost,
		routes:         o.Routes,
		changes:        o.Changes,
		dialer:         o.Dialer,
		dialTimeout:    defaultDialTimeout,
		getCertificate: o.GetCertificate,
		logger:         o.Logger,
		now:            o.Now,
	}
	if s.logger == nil {
		s.logger = slog.New(slog.DiscardHandler)
	}
	if s.now == nil {
		s.now = time.Now
	}
	ttl := o.CacheTTL
	if ttl == 0 {
		ttl = DefaultCacheTTL
	}
	s.cache = newRouteCache(o.Routes, ttl, s.now)
	s.watches = newAccessWatches(cmp.Or(o.watchEvery, accessWatchEvery), s.logger)
	s.ports, s.portsTransport = s.newPortProxy()
	if o.APIHost != "" {
		s.api, s.apiTransport = s.newAPIProxy(o.APIUpstream)
	}
	return s, nil
}

// Handler serves every request the edge receives.
func (s *Server) Handler() http.Handler { return http.HandlerFunc(s.serve) }

// TLSConfig is the configuration of the public listener, offering HTTP/2 and
// HTTP/1.1. It is nil when [Options.GetCertificate] was not set.
func (s *Server) TLSConfig() *tls.Config {
	if s.getCertificate == nil {
		return nil
	}
	return &tls.Config{
		GetCertificate: s.getCertificate,
		MinVersion:     tls.VersionTLS12,
		NextProtos:     []string{"h2", "http/1.1"},
	}
}

// The pause between attempts to subscribe to route changes.
const (
	minListenRetry = 100 * time.Millisecond
	maxListenRetry = 5 * time.Second
)

// Run keeps the route cache in step with [Options.Changes] until ctx ends,
// then closes idle upstream connections and returns nil. A lost subscription
// clears the whole cache, because changes may have been missed, and is
// retried.
func (s *Server) Run(ctx context.Context) error {
	defer s.closeIdle()
	if s.changes == nil {
		<-ctx.Done()
		return nil
	}
	retry := minListenRetry
	for {
		// The error is not logged: database errors can carry connection
		// details.
		_ = s.changes.ListenEdgeRoutes(ctx, func() {
			// Anything cached before the subscription took effect may
			// already be stale.
			s.cache.clear()
			retry = minListenRetry
		}, s.cache.drop)
		s.cache.clear()
		if ctx.Err() != nil {
			return nil
		}
		s.logger.Warn("edge: lost the route change subscription; retrying", "retry_in", retry)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(retry):
		}
		retry = min(2*retry, maxListenRetry)
	}
}

func (s *Server) closeIdle() {
	s.portsTransport.CloseIdleConnections()
	if s.apiTransport != nil {
		s.apiTransport.CloseIdleConnections()
	}
}

// serve dispatches one request by its Host and writes the access log line.
func (s *Server) serve(w http.ResponseWriter, r *http.Request) {
	target := s.parseHost(r.Host)
	record := &recorder{ResponseWriter: w}
	start := s.now()
	// Deferred so that a proxy aborting the response mid-body is logged too.
	defer func() { s.logRequest(r, record, target.kind, s.now().Sub(start)) }()
	switch target.kind {
	case kindAPI:
		s.api.ServeHTTP(record, r)
	case kindPort, kindDesktop, kindBrowser:
		s.serveRoute(record, r, target)
	default:
		writePage(record, http.StatusNotFound, pageNotFound)
	}
}
