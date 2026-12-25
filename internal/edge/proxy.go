package edge

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

const (
	// defaultDialTimeout bounds opening a connection into a sandbox. The node
	// gives up on its own after 10 s; this also covers the way there.
	defaultDialTimeout = 15 * time.Second

	// Every idle connection into a sandbox holds one of its limited streams,
	// so few are kept and not for long.
	portIdleConnsPerHost = 4
	portIdleTimeout      = 15 * time.Second

	// The api role closes idle connections after two minutes; the edge lets go
	// first.
	apiIdleTimeout = time.Minute
	apiDialTimeout = 5 * time.Second
)

// dialTarget is where one request's upstream connection goes.
type dialTarget struct {
	nodeID    string
	sandboxID string
	port      uint32
	localhost bool
}

// poolHost is the made-up host name under which connections to this target are
// pooled. The transport reuses connections by host name, so it must differ
// whenever any part of the target does: a connection into one sandbox must
// never serve a request for another.
func (t dialTarget) poolHost() string {
	sum := sha256.Sum256(fmt.Appendf(nil, "%q %q %d %t", t.nodeID, t.sandboxID, t.port, t.localhost))
	return hex.EncodeToString(sum[:16]) + ".edge.invalid"
}

// dialTargetKey carries the request's [dialTarget] in its context.
type dialTargetKey struct{}

// routeKey is the key of host's route in the route cache: its port, or the
// key of its view.
func (h hostTarget) routeKey() int {
	switch h.kind {
	case kindDesktop:
		return desktopRouteKey
	case kindBrowser:
		return browserRouteKey
	}
	return h.port
}

// serveRoute serves one request for a hosted port or a desktop.
func (s *Server) serveRoute(w http.ResponseWriter, r *http.Request, host hostTarget) {
	route, err := s.cache.get(r.Context(), host.subdomain, host.routeKey())
	switch {
	case errors.Is(err, db.ErrNotFound):
		writePage(w, http.StatusNotFound, pageNotFound)
		return
	case err != nil:
		if r.Context().Err() == nil {
			// Not the error: database errors can carry connection details.
			s.logger.Warn("edge: route lookup failed", "host", r.Host)
		}
		writePage(w, http.StatusServiceUnavailable, pageUnavailable)
		return
	case route.Hidden:
		writePage(w, http.StatusNotFound, pageNotFound)
		return
	}
	// The gate comes first: only someone with access learns the state.
	var (
		admitted bool
		watch    watchSpec
	)
	if host.kind == kindPort {
		admitted, watch = s.admit(w, r, host, route)
	} else {
		admitted, watch = s.admitView(w, r, host, route)
	}
	if !admitted {
		return
	}
	// From here the request ends once what admitted it would not any more.
	ctx, leave := s.watches.join(r.Context(), watch)
	defer leave()
	r = r.WithContext(ctx)
	// The streamer exists on the desktop host only; the browser-only view has
	// none, so its stream paths are not found (404, as on any absent path)
	// rather than forbidden, and only after the gate, so only someone with
	// access learns it.
	streamRequest := host.kind != kindPort && isStreamPath(r.URL.Path)
	if streamRequest {
		if host.kind != kindDesktop {
			writePage(w, http.StatusNotFound, pageNotFound)
			return
		}
		if !s.admitStreamOrigin(w, r) {
			return
		}
	}
	if !takesConnections(route.State) || route.NodeID == nil || *route.NodeID == "" {
		writePage(w, http.StatusServiceUnavailable, pageNotRunning)
		return
	}
	target := dialTarget{
		nodeID:    *route.NodeID,
		sandboxID: route.SandboxID,
		port:      uint32(host.port),
		localhost: route.Localhost,
	}
	switch host.kind {
	case kindDesktop:
		if wantsViewer(r) {
			writeViewer(w, r)
			return
		}
		target.port, target.localhost = DesktopPort, true
		if streamRequest {
			target.port = StreamPort
		}
	case kindBrowser:
		target.port, target.localhost = BrowserPort, true
	}
	s.ports.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), dialTargetKey{}, target)))
}

// takesConnections reports whether a sandbox in state is up.
func takesConnections(state db.SandboxState) bool {
	switch state {
	case db.StateReady, db.StateIdle, db.StateRunning:
		return true
	default:
		return false
	}
}

// newPortProxy builds the proxy into sandboxes: one transport for all of them,
// speaking plain HTTP/1.1 over connections from the dialer.
func (s *Server) newPortProxy() (*httputil.ReverseProxy, *http.Transport) {
	transport := &http.Transport{
		// No proxy from the environment: the dialer is the only way out.
		Proxy:       nil,
		DialContext: s.dialSandbox,
		// The client's Accept-Encoding and the answer pass through untouched.
		DisableCompression:    true,
		ForceAttemptHTTP2:     false,
		MaxIdleConnsPerHost:   portIdleConnsPerHost,
		IdleConnTimeout:       portIdleTimeout,
		ExpectContinueTimeout: time.Second,
	}
	return &httputil.ReverseProxy{
		Rewrite:      rewriteForSandbox,
		Transport:    transport,
		ErrorHandler: s.sandboxError,
		ErrorLog:     slog.NewLogLogger(s.logger.Handler(), slog.LevelDebug),
	}, transport
}

// rewriteForSandbox prepares the request a sandbox receives: the client's own
// Host, no access token in the query and neither access cookie, and the forwarding
// headers.
func rewriteForSandbox(pr *httputil.ProxyRequest) {
	target, _ := pr.In.Context().Value(dialTargetKey{}).(dialTarget)
	pr.Out.URL.Scheme = "http"
	pr.Out.URL.Host = target.poolHost()
	pr.Out.Host = pr.In.Host
	// From the inbound query: the proxy may have reordered the outbound one.
	pr.Out.URL.RawQuery, _ = splitQueryToken(pr.In.URL.RawQuery)
	cookies, _ := splitCookieToken(pr.Out.Header.Values("Cookie"))
	cookies, _ = splitNamedCookie(cookies, viewCookie)
	cookies, _ = splitNamedCookie(cookies, viewCookiePlain)
	pr.Out.Header.Del("Cookie")
	for _, line := range cookies {
		pr.Out.Header.Add("Cookie", line)
	}
	setForwarded(pr)
}

// setForwarded sets X-Forwarded-For, -Host and -Proto. The proxy has already
// removed whatever the client sent under those names.
func setForwarded(pr *httputil.ProxyRequest) {
	pr.SetXForwarded()
	// Clients reach the edge by HTTPS, even when something in front of it
	// terminates TLS.
	pr.Out.Header.Set("X-Forwarded-Proto", "https")
}

// dialSandbox opens the transport's connections through the dialer. The target
// travels in ctx; addr is only the pool key and must agree with it.
func (s *Server) dialSandbox(ctx context.Context, _, addr string) (net.Conn, error) {
	target, ok := ctx.Value(dialTargetKey{}).(dialTarget)
	if !ok || addr != net.JoinHostPort(target.poolHost(), "80") {
		return nil, errors.New("edge: connection requested without its target")
	}
	dialCtx, cancel := context.WithTimeout(ctx, s.dialTimeout)
	defer cancel()
	conn, err := s.dialer.DialPort(dialCtx, target.nodeID, target.sandboxID, target.port, target.localhost)
	if err != nil {
		if errors.Is(dialCtx.Err(), context.DeadlineExceeded) {
			return nil, fmt.Errorf("%w: %w", ErrUpstreamTimeout, err)
		}
		return nil, fmt.Errorf("edge: dial sandbox port: %w", err)
	}
	return conn, nil
}

// sandboxError answers a request that could not be proxied. The page says only
// which of the four ways it failed.
func (s *Server) sandboxError(w http.ResponseWriter, r *http.Request, err error) {
	status, page := http.StatusBadGateway, pageRefused
	switch {
	case errors.Is(err, ErrSandboxNotRunning):
		status, page = http.StatusServiceUnavailable, pageNotRunning
	case errors.Is(err, ErrTooManyStreams):
		status, page = http.StatusServiceUnavailable, pageTooMany
	case errors.Is(err, ErrUpstreamTimeout):
		status, page = http.StatusGatewayTimeout, pageTimeout
	}
	// The error itself is not logged: a malformed answer from the sandbox is
	// quoted in it.
	s.logger.Debug("edge: sandbox request failed", "host", r.Host, "status", status)
	writePage(w, status, page)
}

// newAPIProxy builds the passthrough to the api role. It changes nothing but
// the forwarding headers: no gate, no cookie or query rewriting.
func (s *Server) newAPIProxy(upstream string) (*httputil.ReverseProxy, *http.Transport) {
	transport := &http.Transport{
		Proxy:                 nil,
		DialContext:           (&net.Dialer{Timeout: apiDialTimeout}).DialContext,
		DisableCompression:    true,
		MaxIdleConnsPerHost:   32,
		IdleConnTimeout:       apiIdleTimeout,
		ExpectContinueTimeout: time.Second,
	}
	return &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.Out.URL.Scheme = "http"
			pr.Out.URL.Host = upstream
			pr.Out.Host = pr.In.Host
			pr.Out.URL.RawQuery = pr.In.URL.RawQuery
			setForwarded(pr)
		},
		Transport: transport,
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			if r.Context().Err() == nil {
				s.logger.Warn("edge: API request failed", "method", r.Method, "path", r.URL.EscapedPath())
			}
			writePage(w, http.StatusBadGateway, pageAPIUnavailable)
		},
		ErrorLog: slog.NewLogLogger(s.logger.Handler(), slog.LevelDebug),
	}, transport
}
