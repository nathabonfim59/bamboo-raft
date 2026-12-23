// Package aiforward is the node's relay between guests and the AI proxy.
//
// Guests have NAT egress but no route to private, CGNAT, link-local or
// loopback addresses, and an install's proxy often lives on one of them. The
// node therefore listens on its bridge gateway address at one port and relays
// every TCP connection to the proxy over TLS. The guest-to-gateway leg is
// plain TCP on the guest's own TAP link; the upstream leg verifies the
// server certificate (system roots or a configured CA) and never skips it.
//
// The relay copies bytes and nothing else: it parses no HTTP, logs no bytes
// and keeps no content. Its bounds are a cap on concurrent connections for the
// node and for each source address, a dial timeout and an idle timeout (no
// byte in either direction). A connection over a cap is closed at once, never
// queued.
package aiforward

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// Defaults for the bounds in [Config]; docs/node.md gives the reason for each.
const (
	// DefaultMaxConns is the node-wide cap on relayed connections.
	DefaultMaxConns = 256
	// DefaultMaxPerSource is the cap for one guest address.
	DefaultMaxPerSource = 16
	// DefaultIdleTimeout closes a connection with no byte in either direction.
	DefaultIdleTimeout = 5 * time.Minute
	// DefaultDialTimeout bounds the upstream TCP connect plus TLS handshake.
	DefaultDialTimeout = 10 * time.Second

	copyBufSize = 32 << 10
	logEvery    = 10 * time.Second
)

// Config configures a [Relay]. The zero value of every bound takes its default.
type Config struct {
	// Listen is the address the relay accepts guests on, host:port: the bridge
	// gateway and the forward port.
	Listen string
	// Upstream is the proxy address, host:port, reached over TLS.
	Upstream string
	// ServerName is the name verified against the upstream certificate and sent
	// as SNI. Empty uses the host part of Upstream.
	ServerName string
	// TLS, when non-nil, is the client TLS configuration of the upstream leg:
	// its RootCAs name a private CA. Verification is never switched off:
	// InsecureSkipVerify is refused by [New]. Nil uses the system roots.
	TLS *tls.Config
	// MaxConns caps concurrent relayed connections; MaxPerSource caps those of
	// one source address. IdleTimeout and DialTimeout are described above.
	MaxConns     int
	MaxPerSource int
	IdleTimeout  time.Duration
	DialTimeout  time.Duration
	// Log receives counts and errors, never bytes. Nil discards.
	Log *slog.Logger
}

// Stats are the relay's counters.
type Stats struct {
	// Active is the number of relayed connections right now.
	Active int
	// Accepted counts connections relayed; Refused those closed over a cap;
	// DialFailed those whose upstream leg failed.
	Accepted, Refused, DialFailed uint64
}

// Relay forwards guest connections to the upstream.
type Relay struct {
	cfg     Config
	tlsConf *tls.Config
	log     *slog.Logger

	mu        sync.Mutex
	active    int
	perSource map[netip.Addr]int

	accepted, refused, dialFailed atomic.Uint64

	logMu   sync.Mutex
	lastLog time.Time
	skipped uint64
}

// New validates cfg and returns a relay.
func New(cfg Config) (*Relay, error) {
	host, port, err := net.SplitHostPort(cfg.Upstream)
	if err != nil || host == "" || port == "" {
		return nil, fmt.Errorf("aiforward: upstream %q is not host:port", cfg.Upstream)
	}
	if cfg.Listen == "" {
		return nil, errors.New("aiforward: listen address is empty")
	}
	if cfg.MaxConns < 0 || cfg.MaxPerSource < 0 || cfg.IdleTimeout < 0 || cfg.DialTimeout < 0 {
		return nil, errors.New("aiforward: bounds must not be negative")
	}
	cfg.MaxConns = defaultInt(cfg.MaxConns, DefaultMaxConns)
	cfg.MaxPerSource = defaultInt(cfg.MaxPerSource, DefaultMaxPerSource)
	if cfg.IdleTimeout == 0 {
		cfg.IdleTimeout = DefaultIdleTimeout
	}
	if cfg.DialTimeout == 0 {
		cfg.DialTimeout = DefaultDialTimeout
	}
	if cfg.MaxPerSource > cfg.MaxConns {
		return nil, fmt.Errorf("aiforward: per-source cap %d exceeds the node cap %d", cfg.MaxPerSource, cfg.MaxConns)
	}
	var tc *tls.Config
	if cfg.TLS != nil {
		tc = cfg.TLS.Clone()
	} else {
		tc = &tls.Config{}
	}
	if tc.InsecureSkipVerify {
		return nil, errors.New("aiforward: the upstream certificate is always verified")
	}
	if tc.VerifyPeerCertificate != nil || tc.VerifyConnection != nil {
		return nil, errors.New("aiforward: custom certificate verification is not supported")
	}
	if tc.ServerName == "" {
		tc.ServerName = cfg.ServerName
	}
	if tc.ServerName == "" {
		tc.ServerName = host
	}
	if tc.MinVersion < tls.VersionTLS12 {
		tc.MinVersion = tls.VersionTLS12
	}
	log := cfg.Log
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &Relay{cfg: cfg, tlsConf: tc, log: log, perSource: map[netip.Addr]int{}}, nil
}

func defaultInt(v, def int) int {
	if v == 0 {
		return def
	}
	return v
}

// Listen opens the relay's listener. It sets IP_FREEBIND: the bridge gateway
// address exists only once the node has set up its first guest, and the relay
// must be listening before that.
func (r *Relay) Listen(ctx context.Context) (net.Listener, error) {
	lc := net.ListenConfig{Control: func(_, _ string, c syscall.RawConn) error {
		var serr error
		if err := c.Control(func(fd uintptr) {
			serr = syscall.SetsockoptInt(int(fd), syscall.SOL_IP, ipFreebind, 1)
		}); err != nil {
			return err
		}
		return serr
	}}
	ln, err := lc.Listen(ctx, "tcp4", r.cfg.Listen)
	if err != nil {
		return nil, fmt.Errorf("aiforward: listen %s: %w", r.cfg.Listen, err)
	}
	return ln, nil
}

// ipFreebind is IP_FREEBIND on Linux (the syscall package has no name for it).
const ipFreebind = 15

// Stats returns the counters.
func (r *Relay) Stats() Stats {
	r.mu.Lock()
	active := r.active
	r.mu.Unlock()
	return Stats{
		Active:     active,
		Accepted:   r.accepted.Load(),
		Refused:    r.refused.Load(),
		DialFailed: r.dialFailed.Load(),
	}
}

// Serve accepts on ln until ctx ends or the listener fails, then closes ln and
// every relayed connection and waits for them. It returns nil on ctx's end.
func (r *Relay) Serve(ctx context.Context, ln net.Listener) error {
	var wg sync.WaitGroup
	ctx, cancel := context.WithCancel(ctx)
	defer func() {
		cancel()
		ln.Close()
		wg.Wait()
	}()
	stop := context.AfterFunc(ctx, func() { ln.Close() })
	defer stop()
	for {
		c, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if ne, ok := errors.AsType[net.Error](err); ok && ne.Timeout() {
				continue
			}
			return fmt.Errorf("aiforward: accept: %w", err)
		}
		src := sourceOf(c)
		if !r.admit(src) {
			r.refused.Add(1)
			c.Close()
			r.logLimited("aiforward: connection refused over a cap",
				"active", r.Stats().Active, "max", r.cfg.MaxConns, "per_source_max", r.cfg.MaxPerSource)
			continue
		}
		wg.Go(func() {
			defer r.release(src)
			r.handle(ctx, c)
		})
	}
}

func sourceOf(c net.Conn) netip.Addr {
	if ap, err := netip.ParseAddrPort(c.RemoteAddr().String()); err == nil {
		return ap.Addr().Unmap()
	}
	return netip.Addr{}
}

func (r *Relay) admit(src netip.Addr) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.active >= r.cfg.MaxConns || r.perSource[src] >= r.cfg.MaxPerSource {
		return false
	}
	r.active++
	r.perSource[src]++
	return true
}

func (r *Relay) release(src netip.Addr) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.active--
	if r.perSource[src]--; r.perSource[src] <= 0 {
		delete(r.perSource, src)
	}
}

// logLimited logs at most once per logEvery, with the number of lines skipped.
func (r *Relay) logLimited(msg string, args ...any) {
	r.logMu.Lock()
	now := time.Now()
	if !r.lastLog.IsZero() && now.Sub(r.lastLog) < logEvery {
		r.skipped++
		r.logMu.Unlock()
		return
	}
	skipped := r.skipped
	r.lastLog, r.skipped = now, 0
	r.logMu.Unlock()
	r.log.Warn(msg, append(args, "skipped", skipped)...)
}

// handle dials the upstream and relays until either side ends or goes idle.
func (r *Relay) handle(ctx context.Context, guest net.Conn) {
	dctx, cancel := context.WithTimeout(ctx, r.cfg.DialTimeout)
	d := tls.Dialer{NetDialer: &net.Dialer{}, Config: r.tlsConf}
	up, err := d.DialContext(dctx, "tcp", r.cfg.Upstream)
	cancel()
	if err != nil {
		guest.Close()
		r.dialFailed.Add(1)
		if ctx.Err() == nil {
			r.logLimited("aiforward: upstream dial failed", "err", err)
		}
		return
	}
	r.accepted.Add(1)

	var once sync.Once
	closeBoth := func() {
		once.Do(func() {
			guest.Close()
			up.Close()
		})
	}
	idle := time.AfterFunc(r.cfg.IdleTimeout, closeBoth)
	defer idle.Stop()
	stop := context.AfterFunc(ctx, closeBoth)
	defer stop()
	touch := func() { idle.Reset(r.cfg.IdleTimeout) }

	var wg sync.WaitGroup
	wg.Go(func() { pump(up, guest, touch); closeBoth() })
	wg.Go(func() { pump(guest, up, touch); closeBoth() })
	wg.Wait()
	closeBoth()
}

// pump copies src to dst, writing each chunk as soon as it is read, so a
// stream of tokens is never held back. touch runs on every chunk.
func pump(dst, src net.Conn, touch func()) {
	buf := make([]byte, copyBufSize)
	for {
		n, err := src.Read(buf)
		if n > 0 {
			touch()
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}
