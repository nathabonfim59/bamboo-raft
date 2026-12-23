// Package outbound makes HTTPS requests to addresses that users give us
// (webhook endpoints, telemetry collectors), so that a user's URL cannot reach
// our private network.
//
// The client that [NewClient] builds uses no proxy, follows no redirect, requires TLS 1.2
// and checks every address at the moment it is dialed: a name that resolves to
// a public address when the URL was registered and to a private one later is
// refused. [Rules.NormalizeURL] is the check of the URL itself; both read the
// same [Rules], so the URL check and the dial check cannot disagree about a
// port.
//
// The package imports nothing else of this repository, so that every caller
// can use it without a cycle and nothing here can depend on a role's state
// (a test enforces it).
package outbound

import (
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"strconv"
	"syscall"
	"time"
)

const (
	// DefaultPort is the only port allowed when [Rules.Ports] is empty.
	DefaultPort = 443
	// DefaultTimeout bounds one request when [Options.Timeout] is zero:
	// connecting, sending, the response headers and the caller's read of the
	// body.
	DefaultTimeout = 5 * time.Second
	// MaxResponseHeaderBytes bounds the header of a response, over HTTP/1.1 and
	// HTTP/2. The standard library's own limit is 10 MB, which a user's server
	// could make us hold for every request.
	MaxResponseHeaderBytes = 64 << 10
	// minAddressTimeout is the least one address of a name gets, as in
	// [net.Dialer]: with many addresses, the first ones get a useful time instead
	// of all of them a useless one.
	minAddressTimeout = 2 * time.Second
)

// The reasons the dialer refuses a connection. Callers classify an error from
// the client with [errors.Is]; the texts name neither a host nor an address.
var (
	// ErrAddressNotAllowed is an address that is not public.
	ErrAddressNotAllowed = errors.New("outbound: address is not public")
	// ErrPrivateNetworkAddress is added to [ErrAddressNotAllowed] when the
	// refused address is on a private network (RFC 1918, unique-local,
	// carrier-grade NAT) and [Rules.AllowPrivateNetworks] would have allowed it:
	// the one refusal that turning that rule on changes.
	ErrPrivateNetworkAddress = errors.New("outbound: address is on a private network")
	// ErrPortNotAllowed is a port that [Rules] does not list.
	ErrPortNotAllowed = errors.New("outbound: port is not allowed")
	// ErrLookup is a name that did not resolve to any address.
	ErrLookup = errors.New("outbound: name did not resolve")
)

// Rules say which destinations may be requested. The zero value allows public
// addresses on port 443.
type Rules struct {
	// Ports are the ports that may be requested; empty means [DefaultPort]
	// alone. Plain http is refused on every port.
	Ports []uint16
	// AllowPrivate lets requests go to non-public addresses and to any port
	// (tests and private networks only).
	AllowPrivate bool
	// AllowPrivateNetworks lets requests go to addresses on private networks
	// ([PrivateNetworkAddr]: RFC 1918, unique-local, carrier-grade NAT) next to
	// public ones, on any port, for a service on the operator's LAN. Loopback,
	// link-local, cloud metadata, unspecified, multicast and broadcast stay
	// refused. Unlike [Rules.AllowPrivate] it is meant for production. It also
	// lets [Rules.NormalizeURL] accept http, any port and such hosts.
	AllowPrivateNetworks bool
}

// allowsPort reports whether port may be requested.
func (r Rules) allowsPort(port uint16) bool {
	if r.AllowPrivate || r.AllowPrivateNetworks {
		return true
	}
	if len(r.Ports) == 0 {
		return port == DefaultPort
	}
	return slices.Contains(r.Ports, port)
}

// checkDial decides whether one connect to address (a literal ip:port) may
// happen.
func (r Rules) checkDial(address string) error {
	ap, err := netip.ParseAddrPort(address)
	if err != nil {
		return ErrAddressNotAllowed
	}
	if r.AllowPrivate {
		return nil
	}
	if r.AllowPrivateNetworks && PrivateNetworkAddr(ap.Addr()) {
		return nil
	}
	if !PublicAddr(ap.Addr()) {
		if PrivateNetworkAddr(ap.Addr()) {
			return fmt.Errorf("%w: %w", ErrAddressNotAllowed, ErrPrivateNetworkAddress)
		}
		return ErrAddressNotAllowed
	}
	if !r.allowsPort(ap.Port()) {
		return ErrPortNotAllowed
	}
	return nil
}

// Options configures a client built by [NewClient].
type Options struct {
	Rules
	// RootCAs verifies servers' certificates; nil means the system roots.
	RootCAs *x509.CertPool
	// Timeout bounds one request; zero means [DefaultTimeout].
	Timeout time.Duration
	// Lookup resolves a host name to the addresses to dial; nil means the
	// system resolver. Every address it returns is checked again when it is
	// dialed.
	Lookup func(ctx context.Context, host string) ([]netip.Addr, error)
}

// NewClient returns an HTTP client with its own connection pool. It never
// follows redirects (a 3xx answer is returned as it is), never uses a proxy
// (not even from the environment), and refuses at connect time any address
// that is not public or any port that o does not list, unless o allows
// private targets. A response with a header over [MaxResponseHeaderBytes] is an
// error, and a compressed body reaches the caller as it was sent: the client asks
// for none and decodes none, so a small answer cannot become a large one. The
// refusals are [ErrAddressNotAllowed],
// [ErrPortNotAllowed] and [ErrLookup], found with [errors.Is] on the error
// the client returns.
func NewClient(o Options) *http.Client {
	lookup := o.Lookup
	if lookup == nil {
		lookup = func(ctx context.Context, host string) ([]netip.Addr, error) {
			return net.DefaultResolver.LookupNetIP(ctx, "ip", host)
		}
	}
	timeout := cmp.Or(o.Timeout, DefaultTimeout)
	dialer := &net.Dialer{
		Timeout: timeout,
		Control: func(_, address string, _ syscall.RawConn) error {
			return o.Rules.checkDial(address)
		},
	}
	transport := &http.Transport{
		Proxy:                  nil,
		DialContext:            resolvingDial(dialer, lookup),
		TLSClientConfig:        &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: o.RootCAs},
		ForceAttemptHTTP2:      true,
		MaxIdleConns:           64,
		IdleConnTimeout:        90 * time.Second,
		MaxResponseHeaderBytes: MaxResponseHeaderBytes,
		DisableCompression:     true,
	}
	return &http.Client{
		Transport: transport,
		Timeout:   timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

// resolvingDial resolves the host with lookup and dials its addresses in
// turn; the dialer's Control hook checks each one as it connects. All of it
// takes the dialer's Timeout at most, which is the request's: the transport
// dials with a context that does not have the request's deadline. Each address
// gets a share of the time left, so that one that never answers leaves time for
// the next.
func resolvingDial(dialer *net.Dialer, lookup func(context.Context, string) ([]netip.Addr, error)) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		host, portText, err := net.SplitHostPort(address)
		if err != nil {
			return nil, err
		}
		port, err := strconv.ParseUint(portText, 10, 16)
		if err != nil {
			return nil, err
		}
		ctx, cancel := context.WithTimeout(ctx, dialer.Timeout)
		defer cancel()
		var addrs []netip.Addr
		if ip, err := netip.ParseAddr(host); err == nil {
			addrs = []netip.Addr{ip}
		} else {
			addrs, err = lookup(ctx, host)
			if err != nil || len(addrs) == 0 {
				return nil, ErrLookup
			}
		}
		var first error
		for i, ip := range addrs {
			conn, err := dialAddress(ctx, dialer, network, netip.AddrPortFrom(ip.Unmap(), uint16(port)), len(addrs)-i)
			if err == nil {
				return conn, nil
			}
			first = cmp.Or(first, err)
			if ctx.Err() != nil {
				break
			}
		}
		return nil, first
	}
}

// dialAddress connects to one address, within its share of the time ctx has
// left; remaining is how many addresses are still to be tried, this one included.
func dialAddress(ctx context.Context, dialer *net.Dialer, network string, address netip.AddrPort, remaining int) (net.Conn, error) {
	if deadline, ok := ctx.Deadline(); ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, addressTimeout(time.Until(deadline), remaining))
		defer cancel()
	}
	return dialer.DialContext(ctx, network, address.String())
}

// addressTimeout is the share of left that the next of remaining addresses
// gets: an equal part, but [minAddressTimeout] at least, as far as there is as
// much left. It is the rule of [net.Dialer] for a name with several addresses.
func addressTimeout(left time.Duration, remaining int) time.Duration {
	return min(left, max(left/time.Duration(remaining), minAddressTimeout))
}
