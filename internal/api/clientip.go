package api

import (
	"net"
	"net/http"
	"net/netip"
	"strings"
)

// ClientAddr returns the address that identifies the calling client. It is
// the TCP peer unless the peer sits inside one of the trusted proxy prefixes:
// then X-Forwarded-For is walked from the right — every header line, every
// comma-separated entry — skipping trusted hops, and the first untrusted
// address names the client. A malformed entry ends the walk at the last good
// address to its right. When the peer is outside every trusted prefix the
// header is ignored entirely, so a client can never spoof it.
func ClientAddr(r *http.Request, trusted []netip.Prefix) netip.Addr {
	peer := remoteIP(r.RemoteAddr)
	if !trustedIP(peer, trusted) {
		return peer
	}
	var raw []string
	for _, line := range r.Header.Values("X-Forwarded-For") {
		raw = append(raw, strings.Split(line, ",")...)
	}
	last := peer
	for i := len(raw) - 1; i >= 0; i-- {
		addr, ok := forwardedIP(raw[i])
		if !ok {
			return last
		}
		if !trustedIP(addr, trusted) {
			return addr
		}
		last = addr
	}
	return last
}

// remoteIP parses a host:port remote address; a bare IP without a port is
// accepted too, and a 4-in-6 address folds to its IPv4 form. An unparseable
// value yields the zero address, so every call still buckets somewhere.
func remoteIP(remoteAddr string) netip.Addr {
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		host = remoteAddr
	}
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return netip.Addr{}
	}
	return addr.Unmap()
}

// forwardedIP parses one X-Forwarded-For entry: an IPv4 or IPv6 literal,
// optionally bracketed. Anything else is malformed.
func forwardedIP(entry string) (netip.Addr, bool) {
	s := strings.TrimSpace(entry)
	if s == "" {
		return netip.Addr{}, false
	}
	if inner, ok := strings.CutPrefix(s, "["); ok {
		if host, ok := strings.CutSuffix(inner, "]"); ok {
			s = host
		}
	}
	addr, err := netip.ParseAddr(s)
	if err != nil {
		return netip.Addr{}, false
	}
	return addr.Unmap(), true
}

// trustedIP reports whether addr sits inside one of the trusted prefixes.
func trustedIP(addr netip.Addr, trusted []netip.Prefix) bool {
	for _, prefix := range trusted {
		if prefix.Contains(addr) {
			return true
		}
	}
	return false
}
