package outbound

import (
	"cmp"
	"errors"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"
)

// maxURLLength bounds a URL.
const maxURLLength = 2048

// The reasons [Rules.NormalizeURL] refuses a URL. Their text is safe to show
// and never repeats the URL, which may carry a credential. A refused port is
// an error that matches [ErrURLPort] and names the ports the rules allow.
var (
	ErrURLInvalid  = errors.New("url must be an absolute https URL")
	ErrURLTooLong  = errors.New("url must be at most 2048 characters")
	ErrURLScheme   = errors.New("url must use https")
	ErrURLPort     = errors.New("url must use port 443")
	ErrURLUserinfo = errors.New("url must not contain a user name or password")
	ErrURLFragment = errors.New("url must not contain a fragment")
	ErrURLHost     = errors.New("url host must be an ASCII host name or an IP address")
	ErrURLPrivate  = errors.New("url must point to a public address")
)

// portError is the refusal of a port; it reads "url must use port 443" for
// the default rules.
type portError struct{ ports []uint16 }

func (e portError) Error() string {
	text := make([]string, len(e.ports))
	for i, p := range e.ports {
		text[i] = strconv.Itoa(int(p))
	}
	if len(text) == 1 {
		return "url must use port " + text[0]
	}
	return "url must use port " + strings.Join(text[:len(text)-1], ", ") + " or " + text[len(text)-1]
}

func (e portError) Is(target error) bool { return target == ErrURLPort }

// NormalizeURL checks that raw may be requested under r and returns the form
// to store: scheme and host in lower case, no ":443", path and query as given.
//
// The URL must be https without user information or a fragment. Its port must
// be one of [Rules.Ports] (443 when none is set; a URL without a port means
// 443), and its host must not be a non-public IP address or a name reserved
// for local use. With [Rules.AllowPrivate] any port and any host is accepted.
// A name that resolves to a private address passes here: the client checks the
// address it dials. A port other than 443 is kept in the result.
//
// With [Rules.AllowPrivateNetworks] the URL may also be plain http, use any
// port, and name a host on a private network (an IP literal that
// [PrivateNetworkAddr] accepts, or any name but localhost); a loopback,
// link-local, metadata, unspecified or multicast literal is still refused, and
// so are user information, a fragment and (for the caller to check) a query.
//
// The error's text is meant for the API caller.
func (r Rules) NormalizeURL(raw string) (string, error) {
	if len(raw) > maxURLLength {
		return "", ErrURLTooLong
	}
	u, err := url.Parse(raw)
	if err != nil || u.Opaque != "" || u.Host == "" {
		return "", ErrURLInvalid
	}
	scheme := u.Scheme
	if scheme != "https" && !(r.AllowPrivateNetworks && scheme == "http") {
		return "", ErrURLScheme
	}
	if u.User != nil {
		return "", ErrURLUserinfo
	}
	if strings.Contains(raw, "#") {
		return "", ErrURLFragment
	}
	defaultPort := "443"
	if scheme == "http" {
		defaultPort = "80"
	}
	port := cmp.Or(u.Port(), defaultPort)
	n, ok := parsePort(port)
	switch {
	case !ok && (r.AllowPrivate || r.AllowPrivateNetworks):
		return "", ErrURLInvalid
	case !ok, !r.allowsPort(n):
		return "", portError{r.ports()}
	}
	if port == defaultPort {
		port = ""
	}
	// Before lowering: Unicode case mapping turns U+212A and U+0130 into k and i.
	host := u.Hostname()
	for i := range len(host) {
		if host[i] >= 0x80 {
			return "", ErrURLHost
		}
	}
	host = strings.ToLower(host)
	if !validHost(host) {
		return "", ErrURLHost
	}
	switch {
	case r.AllowPrivate:
	case r.AllowPrivateNetworks:
		if !networkHost(host) {
			return "", ErrURLPrivate
		}
	case !publicHost(host):
		return "", ErrURLPrivate
	}

	// The path and query are copied from raw, not re-encoded.
	_, rest, ok := strings.Cut(raw, "://")
	if !ok {
		return "", ErrURLInvalid
	}
	tail := ""
	if i := strings.IndexAny(rest, "/?"); i >= 0 {
		tail = rest[i:]
	}
	if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}
	if port != "" {
		host += ":" + port
	}
	return scheme + "://" + host + tail, nil
}

// parsePort reads a decimal TCP port from 1 to 65535 without leading zeros.
func parsePort(port string) (uint16, bool) {
	n, err := strconv.ParseUint(port, 10, 16)
	if err != nil || n == 0 || strconv.FormatUint(n, 10) != port {
		return 0, false
	}
	return uint16(n), true
}

// validHost reports whether the lower-cased host is an IP address without a
// zone, or a plain ASCII name. Other characters could be mapped to a
// different name by the client that dials it.
func validHost(host string) bool {
	if addr, err := netip.ParseAddr(host); err == nil {
		return addr.Zone() == ""
	}
	if host == "" {
		return false
	}
	for _, r := range host {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9', r == '-', r == '.', r == '_':
		default:
			return false
		}
	}
	// A name whose last label is a number is an IPv4 address in one of its
	// other spellings (127.1, 2130706433, 0x7f000001).
	last := strings.TrimSuffix(host, ".")
	if i := strings.LastIndexByte(last, '.'); i >= 0 {
		last = last[i+1:]
	}
	if hex, ok := strings.CutPrefix(last, "0x"); ok {
		return strings.Trim(hex, "0123456789abcdef") != ""
	}
	return strings.Trim(last, "0123456789") != ""
}

// publicHost reports whether a valid host may name a public endpoint.
func publicHost(host string) bool {
	if addr, err := netip.ParseAddr(host); err == nil {
		return PublicAddr(addr)
	}
	name := strings.TrimSuffix(host, ".")
	if name == "localhost" {
		return false
	}
	for _, suffix := range []string{".localhost", ".local", ".internal"} {
		if strings.HasSuffix(name, suffix) {
			return false
		}
	}
	return true
}

// ports returns the allowed ports, sorted and without duplicates.
func (r Rules) ports() []uint16 {
	if len(r.Ports) == 0 {
		return []uint16{DefaultPort}
	}
	return slices.Compact(slices.Sorted(slices.Values(r.Ports)))
}

// networkHost reports whether a valid host may name an endpoint under
// [Rules.AllowPrivateNetworks]: a public or private-network IP literal, or any
// name except localhost. What a name resolves to is checked when it is dialed.
func networkHost(host string) bool {
	if addr, err := netip.ParseAddr(host); err == nil {
		return PublicAddr(addr) || PrivateNetworkAddr(addr)
	}
	name := strings.TrimSuffix(host, ".")
	return name != "localhost" && !strings.HasSuffix(name, ".localhost")
}
