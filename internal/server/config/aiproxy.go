package config

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"

	"github.com/nathabonfim59/bamboo-raft/internal/credprofiles"
)

// Names of the AI credentials proxy settings.
const (
	AIProxyGuestURLFlag       = "aiproxy.guest-url"
	AIProxyPlaceholderKeyFlag = "aiproxy.placeholder-key-file"
	AIProxyListenFlag         = "aiproxy.listen"
	// AIProxyTestOriginsFlag redirects provider routes to test servers (tests only).
	AIProxyTestOriginsFlag = "aiproxy.test-origins"
	// AIProxyAllowPrivateCustomAPIsFlag lets custom APIs reach private networks.
	AIProxyAllowPrivateCustomAPIsFlag = "aiproxy.allow-private-custom-apis"
)

// AIProxy holds the AI credentials proxy settings (the -aiproxy.* flags).
// Proxy mode is on only with both a guest URL and a placeholder key.
type AIProxy struct {
	// GuestURL is the proxy's URL as guests reach it (-aiproxy.guest-url,
	// BBRAFT_AIPROXY_GUEST_URL): the node's forward on its bridge gateway, or
	// a public URL. Empty: proxy mode is off.
	GuestURL string
	// PlaceholderKeyFile names the file of the placeholder key
	// (-aiproxy.placeholder-key-file, BBRAFT_AIPROXY_PLACEHOLDER_KEY_FILE):
	// exactly 32 raw bytes, a secret of its own (never the master key).
	// Every server of an install reads the same key: the proxy role and the
	// lifecycle role derive the same placeholders from it.
	PlaceholderKeyFile string
	// PlaceholderKey is the key read from the file; nil without one. Secret:
	// it never goes to logs or errors.
	PlaceholderKey []byte
	// Listen is the aiproxy role's address (-aiproxy.listen,
	// BBRAFT_AIPROXY_LISTEN): where the nodes' forwards (and, with a public
	// URL, the guests) reach the proxy. Empty: no aiproxy role.
	Listen string
	// TLSCertFile and TLSKeyFile (-aiproxy.tls-cert-file/-key-file) secure
	// the listener; required off loopback, since the nodes' forwards dial it
	// with TLS.
	TLSCertFile string
	TLSKeyFile  string
	// TestOrigins maps provider route prefixes to the origin their requests go
	// to instead of the provider's own (-aiproxy.test-origins,
	// BBRAFT_AIPROXY_TEST_ORIGINS: prefix=URL,prefix=URL). Tests only; flag or
	// environment, never the database. Nil: every route keeps its origin.
	TestOrigins map[string]string
	// AllowPrivateCustomAPIs (-aiproxy.allow-private-custom-apis,
	// BBRAFT_AIPROXY_ALLOW_PRIVATE_CUSTOM_APIS): custom APIs may be http, on any
	// port, and on private networks (RFC 1918, unique-local, carrier-grade NAT).
	// Loopback, link-local, metadata, unspecified and multicast stay refused.
	AllowPrivateCustomAPIs bool
}

// ParseTestOrigins reads a -aiproxy.test-origins value: comma-separated
// prefix=URL entries, one per route prefix. Each URL is http or https with a
// host and nothing else (no path, query, fragment or user information). An
// unknown prefix, a duplicate, an empty entry or value or a bad URL is an
// error that names the prefix, never the URL.
func ParseTestOrigins(raw string) (map[string]string, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	out := map[string]string{}
	for entry := range strings.SplitSeq(raw, ",") {
		entry = strings.TrimSpace(entry)
		prefix, value, hasEq := strings.Cut(entry, "=")
		prefix, value = strings.TrimSpace(prefix), strings.TrimSpace(value)
		fail := func(why string) (map[string]string, error) {
			return nil, fmt.Errorf("config: %s: entry %q: %s", AIProxyTestOriginsFlag, prefix, why)
		}
		switch {
		case entry == "":
			return nil, fmt.Errorf("config: %s: empty entry", AIProxyTestOriginsFlag)
		case !hasEq || prefix == "":
			return nil, fmt.Errorf("config: %s: entries are prefix=URL", AIProxyTestOriginsFlag)
		}
		if _, _, known := credprofiles.ProxyUpstream(prefix); !known {
			return fail("not a provider route prefix")
		}
		if _, dup := out[prefix]; dup {
			return fail("given twice")
		}
		if value == "" {
			return fail("empty URL")
		}
		u, err := url.Parse(value)
		switch {
		case err != nil:
			return fail("the URL does not parse")
		case u.Scheme != "http" && u.Scheme != "https":
			return fail("the URL must be http or https")
		case u.Host == "" || u.Hostname() == "":
			return fail("the URL has no host")
		case u.User != nil:
			return fail("the URL must not have user information")
		case u.Path != "" || u.RawPath != "" || u.Opaque != "":
			return fail("the URL must not have a path")
		case u.RawQuery != "" || u.ForceQuery:
			return fail("the URL must not have a query")
		case u.Fragment != "" || strings.Contains(value, "#"):
			return fail("the URL must not have a fragment")
		}
		out[prefix] = value
	}
	return out, nil
}

// Off returns why proxy mode is off, or "" when it is on. The reason names
// settings, never a value.
func (a AIProxy) Off() string {
	switch {
	case a.GuestURL == "" && a.PlaceholderKey == nil:
		return "neither -" + AIProxyGuestURLFlag + " nor -" + AIProxyPlaceholderKeyFlag + " is set"
	case a.GuestURL == "":
		return "-" + AIProxyGuestURLFlag + " is not set"
	case a.PlaceholderKey == nil:
		return "-" + AIProxyPlaceholderKeyFlag + " is not set"
	}
	return ""
}

// aiProxyFlags registers the -aiproxy.* flags and returns the reader of their
// parsed values. A malformed guest URL, or a key file that is named but cannot
// be read or has the wrong size, refuses the start; an unset one leaves proxy
// mode off.
func aiProxyFlags(str func(name, def string) *string, boolean func(name string, def bool) *bool) func(ctx context.Context) (AIProxy, error) {
	guestURL := str(AIProxyGuestURLFlag, "")
	keyFile := str(AIProxyPlaceholderKeyFlag, "")
	listen := str(AIProxyListenFlag, "")
	cert := str("aiproxy.tls-cert-file", "")
	key := str("aiproxy.tls-key-file", "")
	testOrigins := str(AIProxyTestOriginsFlag, "")
	allowPrivate := boolean(AIProxyAllowPrivateCustomAPIsFlag, false)
	return func(ctx context.Context) (AIProxy, error) {
		a := AIProxy{GuestURL: *guestURL, PlaceholderKeyFile: *keyFile, Listen: *listen, TLSCertFile: *cert, TLSKeyFile: *key,
			AllowPrivateCustomAPIs: *allowPrivate}
		origins, err := ParseTestOrigins(*testOrigins)
		if err != nil {
			return AIProxy{}, err
		}
		a.TestOrigins = origins
		if a.GuestURL != "" {
			if err := credprofiles.ValidateProxyGuestURL(a.GuestURL); err != nil {
				return AIProxy{}, fmt.Errorf("config: %s: %w", AIProxyGuestURLFlag, err)
			}
		}
		if a.PlaceholderKeyFile == "" {
			return a, nil
		}
		if err := ctx.Err(); err != nil {
			return AIProxy{}, err
		}
		raw, err := os.ReadFile(a.PlaceholderKeyFile)
		if err != nil {
			return AIProxy{}, fmt.Errorf("config: %s: read file: %w", AIProxyPlaceholderKeyFlag, err)
		}
		if len(raw) != credprofiles.PlaceholderKeySize {
			return AIProxy{}, fmt.Errorf("config: %s: file must contain exactly %d bytes, got %d",
				AIProxyPlaceholderKeyFlag, credprofiles.PlaceholderKeySize, len(raw))
		}
		a.PlaceholderKey = raw
		return a, nil
	}
}

// addConfiguredAIProxy adds the aiproxy role to the roles that -roles all
// selected when -aiproxy.listen is set: an install without the proxy keeps
// starting without binding its port. Naming the role explicitly needs the
// address.
func (c *Config) addConfiguredAIProxy(roles string) {
	if strings.TrimSpace(roles) == RolesAll && c.AIProxy.Listen != "" {
		c.Roles[RoleAIProxy] = true
	}
}

// validateAIProxyRole checks what only a process running the aiproxy role
// needs: an address, and TLS unless the address is loopback.
func (c *Config) validateAIProxyRole() error {
	if err := tlsPair("aiproxy", c.AIProxy.TLSCertFile, c.AIProxy.TLSKeyFile); err != nil {
		return err
	}
	if !c.Roles.Has(RoleAIProxy) {
		return nil
	}
	if c.AIProxy.Listen == "" {
		return errors.New("config: role aiproxy needs -" + AIProxyListenFlag + " or BBRAFT_AIPROXY_LISTEN")
	}
	if err := listenAddr(AIProxyListenFlag, c.AIProxy.Listen); err != nil {
		return err
	}
	if c.AIProxy.TLSCertFile == "" {
		loopback, err := loopbackHost(AIProxyListenFlag, c.AIProxy.Listen)
		if err != nil {
			return err
		}
		if !loopback {
			return errors.New("config: " + AIProxyListenFlag + ": TLS is required off loopback; set -aiproxy.tls-cert-file/-aiproxy.tls-key-file")
		}
	}
	return nil
}
