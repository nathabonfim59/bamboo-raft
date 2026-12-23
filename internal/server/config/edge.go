package config

import (
	"errors"
	"fmt"
	"net/netip"
	"strings"
)

// Edge holds the public names of hosted ports and the edge role's settings.
type Edge struct {
	// Domain is the domain hosted ports are served under, such as
	// on.example.com (-edge.domain): a port is reached at
	// <subdomain>-<port>.<Domain>. Empty disables port hosting.
	Domain string
	// URLPort is the port written into hosted URLs (-edge.url-port, default
	// 443, which is left out of them).
	URLPort int
	// Listen is the edge role's host:port (-edge.listen, default
	// 127.0.0.1:8443).
	Listen string
	// APIHost is the lowercase host name under which the edge also serves the
	// API (-edge.api-host). Empty serves hosted ports only.
	APIHost string
	// APIUpstream is the loopback host:port of the api role's plain HTTP
	// listener (-edge.api-upstream). Required with APIHost.
	APIUpstream string
	// TLSMode is how the edge listener uses TLS (-edge.tls-mode):
	// [EdgeTLSStatic] and [EdgeTLSACME] serve TLS, [EdgeTLSOff] serves plain
	// HTTP and is limited to a loopback listen. Empty serves TLS with a
	// certificate the embedding program supplies.
	TLSMode string
	// EdgeTLS configures where the certificate comes from.
	EdgeTLS
}

// DefaultEdgeURLPort is the HTTPS port hosted URLs use unless configured.
const DefaultEdgeURLPort = 443

// DefaultEdgeListen is the edge role's default listen address.
const DefaultEdgeListen = "127.0.0.1:8443"

// EdgeTLSOff is the -edge.tls-mode value that serves plain HTTP, for tests and
// for a TLS terminator on the same host.
const EdgeTLSOff = "off"

// maxEdgeDomainLength leaves room in a 253-byte DNS name for the longest
// label put in front of the domain.
const maxEdgeDomainLength = 253 - 64

// edgeFlags registers the edge flags through Load's helpers and returns the
// reader of their parsed values.
func edgeFlags(str func(name, def string) *string, num func(name string, def int) *int) func() Edge {
	domain := str("edge.domain", "")
	urlPort := num("edge.url-port", DefaultEdgeURLPort)
	listen := str("edge.listen", DefaultEdgeListen)
	apiHost := str("edge.api-host", "")
	apiUpstream := str("edge.api-upstream", "")
	tlsMode := str("edge.tls-mode", "")
	certificates := edgeTLSFlags(str)
	return func() Edge {
		return Edge{
			EdgeTLS:     certificates(),
			Domain:      *domain,
			URLPort:     *urlPort,
			Listen:      *listen,
			APIHost:     *apiHost,
			APIUpstream: *apiUpstream,
			TLSMode:     *tlsMode,
		}
	}
}

// skipUnconfiguredEdge removes the edge from the roles that -roles all
// selected when there is no domain to serve, so installations without port
// hosting keep starting. Naming the edge role explicitly still needs one.
func (c *Config) skipUnconfiguredEdge(roles string) {
	if strings.TrimSpace(roles) == RolesAll && c.Edge.Domain == "" {
		delete(c.Roles, RoleEdge)
		c.EdgeSkipped = true
	}
}

// validateEdgeRole checks what only a process running the edge needs.
func (c *Config) validateEdgeRole() error {
	if !c.Roles.Has(RoleEdge) {
		return nil
	}
	if c.Edge.Domain == "" {
		return errors.New("config: role edge needs -edge.domain or BBRAFT_EDGE_DOMAIN")
	}
	if c.Edge.Listen == "" {
		return errors.New("config: role edge needs -edge.listen")
	}
	return c.Edge.validateCertificateSource()
}

// validate checks the edge settings. A zero URLPort is accepted only without
// a domain, and an empty Listen only without the edge role, for a Config that
// was assembled without Load.
func (e Edge) validate() error {
	if e.Domain != "" || e.URLPort != 0 {
		if e.URLPort < 1 || e.URLPort > 65535 {
			return errors.New("config: edge.url-port must be 1-65535")
		}
	}
	if e.Domain != "" && !lowercaseDNSName(e.Domain) {
		return errors.New("config: edge.domain must be a lowercase DNS name such as on.example.com, without a scheme, port, wildcard or trailing dot")
	}
	if e.Listen != "" {
		if err := listenAddr("edge.listen", e.Listen); err != nil {
			return err
		}
	}
	if e.APIHost != "" {
		if !lowercaseDNSName(e.APIHost) {
			return errors.New("config: edge.api-host must be a lowercase DNS name such as api.example.com, without a scheme, port or trailing dot")
		}
		if e.APIUpstream == "" {
			return errors.New("config: edge.api-host needs -edge.api-upstream, the loopback address of the api role")
		}
	}
	if e.APIUpstream != "" {
		if err := dialAddr("edge.api-upstream", e.APIUpstream); err != nil {
			return err
		}
		// The passthrough is plain HTTP carrying API keys.
		if !loopbackDial(e.APIUpstream) {
			return errors.New("config: edge.api-upstream is plain HTTP and is limited to loopback")
		}
	}
	switch e.TLSMode {
	case "", EdgeTLSStatic, EdgeTLSACME: // see validateCertificateSource
	case EdgeTLSOff:
		loopback, err := loopbackHost("edge.listen", e.Listen)
		if err != nil {
			return err
		}
		if !loopback {
			return errors.New("config: edge.tls-mode=off is limited to a loopback -edge.listen")
		}
	default:
		return fmt.Errorf("config: edge.tls-mode %q is not supported; use %q, %q or %q", e.TLSMode, EdgeTLSACME, EdgeTLSStatic, EdgeTLSOff)
	}
	return nil
}

// lowercaseDNSName reports whether name is at least two dot-separated labels
// of lowercase letters, digits and inner hyphens, and not an IP address.
func lowercaseDNSName(name string) bool {
	if len(name) > maxEdgeDomainLength || !strings.Contains(name, ".") {
		return false
	}
	if _, err := netip.ParseAddr(name); err == nil {
		return false
	}
	for label := range strings.SplitSeq(name, ".") {
		if label == "" || len(label) > 63 || strings.HasPrefix(label, "-") || strings.HasSuffix(label, "-") {
			return false
		}
		if strings.Trim(label, "abcdefghijklmnopqrstuvwxyz0123456789-") != "" {
			return false
		}
	}
	return true
}
