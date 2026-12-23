package edge

import (
	"strconv"
	"strings"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// routeKind is what a request's Host names.
type routeKind uint8

const (
	kindUnknown routeKind = iota
	kindPort
	kindDesktop
	kindBrowser
	kindAPI
)

// String is the kind as the access log writes it.
func (k routeKind) String() string {
	switch k {
	case kindPort:
		return "port"
	case kindDesktop:
		return "desktop"
	case kindBrowser:
		return "browser"
	case kindAPI:
		return "api"
	default:
		return "unknown"
	}
}

// The label suffixes of the desktop and browser-only view routes.
const (
	desktopSuffix = "desktop"
	browserSuffix = "browser"
)

// hostTarget is a parsed Host. subdomain is set for port, desktop and browser routes,
// port only for port routes.
type hostTarget struct {
	kind      routeKind
	subdomain string
	port      int
}

// parseHost reads a request's Host: the API host, <sub>-<port>.<domain> or
// <sub>-desktop.<domain>, <sub>-browser.<domain>, in any letter case and with or without a :port.
// Everything else is unknown.
func (s *Server) parseHost(hostport string) hostTarget {
	host := strings.ToLower(hostport)
	if name, port, ok := strings.CutLast(host, ":"); ok {
		if !allDigits(port) {
			return hostTarget{}
		}
		host = name
	}
	if s.apiHost != "" && host == s.apiHost {
		return hostTarget{kind: kindAPI}
	}
	label, ok := strings.CutSuffix(host, "."+s.domain)
	if !ok || strings.Contains(label, ".") {
		return hostTarget{}
	}
	subdomain, suffix, ok := strings.CutLast(label, "-")
	if !ok || db.ValidateSubdomain(subdomain) != nil {
		return hostTarget{}
	}
	switch suffix {
	case desktopSuffix:
		return hostTarget{kind: kindDesktop, subdomain: subdomain}
	case browserSuffix:
		return hostTarget{kind: kindBrowser, subdomain: subdomain}
	}
	// Digits only, without a leading zero, so a port has exactly one name.
	if !allDigits(suffix) || suffix[0] == '0' {
		return hostTarget{}
	}
	port, err := strconv.Atoi(suffix)
	if err != nil || port > 65535 {
		return hostTarget{}
	}
	return hostTarget{kind: kindPort, subdomain: subdomain, port: port}
}

// allDigits reports whether s is nonempty ASCII decimal digits.
func allDigits(s string) bool {
	return s != "" && strings.Trim(s, "0123456789") == ""
}
