package config

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
)

// API holds the api role's request settings (the -api.* flags).
type API struct {
	// OrgHeaderAliases are extra names of the header that picks the wallet of a
	// request (-api.org-header-aliases), next to the built-in X-Bbraft-Org.
	// Each is in canonical header form. Empty by default: the built-in name
	// only.
	OrgHeaderAliases []string
	// SecondsPerDollar is the price of machine time (-api.seconds-per-dollar):
	// the billable seconds one dollar buys. Zero, the default, is no price:
	// usage and cost answer their seconds, and 0 dollars.
	SecondsPerDollar int
	// SnapshotDownload (-api.snapshot-download) lets the snapshot download
	// answer signed URLs of the object store. The URLs show whoever may read a
	// snapshot the store's endpoint, bucket, access key id and object keys, so
	// the default is off: the route answers 409 download_unavailable.
	SnapshotDownload bool
}

// parseOrgHeaderAliases parses the -api.org-header-aliases comma-separated list
// of header names. Blank entries are skipped, a name that is not an HTTP header
// token is an error, and a name repeated (in any case) is kept once.
func parseOrgHeaderAliases(raw string) ([]string, error) {
	var out []string
	for name := range strings.SplitSeq(raw, ",") {
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		if !isHeaderToken(name) {
			return nil, fmt.Errorf("config: api.org-header-aliases: %q is not a header name", name)
		}
		canonical := http.CanonicalHeaderKey(name)
		if !slices.Contains(out, canonical) {
			out = append(out, canonical)
		}
	}
	return out, nil
}

// isHeaderToken reports whether s is a non-empty RFC 9110 token, the form of a
// header field name.
func isHeaderToken(s string) bool {
	if s == "" {
		return false
	}
	for _, c := range []byte(s) {
		switch {
		case c >= '0' && c <= '9', c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z':
		case strings.IndexByte("!#$%&'*+-.^_`|~", c) >= 0:
		default:
			return false
		}
	}
	return true
}
