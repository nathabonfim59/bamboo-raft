package config

import (
	"fmt"
	"net/netip"
	"strings"
)

// Defaults for the api role's per-IP request limit.
const (
	// DefaultIPRateLimit is the -server.ip-rate-limit default: requests one
	// client address may make inside the 60-second sliding window. Zero
	// disables the limiter.
	DefaultIPRateLimit = 10000
	// DefaultIPRateLimitTracked is the -server.ip-rate-limit-tracked
	// default: how many client addresses the limiter holds at once.
	DefaultIPRateLimitTracked = 100000
	// DefaultEventStreamsPerAccount is the -server.event-streams-per-account
	// default: open GET /events/stream streams one account may hold on one
	// api instance.
	DefaultEventStreamsPerAccount = 16
	// DefaultEventStreamsMax is the -server.event-streams-max default: open
	// event streams of one api instance.
	DefaultEventStreamsMax = 1000
)

// parseTrustedProxies parses the -server.trusted-proxies comma-separated
// CIDR list. An empty value yields nil: no peer is trusted and
// X-Forwarded-For is ignored entirely.
func parseTrustedProxies(raw string) ([]netip.Prefix, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	var out []netip.Prefix
	for cidr := range strings.SplitSeq(raw, ",") {
		prefix, err := netip.ParsePrefix(strings.TrimSpace(cidr))
		if err != nil {
			return nil, fmt.Errorf("config: server.trusted-proxies: %q is not a CIDR", cidr)
		}
		out = append(out, prefix.Masked())
	}
	return out, nil
}
