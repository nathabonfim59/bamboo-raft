package api_test

// GET /api/v1/caller-address answers the address the per-IP limit counts: the
// TCP peer, or behind a trusted proxy the forwarded client. A header from a
// peer outside the trusted prefixes is never read.

import (
	"encoding/json/v2"
	"net/http"
	"net/netip"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

func TestCallerAddress(t *testing.T) {
	validators := coreCompatValidators(t)
	trusted := []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8"), netip.MustParsePrefix("fd00::/8")}
	tests := []struct {
		name    string
		trusted []netip.Prefix
		peer    string
		forward []string // X-Forwarded-For lines
		want    *string
	}{
		{"direct client", nil, "203.0.113.9:4000", nil, new("203.0.113.9")},
		{"direct client, no port", nil, "203.0.113.9", nil, new("203.0.113.9")},
		{"direct IPv6 client", nil, "[2001:db8::9]:4000", nil, new("2001:db8::9")},
		{"IPv4 in IPv6 form is IPv4", nil, "[::ffff:203.0.113.9]:4000", nil, new("203.0.113.9")},
		{"forged header, no trusted proxy", nil, "203.0.113.9:4000", []string{"198.51.100.1"}, new("203.0.113.9")},
		{"forged header, peer outside the trusted prefixes", trusted, "203.0.113.9:4000", []string{"198.51.100.1"}, new("203.0.113.9")},
		{"through a trusted proxy", trusted, "10.0.0.5:4000", []string{"203.0.113.7"}, new("203.0.113.7")},
		{"through a trusted proxy, IPv6 client", trusted, "10.0.0.5:4000", []string{"2001:db8::7"}, new("2001:db8::7")},
		{"through two trusted hops", trusted, "10.0.0.5:4000", []string{"203.0.113.7, 10.0.0.9"}, new("203.0.113.7")},
		{"client forges a hop behind the proxy", trusted, "10.0.0.5:4000", []string{"198.51.100.1, 203.0.113.7"}, new("203.0.113.7")},
		{"trusted proxy without the header", trusted, "10.0.0.5:4000", nil, new("10.0.0.5")},
		{"trusted proxy, malformed entry", trusted, "10.0.0.5:4000", []string{"not-an-address"}, new("10.0.0.5")},
		{"unreadable peer", nil, "not-an-address", nil, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler := api.NewCallerAddressHandler(api.CallerAddressOptions{TrustedProxies: tt.trusted})
			request := coreCompatRequest(http.MethodGet, api.PathCallerAddress, "", coreCompatOwner)
			request.RemoteAddr = tt.peer
			for _, line := range tt.forward {
				request.Header.Add("X-Forwarded-For", line)
			}
			recorder := coreCompatServe(handler, request)
			coreCompatAssert(t, validators, "getCallerAddress", http.StatusOK, recorder)
			var body struct {
				OK      bool    `json:"ok"`
				Type    string  `json:"type"`
				Address *string `json:"address"`
			}
			if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
				t.Fatalf("body: %v (%s)", err, recorder.Body)
			}
			if !body.OK || body.Type != api.TypeCallerAddress {
				t.Fatalf("envelope = %+v, want ok and type %s", body, api.TypeCallerAddress)
			}
			switch {
			case tt.want == nil && body.Address != nil:
				t.Fatalf("address = %q, want null", *body.Address)
			case tt.want != nil && (body.Address == nil || *body.Address != *tt.want):
				t.Fatalf("address = %v, want %q (body %s)", body.Address, *tt.want, recorder.Body)
			}
		})
	}
}

// TestCallerAddressNullIsExplicit: an address that cannot be told is a JSON
// null, not a missing member, as the document requires.
func TestCallerAddressNullIsExplicit(t *testing.T) {
	handler := api.NewCallerAddressHandler(api.CallerAddressOptions{})
	request := coreCompatRequest(http.MethodGet, api.PathCallerAddress, "", coreCompatOwner)
	request.RemoteAddr = "not-an-address"
	recorder := coreCompatServe(handler, request)
	var body map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatalf("body: %v", err)
	}
	if value, present := body["address"]; !present || value != nil {
		t.Fatalf("address member = %v (present %v), want an explicit null", value, present)
	}
}

func TestCallerAddressNeedsAnIdentity(t *testing.T) {
	validators := coreCompatValidators(t)
	handler := api.NewCallerAddressHandler(api.CallerAddressOptions{})
	request := coreCompatRequest(http.MethodGet, api.PathCallerAddress, "", "")
	coreCompatAssert(t, validators, "getCallerAddress", http.StatusUnauthorized, coreCompatServe(handler, request))
}

// TestCallerAddressTrustedProxiesAreCopied: the handler keeps its own copy of
// the prefixes, so a later change of the caller's slice cannot widen the
// trust.
func TestCallerAddressTrustedProxiesAreCopied(t *testing.T) {
	trusted := []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")}
	handler := api.NewCallerAddressHandler(api.CallerAddressOptions{TrustedProxies: trusted})
	trusted[0] = netip.MustParsePrefix("0.0.0.0/0")
	request := coreCompatRequest(http.MethodGet, api.PathCallerAddress, "", coreCompatOwner)
	request.RemoteAddr = "203.0.113.9:4000"
	request.Header.Set("X-Forwarded-For", "198.51.100.1")
	recorder := coreCompatServe(handler, request)
	var body struct {
		Address string `json:"address"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatalf("body: %v", err)
	}
	if body.Address != "203.0.113.9" {
		t.Fatalf("address = %q, want the peer's 203.0.113.9", body.Address)
	}
}
