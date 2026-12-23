package api_test

import (
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// clientIPCase is one X-Forwarded-For chain scenario.
type clientIPCase struct {
	name    string
	remote  string
	xff     []string // full header lines, in order
	trusted []string
	want    string
}

func TestClientAddr(t *testing.T) {
	cases := []clientIPCase{
		{
			name:   "no trusted proxies ignores XFF entirely",
			remote: "203.0.113.7:4321",
			xff:    []string{"198.51.100.9"},
			want:   "203.0.113.7",
		},
		{
			name:    "untrusted peer ignores XFF",
			remote:  "203.0.113.7:4321",
			xff:     []string{"198.51.100.9"},
			trusted: []string{"10.0.0.0/8"},
			want:    "203.0.113.7",
		},
		{
			name:    "one trusted proxy",
			remote:  "10.0.0.1:1234",
			xff:     []string{"203.0.113.9"},
			trusted: []string{"10.0.0.0/8"},
			want:    "203.0.113.9",
		},
		{
			name:    "chain with several trusted hops",
			remote:  "10.0.0.2:1234",
			xff:     []string{"198.51.100.5, 10.0.0.3, 10.0.0.4"},
			trusted: []string{"10.0.0.0/8"},
			want:    "198.51.100.5",
		},
		{
			name:    "spoofed leftmost entry never reached",
			remote:  "10.0.0.2:1234",
			xff:     []string{"9.9.9.9, 198.51.100.5, 10.0.0.4"},
			trusted: []string{"10.0.0.0/8"},
			want:    "198.51.100.5",
		},
		{
			name:    "malformed middle entry ends at last good",
			remote:  "10.0.0.2:1234",
			xff:     []string{"198.51.100.5, not-an-ip, 10.0.0.4"},
			trusted: []string{"10.0.0.0/8"},
			want:    "10.0.0.4",
		},
		{
			name:    "malformed rightmost falls back to peer",
			remote:  "10.0.0.2:1234",
			xff:     []string{"203.0.113.9, junk"},
			trusted: []string{"10.0.0.0/8"},
			want:    "10.0.0.2",
		},
		{
			name:    "IPv6 peer and entry",
			remote:  "[2001:db8::1]:1234",
			xff:     []string{"2001:db8::99"},
			trusted: []string{"2001:db8::/32"},
			want:    "2001:db8::99",
		},
		{
			name:    "IPv4-mapped entry folds to v4",
			remote:  "10.0.0.2:1234",
			xff:     []string{"::ffff:203.0.113.9"},
			trusted: []string{"10.0.0.0/8"},
			want:    "203.0.113.9",
		},
		{
			name:    "multiple header lines walk right across all",
			remote:  "10.0.0.2:1234",
			xff:     []string{"203.0.113.9, 10.0.0.3", "10.0.0.4"},
			trusted: []string{"10.0.0.0/8"},
			want:    "203.0.113.9",
		},
		{
			name:    "all entries trusted returns leftmost hop",
			remote:  "10.0.0.2:1234",
			xff:     []string{"10.0.0.3, 10.0.0.4"},
			trusted: []string{"10.0.0.0/8"},
			want:    "10.0.0.3",
		},
		{
			name:    "remote addr without port",
			remote:  "10.0.0.2",
			xff:     []string{"203.0.113.9"},
			trusted: []string{"10.0.0.0/8"},
			want:    "203.0.113.9",
		},
		{
			name:    "bracketed IPv6 entry",
			remote:  "10.0.0.2:1234",
			xff:     []string{"[2001:db8::77]"},
			trusted: []string{"10.0.0.0/8"},
			want:    "2001:db8::77",
		},
		{
			name:    "trusted v4-mapped peer still trusts",
			remote:  "[::ffff:10.0.0.9]:1234",
			xff:     []string{"203.0.113.9"},
			trusted: []string{"10.0.0.0/8"},
			want:    "203.0.113.9",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var trusted []netip.Prefix
			for _, cidr := range tc.trusted {
				trusted = append(trusted, netip.MustParsePrefix(cidr).Masked())
			}
			r := httptest.NewRequest(http.MethodGet, "/api/v1/me", nil)
			r.RemoteAddr = tc.remote
			if len(tc.xff) > 0 {
				r.Header["X-Forwarded-For"] = tc.xff
			}
			got := api.ClientAddr(r, trusted)
			if got.String() != tc.want {
				t.Errorf("ClientAddr = %s, want %s", got, tc.want)
			}
		})
	}
}
