package outbound_test

import (
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/outbound"
)

func TestNormalizeURL(t *testing.T) {
	tests := []struct{ name, url, want string }{
		{"plain", "https://example.com/hook", "https://example.com/hook"},
		{"default port removed", "https://example.com:443/x", "https://example.com/x"},
		{"empty port removed", "https://example.com:/x", "https://example.com/x"},
		{"scheme and host lowered", "HTTPS://Example.COM:443/Path?Q=A%2Fb", "https://example.com/Path?Q=A%2Fb"},
		{"no path", "https://example.com", "https://example.com"},
		{"query without path", "https://example.com?a=1", "https://example.com?a=1"},
		{"public address", "https://203.0.113.7/h", "https://203.0.113.7/h"},
		{"public ipv6", "https://[2001:DB8::1]:443/h", "https://[2001:db8::1]/h"},
		{"name that only looks local", "https://localhost.example.com/", "https://localhost.example.com/"},
		{"idn in its xn-- form", "https://XN--bcher-kva.example.com/h", "https://xn--bcher-kva.example.com/h"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := (outbound.Rules{}).NormalizeURL(tt.url)
			if err != nil || got != tt.want {
				t.Fatalf("NormalizeURL(%q) = %q, %v; want %q", tt.url, got, err, tt.want)
			}
		})
	}
}

// TestNormalizeURLRefusesAlways: these are refused with private targets
// allowed too.
func TestNormalizeURLRefusesAlways(t *testing.T) {
	tests := []struct{ name, url string }{
		{"empty", ""},
		{"relative", "/hook"},
		{"no scheme", "example.com/hook"},
		{"opaque", "https:example.com"},
		{"no host", "https:///hook"},
		{"only a port", "https://:443/hook"},
		{"http", "http://example.com/hook"},
		{"port zero", "https://example.com:0/hook"},
		{"port out of range", "https://example.com:65536/hook"},
		{"port with leading zero", "https://example.com:08443/hook"},
		{"userinfo", "https://someone@example.com/hook"},
		{"fragment", "https://example.com/hook#x"},
		{"empty fragment", "https://example.com/hook#"},
		{"space in host", "https://exa mple.com/"},
		{"non ascii host", "https://ｌocalhost/"},
		// Unicode case mapping turns these into the ASCII letters k and i.
		{"kelvin sign", "https://Kube.example.com/"},
		{"dotted capital I", "https://gİt.example.com/"},
		{"full-width dot", "https://git。example.com/"},
		{"idn", "https://bücher.example.com/"},
		{"escaped host", "https://%6cocalhost/"},
		{"zone", "https://[fe80::1%25eth0]/"},
		{"short ipv4", "https://127.1/"},
		{"decimal ipv4", "https://2130706433/"},
		{"hex ipv4", "https://0x7f000001/"},
		{"too long", "https://example.com/" + strings.Repeat("a", 2048)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, allow := range []bool{false, true} {
				if got, err := (outbound.Rules{AllowPrivate: allow}).NormalizeURL(tt.url); err == nil {
					t.Fatalf("allowPrivate=%v: accepted as %q", allow, got)
				}
			}
		})
	}
}

func TestNormalizeURLPrivateTargets(t *testing.T) {
	for _, host := range []string{
		"10.0.0.1", "172.16.0.1", "192.168.1.1", "127.0.0.1", "[::1]", "100.64.0.1", "100.127.255.254",
		"169.254.169.254", "0.0.0.0", "0.1.2.3", "224.0.0.1", "255.255.255.255",
		"[::]", "[fe80::1]", "[fc00::1]", "[fd12::1]", "[ff02::1]", "[::ffff:127.0.0.1]", "[::ffff:10.0.0.1]",
		"localhost", "LocalHost", "localhost.", "a.localhost", "printer.local", "a.internal", "a.internal.",
	} {
		t.Run(host, func(t *testing.T) {
			url := "https://" + host + "/hook"
			if got, err := (outbound.Rules{}).NormalizeURL(url); err == nil {
				t.Fatalf("accepted as %q", got)
			}
			if _, err := (outbound.Rules{AllowPrivate: true}).NormalizeURL(url); err != nil {
				t.Fatalf("refused with private targets allowed: %v", err)
			}
		})
	}
}

// TestNormalizeURLPorts: a port other than 443 is refused unless private
// targets are allowed, and then it is kept.
func TestNormalizeURLPorts(t *testing.T) {
	tests := []struct {
		name, url, want string
		// public: the URL is accepted without the flag too.
		public bool
	}{
		{"name", "https://example.com:8443/hook", "https://example.com:8443/hook", false},
		{"loopback", "https://127.0.0.1:38211/h?x=1", "https://127.0.0.1:38211/h?x=1", false},
		{"ipv6", "https://[::1]:8443", "https://[::1]:8443", false},
		{"443 still dropped", "https://Example.com:443/h", "https://example.com/h", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got, err := (outbound.Rules{}).NormalizeURL(tt.url); (err == nil) != tt.public {
				t.Fatalf("NormalizeURL(%q, false) = %q, %v", tt.url, got, err)
			}
			got, err := (outbound.Rules{AllowPrivate: true}).NormalizeURL(tt.url)
			if err != nil || got != tt.want {
				t.Fatalf("NormalizeURL(%q, true) = %q, %v; want %q", tt.url, got, err, tt.want)
			}
		})
	}
}
