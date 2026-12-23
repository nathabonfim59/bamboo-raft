package webhooks_test

import (
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/webhooks"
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
			got, err := webhooks.NormalizeURL(tt.url, false)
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
				if got, err := webhooks.NormalizeURL(tt.url, allow); err == nil {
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
			if got, err := webhooks.NormalizeURL(url, false); err == nil {
				t.Fatalf("accepted as %q", got)
			}
			if _, err := webhooks.NormalizeURL(url, true); err != nil {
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
			if got, err := webhooks.NormalizeURL(tt.url, false); (err == nil) != tt.public {
				t.Fatalf("NormalizeURL(%q, false) = %q, %v", tt.url, got, err)
			}
			got, err := webhooks.NormalizeURL(tt.url, true)
			if err != nil || got != tt.want {
				t.Fatalf("NormalizeURL(%q, true) = %q, %v; want %q", tt.url, got, err, tt.want)
			}
		})
	}
}

// TestNormalizeURLEmbeddedIPv4: an IPv6 address that carries an IPv4 address
// (mapped, NAT64, 6to4) is judged by the IPv4 inside it; Teredo and the NAT64
// prefix for local use are refused whatever they carry. The refused ones are also refused as URL literals.
// (The address check itself is TestPublicAddrEmbeddedIPv4 in internal/outbound.)
func TestNormalizeURLEmbeddedIPv4(t *testing.T) {
	tests := []struct {
		name, addr string
		public     bool
	}{
		// Private, loopback, link-local and carrier-grade NAT, each wrapped.
		{"mapped 10/8", "::ffff:10.1.2.3", false},
		{"mapped loopback", "::ffff:127.0.0.1", false},
		{"mapped metadata", "::ffff:169.254.169.254", false},
		{"mapped cgnat", "::ffff:100.64.0.1", false},
		{"nat64 10/8", "64:ff9b::a01:203", false},
		{"nat64 loopback", "64:ff9b::7f00:1", false},
		{"nat64 metadata", "64:ff9b::a9fe:a9fe", false},
		{"nat64 cgnat", "64:ff9b::6440:1", false},
		{"nat64 unspecified", "64:ff9b::", false},
		{"nat64 local-use 10/8", "64:ff9b:1::a01:203", false},
		{"nat64 local-use loopback", "64:ff9b:1::7f00:1", false},
		{"nat64 local-use metadata", "64:ff9b:1::a9fe:a9fe", false},
		{"nat64 local-use cgnat", "64:ff9b:1::6440:1", false},
		{"nat64 local-use deep prefix", "64:ff9b:1:abcd::a01:203", false},
		{"6to4 10/8", "2002:a01:203::1", false},
		{"6to4 loopback", "2002:7f00:1::1", false},
		{"6to4 metadata", "2002:a9fe:a9fe::1", false},
		{"6to4 cgnat", "2002:6440:1::1", false},
		{"6to4 192.168/16", "2002:c0a8:101::", false},
		{"teredo", "2001:0:4136:e378:8000:63bf:3fff:fdd2", false},
		{"teredo short", "2001::1", false},
		{"teredo around a public address", "2001:0:808:808::1", false},
		{"nat64 local-use around a public address", "64:ff9b:1::808:808", false},
		{"nat64 local-use 10.0.0.1 under the /48", "64:ff9b:1:a00:0:100:808:808", false},
		// Public inside, allowed.
		{"mapped public", "::ffff:8.8.8.8", true},
		{"nat64 public", "64:ff9b::808:808", true},
		{"6to4 public", "2002:808:808::1", true},
		{"6to4 public 1.1.1.1", "2002:101:101::", true},
		// Plain IPv6 stays as it was.
		{"public ipv6", "2606:4700::1111", true},
		{"documentation ipv6", "2001:db8::1", true},
		{"next to teredo", "2001:1::1", true},
		{"next to 6to4", "2003::1", true},
		{"next to nat64", "64:ff9a::1", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			url := "https://[" + tt.addr + "]/hook"
			_, err := webhooks.NormalizeURL(url, false)
			if (err == nil) != tt.public {
				t.Fatalf("NormalizeURL(%q, false) error = %v, want accepted=%v", url, err, tt.public)
			}
			if _, err := webhooks.NormalizeURL(url, true); err != nil {
				t.Fatalf("refused with private targets allowed: %v", err)
			}
		})
	}
}

// TestNormalizeURLTexts: the text the API shows for each refusal, as literals.
func TestNormalizeURLTexts(t *testing.T) {
	tests := []struct {
		name, url string
		allow     bool
		want      string
	}{
		{"relative", "/hook", false, "url must be an absolute https URL"},
		{"bad port with private targets", "https://example.com:0/hook", true, "url must be an absolute https URL"},
		{"too long", "https://example.com/" + strings.Repeat("a", 2048), false, "url must be at most 2048 characters"},
		{"http", "http://example.com/hook", false, "url must use https"},
		{"port", "https://example.com:8443/hook", false, "url must use port 443"},
		{"port 4318", "https://example.com:4318/hook", false, "url must use port 443"},
		{"userinfo", "https://someone@example.com/hook", false, "url must not contain a user name or password"},
		{"fragment", "https://example.com/hook#x", false, "url must not contain a fragment"},
		{"host", "https://bücher.example.com/", false, "url host must be an ASCII host name or an IP address"},
		{"private", "https://10.0.0.1/hook", false, "url must point to a public address"},
		{"local name", "https://printer.local/hook", false, "url must point to a public address"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := webhooks.NormalizeURL(tt.url, tt.allow)
			if err == nil || err.Error() != tt.want {
				t.Fatalf("NormalizeURL(%q, %v) error = %v, want %q", tt.url, tt.allow, err, tt.want)
			}
		})
	}
}
