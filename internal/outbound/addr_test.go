package outbound_test

import (
	"net/netip"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/outbound"
)

func TestPublicAddr(t *testing.T) {
	for _, public := range []string{"1.1.1.1", "100.63.255.255", "100.128.0.1", "2001:db8::1"} {
		if !outbound.PublicAddr(netip.MustParseAddr(public)) {
			t.Errorf("%s is not public", public)
		}
	}
}

// TestPublicAddrZone: a zone does not hide the wrapped address.
func TestPublicAddrZone(t *testing.T) {
	for _, s := range []string{"64:ff9b::a01:203%eth0", "2002:a01:203::1%eth0", "2001::1%eth0"} {
		if outbound.PublicAddr(netip.MustParseAddr(s)) {
			t.Errorf("%s is public", s)
		}
	}
}

// TestPublicAddrEmbeddedIPv4: an IPv6 address that carries an IPv4 address
// (mapped, NAT64, 6to4) is judged by the IPv4 inside it; Teredo and the NAT64
// prefix for local use are refused whatever they carry. The refused ones are also refused as URL literals.
func TestPublicAddrEmbeddedIPv4(t *testing.T) {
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
		// The local-use NAT64 prefix is refused whole: where its IPv4 address is
		// depends on a length only its network knows. This one stands for 10.0.0.1
		// under the /48, while its last 32 bits read 8.8.8.8.
		{"nat64 local-use 10.0.0.1 under the /48", "64:ff9b:1:a00:0:100:808:808", false},
		{"nat64 local-use around a public address", "64:ff9b:1::808:808", false},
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
			addr := netip.MustParseAddr(tt.addr)
			if got := outbound.PublicAddr(addr); got != tt.public {
				t.Fatalf("PublicAddr(%s) = %v, want %v", tt.addr, got, tt.public)
			}
			url := "https://[" + tt.addr + "]/hook"
			_, err := (outbound.Rules{}).NormalizeURL(url)
			if (err == nil) != tt.public {
				t.Fatalf("NormalizeURL(%q, false) error = %v, want accepted=%v", url, err, tt.public)
			}
			if _, err := (outbound.Rules{AllowPrivate: true}).NormalizeURL(url); err != nil {
				t.Fatalf("refused with private targets allowed: %v", err)
			}
		})
	}
}

// TestPublicAddrRefusedRanges: the first, an inner and the last address of each
// special range are refused, as an address and as a URL literal, and so are the
// IPv4 ones inside an IPv6 address. The neighbours just outside are public, except
// where another refused range begins there.
func TestPublicAddrRefusedRanges(t *testing.T) {
	tests := []struct {
		prefix             string
		first, inner, last string
		before, after      string // the neighbours; empty: refused for another reason, or none
	}{
		{"0.0.0.0/8", "0.0.0.0", "0.1.2.3", "0.255.255.255", "", "1.0.0.0"},
		{"100.64.0.0/10", "100.64.0.0", "100.100.1.1", "100.127.255.255", "100.63.255.255", "100.128.0.0"},
		{"192.0.0.0/24", "192.0.0.0", "192.0.0.170", "192.0.0.255", "191.255.255.255", "192.0.1.0"},
		{"192.88.99.0/24", "192.88.99.0", "192.88.99.1", "192.88.99.255", "192.88.98.255", "192.88.100.0"},
		{"198.18.0.0/15", "198.18.0.0", "198.19.0.1", "198.19.255.255", "198.17.255.255", "198.20.0.0"},
		{"240.0.0.0/4", "240.0.0.0", "250.1.2.3", "255.255.255.255", "", ""}, // before it: multicast
		{"::/96", "::", "::808:808", "::ffff:ffff", "", "::1:0:0"},
		{"::ffff:0:0:0/96", "::ffff:0:0:0", "::ffff:0:808:808", "::ffff:0:ffff:ffff", "::fffe:ffff:ffff:ffff", "::ffff:1:0:0"},
		{
			"64:ff9b:1::/48", "64:ff9b:1::", "64:ff9b:1:a00:0:100:808:808", "64:ff9b:1:ffff:ffff:ffff:ffff:ffff",
			"64:ff9b:0:ffff:ffff:ffff:ffff:ffff", "64:ff9b:2::",
		},
		{"100::/64", "100::", "100::808:808", "100::ffff:ffff:ffff:ffff", "ff:ffff:ffff:ffff:ffff:ffff:ffff:ffff", "100:0:0:1::"},
		{"2001::/32", "2001::", "2001:0:808:808::1", "2001:0:ffff:ffff:ffff:ffff:ffff:ffff", "2000:ffff:ffff:ffff:ffff:ffff:ffff:ffff", "2001:1::"},
		{"fec0::/10", "fec0::", "fed0::1", "feff:ffff:ffff:ffff:ffff:ffff:ffff:ffff", "", ""}, // link-local before, multicast after
	}
	check := func(t *testing.T, addr netip.Addr, public bool) {
		t.Helper()
		if got := outbound.PublicAddr(addr); got != public {
			t.Errorf("PublicAddr(%s) = %v, want %v", addr, got, public)
		}
		literal := addr.String()
		if addr.Is6() {
			literal = "[" + literal + "]"
		}
		if _, err := (outbound.Rules{}).NormalizeURL("https://" + literal + "/hook"); (err == nil) != public {
			t.Errorf("NormalizeURL of %s: %v, want accepted=%v", addr, err, public)
		}
	}
	// wrapped are the IPv6 addresses that embed the IPv4 address v4.
	wrapped := func(v4 netip.Addr) []netip.Addr {
		b := v4.As4()
		nat64 := netip.MustParseAddr("64:ff9b::").As16()
		copy(nat64[12:], b[:])
		sixToFour := netip.MustParseAddr("2002::1").As16()
		copy(sixToFour[2:], b[:])
		return []netip.Addr{netip.AddrFrom16(v4.As16()), netip.AddrFrom16(nat64), netip.AddrFrom16(sixToFour)}
	}
	for _, tt := range tests {
		t.Run(tt.prefix, func(t *testing.T) {
			prefix := netip.MustParsePrefix(tt.prefix)
			first, last := netip.MustParseAddr(tt.first), netip.MustParseAddr(tt.last)
			if first != prefix.Addr() || !prefix.Contains(last) || prefix.Contains(last.Next()) {
				t.Fatalf("%s to %s is not the range %s", first, last, prefix)
			}
			for _, refused := range []netip.Addr{first, netip.MustParseAddr(tt.inner), last} {
				if !prefix.Contains(refused) {
					t.Fatalf("%s is not in %s", refused, prefix)
				}
				check(t, refused, false)
				if refused.Is4() {
					for _, w := range wrapped(refused) {
						check(t, w, false)
					}
				}
			}
			if tt.before != "" {
				before := netip.MustParseAddr(tt.before)
				if before != first.Prev() {
					t.Fatalf("%s is not just before %s", before, first)
				}
				check(t, before, true)
			}
			if tt.after != "" {
				after := netip.MustParseAddr(tt.after)
				if after != last.Next() {
					t.Fatalf("%s is not just after %s", after, last)
				}
				check(t, after, true)
			}
		})
	}
}
