package outbound

import (
	"net/netip"
	"slices"
)

// The IPv6 prefixes that carry an IPv4 address [PublicAddr] unwraps.
var (
	// nat64WellKnown is 64:ff9b::/96 (RFC 6052): the IPv4 address is the last
	// 32 bits.
	nat64WellKnown = netip.MustParsePrefix("64:ff9b::/96")
	// sixToFour is 2002::/16 (RFC 3056): the IPv4 address is bits 16-47.
	sixToFour = netip.MustParsePrefix("2002::/16")
)

// refusedPrefixes are the ranges that are never public, next to what
// [netip.Addr.IsGlobalUnicast] and [netip.Addr.IsPrivate] refuse. The IPv6 ones
// that carry an IPv4 address in a place nobody outside that network knows are
// refused whatever they carry.
var refusedPrefixes = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),       // this network (RFC 1122)
	netip.MustParsePrefix("100.64.0.0/10"),   // carrier-grade NAT (RFC 6598)
	netip.MustParsePrefix("192.0.0.0/24"),    // protocol assignments (RFC 6890)
	netip.MustParsePrefix("192.88.99.0/24"),  // 6to4 relays (RFC 7526)
	netip.MustParsePrefix("198.18.0.0/15"),   // benchmarking (RFC 2544)
	netip.MustParsePrefix("240.0.0.0/4"),     // reserved, and broadcast (RFC 1112)
	netip.MustParsePrefix("::/96"),           // IPv4-compatible (RFC 4291, deprecated)
	netip.MustParsePrefix("::ffff:0:0:0/96"), // IPv4-translated (RFC 2765)
	// NAT64 for local use (RFC 8215). A network takes a prefix of any length
	// from it, and the length decides where the IPv4 address is (RFC 6052): for
	// the /48 itself it is bits 48-63 and 72-87, not the last 32.
	netip.MustParsePrefix("64:ff9b:1::/48"),
	netip.MustParsePrefix("100::/64"), // discard only (RFC 6666)
	// Teredo (RFC 4380): a tunnel to a client the server cannot vouch for.
	netip.MustParsePrefix("2001::/32"),
	netip.MustParsePrefix("fec0::/10"), // site-local (RFC 3879, deprecated)
}

// PublicAddr reports whether addr is a public unicast address: not loopback,
// private (RFC 1918 or unique local), link-local, unspecified, multicast,
// broadcast or in one of the special ranges of refusedPrefixes (carrier-grade
// NAT, benchmarking, reserved and the like).
//
// An IPv6 address that embeds an IPv4 address in a known place (IPv4-mapped,
// NAT64 64:ff9b::/96, 6to4) is judged by the IPv4 address inside it, since a
// gateway on the way may deliver the packet there. Teredo addresses and the NAT64
// prefix for local use are never public.
func PublicAddr(addr netip.Addr) bool {
	// A zone makes Prefix.Contains answer false for every prefix.
	addr = addr.WithZone("").Unmap()
	if addr.Is6() {
		b := addr.As16()
		switch {
		case nat64WellKnown.Contains(addr):
			addr = netip.AddrFrom4([4]byte(b[12:16]))
		case sixToFour.Contains(addr):
			addr = netip.AddrFrom4([4]byte(b[2:6]))
		}
	}
	if !addr.IsGlobalUnicast() || addr.IsPrivate() {
		return false
	}
	return !slices.ContainsFunc(refusedPrefixes, func(p netip.Prefix) bool { return p.Contains(addr) })
}

// cloudMetadataV6 is the IPv6 address of the instance metadata service of a
// common cloud; it sits inside unique-local space, so private ranges alone
// would let it through.
var cloudMetadataV6 = netip.MustParseAddr("fd00:ec2::254")

// cgnat is the carrier-grade NAT range (RFC 6598).
var cgnat = netip.MustParsePrefix("100.64.0.0/10")

// PrivateNetworkAddr reports whether addr is on a private network an operator
// may legitimately run a service on: RFC 1918, IPv6 unique-local (fc00::/7) or
// carrier-grade NAT (100.64.0.0/10), written as plain IPv4 or IPv4-mapped.
// Loopback, link-local (and so the 169.254.169.254 metadata address),
// fd00:ec2::254, unspecified, multicast and broadcast are never private
// networks here.
func PrivateNetworkAddr(addr netip.Addr) bool {
	addr = addr.WithZone("").Unmap()
	if addr == cloudMetadataV6 {
		return false
	}
	return addr.IsPrivate() || (addr.Is4() && cgnat.Contains(addr))
}
