package outbound_test

import (
	"errors"
	"net/http"
	"net/netip"
	"strconv"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/outbound"
)

// TestPrivateNetworkAddr: the address classes of the LAN rule.
func TestPrivateNetworkAddr(t *testing.T) {
	tests := []struct {
		addr string
		want bool
	}{
		{"10.0.0.1", true}, {"172.16.5.4", true}, {"172.31.255.255", true}, {"192.168.1.1", true},
		{"100.64.0.1", true}, {"100.127.255.254", true}, {"fd12:3456::1", true}, {"fc00::1", true},
		{"::ffff:10.1.2.3", true}, {"fd12:3456::1%eth0", true},
		{"172.32.0.1", false}, {"100.128.0.1", false}, {"1.1.1.1", false}, {"2001:db8::1", false},
		{"127.0.0.1", false}, {"127.255.255.254", false}, {"::1", false}, {"::ffff:127.0.0.1", false},
		{"169.254.169.254", false}, {"169.254.0.1", false}, {"::ffff:169.254.169.254", false},
		{"fe80::1", false}, {"fd00:ec2::254", false},
		{"0.0.0.0", false}, {"::", false}, {"224.0.0.1", false}, {"ff02::1", false}, {"255.255.255.255", false},
	}
	for _, tt := range tests {
		if got := outbound.PrivateNetworkAddr(netip.MustParseAddr(tt.addr)); got != tt.want {
			t.Errorf("PrivateNetworkAddr(%s) = %v, want %v", tt.addr, got, tt.want)
		}
	}
}

// privateNetworkClass names the rows of TestClientPrivateNetworksAtDial that
// are private-network addresses.
var privateNetworkClass = map[string]bool{
	"rfc1918 class A": true, "rfc1918 class B": true, "rfc1918 class C": true,
	"cgnat": true, "unique local": true, "mapped private": true,
}

// TestClientPrivateNetworksAtDial: with AllowPrivateNetworks the dial check
// lets private-network addresses through on any port and still refuses
// loopback, link-local, metadata, unspecified, multicast and broadcast; with
// it off the same private addresses are refused. The target here is a blackhole
// or an unreachable network, so an allowed address ends in a connect error that
// is neither of the dial-check refusals; a refused one comes back at once.
func TestClientPrivateNetworksAtDial(t *testing.T) {
	r := newOutboundTestReceiver(t, func(http.ResponseWriter, *http.Request) {})
	tests := []struct {
		name    string
		addr    string
		port    string
		allowed bool // with AllowPrivateNetworks on
	}{
		{"rfc1918 class A", "10.1.2.3", "8080", true},
		{"rfc1918 class B", "172.16.0.9", "11434", true},
		{"rfc1918 class C", "192.168.1.20", "443", true},
		{"cgnat", "100.64.0.7", "9000", true},
		{"unique local", "fd12:3456::1", "8080", true},
		{"mapped private", "::ffff:10.1.2.3", "8080", true},
		{"loopback", "127.0.0.1", "", false},
		{"loopback v6", "::1", "", false},
		{"mapped loopback", "::ffff:127.0.0.1", "", false},
		{"metadata", "169.254.169.254", "80", false},
		{"link-local", "169.254.1.1", "8080", false},
		{"link-local v6", "fe80::1", "8080", false},
		{"metadata v6", "fd00:ec2::254", "80", false},
		{"unspecified", "0.0.0.0", "8080", false},
		{"unspecified v6", "::", "8080", false},
		{"multicast", "224.0.0.1", "8080", false},
		{"multicast v6", "ff02::1", "8080", false},
		{"broadcast", "255.255.255.255", "8080", false},
	}
	for _, tt := range tests {
		for _, on := range []bool{true, false} {
			t.Run(tt.name+" "+map[bool]string{true: "on", false: "off"}[on], func(t *testing.T) {
				opts := outbound.Options{
					Rules:   outbound.Rules{AllowPrivateNetworks: on},
					RootCAs: r.options().RootCAs,
					Lookup:  outboundTestLookup(tt.addr),
					Timeout: 300 * time.Millisecond,
				}
				port := tt.port
				if port == "" {
					port = strconv.Itoa(r.port)
				}
				resp, err := outboundTestGet(t.Context(), outbound.NewClient(opts), "https://lan.example:"+port+"/")
				if err == nil {
					_ = resp.Body.Close()
					t.Fatalf("status %d: the request was made", resp.StatusCode)
				}
				refused := errors.Is(err, outbound.ErrAddressNotAllowed) || errors.Is(err, outbound.ErrPortNotAllowed)
				if want := !(on && tt.allowed); refused != want {
					t.Fatalf("on=%v: error %v, refused by the dial check = %v, want %v", on, err, refused, want)
				}
				// The private-network mark is on exactly the refusals that turning
				// the rule on would lift.
				_, private := privateNetworkClass[tt.name]
				if marked := errors.Is(err, outbound.ErrPrivateNetworkAddress); marked != (!on && private) {
					t.Fatalf("on=%v: private-network mark = %v, want %v (%v)", on, marked, !on && private, err)
				}
			})
		}
	}
	if r.hits.Load() != 0 {
		t.Fatalf("the receiver got %d requests", r.hits.Load())
	}
}

// TestClientPrivateNetworksPublicRefusedNothing: the LAN rule adds addresses; a
// public one on a port the default rules refuse is allowed too.
func TestClientPrivateNetworksPublicRefusedNothing(t *testing.T) {
	opts := outbound.Options{
		Rules:   outbound.Rules{AllowPrivateNetworks: true},
		Lookup:  outboundTestLookup("203.0.113.10"),
		Timeout: 300 * time.Millisecond,
	}
	_, err := outboundTestGet(t.Context(), outbound.NewClient(opts), "http://example.com:8080/")
	if err == nil || errors.Is(err, outbound.ErrAddressNotAllowed) || errors.Is(err, outbound.ErrPortNotAllowed) {
		t.Fatalf("error = %v: the dial check refused a public address on port 8080", err)
	}
}

// TestNormalizeURLPrivateNetworks: the URL check with the LAN rule.
func TestNormalizeURLPrivateNetworks(t *testing.T) {
	on := outbound.Rules{AllowPrivateNetworks: true}
	for in, want := range map[string]string{
		"http://10.0.0.5:8080/v1":   "http://10.0.0.5:8080/v1",
		"http://10.0.0.5:80/v1":     "http://10.0.0.5/v1",
		"https://10.0.0.5:443/v1":   "https://10.0.0.5/v1",
		"http://llm.lan:11434/":     "http://llm.lan:11434/",
		"http://[fd12::1]:9000/api": "http://[fd12::1]:9000/api",
	} {
		if got, err := on.NormalizeURL(in); err != nil || got != want {
			t.Errorf("%q = %q, %v; want %q", in, got, err, want)
		}
		if _, err := (outbound.Rules{}).NormalizeURL(in); err == nil {
			t.Errorf("%q accepted without the rule", in)
		}
	}
	for _, bad := range []string{
		"http://127.0.0.1/", "http://[::1]/", "http://localhost/", "http://169.254.169.254/", "http://[fd00:ec2::254]/",
		"http://0.0.0.0/", "http://u@10.0.0.5/", "http://10.0.0.5/#f", "ftp://10.0.0.5/", "http://10.0.0.5:99999/",
	} {
		if got, err := on.NormalizeURL(bad); err == nil {
			t.Errorf("%q accepted as %q", bad, got)
		}
	}
}
