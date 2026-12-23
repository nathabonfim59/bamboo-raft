package outbound

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// TestCheckDialPorts: the dial check of a public address, for the default
// rules and for rules that add 4318. This is the one place the dialer decides;
// NewClient hands every address it connects to this function.
func TestCheckDialPorts(t *testing.T) {
	telemetry := Rules{Ports: []uint16{443, 4318}}
	tests := []struct {
		name    string
		rules   Rules
		address string
		want    error
	}{
		{"default 443", Rules{}, "203.0.113.10:443", nil},
		{"default refuses 4318", Rules{}, "203.0.113.10:4318", ErrPortNotAllowed},
		{"default refuses 80", Rules{}, "203.0.113.10:80", ErrPortNotAllowed},
		{"default refuses 8443", Rules{}, "203.0.113.10:8443", ErrPortNotAllowed},
		{"option allows 443", telemetry, "203.0.113.10:443", nil},
		{"option allows 4318", telemetry, "203.0.113.10:4318", nil},
		{"option refuses 80", telemetry, "203.0.113.10:80", ErrPortNotAllowed},
		{"option refuses 22", telemetry, "203.0.113.10:22", ErrPortNotAllowed},
		{"option refuses 4317", telemetry, "203.0.113.10:4317", ErrPortNotAllowed},
		{"option refuses 4319", telemetry, "203.0.113.10:4319", ErrPortNotAllowed},
		{"option is the whole list", Rules{Ports: []uint16{4318}}, "203.0.113.10:443", ErrPortNotAllowed},
		{"option alone allows its port", Rules{Ports: []uint16{4318}}, "203.0.113.10:4318", nil},
		{"ipv6 with option", telemetry, "[2001:db8::1]:4318", nil},
		{"private with option", telemetry, "10.0.0.1:4318", ErrAddressNotAllowed},
		{"private beats the port", telemetry, "10.0.0.1:80", ErrAddressNotAllowed},
		{"loopback with option", telemetry, "127.0.0.1:443", ErrAddressNotAllowed},
		{"mapped loopback with option", telemetry, "[::ffff:127.0.0.1]:4318", ErrAddressNotAllowed},
		{"private allowed, any port", Rules{AllowPrivate: true}, "127.0.0.1:38211", nil},
		{"not an address", Rules{AllowPrivate: true}, "example.com:443", ErrAddressNotAllowed},
		{"no port", Rules{}, "203.0.113.10", ErrAddressNotAllowed},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.rules.checkDial(tt.address); !errors.Is(got, tt.want) || (tt.want == nil) != (got == nil) {
				t.Fatalf("checkDial(%q) = %v, want %v", tt.address, got, tt.want)
			}
		})
	}
}

// TestRulesAgree: for every port the URL check and the dial check give the
// same answer, for rules with and without the option. They read one list, so
// this is the proof that they cannot disagree.
func TestRulesAgree(t *testing.T) {
	for _, rules := range []Rules{
		{},
		{Ports: []uint16{443}},
		{Ports: []uint16{443, 4318}},
		{Ports: []uint16{4318, 443, 4318}},
		{Ports: []uint16{4318}},
		{AllowPrivate: true},
	} {
		_, bare := rules.NormalizeURL("https://example.com/")
		if dial := rules.checkDial("203.0.113.10:443"); (bare == nil) != (dial == nil) {
			t.Fatalf("rules %+v: a URL without a port gives %v, a dial to 443 gives %v", rules, bare, dial)
		}
		for port := 1; port <= 65535; port++ {
			url := "https://example.com:" + strconv.Itoa(port) + "/"
			_, urlErr := rules.NormalizeURL(url)
			dialErr := rules.checkDial(netip.AddrPortFrom(netip.MustParseAddr("203.0.113.10"), uint16(port)).String())
			if (urlErr == nil) != (dialErr == nil) {
				t.Fatalf("rules %+v, port %d: url error %v, dial error %v", rules, port, urlErr, dialErr)
			}
		}
	}
}

// TestResolvingDialChecksEveryAddress: a name that answers several addresses
// has each one handed to the Control hook before any connection, whatever its
// place in the list; the private ones are refused and no connection is made.
// The hook here refuses the public addresses with an error of its own (so that
// no packet can leave), and gives the others to checkDial as NewClient does.
func TestResolvingDialChecksEveryAddress(t *testing.T) {
	errPublic := errors.New("test: public address stops here")
	tests := []struct {
		name    string
		answers []string
	}{
		{"private last", []string{"203.0.113.10", "203.0.113.11", "10.1.2.3"}},
		{"private in the middle", []string{"203.0.113.10", "10.1.2.3", "203.0.113.11"}},
		{"private first", []string{"10.1.2.3", "203.0.113.10", "203.0.113.11"}},
		{"mapped private last", []string{"203.0.113.10", "::ffff:127.0.0.1"}},
		{"nat64 private in the middle", []string{"203.0.113.10", "64:ff9b::a9fe:a9fe", "203.0.113.11"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var seen []string
			refused := map[string]error{}
			dialer := &net.Dialer{
				Timeout: time.Second,
				Control: func(_, address string, _ syscall.RawConn) error {
					seen = append(seen, address)
					ap := netip.MustParseAddrPort(address)
					var err error
					if strings.HasPrefix(ap.Addr().String(), "203.0.113.") {
						err = errPublic
					} else {
						err = Rules{}.checkDial(address)
					}
					refused[address] = err
					return err
				},
			}
			lookup := func(context.Context, string) ([]netip.Addr, error) {
				out := make([]netip.Addr, len(tt.answers))
				for i, a := range tt.answers {
					out[i] = netip.MustParseAddr(a)
				}
				return out, nil
			}
			conn, err := resolvingDial(dialer, lookup)(t.Context(), "tcp", "example.com:443")
			if err == nil {
				_ = conn.Close()
				t.Fatal("a connection was made")
			}
			if len(seen) != len(tt.answers) {
				t.Fatalf("the hook saw %v for the answers %v", seen, tt.answers)
			}
			for i, a := range tt.answers {
				ip := netip.MustParseAddr(a).Unmap()
				if want := netip.AddrPortFrom(ip, 443).String(); seen[i] != want {
					t.Fatalf("hook call %d was for %s, want %s", i, seen[i], want)
				}
				if PublicAddr(ip) != errors.Is(refused[seen[i]], errPublic) {
					t.Fatalf("%s: hook gave %v", seen[i], refused[seen[i]])
				}
				if !PublicAddr(ip) && !errors.Is(refused[seen[i]], ErrAddressNotAllowed) {
					t.Fatalf("%s was not refused as a non-public address: %v", seen[i], refused[seen[i]])
				}
			}
		})
	}
}
