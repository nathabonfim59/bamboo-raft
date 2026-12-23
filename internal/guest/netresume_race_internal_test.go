package guest

import (
	"context"
	"encoding/binary"
	"net"
	"net/netip"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// netraceNIC is the guest's one NIC and its default routes, as a fake
// systemd-networkd changes them when the agent asks it to apply the unit
// (networkctl reconfigure). Runs 8 and 9a: with the agent and networkd both
// changing addresses and routes, a step of the agent's failed whenever
// networkd got there first; networkd is now the only actor, and the agent
// checks the end state.
type netraceNIC struct {
	addrs    []netip.Prefix
	gateways []netip.Addr
	ran      [][]string
	// apply is what networkd does on reconfigure; nil: the correct move.
	apply func(nic *netraceNIC)
	// looks counts end-state looks; later, if set, changes the NIC on each.
	looks int
	later func(look int, nic *netraceNIC)
}

var (
	netraceOld   = netip.MustParsePrefix("10.42.0.2/16")
	netraceNew   = netip.MustParsePrefix("10.42.0.3/16")
	netraceOldGW = netip.MustParseAddr("10.42.0.1")
	netraceNewGW = netip.MustParseAddr("10.42.0.254")
)

// netraceApplied is a correct networkd: the new address alone, the default
// route via the new gateway.
func netraceApplied(nic *netraceNIC) {
	nic.addrs = []netip.Prefix{netraceNew}
	nic.gateways = []netip.Addr{netraceNewGW}
}

func (f *netraceNIC) host(t *testing.T) *hostNetwork {
	t.Helper()
	return &hostNetwork{
		networkFile: filepath.Join(t.TempDir(), "run", "network-ip"),
		run: func(_ context.Context, name string, args ...string) error {
			f.ran = append(f.ran, append([]string{name}, args...))
			if name == "networkctl" && len(args) > 0 && args[0] == "reconfigure" {
				if f.apply != nil {
					f.apply(f)
				} else {
					netraceApplied(f)
				}
			}
			return nil
		},
		interfaces: func() ([]guestInterface, error) {
			return []guestInterface{
				{name: "lo", loop: true, addrs: []netip.Prefix{netip.MustParsePrefix("127.0.0.1/8")}},
				{name: "enp0s2", mac: net.HardwareAddr{0x52, 0x54, 0, 0x0a, 0, 5}, addrs: slices.Clone(f.addrs)},
			}, nil
		},
		defaultGateways: func(dev string) ([]netip.Addr, error) {
			f.looks++
			if f.later != nil {
				f.later(f.looks, f)
			}
			if dev != "enp0s2" {
				return nil, nil
			}
			return slices.Clone(f.gateways), nil
		},
		settle: 300 * time.Millisecond,
		every:  10 * time.Millisecond,
	}
}

func netraceMove(t *testing.T, f *netraceNIC) (netip.Addr, error) {
	t.Helper()
	n, err := parseResumeNetwork(netraceNew.String(), netraceNewGW.String(), "52:54:00:0a:00:09", []string{"1.1.1.1"})
	if err != nil {
		t.Fatal(err)
	}
	return f.host(t).Move(t.Context(), n)
}

// TestHostNetworkMoveLeavesAddressesToNetworkd: the agent changes the MAC
// and asks networkd to apply the rewritten unit; it never adds or deletes an
// address or a route itself (ip addr, ip route), which raced networkd.
func TestHostNetworkMoveLeavesAddressesToNetworkd(t *testing.T) {
	f := &netraceNIC{addrs: []netip.Prefix{netraceOld}, gateways: []netip.Addr{netraceOldGW}}
	old, err := netraceMove(t, f)
	if err != nil {
		t.Fatalf("Move: %v", err)
	}
	if old != netraceOld.Addr() {
		t.Errorf("old address %s, want %s", old, netraceOld.Addr())
	}
	want := [][]string{
		{networkConfigTool},
		{"ip", "link", "set", "dev", "enp0s2", "down"},
		{"ip", "link", "set", "dev", "enp0s2", "address", "52:54:00:0a:00:09"},
		{"ip", "link", "set", "dev", "enp0s2", "up"},
		{"networkctl", "reload"},
		{"networkctl", "reconfigure", "enp0s2"},
	}
	if !slices.EqualFunc(f.ran, want, slices.Equal) {
		t.Fatalf("ran\n%q\nwant\n%q", f.ran, want)
	}
	for _, argv := range f.ran {
		if s := strings.Join(argv, " "); strings.Contains(s, " addr ") || strings.Contains(s, " route ") {
			t.Errorf("the agent changed addresses or routes itself: %s", s)
		}
	}
}

// TestHostNetworkMoveVerifiesEndState: Move answers only once the NIC holds
// the new address alone and the default route goes via the new gateway on
// it, within the settle bound; any other state after the bound is an error.
func TestHostNetworkMoveVerifiesEndState(t *testing.T) {
	for _, tc := range []struct {
		name  string
		apply func(nic *netraceNIC)
		later func(look int, nic *netraceNIC)
		ok    bool
	}{
		{"networkd applies the unit", nil, nil, true},
		{"the old address stays", func(nic *netraceNIC) {
			netraceApplied(nic)
			nic.addrs = append(nic.addrs, netraceOld)
		}, nil, false},
		{"no address at the end", func(nic *netraceNIC) {
			netraceApplied(nic)
			nic.addrs = nil
		}, nil, false},
		{"no default route at the end", func(nic *netraceNIC) {
			netraceApplied(nic)
			nic.gateways = nil
		}, nil, false},
		{"the default route keeps the old gateway", func(nic *netraceNIC) {
			netraceApplied(nic)
			nic.gateways = []netip.Addr{netraceOldGW}
		}, nil, false},
		{"networkd finishes within the bound", func(nic *netraceNIC) {
			nic.addrs, nic.gateways = nil, nil
		}, func(look int, nic *netraceNIC) {
			if look == 3 {
				netraceApplied(nic)
			}
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &netraceNIC{addrs: []netip.Prefix{netraceOld}, gateways: []netip.Addr{netraceOldGW}, apply: tc.apply, later: tc.later}
			_, err := netraceMove(t, f)
			if tc.ok && err != nil {
				t.Fatalf("Move: %v", err)
			}
			if !tc.ok && err == nil {
				t.Fatalf("Move succeeded with %v and default routes via %v at the end", f.addrs, f.gateways)
			}
		})
	}
}

// TestDefaultGatewaysFromProcRoute reads /proc/net/route's format: host
// byte order hex, the default route is destination and mask 0.
func TestDefaultGatewaysFromProcRoute(t *testing.T) {
	if binary.NativeEndian.Uint16([]byte{1, 0}) != 1 {
		t.Skip("the literal below is the little-endian table")
	}
	gw := netip.MustParseAddr("10.42.0.1")
	const hex = "01002A0A" // 10.42.0.1 as a little-endian host prints it
	table := "Iface\tDestination\tGateway \tFlags\tRefCnt\tUse\tMetric\tMask\t\tMTU\tWindow\tIRTT\n" +
		"enp0s2\t00000000\t" + hex + "\t0003\t0\t0\t1024\t00000000\t0\t0\t0\n" +
		"enp0s2\t00002A0A\t00000000\t0001\t0\t0\t1024\t0000FFFF\t0\t0\t0\n" +
		"eth9\t00000000\t" + hex + "\t0003\t0\t0\t0\t00000000\t0\t0\t0\n"
	got, err := parseDefaultGateways(strings.NewReader(table), "enp0s2")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, []netip.Addr{gw}) {
		t.Fatalf("default gateways %v, want [%s]", got, gw)
	}
	if _, err := parseDefaultGateways(strings.NewReader("Iface\tDestination\nenp0s2\tzz\n"), "enp0s2"); err == nil {
		t.Fatal("a malformed table parsed")
	}
}
