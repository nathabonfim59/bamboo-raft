package nodenet

import (
	"fmt"
	"net/netip"
	"os"
	"strings"
	"testing"
)

// TestNetnsForwardPort proves the AI proxy relay's opening end to end, in the
// privileged namespace topology of TestNetnsGuestDial: with ForwardPort set a
// guest completes a TCP connection to the gateway address on that port and on
// no other port of the node, and without ForwardPort it reaches nothing.
func TestNetnsForwardPort(t *testing.T) {
	requirePrivilegedNetTest(t)
	for _, tt := range []struct {
		name string
		port uint16
	}{
		{"forward on", 8480},
		{"forward off", 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			base := fmt.Sprintf("bbraft-fwd%d-%d", tt.port, os.Getpid())
			nodeNS, vmNS := base+"-node", base+"-vm"
			namespaces := []string{nodeNS, vmNS}
			t.Cleanup(func() { netnsCleanup(t, namespaces) })
			for _, ns := range namespaces {
				netnsAdd(t, ns)
			}
			netProbeRunOf(t, nodeNS, netProbeSpec{Action: "write-file", Path: "/proc/sys/net/ipv4/ip_forward", Value: "1"})

			cfg := Config{
				Bridge:      "bbraft0",
				Prefix:      netip.MustParsePrefix("10.42.0.0/16"),
				Gateway:     netip.MustParseAddr("10.42.0.1"),
				Resolvers:   []netip.Addr{netip.MustParseAddr(testUplink)},
				PortMark:    netTestPortMark,
				ForwardPort: tt.port,
				StateDir:    t.TempDir(),
			}
			tapper := &netnsTapper{
				t:       t,
				nodeNS:  nodeNS,
				peers:   make(map[string]string),
				targets: map[string]string{tapFor("bx_abcdefgh"): vmNS},
			}
			m, err := New(cfg, Deps{Runner: netnsRunner{ns: nodeNS}, Taps: tapper})
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			defer m.Close()
			lease, err := m.Setup(t.Context(), "bx_abcdefgh", false)
			if err != nil {
				t.Fatalf("Setup: %v", err)
			}
			defer lease.Close()
			netnsConfigureGuest(t, vmNS, tapper.peer(lease.TAPName), lease)

			relay := netProbeStart(t, nodeNS, netProbeSpec{Action: "listen-tcp", Address: "10.42.0.1:8480", Reply: "y"})
			other := netProbeStart(t, nodeNS, netProbeSpec{Action: "listen-tcp", Address: "10.42.0.1:9090", Reply: "y"})

			if tt.port != 0 {
				netnsWantOK(t, "guest to the forward port", netnsDial(t, vmNS, "tcp4", "10.42.0.1:8480", ""))
			} else {
				netnsWantClass(t, "guest to the port with the forward off", netnsDial(t, vmNS, "tcp4", "10.42.0.1:8480", ""), "timeout")
			}
			netnsWantClass(t, "guest to another port of the gateway", netnsDial(t, vmNS, "tcp4", "10.42.0.1:9090", ""), "timeout")
			if got := other.records(t); len(got) != 0 {
				t.Errorf("the guest reached another node listener: %v", got)
			}
			got := relay.records(t)
			if tt.port != 0 && (len(got) == 0 || !strings.HasPrefix(got[0].Peer, lease.GuestIP.String()+":")) {
				t.Errorf("forward listener records = %v, want a connection from the guest %s", got, lease.GuestIP)
			}
			if tt.port == 0 && len(got) != 0 {
				t.Errorf("the guest reached the listener with the forward off: %v", got)
			}
		})
	}
}
