package nodenet

import (
	"fmt"
	"net/netip"
	"os"
	"testing"
)

// TestNetnsRawPorts is the privileged packet test of raw ports: a TCP
// connection and a UDP datagram to ingress:hostPort reach listeners in the
// guest's namespace and the replies come back, also for a client the egress
// policy blocks, and nothing gets through once unpublished. The node namespace
// carries the real hardening ruleset. It is gated like TestNetnsIsolation and,
// like it, runs only as root on a throwaway VM:
//
//	BBRAFT_TEST_NET=1 go test ./internal/node/net/ -run TestNetnsRawPorts -v
func TestNetnsRawPorts(t *testing.T) {
	requirePrivilegedNetTest(t)
	base := fmt.Sprintf("bbraft-raw-%d", os.Getpid())
	nodeNS, vmNS, inNS := base+"-node", base+"-vm", base+"-in"
	namespaces := []string{nodeNS, vmNS, inNS}
	t.Cleanup(func() { netnsCleanup(t, namespaces) })
	for _, ns := range namespaces {
		netnsAdd(t, ns)
	}
	netnsIP(t, nodeNS, "link", "add", "up0", "type", "veth", "peer", "name", "up1")
	netnsIP(t, nodeNS, "addr", "add", testIngress+"/24", "dev", "up0")
	netnsIP(t, nodeNS, "link", "set", "up0", "up")
	netnsIP(t, nodeNS, "link", "set", "up1", "netns", inNS)
	netnsIP(t, inNS, "link", "set", "lo", "up")
	netnsIP(t, inNS, "addr", "add", testUplink+"/24", "dev", "up1")
	netnsIP(t, inNS, "addr", "add", testTailnet+"/32", "dev", "up1")
	netnsIP(t, inNS, "link", "set", "up1", "up")
	netnsIP(t, nodeNS, "route", "add", "100.64.0.0/10", "via", testUplink, "dev", "up0")
	netProbeRunOf(t, nodeNS, netProbeSpec{Action: "write-file", Path: "/proc/sys/net/ipv4/ip_forward", Value: "1"})
	netnsNft(t, nodeNS, renderHardeningTemplate(t, hardeningVars{VMBridgeInterfaces: []string{"bbraft0"}}))

	cfg := Config{
		Bridge:       "bbraft0",
		Prefix:       netip.MustParsePrefix("10.42.0.0/16"),
		Gateway:      netip.MustParseAddr("10.42.0.1"),
		Resolvers:    []netip.Addr{netip.MustParseAddr(testUplink)},
		IngressAddr:  netip.MustParseAddr(testIngress),
		IngressIface: "up0",
		SSHPorts:     PortRange{Min: 30000, Max: 30010},
		RawPorts:     PortRange{Min: 31000, Max: 31010},
		StateDir:     t.TempDir(),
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
	tcpApp := netProbeStart(t, vmNS, netProbeSpec{Action: "listen-tcp", Address: ":8080", Reply: "t"})
	udpApp := netProbeStart(t, vmNS, netProbeSpec{Action: "listen-udp", Address: ":8080", Reply: "u"})

	tcp, err := m.Publish(t.Context(), "bx_abcdefgh", 8080, ProtocolTCP)
	if err != nil {
		t.Fatalf("Publish tcp: %v", err)
	}
	udp, err := m.Publish(t.Context(), "bx_abcdefgh", 8080, ProtocolUDP)
	if err != nil {
		t.Fatalf("Publish udp: %v", err)
	}
	address := func(p Publication) string {
		return netnsHostPort(netip.AddrPortFrom(cfg.IngressAddr, p.HostPort))
	}
	// The empty source is a public client; the tailnet one is inside a range
	// guests may not reach, so only the scoped reply rule lets the answer out.
	for _, client := range []string{"", testTailnet} {
		got := netnsDial(t, inNS, "tcp4", address(tcp), client)
		netnsWantOK(t, "published tcp port from "+client, got)
		if got.Reply != "t" {
			t.Errorf("tcp reply = %q, want %q", got.Reply, "t")
		}
		got = netnsDial(t, inNS, "udp4", address(udp), client)
		netnsWantOK(t, "published udp port from "+client, got)
		if got.Reply != "u" {
			t.Errorf("udp reply = %q, want %q", got.Reply, "u")
		}
	}
	netnsWantPeers(t, "tcp client addresses", tcpApp, testUplink+":", testTailnet+":")
	netnsWantPeers(t, "udp client addresses", udpApp, testUplink+":", testTailnet+":")
	netnsWantClass(t, "guest hairpin through a published port",
		netnsDial(t, vmNS, "tcp4", address(tcp), ""), "timeout")
	netnsWantClass(t, "tcp to the udp publication's host port",
		netnsDial(t, inNS, "tcp4", address(udp), ""), "timeout")

	for _, p := range []Publication{tcp, udp} {
		if err := m.Unpublish(t.Context(), "bx_abcdefgh", p.GuestPort, p.Protocol); err != nil {
			t.Fatalf("Unpublish %s: %v", p.Protocol, err)
		}
	}
	netnsWantClass(t, "unpublished tcp port", netnsDial(t, inNS, "tcp4", address(tcp), ""), "timeout")
	netnsWantClass(t, "unpublished udp port", netnsDial(t, inNS, "udp4", address(udp), ""), "timeout")
}

// TestNetnsIngressHold is the privileged packet test of the SSH hold: while a
// sandbox is held a connection to its SSH endpoint gets no answer and never
// reaches the guest, a raw port of the same sandbox works all the time, the
// open lets SSH through, and a start that holds again (an adopted allocation)
// closes it again. Gated like TestNetnsRawPorts:
//
//	BBRAFT_TEST_NET=1 go test ./internal/node/net/ -run TestNetnsIngressHold -v
func TestNetnsIngressHold(t *testing.T) {
	requirePrivilegedNetTest(t)
	base := fmt.Sprintf("bbraft-hold-%d", os.Getpid())
	nodeNS, vmNS, inNS := base+"-node", base+"-vm", base+"-in"
	namespaces := []string{nodeNS, vmNS, inNS}
	t.Cleanup(func() { netnsCleanup(t, namespaces) })
	for _, ns := range namespaces {
		netnsAdd(t, ns)
	}
	netnsIP(t, nodeNS, "link", "add", "up0", "type", "veth", "peer", "name", "up1")
	netnsIP(t, nodeNS, "addr", "add", testIngress+"/24", "dev", "up0")
	netnsIP(t, nodeNS, "link", "set", "up0", "up")
	netnsIP(t, nodeNS, "link", "set", "up1", "netns", inNS)
	netnsIP(t, inNS, "link", "set", "lo", "up")
	netnsIP(t, inNS, "addr", "add", testUplink+"/24", "dev", "up1")
	netnsIP(t, inNS, "link", "set", "up1", "up")
	netProbeRunOf(t, nodeNS, netProbeSpec{Action: "write-file", Path: "/proc/sys/net/ipv4/ip_forward", Value: "1"})
	netnsNft(t, nodeNS, renderHardeningTemplate(t, hardeningVars{VMBridgeInterfaces: []string{"bbraft0"}}))

	cfg := Config{
		Bridge:       "bbraft0",
		Prefix:       netip.MustParsePrefix("10.42.0.0/16"),
		Gateway:      netip.MustParseAddr("10.42.0.1"),
		Resolvers:    []netip.Addr{netip.MustParseAddr(testUplink)},
		IngressAddr:  netip.MustParseAddr(testIngress),
		IngressIface: "up0",
		SSHPorts:     PortRange{Min: 30000, Max: 30010},
		RawPorts:     PortRange{Min: 31000, Max: 31010},
		StateDir:     t.TempDir(),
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
	lease, err := m.Setup(t.Context(), "bx_abcdefgh", true)
	if err != nil {
		t.Fatalf("Setup: %v", err)
	}
	defer lease.Close()
	netnsConfigureGuest(t, vmNS, tapper.peer(lease.TAPName), lease)
	ssh := netProbeStart(t, vmNS, netProbeSpec{Action: "listen-tcp", Address: ":22", Reply: "s"})
	netProbeStart(t, vmNS, netProbeSpec{Action: "listen-tcp", Address: ":8080", Reply: "t"})
	raw, err := m.Publish(t.Context(), "bx_abcdefgh", 8080, ProtocolTCP)
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	sshAddr := netnsHostPort(lease.SSHEndpoint)
	rawAddr := netnsHostPort(netip.AddrPortFrom(cfg.IngressAddr, raw.HostPort))

	rawOpen := func(when string) {
		t.Helper()
		if got := netnsDial(t, inNS, "tcp4", rawAddr, ""); got.Reply != "t" {
			t.Errorf("%s: raw port reply %q, want %q", when, got.Reply, "t")
		}
	}
	netnsWantClass(t, "ssh while held", netnsDial(t, inNS, "tcp4", sshAddr, ""), "timeout")
	if n := len(ssh.records(t)); n != 0 {
		t.Errorf("a held SSH connection reached the guest: %d records", n)
	}
	rawOpen("held")

	if err := m.OpenIngress(t.Context(), "bx_abcdefgh"); err != nil {
		t.Fatalf("OpenIngress: %v", err)
	}
	netnsWantOK(t, "ssh after the open", netnsDial(t, inNS, "tcp4", sshAddr, ""))
	rawOpen("opened")

	// A start that holds again adopts the open allocation and closes the
	// ingress again. The test's veth stands for the TAP of the first start:
	// the old one goes, as when the machine was stopped, and the adopted
	// allocation gets a new one (the same address, port and MAC).
	if err := lease.Close(); err != nil {
		t.Fatalf("lease.Close: %v", err)
	}
	netnsIP(t, nodeNS, "link", "del", lease.TAPName)
	again, err := m.Setup(t.Context(), "bx_abcdefgh", true)
	if err != nil {
		t.Fatalf("Setup that holds an open allocation: %v", err)
	}
	defer again.Close()
	if again.SSHEndpoint != lease.SSHEndpoint || again.GuestIP != lease.GuestIP {
		t.Fatalf("the adopted allocation is %v %v, want %v %v", again.SSHEndpoint, again.GuestIP, lease.SSHEndpoint, lease.GuestIP)
	}
	netnsConfigureGuest(t, vmNS, tapper.peer(again.TAPName), again)
	// The listener's records only grow: the dial after the open is in them.
	reached := len(ssh.records(t))
	netnsWantClass(t, "ssh after a start that holds again", netnsDial(t, inNS, "tcp4", sshAddr, ""), "timeout")
	if n := len(ssh.records(t)); n != reached {
		t.Errorf("a held SSH connection reached the guest after the second hold: %d records, %d before the dial", n, reached)
	}
	rawOpen("held again")
}
