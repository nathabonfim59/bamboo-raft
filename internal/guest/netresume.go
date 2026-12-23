package guest

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	// DefaultNetworkFile is where Resumed writes the guest's address in the
	// kernel's ip= form; bbraft-network-config prefers it over
	// /proc/cmdline, whose address went stale with the resume.
	DefaultNetworkFile = "/run/bbraft/network-ip"
	networkConfigTool  = "/usr/local/sbin/bbraft-network-config"
	// netToolTimeout bounds each ip/networkctl/ss call of the network move.
	netToolTimeout = 10 * time.Second
	// netSettle bounds the move's wait for networkd to finish: the NIC
	// holding the new address alone, the default route via the new gateway;
	// netSettleEvery is the pause between two looks. The node's bound on
	// the whole resume (30 s) leaves room for it.
	netSettle      = 10 * time.Second
	netSettleEvery = 100 * time.Millisecond
	// maxResolvers is what the kernel's ip= form (and so the network
	// script) carries.
	maxResolvers = 2
)

// resumeNetwork is a validated ResumedRequest.network.
type resumeNetwork struct {
	addr      netip.Prefix // the guest's address with its prefix length
	gateway   netip.Addr
	mac       net.HardwareAddr
	resolvers []netip.Addr
}

// networkMover moves the guest's network to a new address after a memory
// resume. The real one is hostNetwork; tests inject a recorder.
type networkMover interface {
	// Move gives the guest's interface the new MAC, address, gateway and
	// resolvers, and returns the IPv4 address it had before (invalid if it
	// had none).
	Move(ctx context.Context, n resumeNetwork) (old netip.Addr, err error)
	// CloseSockets destroys the sockets bound to old, and only those.
	CloseSockets(ctx context.Context, old netip.Addr) error
}

// hostNetwork moves the network with ip(8), networkctl(1) and ss(8): the
// address goes into networkFile, bbraft-network-config regenerates the
// static networkd unit from it (so a later networkd restart keeps the new
// address), the interface gets its new MAC, and networkd is reloaded and
// reconfigures the link, which gives it the new address and default route
// and takes the old ones away. networkd is the only one to change addresses
// and routes; Move returns only once the NIC holds the new address alone
// with the default route via the new gateway.
type hostNetwork struct {
	networkFile string
	run         func(ctx context.Context, name string, args ...string) error
	interfaces  func() ([]guestInterface, error)
	// defaultGateways lists the gateways of dev's IPv4 default routes.
	defaultGateways func(dev string) ([]netip.Addr, error)
	// settle bounds Move's wait for the end state (netSettle); every is the
	// pause between two looks at the NIC.
	settle, every time.Duration
}

// guestInterface is a network interface with its IPv4 addresses.
type guestInterface struct {
	name  string
	mac   net.HardwareAddr
	loop  bool
	addrs []netip.Prefix
}

func newHostNetwork() *hostNetwork {
	return &hostNetwork{networkFile: DefaultNetworkFile, run: runNetTool, interfaces: systemInterfaces,
		defaultGateways: systemDefaultGateways, settle: netSettle, every: netSettleEvery}
}

// Move implements networkMover.
func (h *hostNetwork) Move(ctx context.Context, n resumeNetwork) (netip.Addr, error) {
	ifc, err := h.guestNIC()
	if err != nil {
		return netip.Addr{}, err
	}
	var old netip.Prefix
	for _, a := range ifc.addrs {
		if a.Addr().Is4() && !a.Addr().IsLoopback() {
			old = a
			break
		}
	}
	if err := writeFileAtomic(h.networkFile, kernelIPParam(n)+"\n"); err != nil {
		return old.Addr(), err
	}
	dev := ifc.name
	// systemd-networkd alone changes the addresses and routes: the agent
	// changing them too raced it (runs 8 and 9a). The agent gives the NIC
	// its new MAC, has networkd apply the rewritten unit, and answers only on
	// the end state.
	for _, s := range [][]string{
		{networkConfigTool},
		{"ip", "link", "set", "dev", dev, "down"},
		{"ip", "link", "set", "dev", dev, "address", n.mac.String()},
		{"ip", "link", "set", "dev", dev, "up"},
		{"networkctl", "reload"},
		{"networkctl", "reconfigure", dev},
	} {
		if err := h.run(ctx, s[0], s[1:]...); err != nil {
			return old.Addr(), err
		}
	}
	return old.Addr(), h.waitMoved(ctx, dev, n)
}

// addresses lists dev's IPv4 addresses other than loopback; a missing dev is
// an error.
func (h *hostNetwork) addresses(dev string) ([]netip.Prefix, error) {
	ifcs, err := h.interfaces()
	if err != nil {
		return nil, fmt.Errorf("network: list interfaces: %w", err)
	}
	for _, i := range ifcs {
		if i.name != dev {
			continue
		}
		var out []netip.Prefix
		for _, a := range i.addrs {
			if a.Addr().Is4() && !a.Addr().IsLoopback() {
				out = append(out, a)
			}
		}
		return out, nil
	}
	return nil, fmt.Errorf("network: interface %s is gone", dev)
}

// movedState is what the end state check saw: dev's addresses and the
// gateways of its default routes.
type movedState struct {
	addrs    []netip.Prefix
	gateways []netip.Addr
}

// moved reports whether st is the end of a move to n: n's address alone on
// the NIC (so the old one is gone) and every default route via n's gateway.
func (st movedState) moved(n resumeNetwork) bool {
	return len(st.addrs) == 1 && st.addrs[0] == n.addr &&
		len(st.gateways) > 0 && !slices.ContainsFunc(st.gateways, func(g netip.Addr) bool { return g != n.gateway })
}

// waitMoved waits up to h.settle for networkd to reach the end of the move
// to n on dev (movedState.moved); networkctl returns before networkd is
// done. Resumed answers OK only on that state.
func (h *hostNetwork) waitMoved(ctx context.Context, dev string, n resumeNetwork) error {
	deadline := time.Now().Add(h.settle)
	for {
		var st movedState
		addrs, err := h.addresses(dev)
		if err == nil {
			st.addrs = addrs
			st.gateways, err = h.defaultGateways(dev)
		}
		if err == nil && st.moved(n) {
			return nil
		}
		if !time.Now().Before(deadline) {
			if err != nil {
				return fmt.Errorf("network: after %v: %w", h.settle, err)
			}
			return fmt.Errorf("network: after %v %s holds %v with default routes via %v, want %s alone via %s",
				h.settle, dev, st.addrs, st.gateways, n.addr, n.gateway)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("network: waiting for %s via %s on %s: %w", n.addr, n.gateway, dev, ctx.Err())
		case <-time.After(h.every):
		}
	}
}

// CloseSockets implements networkMover with ss -K.
func (h *hostNetwork) CloseSockets(ctx context.Context, old netip.Addr) error {
	args, err := socketKillArgs(old)
	if err != nil {
		return err
	}
	return h.run(ctx, "ss", args...)
}

// guestNIC finds the guest's one Ethernet interface (en*/eth*, as the static
// networkd unit matches).
func (h *hostNetwork) guestNIC() (guestInterface, error) {
	ifcs, err := h.interfaces()
	if err != nil {
		return guestInterface{}, fmt.Errorf("network: list interfaces: %w", err)
	}
	var found []guestInterface
	for _, i := range ifcs {
		if i.loop || len(i.mac) != 6 || !(strings.HasPrefix(i.name, "en") || strings.HasPrefix(i.name, "eth")) {
			continue
		}
		found = append(found, i)
	}
	if len(found) != 1 {
		return guestInterface{}, fmt.Errorf("network: want one Ethernet interface, found %d", len(found))
	}
	return found[0], nil
}

// socketKillArgs builds ss's arguments that destroy every TCP and UDP socket
// whose local address is old, as IPv4 or as an IPv4-mapped IPv6 address, and
// nothing else: never loopback (old may not be loopback) and never another
// address (the filter names old alone).
func socketKillArgs(old netip.Addr) ([]string, error) {
	if !old.Is4() || old.IsLoopback() || old.IsUnspecified() || old.IsMulticast() ||
		old == netip.AddrFrom4([4]byte{255, 255, 255, 255}) {
		return nil, fmt.Errorf("network: refusing to close sockets of %v", old)
	}
	mapped := netip.AddrFrom16(old.As16())
	return []string{"-K", "-n", "-a", "-t", "-u",
		"(", "src", old.String(), "or", "src", "[" + mapped.String() + "]", ")"}, nil
}

// kernelIPParam renders n in the kernel's ip= form that the node passes at
// boot and bbraft-network-config parses:
// ip=<addr>::<gateway>:<netmask>:::off[:<dns0>[:<dns1>]].
func kernelIPParam(n resumeNetwork) string {
	mask := net.IP(net.CIDRMask(n.addr.Bits(), 32)).String()
	var b strings.Builder
	fmt.Fprintf(&b, "ip=%s::%s:%s:::off", n.addr.Addr(), n.gateway, mask)
	for _, r := range n.resolvers {
		b.WriteString(":" + r.String())
	}
	return b.String()
}

// parseResumeNetwork validates a GuestNetwork by the network script's rules,
// so the address file it leads to never fails closed: an IPv4 address with a
// /8../30 prefix that is a usable host of its subnet, a gateway that is
// another usable host of it, a unicast MAC, and at most two unicast
// resolvers outside the subnet.
func parseResumeNetwork(address, gateway, mac string, resolvers []string) (resumeNetwork, error) {
	p, err := netip.ParsePrefix(address)
	if err != nil || !p.Addr().Is4() || p.Bits() < 8 || p.Bits() > 30 {
		return resumeNetwork{}, errors.New("network.address must be an IPv4 address with a /8 to /30 prefix")
	}
	if !usableHost(p.Addr(), p) {
		return resumeNetwork{}, errors.New("network.address is not a usable host address")
	}
	gw, err := netip.ParseAddr(gateway)
	if err != nil || !gw.Is4() || !usableHost(gw, p) || gw == p.Addr() {
		return resumeNetwork{}, errors.New("network.gateway must be another host address of the guest's subnet")
	}
	hw, err := net.ParseMAC(mac)
	if err != nil || len(hw) != 6 || hw[0]&1 != 0 || bytes.Equal(hw, make(net.HardwareAddr, 6)) {
		return resumeNetwork{}, errors.New("network.mac must be a unicast Ethernet address")
	}
	if len(resolvers) > maxResolvers {
		return resumeNetwork{}, fmt.Errorf("network.resolvers: at most %d", maxResolvers)
	}
	var rs []netip.Addr
	for _, r := range resolvers {
		a, err := netip.ParseAddr(r)
		if err != nil || !a.Is4() || !unicast4(a) || p.Masked().Contains(a) {
			return resumeNetwork{}, errors.New("network.resolvers must be unicast IPv4 addresses outside the guest's subnet")
		}
		rs = append(rs, a)
	}
	return resumeNetwork{addr: p, gateway: gw, mac: hw, resolvers: rs}, nil
}

// unicast4 accepts what the network script's valid_unicast does: first octet
// 1..223 except 127.
func unicast4(a netip.Addr) bool {
	first := a.As4()[0]
	return first >= 1 && first <= 223 && first != 127
}

// usableHost reports whether a is a unicast address inside p that is neither
// its network nor its broadcast address.
func usableHost(a netip.Addr, p netip.Prefix) bool {
	if !unicast4(a) || !p.Masked().Contains(a) {
		return false
	}
	host := uint32(0)
	for _, b := range a.As4() {
		host = host<<8 | uint32(b)
	}
	hostMask := uint32(1)<<(32-p.Bits()) - 1
	return host&hostMask != 0 && host&hostMask != hostMask
}

// runNetTool runs one network tool bounded by netToolTimeout. Its stderr is
// part of the error; it never sees the random seed or any secret.
func runNetTool(ctx context.Context, name string, args ...string) error {
	cctx, cancel := context.WithTimeout(ctx, netToolTimeout)
	defer cancel()
	cmd := exec.CommandContext(cctx, name, args...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		if msg := strings.TrimSpace(stderr.String()); msg != "" {
			return fmt.Errorf("network: %s %s: %w: %s", name, strings.Join(args, " "), err, msg)
		}
		return fmt.Errorf("network: %s %s: %w", name, strings.Join(args, " "), err)
	}
	return nil
}

// systemInterfaces lists the system's interfaces with their IPv4 addresses.
func systemInterfaces() ([]guestInterface, error) {
	ifcs, err := net.Interfaces()
	if err != nil {
		return nil, err
	}
	out := make([]guestInterface, 0, len(ifcs))
	for _, i := range ifcs {
		gi := guestInterface{name: i.Name, mac: i.HardwareAddr, loop: i.Flags&net.FlagLoopback != 0}
		addrs, err := i.Addrs()
		if err != nil {
			return nil, fmt.Errorf("addresses of %s: %w", i.Name, err)
		}
		for _, a := range addrs {
			ipn, ok := a.(*net.IPNet)
			if !ok {
				continue
			}
			ip, ok := netip.AddrFromSlice(ipn.IP)
			if !ok {
				continue
			}
			ip = ip.Unmap()
			if !ip.Is4() {
				continue
			}
			bits, _ := ipn.Mask.Size()
			gi.addrs = append(gi.addrs, netip.PrefixFrom(ip, bits))
		}
		out = append(out, gi)
	}
	return out, nil
}

// writeFileAtomic replaces name with content through a temporary file and a
// rename in the same directory, creating the directory if needed.
func writeFileAtomic(name, content string) error {
	if err := os.MkdirAll(filepath.Dir(name), 0o755); err != nil {
		return fmt.Errorf("network: create %s: %w", filepath.Dir(name), err)
	}
	tmp := name + ".tmp"
	if err := os.WriteFile(tmp, []byte(content), 0o644); err != nil {
		return fmt.Errorf("network: write %s: %w", tmp, err)
	}
	if err := os.Rename(tmp, name); err != nil {
		os.Remove(tmp)
		return fmt.Errorf("network: rename to %s: %w", name, err)
	}
	return nil
}

// procRouteFile is the kernel's IPv4 routing table.
const procRouteFile = "/proc/net/route"

// systemDefaultGateways lists the gateways of dev's IPv4 default routes from
// /proc/net/route.
func systemDefaultGateways(dev string) ([]netip.Addr, error) {
	f, err := os.Open(procRouteFile)
	if err != nil {
		return nil, fmt.Errorf("network: %w", err)
	}
	defer f.Close()
	return parseDefaultGateways(f, dev)
}

// parseDefaultGateways reads /proc/net/route's table: a header line, then
// one route a line, Iface, Destination, Gateway, Flags, RefCnt, Use, Metric,
// Mask and more, addresses as 8 hex digits of the address's bytes read in
// host byte order. A default route has destination and mask 0.
func parseDefaultGateways(r io.Reader, dev string) ([]netip.Addr, error) {
	sc := bufio.NewScanner(r)
	var out []netip.Addr
	for line := 0; sc.Scan(); line++ {
		if line == 0 {
			continue
		}
		f := strings.Fields(sc.Text())
		if len(f) < 8 {
			return nil, fmt.Errorf("network: route table line %d: %d fields", line+1, len(f))
		}
		dest, err1 := routeHexAddr(f[1])
		gw, err2 := routeHexAddr(f[2])
		mask, err3 := routeHexAddr(f[7])
		if err := errors.Join(err1, err2, err3); err != nil {
			return nil, fmt.Errorf("network: route table line %d: %w", line+1, err)
		}
		if f[0] == dev && dest.IsUnspecified() && mask.IsUnspecified() {
			out = append(out, gw)
		}
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("network: read the route table: %w", err)
	}
	return out, nil
}

// routeHexAddr decodes an address of /proc/net/route.
func routeHexAddr(s string) (netip.Addr, error) {
	v, err := strconv.ParseUint(s, 16, 32)
	if err != nil || len(s) != 8 {
		return netip.Addr{}, fmt.Errorf("bad address %q", s)
	}
	var b [4]byte
	binary.NativeEndian.PutUint32(b[:], uint32(v))
	return netip.AddrFrom4(b), nil
}
