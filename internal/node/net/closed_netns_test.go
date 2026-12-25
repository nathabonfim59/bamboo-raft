package nodenet

// The privileged test of a closed SSH ingress (SetIngressClosed) with real
// packets, real nft and real conntrack, in throwaway network namespaces as
// netns_test.go builds them:
//
//	BBRAFT_TEST_NET=1 go test ./internal/node/net/ -run TestNetnsSSHIngressClose -v
//
// Root inside a throwaway VM only. The client and the guest's "sshd" (a TCP
// echo server on port 22) are sockets of this process, made inside the client
// and guest namespaces, so the test holds both ends of every flow and can tell
// which end got a reset.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// closedNetnsBound is how long a reset may take to arrive. It decides only how
// long the test waits, never what the rules do.
const closedNetnsBound = 2 * time.Second

// closedNetnsIn runs fn on an OS thread joined to the named namespace, as
// netnsDialGuest does: sockets fn makes stay in that namespace afterwards. It
// fails without running fn when the thread cannot enter. A thread that cannot
// come back stays locked, so the runtime discards it when its goroutine ends.
// It never calls t: the prober goroutine uses it too.
func closedNetnsIn(ns string, fn func()) error {
	runtime.LockOSThread()
	cur, err := unix.Open("/proc/thread-self/ns/net", unix.O_RDONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		runtime.UnlockOSThread()
		return fmt.Errorf("open the thread namespace: %w", err)
	}
	defer unix.Close(cur)
	target, err := unix.Open(filepath.Join("/var/run/netns", ns), unix.O_RDONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		runtime.UnlockOSThread()
		return fmt.Errorf("open namespace %s: %w", ns, err)
	}
	defer unix.Close(target)
	if err := unix.Setns(target, unix.CLONE_NEWNET); err != nil {
		if rerr := unix.Setns(cur, unix.CLONE_NEWNET); rerr != nil {
			return fmt.Errorf("enter namespace %s: %w; restore also failed: %w", ns, err, rerr)
		}
		runtime.UnlockOSThread()
		return fmt.Errorf("enter namespace %s: %w", ns, err)
	}
	fn()
	if err := unix.Setns(cur, unix.CLONE_NEWNET); err != nil {
		return fmt.Errorf("restore the test namespace: %w", err)
	}
	runtime.UnlockOSThread()
	return nil
}

// closedNetnsSocket opens the ctnetlink socket inside the node namespace, so
// the manager deletes that namespace's conntrack entries.
func closedNetnsSocket(ns string) func() (int, error) {
	return func() (int, error) {
		fd, err := -1, error(nil)
		if nerr := closedNetnsIn(ns, func() { fd, err = openNetfilterSocket() }); nerr != nil {
			return -1, nerr
		}
		return fd, err
	}
}

// closedNetnsFlows counts what the real Flows deleted.
type closedNetnsFlows struct {
	inner   Flows
	deleted atomic.Int64
}

func (f *closedNetnsFlows) DeleteTCPFlows(ctx context.Context, dst netip.AddrPort) (int, error) {
	n, err := f.inner.DeleteTCPFlows(ctx, dst)
	f.deleted.Add(int64(n))
	return n, err
}

// closedNetnsServer is the guest's port 22: it echoes what it reads and hands
// every accepted connection to the test.
type closedNetnsServer struct {
	ln       net.Listener
	accepted chan net.Conn
	count    atomic.Int64
}

func closedNetnsListen(t *testing.T, ns string) *closedNetnsServer {
	t.Helper()
	s := &closedNetnsServer{accepted: make(chan net.Conn, 16)}
	var err error
	if nerr := closedNetnsIn(ns, func() { s.ln, err = net.Listen("tcp4", ":22") }); nerr != nil {
		t.Fatal(nerr)
	}
	if err != nil {
		t.Fatalf("listen on port 22 in %s: %v", ns, err)
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	var conns []net.Conn
	t.Cleanup(func() {
		s.ln.Close()
		mu.Lock()
		for _, c := range conns {
			c.Close()
		}
		mu.Unlock()
		wg.Wait()
	})
	wg.Go(func() {
		for {
			c, err := s.ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, c)
			mu.Unlock()
			s.count.Add(1)
			s.accepted <- c
		}
	})
	return s
}

// next is the server end of the connection accepted next.
func (s *closedNetnsServer) next(t *testing.T) net.Conn {
	t.Helper()
	select {
	case c := <-s.accepted:
		return c
	case <-time.After(closedNetnsBound):
		t.Fatal("the guest accepted no connection")
		return nil
	}
}

// closedNetnsDial connects from the client namespace.
func closedNetnsDial(t *testing.T, ns, addr string) (net.Conn, error) {
	t.Helper()
	var c net.Conn
	var err error
	if nerr := closedNetnsIn(ns, func() {
		d := net.Dialer{Timeout: closedNetnsBound}
		c, err = d.Dial("tcp4", addr)
	}); nerr != nil {
		t.Fatal(nerr)
	}
	if c != nil {
		t.Cleanup(func() { c.Close() })
	}
	return c, err
}

// closedNetnsEcho sends a line and wants it back.
func closedNetnsEcho(t *testing.T, name string, client, server net.Conn) {
	t.Helper()
	go func() {
		buf := make([]byte, 64)
		server.SetReadDeadline(time.Now().Add(closedNetnsBound))
		n, err := server.Read(buf)
		if err == nil {
			server.Write(buf[:n])
		}
	}()
	if _, err := client.Write([]byte("ping\n")); err != nil {
		t.Fatalf("%s: write: %v", name, err)
	}
	client.SetReadDeadline(time.Now().Add(closedNetnsBound))
	buf := make([]byte, 5)
	if _, err := io.ReadFull(client, buf); err != nil || string(buf) != "ping\n" {
		t.Fatalf("%s: echo %q, %v", name, buf, err)
	}
}

// closedNetnsWantReset writes to c and wants a reset within the bound. The
// first write of a reset connection may still succeed; the read sees it.
func closedNetnsWantReset(t *testing.T, name string, c net.Conn) {
	t.Helper()
	start := time.Now()
	if _, err := c.Write([]byte("data\n")); err != nil {
		if !errors.Is(err, syscall.ECONNRESET) && !errors.Is(err, syscall.EPIPE) {
			t.Errorf("%s: write failed with %v, want a reset", name, err)
		}
		return
	}
	c.SetReadDeadline(time.Now().Add(closedNetnsBound))
	_, err := c.Read(make([]byte, 16))
	if !errors.Is(err, syscall.ECONNRESET) {
		t.Errorf("%s: read after %v: %v, want a reset (ECONNRESET)", name, time.Since(start), err)
	}
}

// TestNetnsSSHIngressClose: with real packets, a closed ingress refuses a new
// connection and resets both ends of an old one at their next packet; a node
// restart over a closed record, from a host without our tables, never lets a
// SYN through; after the open a new connection works and a connection that
// stayed idle while closed is reset without reaching the guest.
func TestNetnsSSHIngressClose(t *testing.T) {
	requirePrivilegedNetTest(t)
	const id = "bx_abcdefgh"
	base := fmt.Sprintf("bbraft-close-%d", os.Getpid())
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
	netnsIP(t, nodeNS, "route", "add", "default", "via", testUplink, "dev", "up0")
	netProbeRunOf(t, nodeNS, netProbeSpec{Action: "write-file", Path: "/proc/sys/net/ipv4/ip_forward", Value: "1"})

	cfg := Config{
		Bridge:       "bbraft0",
		Prefix:       netip.MustParsePrefix("10.42.0.0/16"),
		Gateway:      netip.MustParseAddr("10.42.0.1"),
		Resolvers:    []netip.Addr{netip.MustParseAddr(testUplink)},
		IngressAddr:  netip.MustParseAddr(testIngress),
		IngressIface: "up0",
		SSHPorts:     PortRange{Min: 30000, Max: 30010},
		StateDir:     t.TempDir(),
	}
	// The exact closed batch, checked by the real nft before any is applied.
	closedAlloc := netTestAllocation(cfg, id, netip.MustParseAddr(testVM1IP), 30000)
	closedAlloc.IngressClosed = true
	preview, err := Ruleset(cfg, []Allocation{closedAlloc})
	if err != nil {
		t.Fatal(err)
	}
	netnsNftCheck(t, nodeNS, preview)

	tapper := &netnsTapper{t: t, nodeNS: nodeNS, peers: make(map[string]string), targets: map[string]string{tapFor(id): vmNS}}
	flows := &closedNetnsFlows{inner: netlinkFlows{socket: closedNetnsSocket(nodeNS)}}
	deps := Deps{Runner: netnsRunner{ns: nodeNS}, Taps: tapper, Flows: flows}
	m, err := New(cfg, deps)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer m.Close()
	lease, err := m.Setup(t.Context(), id, false)
	if err != nil {
		t.Fatalf("Setup: %v", err)
	}
	defer lease.Close()
	netnsConfigureGuest(t, vmNS, tapper.peer(lease.TAPName), lease)
	endpoint := netnsHostPort(lease.SSHEndpoint)
	server := closedNetnsListen(t, vmNS)

	// Three flows through the DNAT while open: one that the client uses after
	// the close, one the guest uses after the close, one that stays idle.
	dial := func(name string) (net.Conn, net.Conn) {
		t.Helper()
		c, err := closedNetnsDial(t, inNS, endpoint)
		if err != nil {
			t.Fatalf("%s: dial %s while open: %v", name, endpoint, err)
		}
		s := server.next(t)
		closedNetnsEcho(t, name, c, s)
		return c, s
	}
	clientSide, _ := dial("client flow")
	_, guestSide := dial("guest flow")
	idleClient, idleServer := dial("idle flow")

	if err := m.SetIngressClosed(t.Context(), id, true); err != nil {
		t.Fatalf("close: %v", err)
	}
	closedNetnsWantReset(t, "the client end of an old flow", clientSide)
	closedNetnsWantReset(t, "the guest end of an old flow", guestSide)
	accepted := server.count.Load()
	if c, err := closedNetnsDial(t, inNS, endpoint); !errors.Is(err, syscall.ECONNREFUSED) {
		if c != nil {
			c.Close()
		}
		t.Errorf("a new connection while closed: %v, want refused", err)
	}

	// A restart on a host whose tables are gone (a reboot): the new manager
	// reads the closed record, and its first ruleset is closed. A SYN sent
	// all along never reaches the guest.
	netnsNft(t, nodeNS, "table inet "+inetTableName+"\ndelete table inet "+inetTableName+"\n")
	var reached, tries atomic.Int64
	var proberErr atomic.Pointer[error]
	stop := make(chan struct{})
	var prober sync.WaitGroup
	prober.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			var c net.Conn
			if err := closedNetnsIn(inNS, func() {
				d := net.Dialer{Timeout: 50 * time.Millisecond}
				c, _ = d.Dial("tcp4", endpoint)
			}); err != nil {
				proberErr.Store(&err)
				return
			}
			tries.Add(1)
			if c != nil {
				reached.Add(1)
				c.Close()
			}
			time.Sleep(10 * time.Millisecond)
		}
	})
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	m2, err := New(cfg, deps)
	if err != nil {
		close(stop)
		prober.Wait()
		t.Fatalf("New after the restart: %v", err)
	}
	defer m2.Close()
	if _, err := m2.Reconcile(t.Context(), []string{id}); err != nil {
		close(stop)
		prober.Wait()
		t.Fatalf("Reconcile after the restart: %v", err)
	}
	time.Sleep(300 * time.Millisecond)
	close(stop)
	prober.Wait()
	if perr := proberErr.Load(); perr != nil {
		t.Fatalf("the SYN prober: %v", *perr)
	}
	if tries.Load() < 5 {
		t.Fatalf("the SYN prober tried %d times; the restart window was not watched", tries.Load())
	}
	if n := reached.Load(); n != 0 {
		t.Errorf("%d connections reached the guest across the restart of a closed ingress", n)
	}
	if got := server.count.Load(); got != accepted {
		t.Errorf("the guest accepted %d connections across the restart", got-accepted)
	}
	if c, err := closedNetnsDial(t, inNS, endpoint); !errors.Is(err, syscall.ECONNREFUSED) {
		if c != nil {
			c.Close()
		}
		t.Errorf("a new connection after the restart: %v, want refused (the closed rules are back)", err)
	}

	// The open: the old entries go first, then a new connection works and the
	// idle flow is reset without its bytes reaching the guest.
	if err := m2.SetIngressClosed(t.Context(), id, false); err != nil {
		t.Fatalf("open: %v", err)
	}
	if flows.deleted.Load() == 0 {
		t.Error("the open deleted no conntrack entry; the idle flow's at least was there")
	}
	fresh, err := closedNetnsDial(t, inNS, endpoint)
	if err != nil {
		t.Fatalf("a new connection after the open: %v", err)
	}
	closedNetnsEcho(t, "a new flow after the open", fresh, server.next(t))
	closedNetnsWantReset(t, "the idle flow after the open", idleClient)
	idleServer.SetReadDeadline(time.Now().Add(closedNetnsBound / 2))
	buf := make([]byte, 16)
	if n, err := idleServer.Read(buf); n > 0 || !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Errorf("the guest end of the idle flow read %q, %v; want nothing", buf[:n], err)
	}
}
