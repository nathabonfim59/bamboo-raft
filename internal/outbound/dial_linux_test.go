package outbound_test

import (
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/outbound"
)

// outboundTestSilentAddress makes 127.0.0.2 an address that never answers a
// connect to port: a listener whose queue is full and that accepts nothing.
// Linux then drops the first packet of a new connection, as a firewall does.
func outboundTestSilentAddress(t *testing.T, port int) string {
	t.Helper()
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM|syscall.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = syscall.Close(fd) })
	if err := syscall.Bind(fd, &syscall.SockaddrInet4{Port: port, Addr: [4]byte{127, 0, 0, 2}}); err != nil {
		t.Fatalf("bind 127.0.0.2:%d: %v", port, err)
	}
	if err := syscall.Listen(fd, 0); err != nil {
		t.Fatal(err)
	}
	address := net.JoinHostPort("127.0.0.2", strconv.Itoa(port))
	for range 16 {
		conn, err := net.DialTimeout("tcp", address, 300*time.Millisecond)
		if err != nil {
			return "127.0.0.2" // the queue is full
		}
		t.Cleanup(func() { _ = conn.Close() })
	}
	t.Fatal("the listener still answers after 16 connections")
	return ""
}

// TestClientSecondAddressAfterASilentOne: a name whose first address never
// answers is reached at its second one, within the request's own timeout. The
// first one gets half of the 8 seconds; the other half is for a loopback request,
// which needs some milliseconds.
func TestClientSecondAddressAfterASilentOne(t *testing.T) {
	r := newOutboundTestReceiver(t, func(http.ResponseWriter, *http.Request) {})
	silent := outboundTestSilentAddress(t, r.port)
	opts := r.options()
	opts.Lookup = outboundTestLookup(silent, "127.0.0.1")
	opts.Timeout = 8 * time.Second
	start := time.Now()
	resp, err := outboundTestGet(t.Context(), outbound.NewClient(opts), r.url)
	if err != nil {
		t.Fatalf("the second address was not reached: %v", err)
	}
	_ = resp.Body.Close()
	// The control: the first address was tried, and did not answer.
	if elapsed := time.Since(start); elapsed < 3*time.Second {
		t.Fatalf("answered after %v: the silent address was not waited for", elapsed)
	}
	if r.hits.Load() != 1 {
		t.Fatalf("%d requests at the receiver", r.hits.Load())
	}
}

// TestClientAllAddressesSilent: the dial of a name with only silent addresses ends
// with the request's timeout, not later.
func TestClientAllAddressesSilent(t *testing.T) {
	r := newOutboundTestReceiver(t, func(http.ResponseWriter, *http.Request) {})
	silent := netip.MustParseAddr(outboundTestSilentAddress(t, r.port))
	opts := r.options()
	opts.Lookup = outboundTestLookup(silent.String(), silent.String(), silent.String())
	opts.Timeout = time.Second
	tr := outbound.NewClient(opts).Transport.(*http.Transport)
	start := time.Now()
	conn, err := tr.DialContext(t.Context(), "tcp", net.JoinHostPort("example.com", strconv.Itoa(r.port)))
	if err == nil {
		_ = conn.Close()
		t.Fatal("connected to a silent address")
	}
	if timeout, ok := err.(net.Error); !ok || !timeout.Timeout() {
		t.Fatalf("error = %v, want a timeout", err)
	}
	// One second for all three; three times as long when each gets all of it.
	if elapsed := time.Since(start); elapsed > 2500*time.Millisecond {
		t.Fatalf("the dial took %v, want the timeout of 1s", elapsed)
	}
}
