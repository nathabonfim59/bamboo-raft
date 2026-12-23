// Package testport picks loopback ports for the programs a test starts.
//
// A test that listens by itself uses port 0. A child process has to be told
// its port before it binds it, and in between somebody else can take it: the
// kernel gives ephemeral ports to every outgoing connection, and another test
// process may be looking for ports too. [Reserve] closes both gaps.
//
// It is imported only by tests and their support packages.
package testport

import (
	"errors"
	"math/rand/v2"
	"net"
	"strconv"
	"syscall"
	"testing"
)

// Ports come from below the range the kernel gives out by itself (32768 and up
// unless the host is configured otherwise), and beside the pools that the node
// tests publish to guests (22000 and up).
const (
	lowest  = 10000
	highest = 19999
)

// attempts bounds the search: a host where this many random ports in a row are
// taken has another problem.
const attempts = 1000

// Reserve returns n distinct ports that are free on 127.0.0.1 and that no
// other Reserve, in this or another test process, returns before the end of t.
//
// The reservation is a listener on the same port of 127.0.0.2, so the kernel
// keeps it across processes and it ends with a killed one. A host without that
// address (not Linux) gets only the check that the port is free.
func Reserve(t testing.TB, n int) []int {
	t.Helper()
	return reserve(t, n, func() int { return lowest + rand.IntN(highest-lowest+1) })
}

// reserve is Reserve with the candidates from pick.
func reserve(t testing.TB, n int, pick func() int) []int {
	t.Helper()
	ports := make([]int, 0, n)
	for range attempts {
		if len(ports) == n {
			break
		}
		port := pick()
		hold, err := listen("127.0.0.2", port)
		if errors.Is(err, syscall.EADDRINUSE) {
			continue
		}
		held := err == nil
		free, err := listen("127.0.0.1", port)
		if err != nil {
			if held {
				_ = hold.Close()
			}
			continue
		}
		// Nothing connected to it, so the port can be bound again at once.
		_ = free.Close()
		if held {
			t.Cleanup(func() { _ = hold.Close() })
		}
		ports = append(ports, port)
	}
	if len(ports) < n {
		t.Fatalf("testport: found %d of %d free ports in %d attempts", len(ports), n, attempts)
	}
	return ports
}

func listen(host string, port int) (net.Listener, error) {
	return net.Listen("tcp", net.JoinHostPort(host, strconv.Itoa(port)))
}
