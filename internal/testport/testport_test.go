package testport

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// from returns a pick that gives ports in order and then fails the test.
func from(t *testing.T, ports ...int) func() int {
	return func() int {
		if len(ports) == 0 {
			t.Fatal("reserve asked for more ports than expected")
		}
		port := ports[0]
		ports = ports[1:]
		return port
	}
}

func TestReserve(t *testing.T) {
	ports := Reserve(t, 20)
	if len(ports) != 20 {
		t.Fatalf("%d ports, want 20", len(ports))
	}
	if distinct := slices.Compact(slices.Sorted(slices.Values(ports))); len(distinct) != len(ports) {
		t.Errorf("a port was returned twice: %v", ports)
	}
	for _, port := range ports {
		if port < lowest || port > highest {
			t.Errorf("port %d is outside %d-%d", port, lowest, highest)
		}
		// What the child process does.
		l, err := listen("127.0.0.1", port)
		if err != nil {
			t.Errorf("a reserved port cannot be bound: %v", err)
			continue
		}
		_ = l.Close()
	}
}

// TestReserveSkipsTakenPorts: a port somebody listens on is not returned, and
// the search goes on with the next one.
func TestReserveSkipsTakenPorts(t *testing.T) {
	ports := Reserve(t, 1)
	taken, err := listen("127.0.0.1", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer taken.Close()
	_, text, _ := strings.Cut(taken.Addr().String(), ":")
	used, err := strconv.Atoi(text)
	if err != nil {
		t.Fatal(err)
	}
	t.Run("test", func(t *testing.T) {
		next := freePort(t)
		if got := reserve(t, 1, from(t, used, next)); got[0] != next {
			t.Errorf("got port %d, want %d: %d is in use", got[0], next, used)
		}
	})
	if runtime.GOOS != "linux" {
		return // no reservation without 127.0.0.2
	}
	t.Run("reserved", func(t *testing.T) {
		next := freePort(t)
		if got := reserve(t, 1, from(t, ports[0], next)); got[0] != next {
			t.Errorf("got port %d, want %d: %d is reserved", got[0], next, ports[0])
		}
	})
}

// freePort returns a port that was free a moment ago and is not reserved.
func freePort(t *testing.T) (port int) {
	t.Helper()
	t.Run("pick", func(t *testing.T) { port = Reserve(t, 1)[0] })
	return port
}

// TestReserveEndsWithTheTest: a later test can have the port again.
func TestReserveEndsWithTheTest(t *testing.T) {
	port := freePort(t)
	if got := reserve(t, 1, from(t, port)); got[0] != port {
		t.Errorf("got port %d, want %d", got[0], port)
	}
}

// TestReserveAcrossProcesses: the case that a check alone cannot see. Another
// process has reserved the port, and nobody listens on it yet.
func TestReserveAcrossProcesses(t *testing.T) {
	const childEnv = "BBRAFT_TESTPORT_CHILD"
	if os.Getenv(childEnv) == "1" {
		fmt.Printf("reserved %d\n", Reserve(t, 1)[0])
		_, _ = io.Copy(io.Discard, os.Stdin) // until the parent is done
		return
	}
	if runtime.GOOS != "linux" {
		t.Skip("reservations need 127.0.0.2, which only Linux has by itself")
	}
	child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestReserveAcrossProcesses$", "-test.count=1")
	child.Env = append(os.Environ(), childEnv+"=1")
	stdin, err := child.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := child.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = stdin.Close()
		_, _ = io.Copy(io.Discard, stdout)
		if err := child.Wait(); err != nil {
			t.Errorf("the other process: %v", err)
		}
	}()
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil {
		t.Fatalf("the other process reserved nothing: %v", err)
	}
	var theirs int
	if _, err := fmt.Sscanf(line, "reserved %d", &theirs); err != nil {
		t.Fatalf("the other process printed %q", line)
	}

	l, err := listen("127.0.0.1", theirs)
	if err != nil {
		t.Fatalf("nobody should listen on the port yet: %v", err)
	}
	_ = l.Close()
	next := freePort(t)
	if got := reserve(t, 1, from(t, theirs, next)); got[0] != next {
		t.Errorf("got port %d, want %d: another process has reserved %d", got[0], next, theirs)
	}
}
