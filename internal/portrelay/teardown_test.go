package portrelay

import (
	"context"
	"errors"
	"io"
	"net"
	"runtime"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/nodetest"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// A stream whose Context is canceled with an UNAVAILABLE cause while bytes are
// flowing ends with it, through Serve and through Forward, and the target sees
// a reset.
func TestEndedMidTransfer(t *testing.T) {
	forwarding := func(t *testing.T) func(ServerStream) error {
		guest, _ := portHelperStart(t, portHelperServe)
		return func(st ServerStream) error {
			return Forward(st.Context(), st, portHelperUpstream(guest))
		}
	}
	for _, topology := range []struct {
		name   string
		handle func(t *testing.T) func(ServerStream) error
	}{
		{"serve", func(*testing.T) func(ServerStream) error { return portHelperServe }},
		{"forward", forwarding},
		{"peek serve", func(*testing.T) func(ServerStream) error { return portHelperPeeked(portHelperServe) }},
		{"peek forward", func(t *testing.T) func(ServerStream) error { return portHelperPeeked(forwarding(t)) }},
	} {
		t.Run(topology.name, func(t *testing.T) {
			flowing := make(chan struct{})
			ended := make(chan error, 1)
			port := portHelperTarget(t, func(conn *net.TCPConn, _ <-chan struct{}) {
				_, err := io.CopyN(io.Discard, conn, 1<<20)
				if err == nil {
					close(flowing)
					_, err = io.Copy(io.Discard, conn)
				}
				ended <- err
			})
			vm, end := context.WithCancelCause(context.Background())
			defer end(nil)
			handle := topology.handle(t)
			c, returned := portHelperStart(t, func(st ServerStream) error {
				ctx, cancel := context.WithCancelCause(st.Context())
				defer cancel(nil)
				defer context.AfterFunc(vm, func() { cancel(context.Cause(vm)) })()
				return handle(portHelperEndable{st, ctx})
			})
			st := portHelperOpen(t, portHelperContext(t), c, port)
			sending := make(chan struct{})
			go func() {
				defer close(sending)
				chunk := make([]byte, MaxFrame)
				for st.Send(dataFrame(chunk)) == nil {
				}
			}()
			portHelperReceive(t, flowing, "the transfer")
			end(status.Error(codes.Unavailable, "sandbox stopped"))
			_, err := nodetest.ReadPort(st)
			portHelperWantCode(t, err, codes.Unavailable)
			portHelperWantCode(t, portHelperReceive(t, returned, "the handler"), codes.Unavailable)
			if err := portHelperReceive(t, ended, "the target"); !errors.Is(err, syscall.ECONNRESET) {
				t.Errorf("target read ended with %v, want ECONNRESET", err)
			}
			portHelperReceive(t, sending, "the sender to stop")
		})
	}
}

// Every way of cutting a stream short leaves no goroutine behind, the one
// reading from the caller included.
func TestNoGoroutinesLeft(t *testing.T) {
	// The target's goroutine ends with its connection, so one that the relay
	// failed to close shows up in the count too.
	port := portHelperTarget(t, func(conn *net.TCPConn, _ <-chan struct{}) { io.Copy(io.Discard, conn) })
	vm, end := context.WithCancelCause(context.Background())
	defer end(nil)
	dialing := make(chan context.Context, 64)
	blocked := portHelperBlockedDial(dialing)

	guest, _ := portHelperStart(t, portHelperServe)
	c, returned := portHelperStart(t, func(st ServerStream) error {
		open, st, err := Peek(st)
		if err != nil {
			return err
		}
		ctx, cancel := context.WithCancelCause(st.Context())
		defer cancel(nil)
		if open.GetSandboxId() == "bx_vm" {
			defer context.AfterFunc(vm, func() { cancel(context.Cause(vm)) })()
		}
		switch {
		case open.GetPort() == 1:
			return Serve(portHelperEndable{st, ctx}, blocked, Options{})
		case open.GetLocalhost():
			return Forward(ctx, portHelperEndable{st, ctx}, portHelperUpstream(guest))
		}
		return Serve(portHelperEndable{st, ctx}, portHelperDial, Options{})
	})
	open := func(ctx context.Context, id string, localhost bool) nodetest.PortStream {
		t.Helper()
		st, err := nodetest.OpenPort(ctx, c, id, port, localhost)
		if err != nil {
			t.Fatal(err)
		}
		return st
	}
	finished := func(n int) {
		t.Helper()
		for range n {
			portHelperReceive(t, returned, "a handler")
		}
	}

	// One stream of each kind first, so connections and their goroutines
	// exist before counting.
	for _, localhost := range []bool{false, true} {
		ctx, cancel := context.WithCancel(portHelperContext(t))
		open(ctx, "bx_test", localhost)
		cancel()
	}
	finished(2)
	time.Sleep(100 * time.Millisecond)
	before := runtime.NumGoroutine()

	const each = 10
	var survivors []nodetest.PortStream
	for _, localhost := range []bool{false, true} {
		for range each {
			// Canceled by the caller.
			ctx, cancel := context.WithCancel(portHelperContext(t))
			open(ctx, "bx_test", localhost)
			cancel()
			// Broken by the caller.
			st := open(portHelperContext(t), "bx_test", localhost)
			st.Send(openedFrame())
			_, err := nodetest.ReadPort(st)
			portHelperWantCode(t, err, codes.InvalidArgument)
			// Left open, for the VM to end.
			survivors = append(survivors, open(portHelperContext(t), "bx_vm", localhost))
		}
	}
	// Canceled while dialing.
	for range each {
		ctx, cancel := context.WithCancel(portHelperContext(t))
		st, err := c.OpenPort(ctx)
		if err != nil {
			t.Fatal(err)
		}
		st.Send(&nodev1.PortFrame{Frame: &nodev1.PortFrame_Open{Open: &nodev1.PortOpen{Port: 1}}})
		portHelperReceive(t, dialing, "the dial")
		cancel()
	}
	end(status.Error(codes.Unavailable, "sandbox stopped"))
	for _, st := range survivors {
		_, err := nodetest.ReadPort(st)
		portHelperWantCode(t, err, codes.Unavailable)
	}
	finished(7 * each)

	deadline := time.Now().Add(10 * time.Second)
	for runtime.NumGoroutine() > before {
		if time.Now().After(deadline) {
			buf := make([]byte, 1<<20)
			t.Fatalf("%d goroutines, %d before:\n%s", runtime.NumGoroutine(), before, buf[:runtime.Stack(buf, true)])
		}
		time.Sleep(20 * time.Millisecond)
	}
}
