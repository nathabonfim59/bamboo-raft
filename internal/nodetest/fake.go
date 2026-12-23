package nodetest

import (
	"context"
	"net"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// FakeHooks returns opts with every hook but DialSSH (the fake has no sshd)
// implemented directly on fake, whichever client the suite runs through
// (direct, nodelink or the gateway): listeners come from Node.ListenVM,
// guest calls from Node.GuestCall, degradation from Node.SetHealth, and the
// Phase 4 and 5 hooks from the Node methods of the same names.
func FakeHooks(fake *nodefake.Node, opts Options) Options {
	opts.StartListener = func(_ context.Context, _ *testing.T, _ nodev1.NodeClient, id string, port uint32, localhost bool) (func(), error) {
		ln, err := fake.ListenVM(id, port, localhost)
		if err != nil {
			return nil, err
		}
		go fakeEcho(ln)
		return func() { ln.Close() }, nil
	}
	opts.GuestCall = func(ctx context.Context, _ *testing.T, _ nodev1.NodeClient, id string, call *nodev1.GuestCall) (*nodev1.GuestCallResult, error) {
		// The fake stamps by construction: call.SandboxId (guest data) is
		// never used.
		return fake.GuestCall(ctx, id, call.GetMethod(), call.GetPath(), call.GetBody())
	}
	opts.Degrade = func(_ context.Context, _ *testing.T, _ nodev1.NodeClient, id string) (func(), error) {
		if err := fake.SetHealth(id, nodev1.HealthState_HEALTH_STATE_DEGRADED, "network_unreachable"); err != nil {
			return nil, err
		}
		return func() { fake.SetHealth(id, nodev1.HealthState_HEALTH_STATE_OK, "") }, nil
	}
	opts.RestartNode = func(context.Context, *testing.T, nodev1.NodeClient) error { fake.RestartNode(); return nil }
	opts.CrashHost = func(context.Context, *testing.T, nodev1.NodeClient) error { fake.CrashNode(); return nil }
	opts.PlantOrphan = func(_ context.Context, _ *testing.T, id string) error { return fake.PlantOrphan(id) }
	opts.ReadOnlyDir = func(_ context.Context, _ *testing.T, _ nodev1.NodeClient, id, dir string) (func() error, error) {
		return func() error { return fake.SetReadOnlyDir(id, dir, false) }, fake.SetReadOnlyDir(id, dir, true)
	}
	opts.Traces = func(_ context.Context, _ *testing.T, id string) ([]string, error) { return fake.Traces(id) }
	opts.BreakMemory = func(_ context.Context, _ *testing.T, id, step, refused string) error {
		fake.BreakMemory(id, nodefake.MemoryStep(step), refused)
		return nil
	}
	opts.ReplaceMemoryKey = func(context.Context, *testing.T, nodev1.NodeClient) error { return fake.ReplaceMemoryKey() }
	return opts
}

// fakeEcho serves ln: every connection gets back what it sends, until EOF.
func fakeEcho(ln net.Listener) {
	for {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		go func() {
			defer c.Close()
			buf := make([]byte, 32<<10)
			for {
				k, err := c.Read(buf)
				if k > 0 {
					if _, werr := c.Write(buf[:k]); werr != nil {
						return
					}
				}
				if err != nil {
					return // EOF or a closed VM: close the connection
				}
			}
		}()
	}
}
