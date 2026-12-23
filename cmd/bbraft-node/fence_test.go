package main

import (
	"context"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"

	"github.com/nathabonfim59/bamboo-raft/internal/nodelink"
)

// fenceWatch starts the watchdog in the current bubble and returns its fence
// calls and the cancellation that ends it.
func fenceWatch(seconds uint32, last *atomic.Int64) (<-chan uint32, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	calls := make(chan uint32, 8)
	go watchSelfFence(ctx, fenceConfig{
		Seconds:     seconds,
		LastContact: last,
		Fence: func(_ context.Context, silent uint32) {
			calls <- silent
		},
	})
	return calls, cancel
}

// fenceCalls drains the calls the watchdog made so far.
func fenceCalls(calls <-chan uint32) []uint32 {
	var got []uint32
	for {
		select {
		case s := <-calls:
			got = append(got, s)
		default:
			return got
		}
	}
}

// TestWatchSelfFenceNeverConnected: a node that never reaches the server
// fences at process start plus the bound, within one tick.
func TestWatchSelfFenceNeverConnected(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		last := new(atomic.Int64)
		last.Store(time.Now().UnixNano()) // process start
		calls, cancel := fenceWatch(10, last)
		defer cancel()

		time.Sleep(10*time.Second + 500*time.Millisecond)
		synctest.Wait()
		got := fenceCalls(calls)
		if len(got) != 1 || got[0] < 10 {
			t.Fatalf("fence calls = %v; want one call with silent_seconds >= 10", got)
		}
	})
}

// TestWatchSelfFenceContactKeepsItQuiet: reads from the server move the
// last-contact clock and never fence.
func TestWatchSelfFenceContactKeepsItQuiet(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		last := new(atomic.Int64)
		last.Store(time.Now().UnixNano())
		calls, cancel := fenceWatch(10, last)
		defer cancel()
		ctx, stop := context.WithCancel(context.Background())
		defer stop()
		go func() {
			ticker := time.NewTicker(500 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					last.Store(time.Now().UnixNano())
				}
			}
		}()

		time.Sleep(40 * time.Second)
		synctest.Wait()
		if got := fenceCalls(calls); len(got) != 0 {
			t.Fatalf("fence calls under constant contact = %v; want none", got)
		}
	})
}

// TestWatchSelfFenceFiresOnceThenRearms: one silence fences exactly once; a
// new read re-arms the watchdog for the next silence.
func TestWatchSelfFenceFiresOnceThenRearms(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		last := new(atomic.Int64)
		last.Store(time.Now().UnixNano())
		calls, cancel := fenceWatch(10, last)
		defer cancel()

		time.Sleep(11 * time.Second)
		synctest.Wait()
		if got := fenceCalls(calls); len(got) != 1 {
			t.Fatalf("first silence fenced %d times; want 1", len(got))
		}
		// The same silent clock keeps the watchdog disarmed.
		time.Sleep(30 * time.Second)
		synctest.Wait()
		if got := fenceCalls(calls); len(got) != 0 {
			t.Fatalf("one silence fenced %d more times; want none", len(got))
		}
		// Contact resumes: the next silence reaches the bound again.
		last.Store(time.Now().UnixNano())
		time.Sleep(500 * time.Millisecond)
		synctest.Wait()
		if got := fenceCalls(calls); len(got) != 0 {
			t.Fatalf("a read at 0.5s silence fenced: %v", got)
		}
		time.Sleep(10 * time.Second)
		synctest.Wait()
		if got := fenceCalls(calls); len(got) != 1 {
			t.Fatalf("after contact resumed, fence calls = %v; want one", got)
		}
	})
}

// TestWatchSelfFenceOffByDefault: a zero bound never runs.
func TestWatchSelfFenceOffByDefault(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		last := new(atomic.Int64)
		last.Store(time.Now().UnixNano())
		calls, cancel := fenceWatch(0, last)
		defer cancel()

		time.Sleep(time.Hour)
		synctest.Wait()
		if got := fenceCalls(calls); len(got) != 0 {
			t.Fatalf("a zero bound fenced: %v", got)
		}
	})
}

// TestWatchSelfFenceFencesOnLinkLoss wires the watchdog to a real
// nodelink.Hub: once the link is dropped and no bytes arrive, Fence is called
// within the bound plus one tick. The bound is 1 s to keep the test fast; the
// flag's 30..3600 range is tested separately.
func TestWatchSelfFenceFencesOnLinkLoss(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	hub := nodelink.NewHub(func(context.Context, nodelink.Hello) error { return nil }, log)
	hubCtx, stopHub := context.WithCancel(context.Background())
	hubDone := make(chan error, 1)
	go func() { hubDone <- hub.Serve(hubCtx, ln) }()

	last := new(atomic.Int64)
	last.Store(time.Now().UnixNano())
	nodeCtx, stopNode := context.WithCancel(context.Background())
	defer stopNode()
	nodeDone := make(chan error, 1)
	go func() {
		nodeDone <- nodelink.Serve(nodeCtx, nodelink.DialConfig{
			Addr:        ln.Addr().String(),
			NodeID:      "node-1",
			Token:       "token",
			LastContact: last,
			MinBackoff:  50 * time.Millisecond,
			MaxBackoff:  100 * time.Millisecond,
			Log:         log,
		}, grpc.NewServer(nodelink.ServerOptions()...))
	}()
	waitCtx, cancelWait := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelWait()
	link, err := hub.Wait(waitCtx, "node-1")
	if err != nil {
		t.Fatalf("the node never connected: %v", err)
	}

	fenced := make(chan uint32, 1)
	fenceCtx, stopFence := context.WithCancel(context.Background())
	defer stopFence()
	go watchSelfFence(fenceCtx, fenceConfig{
		Seconds:     1,
		LastContact: last,
		Fence: func(_ context.Context, silent uint32) {
			fenced <- silent
		},
	})

	// Close the server end: no RPC and no keepalive ping reaches the node,
	// and the closed listener means it cannot reconnect.
	_ = link.Close()
	stopHub()
	<-hubDone

	select {
	case silent := <-fenced:
		if silent < 1 {
			t.Fatalf("silent_seconds %d; want at least 1", silent)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no fence within the bound plus one tick")
	}
	stopNode()
	<-nodeDone
}

// TestParseFlagsSelfFence drives -node.self-fence-seconds: default off, flag
// and environment fallback, precedence and the 0-or-30..3600 range (an idle
// healthy link is heard about every 20 s, so a shorter bound would fence it).
func TestParseFlagsSelfFence(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		env     map[string]string
		want    uint
		wantErr string
	}{
		{name: "default off"},
		{name: "flag", args: []string{"-node.self-fence-seconds=60"}, want: 60},
		{name: "env", env: map[string]string{"BBRAFT_NODE_SELF_FENCE_SECONDS": "60"}, want: 60},
		{
			name: "flag wins over env",
			args: []string{"-node.self-fence-seconds=30"},
			env:  map[string]string{"BBRAFT_NODE_SELF_FENCE_SECONDS": "60"},
			want: 30,
		},
		{name: "explicit zero", args: []string{"-node.self-fence-seconds=0"}, want: 0},
		{name: "lowest", args: []string{"-node.self-fence-seconds=30"}, want: 30},
		{name: "below range", args: []string{"-node.self-fence-seconds=29"}, wantErr: "node.self-fence-seconds"},
		{name: "keepalive interval", args: []string{"-node.self-fence-seconds=20"}, wantErr: "node.self-fence-seconds"},
		{name: "old minimum", args: []string{"-node.self-fence-seconds=10"}, wantErr: "node.self-fence-seconds"},
		{name: "above range", args: []string{"-node.self-fence-seconds=3601"}, wantErr: "node.self-fence-seconds"},
		{
			name:    "malformed env names the variable",
			env:     map[string]string{"BBRAFT_NODE_SELF_FENCE_SECONDS": "soon"},
			wantErr: "BBRAFT_NODE_SELF_FENCE_SECONDS",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o, err := parseFlags(tt.args, io.Discard, testEnv(tt.env), okHostname)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("parseFlags error = %v; want it to name %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseFlags: %v", err)
			}
			if o.selfFenceSeconds != tt.want {
				t.Fatalf("selfFenceSeconds = %d; want %d", o.selfFenceSeconds, tt.want)
			}
		})
	}
}
