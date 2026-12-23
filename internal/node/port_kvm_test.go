package node

// Port streams on real VMs: the listener hook the TAP-mode conformance runs
// pass to nodetest, the throughput check and the many-streams check.

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/nodetest"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// portThroughputBytes is what TestKVMPortThroughput moves over each path.
const portThroughputBytes = 1 << 30

// The load of TestKVMPortStreams, the per-VM stream cap it configures on the
// node, and the guest ports of its echo servers: one bound to the guest's
// loopback, one to all its addresses.
const (
	portStreamsPerTestVM    = 100
	portStreamsCap          = 128
	portStreamBytes         = 256 << 10
	portStreamsLoopbackPort = 21100
	portStreamsAnyPort      = 21101
)

// portStreamErrorsShown is how many failed streams a summary lists.
const portStreamErrorsShown = 5

// portGuestTool is a program in the guest that can serve a TCP port.
type portGuestTool int

const (
	portSocat portGuestTool = iota + 1
	portBusyboxNC
)

// portNCOptions match the lines of `busybox nc --help` naming the options the
// echo server needs: listen, keep listening, run a program, bind an address.
var portNCOptions = []*regexp.Regexp{
	regexp.MustCompile(`(?m)^\s*-l\b`),
	regexp.MustCompile(`(?m)^\s*-l?k\b`),
	regexp.MustCompile(`(?m)^\s*-e\b`),
	regexp.MustCompile(`(?m)^\s*-s\b`),
}

// portFindTool picks the guest's TCP server: socat, which takes a real
// listen backlog, or in an image without it busybox nc when that has every
// option needed.
func portFindTool(ctx context.Context, c nodev1.NodeClient, id string) (portGuestTool, error) {
	socat, err := nodetest.Exec(ctx, c, &nodev1.ExecRequest{SandboxId: id, Command: "command -v socat"})
	if err != nil {
		return 0, fmt.Errorf("look for socat: %w", err)
	}
	if socat.Exit.GetExitCode() == 0 {
		return portSocat, nil
	}
	help, err := nodetest.Exec(ctx, c, &nodev1.ExecRequest{SandboxId: id, Command: "busybox nc --help 2>&1; true"})
	if err != nil {
		return 0, fmt.Errorf("busybox nc --help: %w", err)
	}
	usable := true
	for _, option := range portNCOptions {
		usable = usable && option.MatchString(help.Stdout)
	}
	if usable {
		return portBusyboxNC, nil
	}
	return 0, fmt.Errorf("the guest image cannot serve a test port: socat is not installed and busybox nc lacks one of -l, -k, -e, -s; busybox nc --help says:\n%s", help.Stdout)
}

// portListenAddr is where a test server binds: the guest's loopback only, or
// every address.
func portListenAddr(localhost bool) string {
	if localhost {
		return "127.0.0.1"
	}
	return "0.0.0.0"
}

// portStartProcess starts command detached in the VM, using port as its
// process id, and returns a function that kills it. That function tolerates a
// VM that has stopped or is gone.
func portStartProcess(ctx context.Context, t *testing.T, c nodev1.NodeClient, id string, port uint32, command string) (func(), error) {
	if _, err := c.StartProcess(ctx, &nodev1.StartProcessRequest{SandboxId: id, ProcessId: port, Command: command}); err != nil {
		return nil, fmt.Errorf("start %q: %w", command, err)
	}
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, err := c.KillProcess(ctx, &nodev1.KillProcessRequest{SandboxId: id, ProcessId: port, GraceSeconds: 1})
		switch status.Code(err) {
		case codes.OK, codes.NotFound, codes.FailedPrecondition:
		default:
			t.Logf("kill the server on port %d of %s: %v", port, id, err)
		}
	}, nil
}

// portOpenWhenListening opens a port stream, retrying for 10 s while nothing
// accepts yet.
func portOpenWhenListening(ctx context.Context, c nodev1.NodeClient, id string, port uint32, localhost bool) (nodetest.PortStream, error) {
	deadline := time.Now().Add(10 * time.Second)
	for {
		st, err := nodetest.OpenPort(ctx, c, id, port, localhost)
		if err == nil {
			return st, nil
		}
		if status.Code(err) != codes.Unavailable || time.Now().After(deadline) {
			return nil, fmt.Errorf("port %d of %s does not accept: %w%s", port, id, err, portProcessLog(ctx, c, id, port))
		}
		select {
		case <-ctx.Done():
			return nil, context.Cause(ctx)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// portProcessLog is what the server process printed, for a failure message.
func portProcessLog(ctx context.Context, c nodev1.NodeClient, id string, port uint32) string {
	out, err := c.GetProcess(ctx, &nodev1.GetProcessRequest{SandboxId: id, ProcessId: port, LimitBytes: 4096})
	if err != nil {
		return ""
	}
	return fmt.Sprintf("; server stderr: %q", out.GetStderr())
}

// portStartListener is the nodetest.StartListenerFunc of the KVM runs: an
// echo server (one cat per connection) in the guest.
func portStartListener(ctx context.Context, t *testing.T, c nodev1.NodeClient, sandboxID string, port uint32, localhost bool) (func(), error) {
	tool, err := portFindTool(ctx, c, sandboxID)
	if err != nil {
		return nil, err
	}
	// backlog: the conformance suite connects 64 times at once. -t: after the
	// client half-closes, cat gets time to send back what it still holds.
	command := fmt.Sprintf("exec socat -t 30 TCP-LISTEN:%d,bind=%s,fork,reuseaddr,backlog=256 EXEC:/bin/cat", port, portListenAddr(localhost))
	if tool == portBusyboxNC {
		command = fmt.Sprintf("exec busybox nc -lk -p %d -s %s -e /bin/cat", port, portListenAddr(localhost))
	}
	stop, err := portStartProcess(ctx, t, c, sandboxID, port, command)
	if err != nil {
		return nil, err
	}
	// The relay reaches a server bound to either address. The probe is one
	// whole connection, so no stream is left open.
	st, err := portOpenWhenListening(ctx, c, sandboxID, port, true)
	if err == nil {
		if err = st.CloseSend(); err == nil {
			_, err = nodetest.ReadPort(st)
		}
	}
	if err != nil {
		stop()
		return nil, fmt.Errorf("probe the echo server: %w", err)
	}
	return stop, nil
}

// portStartNode starts a node in a TAP topology of its own and returns a
// client for it: connected to the node's socket, or with link through a
// nodelink hub that the node dials, as in production. streamsPerVM is the
// node's per-VM port stream cap, zero for its default.
func portStartNode(t *testing.T, name, imageDir, imageID string, link bool, streamsPerVM uint32) (*kvmNetTopology, kvmNetNodeConfig, nodev1.NodeClient) {
	t.Helper()
	tp := kvmNetNewTopology(t, name)
	tp.createNamespaces(t, true)
	cfg := tp.nodeConfig(imageDir, imageID, link)
	cfg.PortStreamsPerVM = streamsPerVM
	if link {
		wait := tp.startHub(t, cfg.HubSocket, cfg.NodeID)
		tp.startNodeHelper(t, cfg)
		tp.client = wait(t)
	} else {
		tp.startNodeHelper(t, cfg)
		tp.client = tp.dialDirect(t, cfg.DirectSocket)
	}
	return tp, cfg, tp.client
}

// TestKVMPortThroughput moves 1 GiB out of a real VM over each OpenPort path,
// with a client connected straight to the node (Direct) and with one going
// through nodelink (Link), checks it arrived intact and logs the rate. It
// needs the TAP topology, so it is gated like TestKVMNetworkAcceptance
// (BBRAFT_TEST_KVM_NET=1, root, throwaway VM only; see network_kvm_test.go)
// and skipped under -short.
func TestKVMPortThroughput(t *testing.T) {
	if testing.Short() {
		t.Skip("moves 4 GiB through VMs")
	}
	imageDir, imageID := kvmNetRequireAcceptance(t)
	for _, tc := range []struct {
		name, topology string
		link           bool
	}{
		{name: "Direct", topology: "ptd"},
		{name: "Link", topology: "ptl", link: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tp, cfg, client := portStartNode(t, tc.topology, imageDir, imageID, tc.link, 0)

			id := ids.Sandbox()
			tp.track(id)
			jailKVMCreate(t, client, id, 10)
			want := strings.TrimSpace(jailKVMExec(t, client, id,
				fmt.Sprintf("head -c %d /dev/urandom > /tmp/big && sha256sum /tmp/big | cut -d' ' -f1", portThroughputBytes)))

			for i, path := range portPaths {
				t.Run(path.name, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
					defer cancel()
					port := uint32(21000 + i)
					tool, err := portFindTool(ctx, client, id)
					if err != nil {
						t.Fatal(err)
					}
					// One-shot: it serves the file to its first connection.
					command := fmt.Sprintf("exec socat -u OPEN:/tmp/big TCP-LISTEN:%d,bind=%s,reuseaddr", port, portListenAddr(path.localhost))
					if tool == portBusyboxNC {
						command = fmt.Sprintf("exec busybox nc -l -p %d -s %s < /tmp/big", port, portListenAddr(path.localhost))
					}
					stop, err := portStartProcess(ctx, t, client, id, port, command)
					if err != nil {
						t.Fatal(err)
					}
					defer stop()
					st, err := portOpenWhenListening(ctx, client, id, port, path.localhost)
					if err != nil {
						t.Fatal(err)
					}

					start := time.Now()
					sum := sha256.New()
					var n int
					for n < portThroughputBytes {
						f, err := st.Recv()
						if errors.Is(err, io.EOF) {
							break
						}
						if err != nil {
							t.Fatalf("after %d bytes: %v", n, err)
						}
						n += len(f.GetData())
						sum.Write(f.GetData())
					}
					elapsed := time.Since(start)
					if n != portThroughputBytes {
						t.Fatalf("received %d bytes, want %d", n, portThroughputBytes)
					}
					// socat closes once the file is sent; nc keeps the
					// connection open until our half-close.
					if err := st.CloseSend(); err != nil {
						t.Fatalf("CloseSend: %v", err)
					}
					if rest, err := nodetest.ReadPort(st); err != nil || len(rest) != 0 {
						t.Fatalf("end of stream: %d more bytes, %v", len(rest), err)
					}
					if got := hex.EncodeToString(sum.Sum(nil)); got != want {
						t.Fatalf("sha256 = %s, want %s", got, want)
					}
					t.Logf("throughput %s %s (localhost=%v): %d MiB in %v, %.0f MB/s", tc.name, path.name, path.localhost,
						n>>20, elapsed.Round(time.Millisecond), float64(n)/1e6/elapsed.Seconds())
				})
			}

			if _, err := client.DeleteVM(t.Context(), &nodev1.DeleteVMRequest{SandboxId: id}); err != nil {
				t.Fatalf("DeleteVM: %v", err)
			}
			tp.untrack(id)
			tp.assertNoSandboxResources(t, cfg.StateDir)
		})
	}
}

// portStreamTarget is the echo server one stream of portEchoStreams connects to.
type portStreamTarget struct {
	sandboxID string
	port      uint32
	localhost bool
}

// portStreamTargets are n streams to one VM, alternating between the echo
// server on its loopback (reached through the guest agent) and the one on all
// its addresses (reached over the VM network).
func portStreamTargets(sandboxID string, n int) []portStreamTarget {
	targets := make([]portStreamTarget, n)
	for i := range targets {
		targets[i] = portStreamTarget{sandboxID: sandboxID, port: portStreamsAnyPort}
		if i%2 == 0 {
			targets[i].port, targets[i].localhost = portStreamsLoopbackPort, true
		}
	}
	return targets
}

// portStreamResults is how a portEchoStreams run went.
type portStreamResults struct {
	targets []portStreamTarget
	errs    []error       // one per target, nil when all its bytes came back
	opened  int           // streams that were open at the barrier
	elapsed time.Duration // from the barrier until the last stream ended
}

// count counts the streams that ended with code; OK ones echoed everything.
func (r portStreamResults) count(code codes.Code) int {
	n := 0
	for _, err := range r.errs {
		if status.Code(err) == code {
			n++
		}
	}
	return n
}

// succeeded counts the streams that echoed everything.
func (r portStreamResults) succeeded() int { return r.count(codes.OK) }

// summary says how many streams succeeded, and for the first few that did not,
// where they went and the code and text of their error.
func (r portStreamResults) summary() string {
	var b strings.Builder
	fmt.Fprintf(&b, "%d of %d streams succeeded (%d were open at once)", r.succeeded(), len(r.targets), r.opened)
	shown := 0
	for i, err := range r.errs {
		if err == nil {
			continue
		}
		if shown == portStreamErrorsShown {
			b.WriteString("\n  ...")
			break
		}
		shown++
		target := r.targets[i]
		fmt.Fprintf(&b, "\n  stream %d (%s port %d, localhost=%v): %v: %v",
			i, target.sandboxID, target.port, target.localhost, status.Code(err), err)
	}
	return b.String()
}

// portEchoStreams opens one stream per target and holds them at a barrier until
// every open has returned, so that none is closed before all are open. Each
// open stream then sends size random bytes, half-closes and requires the same
// bytes back. ctx bounds the whole run.
func portEchoStreams(ctx context.Context, c nodev1.NodeClient, targets []portStreamTarget, size int) portStreamResults {
	errs := make([]error, len(targets))
	release := make(chan struct{})
	var opened atomic.Int64
	var opening, streams sync.WaitGroup
	opening.Add(len(targets))
	for i, target := range targets {
		streams.Go(func() {
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			payload := make([]byte, size)
			rand.Read(payload)
			st, err := nodetest.OpenPort(ctx, c, target.sandboxID, target.port, target.localhost)
			if err == nil {
				opened.Add(1)
			}
			opening.Done()
			if err != nil {
				errs[i] = fmt.Errorf("open: %w", err)
				return
			}
			<-release
			errs[i] = portEcho(st, cancel, payload)
		})
	}
	opening.Wait()
	start := time.Now()
	close(release)
	streams.Wait()
	return portStreamResults{targets: targets, errs: errs, opened: int(opened.Load()), elapsed: time.Since(start)}
}

// portEcho sends payload over an open stream to an echo server, half-closes,
// and requires exactly payload back and an OK end. cancel ends the stream: it
// unblocks the sender when reading fails first.
func portEcho(st nodetest.PortStream, cancel context.CancelFunc, payload []byte) error {
	sent := make(chan error, 1)
	go func() {
		err := nodetest.SendPortData(st, payload)
		if err == nil {
			err = st.CloseSend()
		}
		sent <- err
	}()
	got, err := nodetest.ReadPort(st)
	if err != nil {
		cancel()
		<-sent
		return fmt.Errorf("after %d of %d bytes: %w", len(got), len(payload), err)
	}
	// The stream has ended, so a sender that is still blocked returns now.
	sendErr := <-sent
	if !bytes.Equal(got, payload) {
		return fmt.Errorf("echoed %d bytes, sent %d, or they differ", len(got), len(payload))
	}
	if sendErr != nil {
		return fmt.Errorf("send: %w", sendErr)
	}
	return nil
}

// TestKVMPortStreams holds 200 port streams open at once through nodelink, 100
// on each of two real VMs with half of them on each OpenPort path, requires
// every one to echo 256 KiB back unchanged and logs the aggregate rate. Then
// it opens one stream more than the node's per-VM cap (set to 128 here) and
// requires exactly that one to be refused. It is bounded to 5 minutes, gated
// like TestKVMPortThroughput and skipped under -short.
func TestKVMPortStreams(t *testing.T) {
	if testing.Short() {
		t.Skip("boots two VMs")
	}
	imageDir, imageID := kvmNetRequireAcceptance(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	tp, cfg, client := portStartNode(t, "ps", imageDir, imageID, true, portStreamsCap)
	info, err := client.Info(ctx, &nodev1.InfoRequest{})
	if err != nil {
		t.Fatalf("Info: %v", err)
	}
	if got := info.GetMaxPortStreamsPerVm(); got != portStreamsCap {
		t.Fatalf("the node allows %d port streams per VM, want %d", got, portStreamsCap)
	}

	var vms []string
	var targets []portStreamTarget
	for range 2 {
		id := ids.Sandbox()
		tp.track(id)
		if _, err := client.CreateVM(ctx, &nodev1.CreateVMRequest{
			SandboxId: id,
			Resources: &nodev1.Resources{Vcpus: 1, MemoryMib: 1024, DiskGib: 10},
		}); err != nil {
			t.Fatalf("CreateVM %s: %v", id, err)
		}
		vms = append(vms, id)
		stop, err := portStartListener(ctx, t, client, id, portStreamsLoopbackPort, true)
		if err != nil {
			t.Fatalf("loopback echo server in %s: %v", id, err)
		}
		defer stop()
		stop, err = portStartListener(ctx, t, client, id, portStreamsAnyPort, false)
		if err != nil {
			t.Fatalf("echo server in %s: %v", id, err)
		}
		defer stop()
		targets = append(targets, portStreamTargets(id, portStreamsPerTestVM)...)
	}

	r := portEchoStreams(ctx, client, targets, portStreamBytes)
	if r.succeeded() != len(targets) {
		t.Fatal(r.summary())
	}
	total := len(targets) * portStreamBytes
	t.Logf("throughput of %d concurrent streams: %d MiB echoed in %v, %.0f MB/s each way", len(targets),
		total>>20, r.elapsed.Round(time.Millisecond), float64(total)/1e6/r.elapsed.Seconds())

	// Every stream above has ended, so the VM starts from none open.
	t.Run("PerVMCap", func(t *testing.T) {
		r := portEchoStreams(ctx, client, portStreamTargets(vms[0], portStreamsCap+1), portStreamBytes)
		if refused := r.count(codes.ResourceExhausted); refused != 1 || r.succeeded() != portStreamsCap {
			t.Fatalf("%d streams over a cap of %d: %d refused with RESOURCE_EXHAUSTED and %d echoed, want 1 and %d: %s",
				portStreamsCap+1, portStreamsCap, refused, r.succeeded(), portStreamsCap, r.summary())
		}
	})

	for _, id := range vms {
		if _, err := client.DeleteVM(t.Context(), &nodev1.DeleteVMRequest{SandboxId: id}); err != nil {
			t.Fatalf("DeleteVM %s: %v", id, err)
		}
		tp.untrack(id)
	}
	tp.assertNoSandboxResources(t, cfg.StateDir)
}

// What the ports of a portFakeNode do.
const (
	portFakeEcho     = iota + 1 // echoes
	portFakeLateOpen            // echoes, after answering `opened` late
	portFakeFull                // refuses the stream
	portFakeCorrupt             // echoes with one byte changed
	portFakeBreak               // fails after the first data frame
	portFakeSilent              // never answers
)

// portFakeNode is an OpenPort server without VMs.
type portFakeNode struct {
	nodev1.UnimplementedNodeServer

	mu     sync.Mutex
	opened int
	// openedAtFirstData is how many streams had been answered `opened` when
	// the first data or half-close arrived on any of them; -1 before that.
	openedAtFirstData int
}

// OpenPort behaves as the requested port says.
func (f *portFakeNode) OpenPort(stream grpc.BidiStreamingServer[nodev1.PortFrame, nodev1.PortFrame]) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	port := first.GetOpen().GetPort()
	switch port {
	case portFakeFull:
		return status.Error(codes.ResourceExhausted, "too many port streams")
	case portFakeSilent:
		<-stream.Context().Done()
		return status.FromContextError(stream.Context().Err()).Err()
	case portFakeLateOpen:
		select {
		case <-stream.Context().Done():
			return status.FromContextError(stream.Context().Err()).Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
	f.mu.Lock()
	f.opened++
	f.mu.Unlock()
	if err := stream.Send(&nodev1.PortFrame{Frame: &nodev1.PortFrame_Opened{Opened: &nodev1.PortOpened{}}}); err != nil {
		return err
	}
	for corrupted := false; ; {
		frame, err := stream.Recv()
		f.mu.Lock()
		if f.openedAtFirstData < 0 {
			f.openedAtFirstData = f.opened
		}
		f.mu.Unlock()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		data := frame.GetData()
		switch {
		case port == portFakeBreak:
			return status.Error(codes.Unavailable, "sandbox left READY")
		case port == portFakeCorrupt && !corrupted && len(data) > 0:
			data[0]++
			corrupted = true
		}
		if err := stream.Send(&nodev1.PortFrame{Frame: &nodev1.PortFrame_Data{Data: data}}); err != nil {
			return err
		}
	}
}

// portFakeClient serves f on an in-memory gRPC connection.
func portFakeClient(t *testing.T, f *portFakeNode) nodev1.NodeClient {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	nodev1.RegisterNodeServer(srv, f)
	var wg sync.WaitGroup
	wg.Go(func() { _ = srv.Serve(lis) })
	conn, err := grpc.NewClient("passthrough:///node",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() {
		conn.Close()
		srv.Stop()
		wg.Wait()
	})
	return nodev1.NewNodeClient(conn)
}

// TestPortEchoStreams checks the stream driver of TestKVMPortStreams against a
// fake node: the barrier, the byte comparison, the bound and the summary.
func TestPortEchoStreams(t *testing.T) {
	// More than one stream window, so sending and reading must overlap.
	const size = 256 << 10
	for _, tc := range []struct {
		name              string
		odd               uint32 // the port of one stream among echoing ones
		timeout           time.Duration
		opened, succeeded int
		summary           []string
	}{
		{name: "all echo", odd: portFakeEcho, opened: 8, succeeded: 8},
		{name: "one opens late", odd: portFakeLateOpen, opened: 8, succeeded: 8},
		{name: "one refused", odd: portFakeFull, opened: 7, succeeded: 7,
			summary: []string{"7 of 8 streams succeeded (7 were open at once)", "stream 3 (bx_test port 3, localhost=false): ResourceExhausted: open: "}},
		{name: "one corrupted", odd: portFakeCorrupt, opened: 8, succeeded: 7,
			summary: []string{"7 of 8 streams succeeded (8 were open at once)", "stream 3 ", "or they differ"}},
		{name: "one broken", odd: portFakeBreak, opened: 8, succeeded: 7,
			summary: []string{"7 of 8 streams succeeded", "stream 3 ", "Unavailable: after 0 of 262144 bytes"}},
		{name: "one never opens", odd: portFakeSilent, timeout: 2 * time.Second, opened: 7, succeeded: 0,
			summary: []string{"0 of 8 streams succeeded (7 were open at once)", "DeadlineExceeded", "\n  ..."}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &portFakeNode{openedAtFirstData: -1}
			c := portFakeClient(t, f)
			ctx, cancel := context.WithTimeout(t.Context(), cmp.Or(tc.timeout, 20*time.Second))
			defer cancel()
			targets := make([]portStreamTarget, 8)
			for i := range targets {
				targets[i] = portStreamTarget{sandboxID: "bx_test", port: portFakeEcho}
			}
			targets[3].port = tc.odd

			r := portEchoStreams(ctx, c, targets, size)
			if r.opened != tc.opened || r.succeeded() != tc.succeeded {
				t.Fatalf("opened %d, succeeded %d, want %d and %d: %s", r.opened, r.succeeded(), tc.opened, tc.succeeded, r.summary())
			}
			wantRefused := 0
			if tc.odd == portFakeFull {
				wantRefused = 1
			}
			if got := r.count(codes.ResourceExhausted); got != wantRefused {
				t.Errorf("%d streams counted as RESOURCE_EXHAUSTED, want %d", got, wantRefused)
			}
			for _, want := range tc.summary {
				if got := r.summary(); !strings.Contains(got, want) {
					t.Errorf("summary lacks %q:\n%s", want, got)
				}
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			if tc.succeeded > 0 && f.openedAtFirstData != tc.opened {
				t.Errorf("data arrived when %d streams were open, want all %d first", f.openedAtFirstData, tc.opened)
			}
		})
	}
}

// TestPortStreamTargets checks that half of a VM's streams take each path, each
// to the echo server bound for it.
func TestPortStreamTargets(t *testing.T) {
	counts := map[portStreamTarget]int{}
	for _, target := range portStreamTargets("bx_test", portStreamsPerTestVM) {
		counts[target]++
	}
	want := map[portStreamTarget]int{
		{sandboxID: "bx_test", port: portStreamsLoopbackPort, localhost: true}: portStreamsPerTestVM / 2,
		{sandboxID: "bx_test", port: portStreamsAnyPort}:                       portStreamsPerTestVM / 2,
	}
	if !maps.Equal(counts, want) {
		t.Errorf("targets = %v, want %v", counts, want)
	}
}
