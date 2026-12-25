package node

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"path"
	"regexp"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mdlayher/vsock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/nathabonfim59/bamboo-raft/internal/nodelink"
)

const (
	// consoleKVMSlowPing is a Ping worth a line of its own.
	consoleKVMSlowPing = time.Second
	// consoleKVMKernelLines is how many kernel lines of one connection are
	// logged; all of them are counted.
	consoleKVMKernelLines = 50
)

// consoleKVMDiag puts into a KVM test's output, in one order, what one node
// process does: its own log, when its reader attached to the console, its
// calls to the guest that a freeze or a memory resume needs with their times,
// and the kernel's lines on the console. Each of its lines starts with "diag:"
// and has the time since the node's start. It changes no bound and no order of
// the node's steps.
type consoleKVMDiag struct {
	log   *slog.Logger
	start time.Time
	// kernelLines turns on the log of the kernel's lines, after the boot's.
	kernelLines atomic.Bool
	// lockups has the soft lockups of the guest's CPU 0 the kernel reported.
	lockups chan consoleKVMLockup
	// around, when not nil, runs each unary call of the node to the guest: it
	// calls next once and returns its error. Only TestKVMConsoleResume sets it,
	// before the node starts.
	around func(name string, next func() error) error
}

// consoleKVMLockup is one report of a soft lockup: at is when the node read
// it, and stuck how long the CPU had been stuck then.
type consoleKVMLockup struct {
	at    time.Time
	stuck time.Duration
}

// consoleKVMLockupLine is the kernel's report. Its seconds count from the
// CPU's last sign of life, also in the repeated reports of one lockup.
var consoleKVMLockupLine = regexp.MustCompile(`soft lockup - CPU#0 stuck for ([0-9]+)s!`)

// newConsoleKVMDiag is the diagnosis of the node process called name.
func newConsoleKVMDiag(t *testing.T, name string) *consoleKVMDiag {
	t.Helper()
	out := &consoleKVMOutput{out: t.Output()}
	t.Cleanup(out.end)
	return &consoleKVMDiag{
		log:     slog.New(slog.NewTextHandler(out, nil)).With("node", name),
		lockups: make(chan consoleKVMLockup, 16),
	}
}

// configure adds the diagnosis to a node's Config. It runs last, just before
// the node's start: it wraps the consoleConnect it finds.
func (d *consoleKVMDiag) configure(cfg *Config) {
	d.start = time.Now()
	cfg.Log = d.log
	cfg.GuestDialer = d
	connect := cfg.consoleConnect
	if connect == nil {
		connect = connectConsole
	}
	cfg.consoleConnect = func(ctx context.Context, target consoleTarget) (io.ReadCloser, error) {
		d.event("the reader dials the console")
		src, err := connect(ctx, target)
		if err != nil {
			d.event("the reader is not attached", "error", err)
			return nil, err
		}
		d.event("the reader is attached")
		return &consoleKVMCounted{ReadCloser: src, diag: d}, nil
	}
	cfg.memoryProbe = func(_ string, p memoryPoint) { d.event("memory step", "step", string(p)) }
}

func (d *consoleKVMDiag) event(msg string, args ...any) {
	d.log.Info("diag: "+msg, append(args, "since_start", time.Since(d.start).Round(time.Millisecond))...)
}

// Dial is vsockDialer's, with the times of the calls (GuestDialer).
func (d *consoleKVMDiag) Dial(_ context.Context, cid uint32) (*grpc.ClientConn, error) {
	d.event("the node dials the guest")
	return grpc.NewClient(
		"passthrough:///bbraft-guest",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return vsock.DialContext(ctx, cid, GuestPort, nil)
		}),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(nodelink.MaxResponseBytes)),
		grpc.WithConnectParams(guestConnectParams),
		grpc.WithChainUnaryInterceptor(d.intercept),
	)
}

// intercept logs the calls that a freeze or a memory resume needs, and each
// slow Ping, with their times.
func (d *consoleKVMDiag) intercept(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	name := path.Base(method)
	if d.around != nil {
		call := invoke
		invoke = func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, opts ...grpc.CallOption) error {
			return d.around(name, func() error { return call(ctx, method, req, reply, cc, opts...) })
		}
	}
	switch name {
	case "Ping":
	case "Freeze", "Thaw", "PrepareSuspend", "Resumed":
		d.event("guest call starts", "call", name)
	default:
		return invoke(ctx, method, req, reply, cc, opts...)
	}
	start := time.Now()
	err := invoke(ctx, method, req, reply, cc, opts...)
	if took := time.Since(start); name != "Ping" || took >= consoleKVMSlowPing {
		d.event("guest call ended", "call", name, "took", took.Round(time.Millisecond), "error", err)
	}
	return err
}

// waitLockup waits until the kernel reports a soft lockup of the guest's CPU 0.
func (d *consoleKVMDiag) waitLockup(t *testing.T, within time.Duration) consoleKVMLockup {
	t.Helper()
	select {
	case l := <-d.lockups:
		return l
	case <-time.After(within):
		t.Fatalf("no stall: the guest's kernel reported no soft lockup of CPU 0 within %v", within)
	}
	return consoleKVMLockup{}
}

// consoleKVMKernelLine is a line of the kernel's log, also behind the rest of
// another writer's line.
var consoleKVMKernelLine = regexp.MustCompile(`\[ *[0-9]+\.[0-9]{6}\] [^\r\n]*`)

// consoleKVMCounted counts what one connection to a console brought. Only the
// reader calls Read.
type consoleKVMCounted struct {
	io.ReadCloser
	diag    *consoleKVMDiag
	bytes   int
	kernel  int // lines of the kernel
	logged  int // of them, logged
	partial []byte
}

func (s *consoleKVMCounted) Read(p []byte) (int, error) {
	n, err := s.ReadCloser.Read(p)
	if n > 0 {
		if s.bytes == 0 {
			s.diag.event("the reader has its first bytes", "bytes", n)
		}
		s.bytes += n
		s.scan(p[:n])
	}
	if err != nil {
		s.diag.event("the console's connection ended", "bytes", s.bytes, "kernel_lines", s.kernel, "error", err)
	}
	return n, err
}

func (s *consoleKVMCounted) scan(p []byte) {
	s.partial = append(s.partial, p...)
	for {
		line, rest, ok := bytes.Cut(s.partial, []byte("\n"))
		if !ok {
			break
		}
		s.partial = rest
		found := consoleKVMKernelLine.Find(line)
		if found == nil {
			continue
		}
		s.kernel++
		if m := consoleKVMLockupLine.FindSubmatch(found); m != nil {
			// The expression leaves only digits; a number too big is no lockup.
			if n, err := strconv.Atoi(string(m[1])); err == nil {
				select {
				case s.diag.lockups <- consoleKVMLockup{at: time.Now(), stuck: time.Duration(n) * time.Second}:
				default: // nobody waits for that many
				}
			}
		}
		if s.diag.kernelLines.Load() && s.logged < consoleKVMKernelLines {
			s.logged++
			s.diag.event("the kernel wrote to the console", "line", string(found))
		}
	}
	if len(s.partial) > consoleReadSize {
		s.partial = nil // no line of the kernel is that long
	}
}

// consoleKVMOutput is a test's output for writers that may outlive the test:
// after end it drops what they write.
type consoleKVMOutput struct {
	mu  sync.Mutex
	out io.Writer
}

func (o *consoleKVMOutput) Write(p []byte) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.out == nil {
		return len(p), nil
	}
	return o.out.Write(p)
}

func (o *consoleKVMOutput) end() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.out = nil
}
