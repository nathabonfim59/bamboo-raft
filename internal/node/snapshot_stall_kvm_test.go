package node

import (
	"context"
	"fmt"
	"net"
	"path"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/mdlayher/vsock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/nodelink"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/memstore"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Real-KVM tests of a snapshot while the guest floods its console, same gate
// as kvm_test.go:
//
//	BBRAFT_TEST_KVM=1 BBRAFT_TEST_IMAGE_DIR=/path/to/images/out \
//	  go test ./internal/node -run '^TestKVMStalledSnapshot$' -v -timeout 13m
//
// Each case prints its timeline as KVM-SNAPSHOT-STALL lines, also when it
// fails. The times count from the start of the guest's writer.

const (
	// snapstallDelay is how long the writer waits after its start: the last
	// command in the guest is over by then.
	snapstallDelay = 5 * time.Second
	// snapstallCut is when Cut's call ends: long enough to reach the guest's
	// Freeze, and far below what one takes in a stall.
	snapstallCut = 10 * time.Second
	// snapstallCallBound bounds a snapshot that is not cut.
	snapstallCallBound = 5 * time.Minute
	// snapstallAsk bounds the wait for the guest's answer after its writer
	// ended: the longest lease a snapshot asks for, and some room.
	snapstallAsk = DefaultSnapshotLease + 30*time.Second
)

// snapstallTimeline is what happened to one VM, from several goroutines.
type snapstallTimeline struct {
	mu     sync.Mutex
	events []snapstallEvent
	// freezes are the node's Freeze calls in the order of their start.
	freezes []snapstallCall
	// freezing is closed when the node's first Freeze starts.
	freezing chan struct{}
}

type snapstallEvent struct {
	at   time.Time
	text string
}

// snapstallCall is one Freeze of the node; end is zero while it runs.
type snapstallCall struct {
	start, end time.Time
}

func (l *snapstallTimeline) note(format string, args ...any) {
	l.noteAt(time.Now(), format, args...)
}

func (l *snapstallTimeline) noteAt(at time.Time, format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, snapstallEvent{at: at, text: fmt.Sprintf(format, args...)})
}

// first is the node's first Freeze, and whether there was one.
func (l *snapstallTimeline) first() (snapstallCall, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.freezes) == 0 {
		return snapstallCall{}, false
	}
	return l.freezes[0], true
}

// print logs the events in the order of their times.
func (l *snapstallTimeline) print(t *testing.T, from time.Time) {
	t.Helper()
	l.mu.Lock()
	events := slices.Clone(l.events)
	l.mu.Unlock()
	slices.SortStableFunc(events, func(a, b snapstallEvent) int { return a.at.Compare(b.at) })
	for _, e := range events {
		t.Logf("KVM-SNAPSHOT-STALL %s %+.3fs %s", path.Base(t.Name()), e.at.Sub(from).Seconds(), e.text)
	}
}

// snapstallDialer is consoleKVMDiag's dialer that also puts the node's Freeze
// and Thaw calls into the timeline. It logs no lease token.
type snapstallDialer struct {
	diag *consoleKVMDiag
	line *snapstallTimeline
}

func (d *snapstallDialer) Dial(_ context.Context, cid uint32) (*grpc.ClientConn, error) {
	return grpc.NewClient(
		"passthrough:///bbraft-guest",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return vsock.DialContext(ctx, cid, GuestPort, nil)
		}),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(nodelink.MaxResponseBytes)),
		grpc.WithConnectParams(guestConnectParams),
		grpc.WithChainUnaryInterceptor(d.intercept, d.diag.intercept),
	)
}

func (d *snapstallDialer) intercept(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	name := path.Base(method)
	if name != "Freeze" && name != "Thaw" {
		return invoke(ctx, method, req, reply, cc, opts...)
	}
	l := d.line
	start := time.Now()
	n := -1
	if name == "Freeze" {
		l.mu.Lock()
		n = len(l.freezes)
		l.freezes = append(l.freezes, snapstallCall{start: start})
		if n == 0 {
			close(l.freezing)
		}
		l.mu.Unlock()
		name = fmt.Sprintf("Freeze %d", n+1)
	}
	l.noteAt(start, "the node's %s starts", name)
	err := invoke(ctx, method, req, reply, cc, opts...)
	end := time.Now()
	if n >= 0 {
		l.mu.Lock()
		l.freezes[n].end = end
		l.mu.Unlock()
	}
	l.noteAt(end, "the node's %s ended after %v: %v", name, end.Sub(start).Round(time.Millisecond), status.Code(err))
	return err
}

// snapstallVM is a READY VM whose CPU 0 is stuck in the interrupt of its
// serial port until about over.
type snapstallVM struct {
	m      *Manager
	client nodev1.NodeClient
	id     string
	line   *snapstallTimeline
	// asker is the test's own connection to the guest agent.
	asker guestv1.GuestClient
	over  time.Time
	// failed is set once the node marks the VM FAILED.
	failed atomic.Bool
}

// snapstallStart boots a VM on a node of its own, starts the writer on CPU 1
// and returns once the guest's kernel reported that CPU 0 is stuck.
func snapstallStart(t *testing.T, imageDir string) *snapstallVM {
	t.Helper()
	s := &snapstallVM{line: &snapstallTimeline{freezing: make(chan struct{})}}
	diag := newConsoleKVMDiag(t, "only")
	s.m = newKVMManagerWith(t, imageDir, func(cfg *Config) {
		cfg.ConsoleLogMax = consoleKVMMax
		cfg.Store = memstore.New()
		diag.configure(cfg)
		cfg.GuestDialer = &snapstallDialer{diag: diag, line: s.line}
	})
	// The hook runs just before the node records a VM as FAILED. No VM exists
	// yet that could read it.
	s.m.beforePersist = func() {
		s.failed.Store(true)
		s.line.note("the node marks the VM FAILED")
	}
	s.client = startNodeClient(t, &harness{mg: s.m})
	s.id = resumekvmCreate(t, s.client)
	diag.kernelLines.Store(true)

	v, err := s.m.lookup(s.id)
	if err != nil {
		t.Fatal(err)
	}
	v.mu.Lock()
	cid := v.meta.VsockCID
	v.mu.Unlock()
	conn, err := vsockDialer{}.Dial(t.Context(), cid)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	s.asker = guestv1.NewGuestClient(conn)
	// It is connected before the stall.
	pctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if _, err := s.asker.Ping(pctx, &guestv1.PingRequest{}); err != nil {
		t.Fatalf("Ping on the test's connection: %v", err)
	}

	consoleKVMStartTicker(t, s.client, s.id, 1, snapstallDelay, consoleKVMStallFor)
	from := time.Now().Add(snapstallDelay)
	s.over = from.Add(consoleKVMStallFor)
	s.line.noteAt(from, "the guest's writer starts, for %v", consoleKVMStallFor)
	s.line.noteAt(s.over, "the guest's writer should end")
	t.Cleanup(func() { s.line.print(t, from) })
	seen := diag.waitLockup(t, snapstallDelay+consoleKVMLockupWait)
	s.line.noteAt(seen.at, "the guest's kernel reports CPU 0 stuck for %v", seen.stuck)
	return s
}

// snapstallAnswer is what the guest said about the node's first Freeze.
type snapstallAnswer struct {
	// ended is the guest's first answer, which waits for a freeze that runs,
	// and frozen whether the root was frozen under a lease then.
	ended  time.Time
	frozen bool
	err    error
}

// watchGuest asks the guest, from a second after the node's first Freeze on,
// with a Thaw that names no lease: the agent takes the lock its Freeze holds,
// says FAILED_PRECONDITION while a lease holds the root and OK when none does.
// It never thaws, so it changes nothing for the node.
func (s *snapstallVM) watchGuest(t *testing.T) <-chan snapstallAnswer {
	out := make(chan snapstallAnswer, 1)
	ctx, cancel := context.WithDeadline(t.Context(), s.over.Add(snapstallAsk))
	t.Cleanup(cancel)
	go func() {
		var a snapstallAnswer
		defer func() { out <- a }()
		select {
		case <-s.line.freezing:
		case <-ctx.Done():
			a.err = fmt.Errorf("the node never called Freeze: %w", ctx.Err())
			return
		}
		time.Sleep(time.Second)
		for {
			_, err := s.asker.Thaw(ctx, &guestv1.ThawRequest{})
			now := time.Now()
			if code := status.Code(err); code != codes.OK && code != codes.FailedPrecondition {
				a.err = err
				s.line.noteAt(now, "the guest does not say whether it is frozen: %v", err)
				return
			}
			if a.ended.IsZero() {
				a.ended, a.frozen = now, err != nil
				s.line.noteAt(now, "the guest's first answer after the freeze: frozen under a lease: %t", a.frozen)
			}
			if err == nil {
				s.line.noteAt(now, "the guest is not frozen")
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
	}()
	return out
}

func (s *snapstallVM) vm(t *testing.T) *nodev1.VM {
	t.Helper()
	vm, err := s.m.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: s.id})
	if err != nil {
		t.Fatalf("GetVM: %v", err)
	}
	return vm
}

// wantReady waits for the guest's answer and requires a VM that reads READY
// until then. It goes on after a failure: the answer belongs to the record.
func (s *snapstallVM) wantReady(t *testing.T, answer <-chan snapstallAnswer) snapstallAnswer {
	t.Helper()
	vm := s.vm(t)
	s.line.note("the VM is %v %q", vm.GetState(), vm.GetError())
	last := nodev1.VMState_VM_STATE_READY
	for {
		if state := vm.GetState(); state != last {
			t.Errorf("the VM is %v after a snapshot of a stalled guest, want READY: %s", state, vm.GetError())
			last = state
		}
		select {
		case a := <-answer:
			if a.err != nil {
				t.Errorf("the guest's freeze state: %v", a.err)
			}
			return a
		case <-time.After(500 * time.Millisecond):
		}
		vm = s.vm(t)
	}
}

// wantWritable waits until the guest's writer is over and requires a guest
// that can write to its disk.
func (s *snapstallVM) wantWritable(t *testing.T) {
	t.Helper()
	time.Sleep(time.Until(s.over.Add(5 * time.Second)))
	if out := resumekvmExec(t, s.client, s.id, "echo written >after-stall && sync && cat after-stall"); out != "written\n" {
		t.Fatalf("a write after the stall reads back %q", out)
	}
}

// wantNeverFailed requires that the node never marked the VM FAILED, also not
// between two looks at its state.
func (s *snapstallVM) wantNeverFailed(t *testing.T) {
	t.Helper()
	if vm := s.vm(t); s.failed.Load() || vm.GetState() != nodev1.VMState_VM_STATE_READY {
		t.Errorf("the node marked the VM FAILED (%t) and it is %v at the end, want READY throughout: %s", s.failed.Load(), vm.GetState(), vm.GetError())
	}
}

// TestKVMStalledSnapshot: a writer in the guest keeps CPU 0 in the serial port's
// interrupt, so that freezing the file system takes far longer than usual. A
// SnapshotVM fails there: its first Freeze ends with its lease, before the end
// of its call. The VM stays READY, another snapshot is refused while the freeze
// still runs, the guest ends up thawed, and after the flood the next snapshot
// works (Cut). A SaveSnapshot with its long lease leaves a READY VM too, whether
// it works or its lease was over first; the case records how long the freeze
// took (Whole).
//
// The cases run one after the other: the stall depends on the host's CPUs.
func TestKVMStalledSnapshot(t *testing.T) {
	imageDir := requireKVM(t)

	t.Run("Cut", func(t *testing.T) {
		s := snapstallStart(t, imageDir)
		chain := uuid.NewV7().String()
		answer := s.watchGuest(t)

		ctx, cancel := context.WithTimeout(t.Context(), snapstallCut)
		defer cancel()
		stop := context.AfterFunc(ctx, func() { s.line.note("SnapshotVM's call is cut") })
		defer stop()
		s.line.note("SnapshotVM is called, for %v", snapstallCut)
		_, err := s.m.SnapshotVM(ctx, &nodev1.SnapshotVMRequest{SandboxId: s.id, ChainId: chain})
		s.line.note("SnapshotVM ended: %v", err)
		freeze, called := s.line.first()
		if !called {
			t.Fatalf("no proof: the call ended before the node's first Freeze: %v", err)
		}
		if err == nil {
			t.Fatalf("no proof: the snapshot worked within %v; its Freeze took %v", snapstallCut, freeze.end.Sub(freeze.start))
		}
		rctx, rcancel := context.WithTimeout(t.Context(), snapstallCut)
		defer rcancel()
		_, err = s.m.SnapshotVM(rctx, &nodev1.SnapshotVMRequest{SandboxId: s.id, ChainId: chain, Generation: 1})
		s.line.note("another SnapshotVM ended: %v", err)
		if status.Code(err) != codes.Unavailable {
			t.Errorf("another SnapshotVM while the guest still freezes = %v, want UNAVAILABLE", err)
		}

		a := s.wantReady(t, answer)
		// It proves nothing unless the freeze outlasted the call and the
		// cleanup after it.
		if bound := snapstallCut + DefaultSnapshotCleanupTimeout; a.err == nil && a.ended.Sub(freeze.start) < bound {
			t.Fatalf("no proof: the guest's freeze was over %v after its start, within the call and its cleanup (%v)", a.ended.Sub(freeze.start), bound)
		}
		if t.Failed() {
			return
		}
		s.wantWritable(t)
		nctx, ncancel := context.WithTimeout(t.Context(), snapstallCallBound)
		defer ncancel()
		if _, err := s.m.SnapshotVM(nctx, &nodev1.SnapshotVMRequest{SandboxId: s.id, ChainId: chain, Generation: 1}); err != nil {
			t.Fatalf("the next snapshot, after the stall: %v", err)
		}
		s.wantNeverFailed(t)
	})

	t.Run("Whole", func(t *testing.T) {
		s := snapstallStart(t, imageDir)
		answer := s.watchGuest(t)

		ctx, cancel := context.WithTimeout(t.Context(), snapstallCallBound)
		defer cancel()
		s.line.note("SaveSnapshot is called")
		err := saveSnapshot(ctx, s.m, s.id, "snapstall-whole")
		s.line.note("SaveSnapshot ended: %v", err)
		freeze, called := s.line.first()
		if !called {
			t.Fatalf("no proof: the call ended before the node's first Freeze: %v", err)
		}
		took := freeze.end.Sub(freeze.start)
		s.line.note("the first Freeze took %v, %v less than its lease; it ended %v before the writer", took.Round(time.Millisecond),
			(DefaultSnapshotLease - took).Round(time.Millisecond), s.over.Sub(freeze.end).Round(time.Millisecond))
		s.wantReady(t, answer)
		if t.Failed() {
			return
		}
		s.wantWritable(t)
		s.wantNeverFailed(t)
	})
}
