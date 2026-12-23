package node

import (
	"context"
	"errors"
	"math"
	"os/user"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// procsGuest is a guest service whose process calls the test controls. Every
// other call goes to the real service it wraps.
type procsGuest struct {
	guestv1.GuestServer
	list  func(ctx context.Context, req *guestv1.ListProcessesRequest) (*nodev1.ProcessList, error)
	stats func(ctx context.Context) (*nodev1.SandboxSample, error)
}

func (g *procsGuest) ListProcesses(ctx context.Context, req *guestv1.ListProcessesRequest) (*nodev1.ProcessList, error) {
	if g.list == nil {
		return g.GuestServer.ListProcesses(ctx, req)
	}
	return g.list(ctx, req)
}

func (g *procsGuest) Stats(ctx context.Context, req *guestv1.StatsRequest) (*nodev1.SandboxSample, error) {
	if g.stats == nil {
		return g.GuestServer.Stats(ctx, req)
	}
	return g.stats(ctx)
}

// procsHarness is a node whose guests are wrapped by wrap(n, real), n counting
// the VMs from 0.
func procsHarness(t *testing.T, wrap func(n int, real guestv1.GuestServer) guestv1.GuestServer) (*harness, nodev1.NodeClient) {
	t.Helper()
	var n atomic.Int32
	h := newHarness(t, harnessOptions{wrapGuest: func(real guestv1.GuestServer) guestv1.GuestServer {
		return wrap(int(n.Add(1))-1, real)
	}})
	return h, portClient(t, h.mg)
}

var procsSmall = &nodev1.Resources{Vcpus: 1, MemoryMib: 64, DiskGib: defaultTestBaseGiB}

// TestCleanProcessesLyingGuest: what the node makes of a guest that lies.
func TestCleanProcessesLyingGuest(t *testing.T) {
	huge := strings.Repeat("é", 5<<20) // 10 MB
	in := make([]*nodev1.ProcessInfo, 0, 10_010)
	for i := range 10_000 {
		in = append(in, &nodev1.ProcessInfo{Pid: int32(i + 1), CpuPercent: float64(i % 7), Command: "x", CommandId: "cmd_forged"})
	}
	in = append(in,
		nil,
		&nodev1.ProcessInfo{Pid: 20_001, CpuPercent: math.NaN(), Command: huge, User: huge},
		&nodev1.ProcessInfo{Pid: 20_002, CpuPercent: math.Inf(1)},
		&nodev1.ProcessInfo{Pid: 20_003, CpuPercent: -5},
		&nodev1.ProcessInfo{Pid: 20_004, CpuPercent: 1e9, Command: "bad\xff\xfeutf8", GroupPid: 4242, CommandId: "cmd_forged"},
		&nodev1.ProcessInfo{Pid: 20_005, StartedAtUnixMs: -1},
	)
	now := time.UnixMilli(1_700_000_000_123)
	list := cleanProcessList(&nodev1.ProcessList{SampledAtUnixMs: 5, Total: 3, Processes: in}, 500, 4, map[int32]string{4242: "cmd_real"}, now)
	if len(list.Processes) != 500 {
		t.Errorf("%d entries, want the limit 500", len(list.Processes))
	}
	if list.Total != 500 || list.SampledAtUnixMs != now.UnixMilli() {
		t.Errorf("total %d (a total below the entries is raised to them), sampled at %d (the node's clock)", list.Total, list.SampledAtUnixMs)
	}
	if !slices.IsSortedFunc(list.Processes, byLoadNode) {
		t.Error("the entries are not sorted again, busiest first")
	}
	for _, p := range list.Processes {
		if p.CpuPercent < 0 || p.CpuPercent > 400 || math.IsNaN(p.CpuPercent) {
			t.Fatalf("cpu %v of pid %d outside [0, 400]", p.CpuPercent, p.Pid)
		}
		if len([]rune(p.Command)) > 1000 || len([]rune(p.User)) > maxUserChars {
			t.Fatalf("a string of pid %d is not cut", p.Pid)
		}
		if p.CommandId != "" && p.GroupPid != 4242 {
			t.Fatalf("pid %d has the guest's command_id %q", p.Pid, p.CommandId)
		}
	}
	forged := cleanProcesses(in, 20_000, 120, 1, map[int32]string{4242: "cmd_real"})
	var found bool
	for _, p := range forged {
		switch p.Pid {
		case 20_004:
			found = true
			if p.CommandId != "cmd_real" || p.CpuPercent != 100 || p.Command != "bad�utf8" {
				t.Errorf("pid 20004 = %v, want the node's command_id, cpu capped at 100*vcpus, valid UTF-8", p)
			}
		case 20_001:
			if p.CpuPercent != 0 || len([]rune(p.Command)) != 120 || len([]rune(p.User)) != maxUserChars {
				t.Errorf("pid 20001 = cpu %v, %d, %d characters", p.CpuPercent, len([]rune(p.Command)), len([]rune(p.User)))
			}
		case 20_002, 20_003, 20_005:
			if p.CpuPercent != 0 || p.StartedAtUnixMs < 0 {
				t.Errorf("pid %d = %v", p.Pid, p)
			}
		default:
			if p.CommandId != "" {
				t.Fatalf("pid %d has command_id %q", p.Pid, p.CommandId)
			}
		}
	}
	if !found {
		t.Error("pid 20004 not in the list")
	}
}

func byLoadNode(a, b *nodev1.ProcessInfo) int {
	switch {
	case a.CpuPercent > b.CpuPercent:
		return -1
	case a.CpuPercent < b.CpuPercent:
		return 1
	case a.MemoryBytes > b.MemoryBytes:
		return -1
	case a.MemoryBytes < b.MemoryBytes:
		return 1
	}
	return int(a.Pid) - int(b.Pid)
}

func TestCleanSampleLyingGuest(t *testing.T) {
	in := &nodev1.SandboxSample{
		SandboxId: "bx_foreign", SampledAtUnixMs: 1, CpuPercent: 1e12, Vcpus: 9999,
		MemoryTotalBytes: 100, MemoryUsedBytes: 1 << 40, DiskTotalBytes: 50, DiskUsedBytes: 60,
		IoPressurePercent: math.NaN(), ProcessesTotal: 1,
	}
	for range 100 {
		in.Processes = append(in.Processes, &nodev1.ProcessInfo{Pid: 1, CommandId: "cmd_forged"})
	}
	now := time.UnixMilli(77)
	s := cleanSample(in, "bx_real", 2, nil, now)
	if s.SandboxId != "bx_real" || s.Vcpus != 2 || s.SampledAtUnixMs != 77 {
		t.Errorf("sandbox %q vcpus %d at %d: the node's own values", s.SandboxId, s.Vcpus, s.SampledAtUnixMs)
	}
	if s.CpuPercent != 200 || s.MemoryUsedBytes != 100 || s.DiskUsedBytes != 50 || s.IoPressurePercent != 0 {
		t.Errorf("cpu %v, memory used %d, disk used %d, io %v", s.CpuPercent, s.MemoryUsedBytes, s.DiskUsedBytes, s.IoPressurePercent)
	}
	if len(s.Processes) != 12 || s.ProcessesTotal != 12 {
		t.Errorf("%d entries of %d: want 12 and a total that is not below them", len(s.Processes), s.ProcessesTotal)
	}
	for _, p := range s.Processes {
		if p.CommandId != "" {
			t.Errorf("command_id %q from the guest", p.CommandId)
		}
	}
}

// TestListProcessesBoundsTheMessage: a guest message beyond the bound fails
// the call; it does not reach the node's memory.
func TestListProcessesBoundsTheMessage(t *testing.T) {
	h, c := procsHarness(t, func(_ int, real guestv1.GuestServer) guestv1.GuestServer {
		return &procsGuest{GuestServer: real, list: func(context.Context, *guestv1.ListProcessesRequest) (*nodev1.ProcessList, error) {
			return &nodev1.ProcessList{Total: 1, Processes: []*nodev1.ProcessInfo{{Pid: 1, Command: strings.Repeat("x", 6<<20)}}}, nil
		}}
	})
	id := ids.Sandbox()
	h.create(id, procsSmall)
	_, err := c.ListProcesses(portContext(t), &nodev1.ListProcessesRequest{SandboxId: id})
	if status.Code(err) != codes.ResourceExhausted {
		t.Errorf("a message of 6 MB = %v, want RESOURCE_EXHAUSTED", err)
	}
}

// TestListProcessesAnswersAsTheContract: the errors, the guest's lies and
// the old guest.
func TestListProcessesAnswersAsTheContract(t *testing.T) {
	var limit atomic.Uint32
	h, c := procsHarness(t, func(_ int, real guestv1.GuestServer) guestv1.GuestServer {
		return &procsGuest{GuestServer: real, list: func(_ context.Context, req *guestv1.ListProcessesRequest) (*nodev1.ProcessList, error) {
			limit.Store(req.GetLimit())
			var in []*nodev1.ProcessInfo
			for i := range 800 {
				in = append(in, &nodev1.ProcessInfo{Pid: int32(i + 1), CpuPercent: float64(i) / 10, Command: "c", CommandId: "cmd_forged", User: "u"})
			}
			return &nodev1.ProcessList{Total: 800, SampledAtUnixMs: 1, Processes: in}, nil
		}}
	})
	ctx := portContext(t)
	id := ids.Sandbox()
	h.create(id, procsSmall)
	l, err := c.ListProcesses(ctx, &nodev1.ListProcessesRequest{SandboxId: id, Limit: 3})
	if err != nil || len(l.Processes) != 3 || l.Total != 800 || limit.Load() != 3 {
		t.Fatalf("limit 3 = %v, %v (asked the guest for %d)", l, err, limit.Load())
	}
	if l.Processes[0].Pid != 800 || l.Processes[0].CommandId != "" || l.SampledAtUnixMs < 1_000_000_000_000 {
		t.Errorf("first entry %v, sampled at %d", l.Processes[0], l.SampledAtUnixMs)
	}
	l, err = c.ListProcesses(ctx, &nodev1.ListProcessesRequest{SandboxId: id})
	if err != nil || len(l.Processes) != 500 || limit.Load() != 500 {
		t.Errorf("default limit: %d entries, asked for %d, %v", len(l.Processes), limit.Load(), err)
	}
	_, err = c.ListProcesses(ctx, &nodev1.ListProcessesRequest{SandboxId: id, Limit: 501})
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("limit 501 = %v", err)
	}
	_, err = c.ListProcesses(ctx, &nodev1.ListProcessesRequest{SandboxId: ids.Sandbox(), Limit: 501})
	if status.Code(err) != codes.NotFound {
		t.Errorf("unknown VM with limit 501 = %v, want NOT_FOUND first", err)
	}
	if _, err := h.mg.StopVM(ctx, &nodev1.StopVMRequest{SandboxId: id, GraceSeconds: 1}); err != nil {
		t.Fatal(err)
	}
	_, err = c.ListProcesses(ctx, &nodev1.ListProcessesRequest{SandboxId: id, Limit: 501})
	if status.Code(err) != codes.FailedPrecondition {
		t.Errorf("stopped VM = %v, want FAILED_PRECONDITION", err)
	}
	info, err := c.Info(ctx, &nodev1.InfoRequest{})
	if err != nil || !info.Processes {
		t.Errorf("Info.processes = %v, %v", info.GetProcesses(), err)
	}
}

func TestListProcessesOldGuest(t *testing.T) {
	unimplemented := status.Error(codes.Unimplemented, "unknown method")
	h, c := procsHarness(t, func(_ int, real guestv1.GuestServer) guestv1.GuestServer {
		// A guest that predates the calls answers UNIMPLEMENTED.
		return &procsGuest{GuestServer: real,
			list: func(context.Context, *guestv1.ListProcessesRequest) (*nodev1.ProcessList, error) {
				return nil, unimplemented
			},
			stats: func(context.Context) (*nodev1.SandboxSample, error) { return nil, unimplemented }}
	})
	id := ids.Sandbox()
	h.create(id, procsSmall)
	_, err := c.ListProcesses(portContext(t), &nodev1.ListProcessesRequest{SandboxId: id})
	if status.Code(err) != codes.Unimplemented {
		t.Errorf("old guest = %v, want UNIMPLEMENTED", err)
	}
	st, err := c.SandboxStats(portContext(t), &nodev1.SandboxStatsRequest{})
	if err != nil || len(st.Samples) != 0 {
		t.Errorf("SandboxStats with an old guest = %v, %v; want an empty answer", st, err)
	}
}

// TestSandboxStatsHangingGuest: a guest that does not answer is left out
// after 5 s and the healthy one is there.
func TestSandboxStatsHangingGuest(t *testing.T) {
	h, c := procsHarness(t, func(n int, real guestv1.GuestServer) guestv1.GuestServer {
		return &procsGuest{GuestServer: real, stats: func(ctx context.Context) (*nodev1.SandboxSample, error) {
			if n == 0 {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return &nodev1.SandboxSample{MemoryTotalBytes: 10, MemoryUsedBytes: 5}, nil
		}}
	})
	hung, healthy := ids.Sandbox(), ids.Sandbox()
	h.create(hung, procsSmall)
	h.create(healthy, procsSmall)
	start := time.Now()
	st, err := c.SandboxStats(t.Context(), &nodev1.SandboxStatsRequest{})
	took := time.Since(start)
	if err != nil {
		t.Fatal(err)
	}
	if len(st.Samples) != 1 || st.Samples[0].SandboxId != healthy {
		t.Fatalf("samples %v, want only %s", st.Samples, healthy)
	}
	if took < 4*time.Second || took > 8*time.Second {
		t.Errorf("took %v, want about 5 s", took)
	}
}

// TestSandboxStatsManyAtOnce: 50 VMs are asked together, not one after the
// other, and come back sorted.
func TestSandboxStatsManyAtOnce(t *testing.T) {
	var inFlight, peak atomic.Int32
	h, c := procsHarness(t, func(_ int, real guestv1.GuestServer) guestv1.GuestServer {
		return &procsGuest{GuestServer: real, stats: func(ctx context.Context) (*nodev1.SandboxSample, error) {
			n := inFlight.Add(1)
			defer inFlight.Add(-1)
			for {
				p := peak.Load()
				if n <= p || peak.CompareAndSwap(p, n) {
					break
				}
			}
			select {
			case <-time.After(300 * time.Millisecond):
			case <-ctx.Done():
			}
			return &nodev1.SandboxSample{}, nil
		}}
	})
	want := make([]string, 50)
	for i := range want {
		want[i] = ids.Sandbox()
		h.create(want[i], procsSmall)
	}
	slices.Sort(want)
	start := time.Now()
	st, err := c.SandboxStats(t.Context(), &nodev1.SandboxStatsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	got := make([]string, len(st.Samples))
	for i, s := range st.Samples {
		got[i] = s.SandboxId
	}
	if !slices.Equal(got, want) {
		t.Errorf("samples %d, sorted by id: %v", len(got), slices.IsSorted(got))
	}
	if peak.Load() < 40 || time.Since(start) > 5*time.Second {
		t.Errorf("peak %d guests at once in %v: the VMs are not asked together", peak.Load(), time.Since(start))
	}
}

// TestSandboxStatsStopDuringCall: a VM that stops during the call is left
// out; the call and the other VM are fine.
func TestSandboxStatsStopDuringCall(t *testing.T) {
	asked := make(chan struct{}, 2)
	h, c := procsHarness(t, func(n int, real guestv1.GuestServer) guestv1.GuestServer {
		return &procsGuest{GuestServer: real, stats: func(ctx context.Context) (*nodev1.SandboxSample, error) {
			asked <- struct{}{}
			if n == 0 {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			time.Sleep(200 * time.Millisecond)
			return &nodev1.SandboxSample{}, nil
		}}
	})
	stopping, other := ids.Sandbox(), ids.Sandbox()
	h.create(stopping, procsSmall)
	h.create(other, procsSmall)
	type result struct {
		st  *nodev1.SandboxStatsResponse
		err error
	}
	done := make(chan result, 1)
	go func() {
		st, err := c.SandboxStats(t.Context(), &nodev1.SandboxStatsRequest{})
		done <- result{st, err}
	}()
	<-asked
	<-asked
	if _, err := h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: stopping, GraceSeconds: 1}); err != nil {
		t.Fatal(err)
	}
	select {
	case r := <-done:
		if r.err != nil || len(r.st.Samples) != 1 || r.st.Samples[0].SandboxId != other {
			t.Errorf("answer %v, %v; want only %s", r.st, r.err, other)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("the call waited for the stopped VM's guest")
	}
}

// TestSandboxStatsCallerLeaves: the caller's end ends every guest call and no
// goroutine stays.
func TestSandboxStatsCallerLeaves(t *testing.T) {
	var running atomic.Int32
	h, c := procsHarness(t, func(_ int, real guestv1.GuestServer) guestv1.GuestServer {
		return &procsGuest{GuestServer: real, stats: func(ctx context.Context) (*nodev1.SandboxSample, error) {
			running.Add(1)
			defer running.Add(-1)
			<-ctx.Done()
			return nil, ctx.Err()
		}}
	})
	for range 5 {
		h.create(ids.Sandbox(), procsSmall)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { _, err := c.SandboxStats(ctx, &nodev1.SandboxStatsRequest{}); done <- err }()
	deadline := time.Now().Add(5 * time.Second)
	for running.Load() < 5 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	select {
	case err := <-done:
		if status.Code(err) != codes.Canceled {
			t.Errorf("err %v, want CANCELED", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the call did not end with its caller")
	}
	for running.Load() != 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if n := running.Load(); n != 0 {
		t.Errorf("%d guest calls outlive the call", n)
	}
}

// TestRunningCommands: the pid of a command is known while it runs.
func TestRunningCommands(t *testing.T) {
	var r runningCommands
	r.set("bx_a", 10, "cmd_1")
	r.set("bx_b", 10, "cmd_2")
	r.set("bx_a", 0, "cmd_3")
	r.set("bx_a", 11, "")
	if got := r.of("bx_a"); len(got) != 1 || got[10] != "cmd_1" {
		t.Errorf("of(bx_a) = %v", got)
	}
	r.clear("bx_a", 10, "cmd_1")
	if got := r.of("bx_a"); len(got) != 0 {
		t.Errorf("after clear: %v", got)
	}
	if got := r.of("bx_b"); got[10] != "cmd_2" {
		t.Errorf("of(bx_b) = %v", got)
	}
	// A late clear of an ended command leaves a newer command with the same
	// pid alone.
	r.set("bx_a", 10, "cmd_old")
	r.set("bx_a", 10, "cmd_new")
	r.clear("bx_a", 10, "cmd_old")
	if got := r.of("bx_a"); got[10] != "cmd_new" {
		t.Errorf("a late clear of cmd_old removed the entry of cmd_new: %v", got)
	}
	r.clear("bx_a", 10, "cmd_new")
	if got := r.of("bx_a"); len(got) != 0 {
		t.Errorf("clear of the entry's own command left %v", got)
	}
	// Two holders of one command (a repeated StartProcess hands it to a second
	// follower): the entry stays until the last one gives it back.
	r.set("bx_a", 12, "cmd_twice")
	r.set("bx_a", 12, "cmd_twice")
	r.clear("bx_a", 12, "cmd_twice")
	if got := r.of("bx_a"); got[12] != "cmd_twice" {
		t.Errorf("one of two holders gave the entry back and it went: %v", got)
	}
	r.clear("bx_a", 12, "cmd_twice")
	if got := r.of("bx_a"); len(got) != 0 {
		t.Errorf("both holders gave the entry back and it stayed: %v", got)
	}
	// A clear of an entry that is not there changes nothing.
	r.clear("bx_a", 13, "cmd_none")
	if got := r.of("bx_a"); len(got) != 0 {
		t.Errorf("a clear of nothing left %v", got)
	}
}

// listOf returns the pid-keyed command ids of one VM through the RPC, with a
// guest that lists the given group pids.
type pidLister struct {
	mu   sync.Mutex
	pids []int32
}

func (p *pidLister) set(pids ...int32) { p.mu.Lock(); p.pids = pids; p.mu.Unlock() }

func (p *pidLister) list(context.Context, *guestv1.ListProcessesRequest) (*nodev1.ProcessList, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := &nodev1.ProcessList{}
	for _, pid := range p.pids {
		out.Processes = append(out.Processes, &nodev1.ProcessInfo{Pid: pid, GroupPid: pid, Command: "x"})
	}
	out.Total = uint32(len(out.Processes))
	return out, nil
}

func commandIDOf(t *testing.T, c nodev1.NodeClient, id string, pid int32) string {
	t.Helper()
	l, err := c.ListProcesses(portContext(t), &nodev1.ListProcessesRequest{SandboxId: id})
	if err != nil {
		t.Fatalf("ListProcesses: %v", err)
	}
	for _, p := range l.Processes {
		if p.Pid == pid {
			return p.CommandId
		}
	}
	t.Fatalf("pid %d not listed", pid)
	return ""
}

// TestCommandIDOfExec: set from the Started frame, gone when the RPC returned,
// so a pid that is used again later does not get the old id.
func TestCommandIDOfExec(t *testing.T) {
	lister := &pidLister{}
	h, c := procsHarness(t, func(_ int, real guestv1.GuestServer) guestv1.GuestServer {
		return &procsGuest{GuestServer: real, list: lister.list}
	})
	id := ids.Sandbox()
	h.create(id, procsSmall)
	ctx := portContext(t)
	cmdID := ids.New("cmd_", 12)
	stream, err := c.Exec(ctx, &nodev1.ExecRequest{
		SandboxId: id, Command: "sleep 2", CommandId: cmdID, Capture: &nodev1.Capture{Enabled: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	ev, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	pid := ev.GetStarted().GetPid()
	if pid == 0 {
		t.Fatalf("first event %v, want started", ev)
	}
	lister.set(pid, pid+1)
	if got := commandIDOf(t, c, id, pid); got != cmdID {
		t.Errorf("command_id of the running Exec %q, want %q", got, cmdID)
	}
	if got := commandIDOf(t, c, id, pid+1); got != "" {
		t.Errorf("command_id of another pid %q", got)
	}
	for {
		if _, err := stream.Recv(); err != nil {
			break
		}
	}
	// The pid is used again by something else: it gets no id.
	deadline := time.Now().Add(5 * time.Second)
	for h.mg.output.running.of(id)[pid] != "" && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := commandIDOf(t, c, id, pid); got != "" {
		t.Errorf("command_id %q for a pid that was used again after the Exec ended", got)
	}
}

// TestCommandIDOfDetached: from the follower's record while the process runs,
// by a follower that starts fresh (what a restarted node has), and not after
// the process ended.
func TestCommandIDOfDetached(t *testing.T) {
	lister := &pidLister{}
	h, c := procsHarness(t, func(_ int, real guestv1.GuestServer) guestv1.GuestServer {
		return &procsGuest{GuestServer: real, list: lister.list}
	})
	id := ids.Sandbox()
	h.create(id, procsSmall)
	ctx := portContext(t)
	cmdID := ids.New("cmd_", 12)
	p, err := c.StartProcess(ctx, &nodev1.StartProcessRequest{
		SandboxId: id, ProcessId: 7, Command: "sleep 30", CommandId: cmdID, Capture: &nodev1.Capture{Enabled: true},
	})
	if err != nil || p.Pid == 0 {
		t.Fatalf("StartProcess = %v, %v", p, err)
	}
	lister.set(p.Pid)
	waitFor := func(what string, ok func() bool) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for !ok() {
			if time.Now().After(deadline) {
				t.Fatalf("still waiting for %s", what)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	waitFor("the follower to see the process", func() bool { return h.mg.output.running.of(id)[p.Pid] == cmdID })
	if got := commandIDOf(t, c, id, p.Pid); got != cmdID {
		t.Errorf("command_id %q, want %q", got, cmdID)
	}

	// A node that restarted has followers with no memory: the first record
	// they read sets the pid again.
	h.mg.output.running.clear(id, p.Pid, cmdID)
	s, err := h.mg.readySession(id)
	if err != nil {
		t.Fatal(err)
	}
	j, ok := h.mg.output.store.ByProcess(id, 7)
	if !ok {
		t.Fatal("no journal")
	}
	fresh := &follower{client: s.client, j: j, id: 7, running: &h.mg.output.running, sandbox: id}
	if _, err := fresh.look(ctx); err != nil {
		t.Fatal(err)
	}
	if got := commandIDOf(t, c, id, p.Pid); got != cmdID {
		t.Errorf("command_id %q after a fresh follower looked, want %q", got, cmdID)
	}

	if _, err := c.KillProcess(ctx, &nodev1.KillProcessRequest{SandboxId: id, ProcessId: 7, GraceSeconds: 1}); err != nil {
		t.Fatal(err)
	}
	waitFor("the entry to go with the process", func() bool { return h.mg.output.running.of(id)[p.Pid] == "" })
	if got := commandIDOf(t, c, id, p.Pid); got != "" {
		t.Errorf("command_id %q after the process ended", got)
	}
}

// procsFirstLook holds the first GetProcess after each StartProcess of a guest,
// which is the follower's first record, until free is called or the call ends.
type procsFirstLook struct {
	held    atomic.Bool
	release chan struct{}
	once    sync.Once
}

func (l *procsFirstLook) free() { l.once.Do(func() { close(l.release) }) }

// procsHeldGuest is a guest whose follower gets no record while its
// procsFirstLook holds it.
type procsHeldGuest struct {
	guestv1.GuestServer
	look *procsFirstLook
}

func (g *procsHeldGuest) StartProcess(ctx context.Context, req *guestv1.StartProcessRequest) (*nodev1.Process, error) {
	p, err := g.GuestServer.StartProcess(ctx, req)
	if err == nil {
		g.look.held.Store(true)
	}
	return p, err
}

func (g *procsHeldGuest) GetProcess(ctx context.Context, req *guestv1.GetProcessRequest) (*nodev1.ProcessOutput, error) {
	if g.look.held.CompareAndSwap(true, false) {
		select {
		case <-g.look.release:
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		}
	}
	return g.GuestServer.GetProcess(ctx, req)
}

// procsWaitFor polls ok for up to 10 seconds.
func procsWaitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("still waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestCommandIDOfDetachedBeforeItsFollower: a detached process's command_id is
// set once StartProcess returned, before its follower read any record (the
// suite's Processes group once listed it empty on a real VM), and it goes with
// the process: when it is killed, when it ends before the follower's first
// record, and when its VM is deleted meanwhile. A repeated StartProcess leaves
// it in place.
func TestCommandIDOfDetachedBeforeItsFollower(t *testing.T) {
	setup := func(t *testing.T) (*harness, nodev1.NodeClient, *procsFirstLook, *pidLister, string) {
		t.Helper()
		lister := &pidLister{}
		look := &procsFirstLook{release: make(chan struct{})}
		t.Cleanup(look.free)
		h, c := procsHarness(t, func(_ int, real guestv1.GuestServer) guestv1.GuestServer {
			return &procsHeldGuest{GuestServer: &procsGuest{GuestServer: real, list: lister.list}, look: look}
		})
		id := ids.Sandbox()
		h.create(id, procsSmall)
		return h, c, look, lister, id
	}
	start := func(t *testing.T, c nodev1.NodeClient, id string, processID uint32, command, cmdID string) *nodev1.Process {
		t.Helper()
		p, err := c.StartProcess(portContext(t), &nodev1.StartProcessRequest{
			SandboxId: id, ProcessId: processID, Command: command, CommandId: cmdID, Capture: &nodev1.Capture{Enabled: true},
		})
		if err != nil || p.Pid == 0 {
			t.Fatalf("StartProcess = %v, %v", p, err)
		}
		return p
	}

	t.Run("Killed", func(t *testing.T) {
		h, c, look, lister, id := setup(t)
		cmdID := ids.New("cmd_", 12)
		p := start(t, c, id, 7, "sleep 30", cmdID)
		lister.set(p.Pid)
		// The follower has no record yet: only the start can have named it.
		if got := commandIDOf(t, c, id, p.Pid); got != cmdID {
			t.Errorf("command_id %q right after StartProcess, before the follower's first record, want %q", got, cmdID)
		}
		look.free()
		// The same start again hands the process to a second follower, which
		// finds it followed: the first one's entry stays.
		if again := start(t, c, id, 7, "sleep 30", cmdID); again.Pid != p.Pid {
			t.Fatalf("repeated StartProcess gave pid %d, want %d", again.Pid, p.Pid)
		}
		for range 25 {
			if got := commandIDOf(t, c, id, p.Pid); got != cmdID {
				t.Fatalf("command_id %q after a repeated StartProcess, want %q", got, cmdID)
			}
			time.Sleep(40 * time.Millisecond)
		}
		if _, err := c.KillProcess(portContext(t), &nodev1.KillProcessRequest{SandboxId: id, ProcessId: 7, GraceSeconds: 1}); err != nil {
			t.Fatal(err)
		}
		procsWaitFor(t, "the entry to go with the process", func() bool { return h.mg.output.running.of(id)[p.Pid] == "" })
		if got := commandIDOf(t, c, id, p.Pid); got != "" {
			t.Errorf("command_id %q after the process ended", got)
		}
	})

	t.Run("EndsFirst", func(t *testing.T) {
		h, c, look, _, id := setup(t)
		p := start(t, c, id, 8, "true", ids.New("cmd_", 12))
		look.free()
		procsWaitFor(t, "the entry of a process that ended before its follower's first record to go",
			func() bool { return h.mg.output.running.of(id)[p.Pid] == "" })
	})

	t.Run("Deleted", func(t *testing.T) {
		h, c, _, lister, id := setup(t)
		cmdID := ids.New("cmd_", 12)
		p := start(t, c, id, 9, "sleep 30", cmdID)
		lister.set(p.Pid)
		if got := commandIDOf(t, c, id, p.Pid); got != cmdID {
			t.Errorf("command_id %q right after StartProcess, before the follower's first record, want %q", got, cmdID)
		}
		// The follower's first record never comes: the VM goes first.
		if _, err := h.mg.DeleteVM(t.Context(), &nodev1.DeleteVMRequest{SandboxId: id}); err != nil {
			t.Fatal(err)
		}
		procsWaitFor(t, "the entry to go with the VM", func() bool { return len(h.mg.output.running.of(id)) == 0 })
	})
}

// TestFakeGuestEndsItsProcesses: no test leaves a detached process on this
// host, also when its VM was stopped before, or when it ended early.
func TestFakeGuestEndsItsProcesses(t *testing.T) {
	var pid int
	t.Run("test", func(t *testing.T) {
		h := newHarness(t, harnessOptions{})
		c := portClient(t, h.mg)
		ctx := portContext(t)
		id := ids.Sandbox()
		h.create(id, procsSmall)
		p, err := c.StartProcess(ctx, &nodev1.StartProcessRequest{SandboxId: id, ProcessId: 7, Command: "sleep 60 & sleep 60"})
		if err != nil || p.Pid == 0 {
			t.Fatalf("StartProcess = %v, %v", p, err)
		}
		pid = int(p.Pid)
		if _, err := h.mg.StopVM(ctx, &nodev1.StopVMRequest{SandboxId: id, GraceSeconds: 1}); err != nil {
			t.Fatal(err)
		}
		if err := syscall.Kill(-pid, 0); err != nil {
			t.Fatalf("the group ended before the cleanup: %v", err)
		}
	})
	if err := syscall.Kill(-pid, 0); pid == 0 || !errors.Is(err, syscall.ESRCH) {
		t.Errorf("process group %d after the test's cleanup: %v, want none", pid, err)
		syscall.Kill(-pid, syscall.SIGKILL)
	}
}

// TestProcessesOfTheFakeLauncherGuest goes through the steps of the suite's
// Processes group against the real guest service the fake launcher runs: the
// guest is the host, so the processes are the test user's and there can be
// more than 500 of them.
func TestProcessesOfTheFakeLauncherGuest(t *testing.T) {
	h := newHarness(t, harnessOptions{})
	c := portClient(t, h.mg)
	ctx := portContext(t)
	me, err := user.Current()
	if err != nil {
		t.Skipf("no current user: %v", err)
	}
	id := ids.Sandbox()
	h.create(id, procsSmall)
	const marker = "bbraft-node-test-marker"
	cmdID := ids.New("cmd_", 12)
	p, err := c.StartProcess(ctx, &nodev1.StartProcessRequest{
		SandboxId: id, ProcessId: 9001, Command: ": " + marker + "; while [ $SECONDS -lt 120 ]; do :; done",
		CommandId: cmdID, Capture: &nodev1.Capture{Enabled: true},
	})
	if err != nil {
		t.Fatal(err)
	}

	var list *nodev1.ProcessList
	var found *nodev1.ProcessInfo
	deadline := time.Now().Add(30 * time.Second)
	for found == nil || found.CpuPercent <= 1 || found.CommandId != cmdID {
		if time.Now().After(deadline) {
			t.Fatalf("the busy process is not listed with cpu and command_id: %v", found)
		}
		if list, err = c.ListProcesses(ctx, &nodev1.ListProcessesRequest{SandboxId: id}); err != nil {
			t.Fatalf("ListProcesses: %v", err)
		}
		found = nil
		if i := slices.IndexFunc(list.Processes, func(q *nodev1.ProcessInfo) bool { return q.Pid == p.Pid }); i >= 0 {
			found = list.Processes[i]
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !strings.Contains(found.Command, marker) || found.User != me.Username || found.GroupPid != p.Pid || found.MemoryBytes == 0 || found.StartedAtUnixMs == 0 {
		t.Errorf("process %v: want the command with %q, user %q, group_pid %d, memory and start time", found, marker, me.Username, p.Pid)
	}
	// total is as it is here: all of the host's processes, which can pass 500.
	if list.Total < uint32(len(list.Processes)) || len(list.Processes) > 500 || list.Total < 2 || list.SampledAtUnixMs == 0 {
		t.Errorf("list of %d with total %d", len(list.Processes), list.Total)
	}
	if !slices.IsSortedFunc(list.Processes, byLoadNode) {
		t.Error("processes are not sorted, busiest first")
	}
	one, err := c.ListProcesses(ctx, &nodev1.ListProcessesRequest{SandboxId: id, Limit: 1})
	if err != nil || len(one.Processes) != 1 || one.Total < 2 {
		t.Errorf("limit 1 = %v, %v", one, err)
	}
	if _, err = c.ListProcesses(ctx, &nodev1.ListProcessesRequest{SandboxId: id, Limit: 501}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("limit 501 = %v", err)
	}
	st, err := c.SandboxStats(ctx, &nodev1.SandboxStatsRequest{})
	if err != nil || len(st.Samples) != 1 {
		t.Fatalf("SandboxStats = %v, %v", st, err)
	}
	s := st.Samples[0]
	if s.SandboxId != id || s.Vcpus != 1 || s.CpuPercent < 0 || s.CpuPercent > 100 || s.MemoryUsedBytes == 0 || s.MemoryUsedBytes > s.MemoryTotalBytes ||
		s.DiskTotalBytes == 0 || s.DiskUsedBytes > s.DiskTotalBytes || len(s.Processes) == 0 || len(s.Processes) > 12 || int(s.ProcessesTotal) < len(s.Processes) {
		t.Errorf("implausible sample %v", s)
	}
	if !slices.IsSortedFunc(s.Processes, byLoadNode) {
		t.Error("sample processes are not sorted")
	}
	if _, err := h.mg.StopVM(ctx, &nodev1.StopVMRequest{SandboxId: id, GraceSeconds: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err = c.ListProcesses(ctx, &nodev1.ListProcessesRequest{SandboxId: id}); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("stopped VM = %v", err)
	}
	if st, err = c.SandboxStats(ctx, &nodev1.SandboxStatsRequest{}); err != nil || len(st.Samples) != 0 {
		t.Errorf("stopped VM sampled: %v, %v", st, err)
	}
}
