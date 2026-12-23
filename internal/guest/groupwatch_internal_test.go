package guest

import (
	"context"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
)

// watchService is a bare Service for the shared group scan: every scan is
// the function given, and counts.
func watchService(scan func(n int64) (map[int]struct{}, bool)) (*Service, *atomic.Int64) {
	var calls atomic.Int64
	s := &Service{log: slog.New(slog.DiscardHandler)}
	s.listGroups = func() (map[int]struct{}, bool) {
		return scan(calls.Add(1))
	}
	return s, &calls
}

func waitEnded(t *testing.T, s *Service, pgid int) <-chan struct{} {
	t.Helper()
	ch := make(chan struct{})
	go func() { s.waitGroupEnded(pgid); close(ch) }()
	return ch
}

// TestSharedScanCostDoesNotGrow: 50 watched groups cost the scans of one.
// Before the shared scan each supervisor scanned /proc itself.
func TestSharedScanCostDoesNotGrow(t *testing.T) {
	scans := func(groups int) int64 {
		var gone atomic.Bool
		s, calls := watchService(func(int64) (map[int]struct{}, bool) {
			live := map[int]struct{}{}
			if !gone.Load() {
				for i := range groups {
					live[1000+i] = struct{}{}
				}
			}
			return live, true
		})
		var chans []<-chan struct{}
		for i := range groups {
			chans = append(chans, waitEnded(t, s, 1000+i))
		}
		time.Sleep(500 * time.Millisecond)
		n := calls.Load()
		gone.Store(true) // the groups end, and so do the watches
		for _, ch := range chans {
			<-ch
		}
		return n
	}
	one, fifty := scans(1), scans(50)
	t.Logf("scans in 500 ms: 1 group %d, 50 groups %d", one, fifty)
	if fifty > one+one/2+3 {
		t.Errorf("50 groups made %d scans, 1 group made %d; the scan must be shared", fifty, one)
	}
}

// TestSharedScanEndsWithTheLastWatch: the loop does not run while nobody
// watches.
func TestSharedScanEndsWithTheLastWatch(t *testing.T) {
	s, calls := watchService(func(int64) (map[int]struct{}, bool) { return map[int]struct{}{}, true })
	select {
	case <-waitEnded(t, s, 77):
	case <-time.After(5 * time.Second):
		t.Fatal("an empty group never ended")
	}
	time.Sleep(3 * procGroupPoll)
	before := calls.Load()
	time.Sleep(6 * procGroupPoll)
	if after := calls.Load(); after != before {
		t.Errorf("scans went on after the last watch: %d, then %d", before, after)
	}
	s.groups.mu.Lock()
	running := s.groups.running
	s.groups.mu.Unlock()
	if running {
		t.Error("the loop is still marked running")
	}
	// And it starts again for a new watch.
	select {
	case <-waitEnded(t, s, 78):
	case <-time.After(5 * time.Second):
		t.Fatal("a later watch never ended")
	}
}

// TestSharedScanCountsOnlyScansAfterTheWatch: a group counts as over only
// after procEmptyConfirmations scans in a row that began after the watch was
// added, never one that was already running.
func TestSharedScanCountsOnlyScansAfterTheWatch(t *testing.T) {
	started := make(chan int64, 1)
	release := make(chan struct{})
	var gone atomic.Bool
	s, calls := watchService(func(n int64) (map[int]struct{}, bool) {
		if gone.Load() {
			return map[int]struct{}{}, true
		}
		if n == 2 { // the scan that is running when the second watch comes
			started <- n
			<-release
		}
		return map[int]struct{}{1: {}}, true // group 1 lives, group 2 is empty
	})
	keep := waitEnded(t, s, 1)
	<-started
	at := calls.Load() // scan 2 is inside its read
	done := waitEnded(t, s, 2)
	// The second watch is added in a goroutine: release scan 2 only when the
	// watcher holds both, so that the scan runs while the watch exists.
	for deadline := time.Now().Add(5 * time.Second); ; {
		s.groups.mu.Lock()
		n := len(s.groups.watches)
		s.groups.mu.Unlock()
		if n == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the watcher holds %d watches, want 2", n)
		}
		time.Sleep(time.Millisecond)
	}
	close(release)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("an empty group never ended")
	}
	// Scan 2 began before the watch, so the scans 3, 4 and 5 are the ones.
	got := calls.Load()
	gone.Store(true)
	<-keep
	if got < at+procEmptyConfirmations {
		t.Errorf("the group ended after scan %d; the first scan that counts is %d and %d are needed", got, at+1, procEmptyConfirmations)
	}
}

// TestSharedScanUnreadableProcIsAlive: a /proc that cannot be read proves
// nothing.
func TestSharedScanUnreadableProcIsAlive(t *testing.T) {
	var readable atomic.Bool
	s, _ := watchService(func(int64) (map[int]struct{}, bool) {
		if readable.Load() {
			return map[int]struct{}{}, true
		}
		return nil, false
	})
	ch := waitEnded(t, s, 5)
	select {
	case <-ch:
		t.Fatal("a group ended although /proc could not be read")
	case <-time.After(10 * procGroupPoll):
	}
	readable.Store(true)
	<-ch
}

// TestSharedScanAlivenessResets: one scan that sees the group between two
// empty ones starts the count again.
func TestSharedScanAlivenessResets(t *testing.T) {
	s, calls := watchService(func(n int64) (map[int]struct{}, bool) {
		if n == 3 {
			return map[int]struct{}{9: {}}, true
		}
		return map[int]struct{}{}, true
	})
	<-waitEnded(t, s, 9)
	if got := calls.Load(); got < 3+procEmptyConfirmations {
		t.Errorf("ended after %d scans; a live scan at 3 means %d", got, 3+procEmptyConfirmations)
	}
}

// TestLiveGroupSetReal: the real scan sees this process's group and not a
// group that does not exist.
func TestLiveGroupSetReal(t *testing.T) {
	s := &Service{}
	live, ok := s.liveGroupSet()
	if !ok {
		t.Skip("no /proc")
	}
	if _, found := live[syscallGetpgrp()]; !found {
		t.Errorf("the test's own group %d is not live", syscallGetpgrp())
	}
	if _, found := live[1<<30]; found {
		t.Error("an impossible group is live")
	}
}

func syscallGetpgrp() int { return syscall.Getpgrp() }

// TestStartProcessAfterShutdown: a start once the service is closed is
// refused UNAVAILABLE, not with an internal error, and creates nothing.
func TestStartProcessAfterShutdown(t *testing.T) {
	h := newProcRegressHarness(t, nil)
	if err := h.svc.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	_, err := h.svc.StartProcess(context.Background(), &guestv1.StartProcessRequest{ProcessId: 5, Command: "true"})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("StartProcess after Shutdown = %v, want UNAVAILABLE", err)
	}
	if h.svc.lookupProc(5) != nil {
		t.Error("the refused start left a registration")
	}
}

// TestStartProcessAfterQuiesce: the first half of the stop refuses starts and
// leaves everything else open.
func TestStartProcessAfterQuiesce(t *testing.T) {
	h := newProcRegressHarness(t, nil)
	if _, err := h.svc.StartProcess(context.Background(), &guestv1.StartProcessRequest{ProcessId: 1, Command: "sleep 30"}); err != nil {
		t.Fatal(err)
	}
	if err := h.svc.Quiesce(context.Background()); err != nil {
		t.Fatal(err)
	}
	_, err := h.svc.StartProcess(context.Background(), &guestv1.StartProcessRequest{ProcessId: 2, Command: "true"})
	if status.Code(err) != codes.Unavailable {
		t.Errorf("StartProcess after Quiesce = %v, want UNAVAILABLE", err)
	}
	entries, _ := os.ReadDir(h.procs)
	for _, e := range entries {
		if e.Name() == "2" || e.Name() == "2.log" {
			t.Errorf("the refused start created %s", e.Name())
		}
	}
	// An existing id is still answered, and the process can be killed.
	if _, err := h.svc.StartProcess(context.Background(), &guestv1.StartProcessRequest{ProcessId: 1, Command: "sleep 30"}); err != nil {
		t.Errorf("repeat of an existing start: %v", err)
	}
	if _, err := h.svc.KillProcess(context.Background(), &guestv1.KillProcessRequest{ProcessId: 1, GraceSeconds: 1}); err != nil {
		t.Errorf("KillProcess: %v", err)
	}
}

// TestGuestListProcessesAndStats goes through the RPCs on this machine.
func TestGuestListProcessesAndStats(t *testing.T) {
	h := newProcRegressHarness(t, nil)
	ctx := context.Background()
	if _, err := h.svc.ListProcesses(ctx, &guestv1.ListProcessesRequest{Limit: 501}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("limit 501 = %v, want INVALID_ARGUMENT", err)
	}
	list, err := h.svc.ListProcesses(ctx, &guestv1.ListProcessesRequest{})
	if err != nil {
		t.Skipf("no /proc: %v", err)
	}
	self := int32(os.Getpid())
	found := false
	for _, p := range list.Processes {
		if p.Pid == self {
			found = true
		}
		if p.CommandId != "" {
			t.Errorf("the guest set command_id %q", p.CommandId)
		}
	}
	if !found || list.Total < uint32(len(list.Processes)) {
		t.Errorf("own pid listed: %v, total %d of %d", found, list.Total, len(list.Processes))
	}
	st, err := h.svc.Stats(ctx, &guestv1.StatsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if st.SandboxId != "" || st.Vcpus == 0 || st.MemoryTotalBytes == 0 || len(st.Processes) > 12 || st.DiskTotalBytes == 0 {
		t.Errorf("sample %v", st)
	}
}

// TestSharedScanRacesAreClean hammers add and end from many goroutines.
func TestSharedScanRacesAreClean(t *testing.T) {
	var live sync.Map
	s, _ := watchService(func(int64) (map[int]struct{}, bool) {
		m := map[int]struct{}{}
		live.Range(func(k, _ any) bool { m[k.(int)] = struct{}{}; return true })
		return m, true
	})
	var wg sync.WaitGroup
	for i := range 40 {
		live.Store(i, struct{}{})
		wg.Go(func() {
			time.Sleep(time.Duration(i) * time.Millisecond)
			live.Delete(i)
			s.waitGroupEnded(i)
		})
	}
	wg.Wait()
}

// TestLiveGroupSetUnreadableStat: only ENOENT and ESRCH mean that a process is
// gone. Any other error (out of descriptors or memory, a bad answer) makes the
// whole scan unreadable, so that every group counts as alive.
func TestLiveGroupSetUnreadableStat(t *testing.T) {
	dir := t.TempDir()
	write := func(pid, stat string) {
		t.Helper()
		if err := os.MkdirAll(dir+"/"+pid, 0o755); err != nil {
			t.Fatal(err)
		}
		if stat != "" {
			if err := os.WriteFile(dir+"/"+pid+"/stat", []byte(stat), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	write("10", "10 (a) S 1 10 10 0")
	write("11", "") // no stat file: it ended during the scan
	s := &Service{}
	live, ok := s.liveGroupSetIn(dir)
	if !ok {
		t.Fatal("a process that ended during the scan made the scan unreadable")
	}
	if _, found := live[10]; !found || len(live) != 1 {
		t.Errorf("live groups %v, want only 10", live)
	}
	// A stat that fails with another error than ENOENT: here EISDIR.
	if err := os.MkdirAll(dir+"/12/stat", 0o755); err != nil {
		t.Fatal(err)
	}
	if live, ok := s.liveGroupSetIn(dir); ok {
		t.Errorf("a stat that cannot be read left the scan readable: %v", live)
	}
	os.RemoveAll(dir + "/12")
	// A line that does not parse proves nothing either.
	write("13", "garbage")
	if live, ok := s.liveGroupSetIn(dir); ok {
		t.Errorf("an unparsable stat left the scan readable: %v", live)
	}
}
