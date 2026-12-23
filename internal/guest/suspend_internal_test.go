package guest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
)

// susRec records every step of PrepareSuspend and Resumed in call order and
// fails the steps named in fail. Its pieces implement Freezer, cgroupFreezer,
// kernelOps, networkMover and hostnameSyscall.
type susRec struct {
	mu      sync.Mutex
	calls   []string
	fail    map[string]error
	kvm     bool
	oldAddr netip.Addr
	seeds   [][]byte
	// on runs a step's hook (outside mu) before the step returns.
	on map[string]func()
}

func (r *susRec) step(name string) error {
	r.mu.Lock()
	r.calls = append(r.calls, name)
	err, hook := r.fail[name], r.on[name]
	r.mu.Unlock()
	if hook != nil {
		hook()
	}
	return err
}

// setOn installs a hook run when step name happens.
func (r *susRec) setOn(name string, hook func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.on == nil {
		r.on = map[string]func(){}
	}
	r.on[name] = hook
}

func (r *susRec) record() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.calls)
}

func (r *susRec) reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = nil
}

type susFS struct{ r *susRec }

func (f susFS) Freeze() error { return f.r.step("fs-freeze") }
func (f susFS) Thaw() error   { return f.r.step("fs-thaw") }

type susCG struct{ r *susRec }

func (c susCG) Freeze(context.Context) ([]string, error) {
	if err := c.r.step("cg-freeze"); err != nil {
		return nil, err
	}
	return []string{"user.slice"}, nil
}
func (c susCG) Thaw([]string) error { return c.r.step("cg-thaw") }
func (c susCG) Rescan(_ context.Context, frozen []string) ([]string, []string, error) {
	return frozen, nil, c.r.step("cg-rescan")
}

type susKernel struct{ r *susRec }

func (k susKernel) Sync()             { k.r.step("sync") }
func (k susKernel) DropCaches() error { return k.r.step("drop-caches") }
func (k susKernel) KVMInUse() bool    { k.r.step("kvm-scan"); return k.r.kvm }
func (k susKernel) SetClock(int64) error {
	return k.r.step("clock")
}
func (k susKernel) AddEntropy(seed []byte) error {
	k.r.mu.Lock()
	k.r.seeds = append(k.r.seeds, slices.Clone(seed))
	k.r.mu.Unlock()
	return k.r.step("entropy")
}

type susNet struct{ r *susRec }

func (n susNet) Move(context.Context, resumeNetwork) (netip.Addr, error) {
	return n.r.oldAddr, n.r.step("net-move")
}
func (n susNet) CloseSockets(context.Context, netip.Addr) error { return n.r.step("close-sockets") }

type susHost struct{ r *susRec }

func (h susHost) Sethostname(string) error { return h.r.step("hostname") }

// susEnv is a Service whose suspend steps are all recorded.
type susEnv struct {
	svc *Service
	rec *susRec
	etc string
	log *bytes.Buffer
}

func susNewEnv(t *testing.T) *susEnv {
	t.Helper()
	rec := &susRec{fail: map[string]error{}, oldAddr: netip.MustParseAddr("10.0.0.5")}
	var logBuf bytes.Buffer
	etc := t.TempDir()
	svc, err := New(Config{
		Log:           slog.New(slog.NewTextHandler(&susSyncWriter{w: &logBuf}, &slog.HandlerOptions{Level: slog.LevelDebug})),
		UID:           os.Getuid(),
		GID:           os.Getgid(),
		NoSetGroups:   true,
		HomeRoot:      t.TempDir(),
		TmpRoot:       t.TempDir(),
		Freezer:       susFS{rec},
		Hostname:      susHost{rec},
		EtcDir:        etc,
		WatchdogRetry: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	svc.freezer.cgroups = susCG{rec}
	svc.freezer.kernel = susKernel{rec}
	svc.network = susNet{rec}
	t.Cleanup(func() {
		rec.mu.Lock()
		rec.fail = map[string]error{}
		rec.mu.Unlock()
		if err := svc.Shutdown(context.Background()); err != nil {
			t.Errorf("shutdown: %v", err)
		}
	})
	return &susEnv{svc: svc, rec: rec, etc: etc, log: &logBuf}
}

type susSyncWriter struct {
	mu sync.Mutex
	w  *bytes.Buffer
}

func (w *susSyncWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.w.Write(p)
}

func (e *susEnv) prepare(t *testing.T, drop bool) *guestv1.PrepareSuspendResponse {
	t.Helper()
	resp, err := e.svc.PrepareSuspend(t.Context(), &guestv1.PrepareSuspendRequest{LeaseMs: 60_000, DropCaches: drop})
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

var susSeed = []byte("SEED-0123456789abcdefghijklmnopq") // 32 bytes, easy to find in output

func susResumed(token string) *guestv1.ResumedRequest {
	return &guestv1.ResumedRequest{
		LeaseToken: token,
		NowUnixNs:  time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC).UnixNano(),
		RandomSeed: slices.Clone(susSeed),
		Network: &guestv1.GuestNetwork{
			Address: "10.0.0.9/24", Gateway: "10.0.0.1", Mac: "52:54:00:0a:00:09",
			Resolvers: []string{"1.1.1.1", "9.9.9.9"},
		},
		Hostname: "box-two",
	}
}

func TestPrepareSuspendOrderAndIdempotent(t *testing.T) {
	for _, drop := range []bool{true, false} {
		t.Run(fmt.Sprint("drop_caches=", drop), func(t *testing.T) {
			e := susNewEnv(t)
			e.rec.kvm = true
			resp := e.prepare(t, drop)
			want := []string{"cg-freeze", "sync", "drop-caches", "cg-rescan", "fs-freeze", "kvm-scan"}
			if !drop {
				want = slices.DeleteFunc(want, func(s string) bool { return s == "drop-caches" })
			}
			if got := e.rec.record(); !slices.Equal(got, want) {
				t.Fatalf("calls %q, want %q", got, want)
			}
			if resp.GetLeaseToken() == "" || !resp.GetKvmInUse() || resp.GetLeaseRemainingMs() == 0 {
				t.Fatalf("response %v", resp)
			}
			e.rec.reset()
			again := e.prepare(t, drop)
			if again.GetLeaseToken() != resp.GetLeaseToken() || again.GetLeaseExpiresAtUnixMs() != resp.GetLeaseExpiresAtUnixMs() || !again.GetKvmInUse() {
				t.Fatalf("repeat PrepareSuspend %v, want the same lease %v", again, resp)
			}
			if got := e.rec.record(); len(got) != 0 {
				t.Fatalf("repeat PrepareSuspend did %q", got)
			}
		})
	}
}

func TestPrepareSuspendUndoesOnFailure(t *testing.T) {
	boom := errors.New("boom")
	tests := []struct {
		fail string
		want []string
	}{
		{"cg-freeze", []string{"cg-freeze"}},
		{"drop-caches", []string{"cg-freeze", "sync", "drop-caches", "cg-thaw"}},
		{"cg-rescan", []string{"cg-freeze", "sync", "drop-caches", "cg-rescan", "cg-thaw"}},
		{"fs-freeze", []string{"cg-freeze", "sync", "drop-caches", "cg-rescan", "fs-freeze", "cg-thaw"}},
	}
	for _, tt := range tests {
		t.Run(tt.fail, func(t *testing.T) {
			e := susNewEnv(t)
			e.rec.fail[tt.fail] = boom
			_, err := e.svc.PrepareSuspend(t.Context(), &guestv1.PrepareSuspendRequest{DropCaches: true})
			if status.Code(err) != codes.Internal {
				t.Fatalf("PrepareSuspend = %v, want INTERNAL", err)
			}
			if got := e.rec.record(); !slices.Equal(got, tt.want) {
				t.Fatalf("calls %q, want %q", got, tt.want)
			}
			if e.svc.freezer.frozen {
				t.Fatal("a lease is held after a failed PrepareSuspend")
			}
			// Nothing is held: a new preparation starts from scratch.
			delete(e.rec.fail, tt.fail)
			e.rec.reset()
			e.prepare(t, false)
			if got := e.rec.record(); got[0] != "cg-freeze" {
				t.Fatalf("second attempt calls %q", got)
			}
		})
	}
}

func TestPrepareSuspendUndoFailureLeftToWatchdog(t *testing.T) {
	e := susNewEnv(t)
	e.svc.freezer.watchdogRetry = 5 * time.Millisecond
	e.rec.fail["fs-freeze"] = errors.New("boom")
	e.rec.fail["cg-thaw"] = errors.New("stuck")
	if _, err := e.svc.PrepareSuspend(t.Context(), &guestv1.PrepareSuspendRequest{}); status.Code(err) != codes.Internal {
		t.Fatalf("PrepareSuspend = %v", err)
	}
	e.svc.freezer.mu.Lock()
	if !e.svc.freezer.frozen || len(e.svc.freezer.cgFrozen) == 0 {
		e.svc.freezer.mu.Unlock()
		t.Fatal("groups whose undo failed are not held for the watchdog")
	}
	e.rec.mu.Lock()
	delete(e.rec.fail, "cg-thaw")
	e.rec.mu.Unlock()
	e.svc.freezer.mu.Unlock()
	susWaitThawed(t, e.svc.freezer)
}

func susWaitThawed(t *testing.T, st *freezerState) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		st.mu.Lock()
		done := !st.frozen && len(st.cgFrozen) == 0
		st.mu.Unlock()
		if done {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("watchdog did not thaw")
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func TestPrepareSuspendRefusals(t *testing.T) {
	t.Run("no cgroups", func(t *testing.T) {
		e := susNewEnv(t)
		e.svc.freezer.cgroups = nil
		if _, err := e.svc.PrepareSuspend(t.Context(), &guestv1.PrepareSuspendRequest{}); status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("PrepareSuspend = %v, want FAILED_PRECONDITION", err)
		}
		if got := e.rec.record(); len(got) != 0 {
			t.Fatalf("calls %q", got)
		}
	})
	t.Run("lease too long", func(t *testing.T) {
		e := susNewEnv(t)
		if _, err := e.svc.PrepareSuspend(t.Context(), &guestv1.PrepareSuspendRequest{LeaseMs: maxLeaseMs + 1}); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("PrepareSuspend = %v, want INVALID_ARGUMENT", err)
		}
	})
	t.Run("Freeze while prepared", func(t *testing.T) {
		e := susNewEnv(t)
		resp := e.prepare(t, false)
		e.rec.reset()
		fr, err := e.svc.Freeze(t.Context(), &guestv1.FreezeRequest{})
		if status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("Freeze while prepared = %v, %v; want FAILED_PRECONDITION", fr, err)
		}
		if got := e.rec.record(); len(got) != 0 {
			t.Fatalf("Freeze while prepared did %q", got)
		}
		// The preparation is intact: Resumed with its token still works.
		if _, err := e.svc.Resumed(t.Context(), susResumed(resp.GetLeaseToken())); err != nil {
			t.Fatalf("Resumed after a refused Freeze: %v", err)
		}
	})
	t.Run("frozen for a disk snapshot", func(t *testing.T) {
		e := susNewEnv(t)
		if _, err := e.svc.Freeze(t.Context(), &guestv1.FreezeRequest{}); err != nil {
			t.Fatal(err)
		}
		if _, err := e.svc.PrepareSuspend(t.Context(), &guestv1.PrepareSuspendRequest{}); status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("PrepareSuspend = %v, want FAILED_PRECONDITION", err)
		}
	})
}

func TestThawUndoesPrepareSuspend(t *testing.T) {
	e := susNewEnv(t)
	resp := e.prepare(t, false)
	e.rec.reset()
	if _, err := e.svc.Thaw(t.Context(), &guestv1ThawRequest{LeaseToken: "stale"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("Thaw with a stale token = %v", err)
	}
	if _, err := e.svc.Thaw(t.Context(), &guestv1ThawRequest{LeaseToken: resp.GetLeaseToken()}); err != nil {
		t.Fatal(err)
	}
	if got, want := e.rec.record(), []string{"fs-thaw", "cg-thaw"}; !slices.Equal(got, want) {
		t.Fatalf("calls %q, want %q", got, want)
	}
	if _, err := e.svc.Resumed(t.Context(), susResumed(resp.GetLeaseToken())); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("Resumed after Thaw = %v, want FAILED_PRECONDITION", err)
	}
}

// guestv1ThawRequest keeps the Thaw calls above short.
type guestv1ThawRequest = guestv1.ThawRequest

func TestWatchdogUndoesPrepareSuspend(t *testing.T) {
	e := susNewEnv(t)
	if _, err := e.svc.PrepareSuspend(t.Context(), &guestv1.PrepareSuspendRequest{LeaseMs: 20}); err != nil {
		t.Fatal(err)
	}
	susWaitThawed(t, e.svc.freezer)
	got := e.rec.record()
	if i := slices.Index(got, "fs-thaw"); i < 0 || !slices.Equal(got[i:], []string{"fs-thaw", "cg-thaw"}) {
		t.Fatalf("calls %q, want the watchdog to thaw the fs then the cgroups", got)
	}
}

func TestResumedOrder(t *testing.T) {
	e := susNewEnv(t)
	resp := e.prepare(t, false)
	e.rec.reset()
	out, err := e.svc.Resumed(t.Context(), susResumed(resp.GetLeaseToken()))
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"cg-rescan", "clock", "cg-rescan", "fs-thaw", "cg-rescan", "entropy", "cg-rescan", "net-move", "cg-rescan",
		"close-sockets", "hostname", "cg-thaw"}
	if got := e.rec.record(); !slices.Equal(got, want) {
		t.Fatalf("calls %q, want %q", got, want)
	}
	if out.GetEnvironmentRevision() != e.svc.environ.revision.Load() {
		t.Fatalf("environment revision %d", out.GetEnvironmentRevision())
	}
	if b, err := os.ReadFile(filepath.Join(e.etc, "hostname")); err != nil || string(b) != "box-two\n" {
		t.Fatalf("/etc/hostname = %q, %v", b, err)
	}
	if e.svc.freezer.frozen {
		t.Fatal("still frozen after Resumed")
	}
	if _, err := e.svc.Resumed(t.Context(), susResumed(resp.GetLeaseToken())); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("second Resumed = %v, want FAILED_PRECONDITION", err)
	}
}

func TestResumedOptionalSteps(t *testing.T) {
	tests := []struct {
		name string
		edit func(*guestv1.ResumedRequest)
		old  string
		want []string
	}{
		{"no network, no hostname", func(r *guestv1.ResumedRequest) { r.Network = nil; r.Hostname = "" }, "10.0.0.5",
			[]string{"cg-rescan", "clock", "cg-rescan", "fs-thaw", "cg-rescan", "entropy", "cg-rescan", "cg-thaw"}},
		{"same address keeps sockets", nil, "10.0.0.9",
			[]string{"cg-rescan", "clock", "cg-rescan", "fs-thaw", "cg-rescan", "entropy", "cg-rescan", "net-move", "cg-rescan", "hostname", "cg-thaw"}},
		{"no old address", nil, "",
			[]string{"cg-rescan", "clock", "cg-rescan", "fs-thaw", "cg-rescan", "entropy", "cg-rescan", "net-move", "cg-rescan", "hostname", "cg-thaw"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := susNewEnv(t)
			e.rec.oldAddr = netip.Addr{}
			if tt.old != "" {
				e.rec.oldAddr = netip.MustParseAddr(tt.old)
			}
			resp := e.prepare(t, false)
			e.rec.reset()
			req := susResumed(resp.GetLeaseToken())
			if tt.edit != nil {
				tt.edit(req)
			}
			if _, err := e.svc.Resumed(t.Context(), req); err != nil {
				t.Fatal(err)
			}
			if got := e.rec.record(); !slices.Equal(got, tt.want) {
				t.Fatalf("calls %q, want %q", got, tt.want)
			}
		})
	}
}

// TestResumedStepFailures: a Resumed that fails at any step returns the error
// at once and leaves the user's cgroups frozen (the node discards the guest;
// nothing of the user may run with a half-moved identity). The file system
// thaw already done stays done. A later Thaw with the token, or the watchdog
// at the lease's end, thaws the cgroups.
func TestResumedStepFailures(t *testing.T) {
	tests := []struct {
		fail string
		want []string
	}{
		{"cg-rescan", []string{"cg-rescan"}},
		{"clock", []string{"cg-rescan", "clock"}},
		{"fs-thaw", []string{"cg-rescan", "clock", "cg-rescan", "fs-thaw"}},
		{"entropy", []string{"cg-rescan", "clock", "cg-rescan", "fs-thaw", "cg-rescan", "entropy"}},
		{"net-move", []string{"cg-rescan", "clock", "cg-rescan", "fs-thaw", "cg-rescan", "entropy", "cg-rescan", "net-move"}},
		{"close-sockets", []string{"cg-rescan", "clock", "cg-rescan", "fs-thaw", "cg-rescan", "entropy", "cg-rescan", "net-move", "cg-rescan", "close-sockets"}},
		{"hostname", []string{"cg-rescan", "clock", "cg-rescan", "fs-thaw", "cg-rescan", "entropy", "cg-rescan", "net-move", "cg-rescan", "close-sockets", "hostname"}},
		{"cg-thaw", []string{"cg-rescan", "clock", "cg-rescan", "fs-thaw", "cg-rescan", "entropy", "cg-rescan", "net-move", "cg-rescan", "close-sockets", "hostname", "cg-thaw"}},
	}
	for _, tt := range tests {
		for _, by := range []string{"Thaw", "watchdog"} {
			t.Run(tt.fail+"/"+by, func(t *testing.T) {
				e := susNewEnv(t)
				lease := uint32(60_000)
				if by == "watchdog" {
					lease = 300
					e.svc.freezer.watchdogRetry = 5 * time.Millisecond
				}
				resp, err := e.svc.PrepareSuspend(t.Context(), &guestv1.PrepareSuspendRequest{LeaseMs: lease})
				if err != nil {
					t.Fatal(err)
				}
				e.rec.reset()
				e.rec.fail[tt.fail] = errors.New("step failed")
				_, err = e.svc.Resumed(t.Context(), susResumed(resp.GetLeaseToken()))
				if status.Code(err) != codes.Internal {
					t.Fatalf("Resumed = %v, want INTERNAL", err)
				}
				if got := e.rec.record(); !slices.Equal(got, tt.want) {
					t.Fatalf("calls %q, want %q", got, tt.want)
				}
				st := e.svc.freezer
				st.mu.Lock()
				frozen, cg := st.frozen, slices.Clone(st.cgFrozen)
				st.mu.Unlock()
				if !frozen || !slices.Equal(cg, []string{"user.slice"}) {
					t.Fatalf("after a %s failure frozen %v cgroups %q, want the cgroups still frozen", tt.fail, frozen, cg)
				}
				e.rec.mu.Lock()
				e.rec.fail = map[string]error{}
				e.rec.mu.Unlock()
				e.rec.reset()
				if by == "Thaw" {
					if _, err := e.svc.Thaw(t.Context(), &guestv1ThawRequest{LeaseToken: resp.GetLeaseToken()}); err != nil {
						t.Fatalf("Thaw after a failed Resumed: %v", err)
					}
				}
				susWaitThawed(t, st)
				if got := e.rec.record(); !slices.Contains(got, "cg-thaw") {
					t.Fatalf("calls %q after the %s, want the cgroups thawed", got, by)
				}
			})
		}
	}
}

// susRealCgroups gives e's service the real *Cgroups over a fake tree holding
// groups (each reports frozen once asked, as the kernel would), and returns
// the tree's root.
func susRealCgroups(t *testing.T, e *susEnv, groups ...string) (*Cgroups, string) {
	t.Helper()
	const svc = "system.slice/bbraft-guest.service"
	all := append([]string{svc}, groups...)
	root := susCgroupTree(t, all, all...)
	c := susSetup(t, root, svc)
	e.svc.freezer.mu.Lock()
	e.svc.freezer.cgroups = c
	e.svc.freezer.mu.Unlock()
	return c, root
}

// susAddGroup creates group g in the fake tree, reporting frozen when asked.
func susAddGroup(t *testing.T, root, g string) {
	t.Helper()
	susCgroupGroup(t, root, g, true)
}

func susRecordHas(t *testing.T, c *Cgroups, g string) bool {
	t.Helper()
	b, err := os.ReadFile(c.record)
	if err != nil {
		t.Fatalf("read the record: %v", err)
	}
	return slices.Contains(strings.Fields(string(b)), g)
}

// TestPrepareSuspendFreezesLateGroups: a group that appears between the
// cgroup freeze and the file system freeze (a timer, socket activation,
// systemd-run) is frozen and recorded before the file system freezes, and a
// Thaw with the token thaws it.
func TestPrepareSuspendFreezesLateGroups(t *testing.T) {
	e := susNewEnv(t)
	c, root := susRealCgroups(t, e, "user.slice", "system.slice/dbus.service")
	const late = "system.slice/late.service"
	e.rec.setOn("sync", func() { susAddGroup(t, root, late) })
	var atFSFreeze string
	e.rec.setOn("fs-freeze", func() { atFSFreeze = susReadFreeze(t, root, late) })
	resp := e.prepare(t, false)
	if atFSFreeze != "1" {
		t.Fatalf("%s cgroup.freeze %q at the file system freeze, want 1", late, atFSFreeze)
	}
	if !susRecordHas(t, c, late) {
		t.Fatalf("%s is not in the record", late)
	}
	if _, err := e.svc.Thaw(t.Context(), &guestv1ThawRequest{LeaseToken: resp.GetLeaseToken()}); err != nil {
		t.Fatal(err)
	}
	for _, g := range []string{late, "user.slice", "system.slice/bbraft-guest.service/commands"} {
		if got := susReadFreeze(t, root, g); got != "0" {
			t.Errorf("%s cgroup.freeze %q after Thaw", g, got)
		}
	}
	if got := susReadFreeze(t, root, "system.slice/dbus.service"); got != "0" {
		t.Errorf("allowlisted dbus.service frozen: %q", got)
	}
}

// TestResumedFreezesUnfrozenGroup: a group that appeared while the guest was
// prepared (it may have run unfrozen) is frozen by the first rescan and
// Resumed goes on: it is frozen when the clock step runs, thawed at the end
// with the rest, and the group's name is logged at debug level.
func TestResumedFreezesUnfrozenGroup(t *testing.T) {
	e := susNewEnv(t)
	_, root := susRealCgroups(t, e, "user.slice")
	resp := e.prepare(t, false)
	const late = "custom.slice"
	susAddGroup(t, root, late)
	e.rec.reset()
	var atClock string
	e.rec.setOn("clock", func() { atClock = susReadFreeze(t, root, late) })
	if _, err := e.svc.Resumed(t.Context(), susResumed(resp.GetLeaseToken())); err != nil {
		t.Fatalf("Resumed = %v, want it to freeze the new group and go on", err)
	}
	if atClock != "1" {
		t.Errorf("%s cgroup.freeze %q at the clock step, want 1", late, atClock)
	}
	if got := e.rec.record(); !slices.Contains(got, "clock") || !slices.Contains(got, "fs-thaw") {
		t.Errorf("calls %q, want the steps to have run", got)
	}
	for _, g := range []string{late, "user.slice", "system.slice/bbraft-guest.service/commands"} {
		if got := susReadFreeze(t, root, g); got != "0" {
			t.Errorf("%s cgroup.freeze %q after Resumed, want 0", g, got)
		}
	}
	logs := e.log.String()
	var line string
	for l := range strings.SplitSeq(logs, "\n") {
		if strings.Contains(l, late) {
			line = l
		}
	}
	if !strings.Contains(line, "level=DEBUG") || !strings.Contains(line, "count=1") {
		t.Errorf("no debug line naming %s with its count in the log:\n%s", late, logs)
	}
}

// TestResumedFirstFreezeFails: when freezing a group the first rescan found
// fails, Resumed refuses before the clock step with INTERNAL, everything
// stays frozen and nothing is thawed; a Thaw with the token thaws it all.
func TestResumedFirstFreezeFails(t *testing.T) {
	e := susNewEnv(t)
	_, root := susRealCgroups(t, e, "user.slice")
	resp := e.prepare(t, false)
	const late = "custom.slice"
	susAddGroup(t, root, late)
	// A directory in place of cgroup.freeze makes the write fail (EISDIR).
	freeze := filepath.Join(root, late, "cgroup.freeze")
	if err := os.Remove(freeze); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(freeze, 0o755); err != nil {
		t.Fatal(err)
	}
	e.rec.reset()
	_, err := e.svc.Resumed(t.Context(), susResumed(resp.GetLeaseToken()))
	if status.Code(err) != codes.Internal || !strings.Contains(err.Error(), late) {
		t.Fatalf("Resumed = %v, want INTERNAL naming %s", err, late)
	}
	if got := e.rec.record(); len(got) != 0 {
		t.Fatalf("a refused Resumed did %q", got)
	}
	for _, g := range []string{"user.slice", "system.slice/bbraft-guest.service/commands"} {
		if got := susReadFreeze(t, root, g); got != "1" {
			t.Errorf("%s cgroup.freeze %q after a refused Resumed, want 1", g, got)
		}
	}
	st := e.svc.freezer
	st.mu.Lock()
	frozen, fsThawed := st.frozen, st.fsThawed
	st.mu.Unlock()
	if !frozen || fsThawed {
		t.Fatalf("frozen %v fsThawed %v after a refused Resumed", frozen, fsThawed)
	}
	if err := os.Remove(freeze); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(freeze, []byte("1"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := e.svc.Thaw(t.Context(), &guestv1ThawRequest{LeaseToken: resp.GetLeaseToken()}); err != nil {
		t.Fatal(err)
	}
	for _, g := range []string{late, "user.slice", "system.slice/bbraft-guest.service/commands"} {
		if got := susReadFreeze(t, root, g); got != "0" {
			t.Errorf("%s cgroup.freeze %q after Thaw", g, got)
		}
	}
}

// TestResumedFreezesGroupsAfterClock: a group that appears during Resumed (a
// wall-clock timer firing at the new time, or a unit started during a later
// step) is frozen before the next step can let it run with the old identity;
// one started during the network move is frozen before the old address's
// sockets are closed. They are thawed with the rest at the end.
func TestResumedFreezesGroupsAfterClock(t *testing.T) {
	e := susNewEnv(t)
	_, root := susRealCgroups(t, e, "user.slice", "system.slice/systemd-networkd.service")
	resp := e.prepare(t, false)
	// Each step starts a unit; the next step must find it frozen.
	steps := []string{"clock", "fs-thaw", "entropy", "net-move", "close-sockets"}
	seen := map[string]string{}
	for i, step := range steps {
		e.rec.setOn(step, func() {
			if i > 0 {
				prev := "system.slice/at-" + steps[i-1] + ".service"
				seen[prev] = susReadFreeze(t, root, prev)
			}
			if step != "close-sockets" {
				susAddGroup(t, root, "system.slice/at-"+step+".service")
			}
		})
	}
	if _, err := e.svc.Resumed(t.Context(), susResumed(resp.GetLeaseToken())); err != nil {
		t.Fatal(err)
	}
	if len(seen) != len(steps)-1 {
		t.Fatalf("hooks saw %v", seen)
	}
	for g, v := range seen {
		if v != "1" {
			t.Errorf("%s cgroup.freeze %q at the next step, want 1", g, v)
		}
	}
	for _, step := range steps[:len(steps)-1] {
		if got := susReadFreeze(t, root, "system.slice/at-"+step+".service"); got != "0" {
			t.Errorf("at-%s cgroup.freeze %q after Resumed", step, got)
		}
	}
	if got := susReadFreeze(t, root, "user.slice"); got != "0" {
		t.Errorf("user.slice cgroup.freeze %q after Resumed", got)
	}
	if got := susReadFreeze(t, root, "system.slice/systemd-networkd.service"); got != "0" {
		t.Errorf("allowlisted networkd frozen: %q", got)
	}
}

func TestResumedValidation(t *testing.T) {
	tests := []struct {
		name string
		edit func(*guestv1.ResumedRequest)
	}{
		{"short seed", func(r *guestv1.ResumedRequest) { r.RandomSeed = r.RandomSeed[:31] }},
		{"long seed", func(r *guestv1.ResumedRequest) { r.RandomSeed = append(r.RandomSeed, 1) }},
		{"no seed", func(r *guestv1.ResumedRequest) { r.RandomSeed = nil }},
		{"no time", func(r *guestv1.ResumedRequest) { r.NowUnixNs = 0 }},
		{"bad address", func(r *guestv1.ResumedRequest) { r.Network.Address = "10.0.0.9" }},
		{"ipv6 address", func(r *guestv1.ResumedRequest) { r.Network.Address = "fd00::9/64" }},
		{"broadcast address", func(r *guestv1.ResumedRequest) { r.Network.Address = "10.0.0.255/24" }},
		{"loopback address", func(r *guestv1.ResumedRequest) { r.Network.Address = "127.0.0.9/8" }},
		{"prefix 31", func(r *guestv1.ResumedRequest) { r.Network.Address = "10.0.0.9/31" }},
		{"gateway outside", func(r *guestv1.ResumedRequest) { r.Network.Gateway = "10.0.1.1" }},
		{"gateway is address", func(r *guestv1.ResumedRequest) { r.Network.Gateway = "10.0.0.9" }},
		{"bad mac", func(r *guestv1.ResumedRequest) { r.Network.Mac = "52:54:00:0a:00" }},
		{"multicast mac", func(r *guestv1.ResumedRequest) { r.Network.Mac = "01:00:5e:00:00:01" }},
		{"zero mac", func(r *guestv1.ResumedRequest) { r.Network.Mac = "00:00:00:00:00:00" }},
		{"three resolvers", func(r *guestv1.ResumedRequest) { r.Network.Resolvers = []string{"1.1.1.1", "8.8.8.8", "9.9.9.9"} }},
		{"resolver in subnet", func(r *guestv1.ResumedRequest) { r.Network.Resolvers = []string{"10.0.0.53"} }},
		{"bad hostname", func(r *guestv1.ResumedRequest) { r.Hostname = "-bad" }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := susNewEnv(t)
			resp := e.prepare(t, false)
			e.rec.reset()
			req := susResumed(resp.GetLeaseToken())
			tt.edit(req)
			_, err := e.svc.Resumed(t.Context(), req)
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("Resumed = %v, want INVALID_ARGUMENT", err)
			}
			if got := e.rec.record(); len(got) != 0 {
				t.Fatalf("an invalid request changed things: %q", got)
			}
			if strings.Contains(err.Error(), string(susSeed[:8])) {
				t.Fatal("the error quotes the seed")
			}
		})
	}
}

func TestResumedStaleToken(t *testing.T) {
	e := susNewEnv(t)
	resp := e.prepare(t, false)
	e.rec.reset()
	for _, tok := range []string{"", "stale", resp.GetLeaseToken() + "x"} {
		if _, err := e.svc.Resumed(t.Context(), susResumed(tok)); status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("Resumed(%q) = %v, want FAILED_PRECONDITION", tok, err)
		}
	}
	if got := e.rec.record(); len(got) != 0 {
		t.Fatalf("a stale token changed things: %q", got)
	}
	// A plain Freeze lease is not a suspend preparation.
	f := susNewEnv(t)
	fr, err := f.svc.Freeze(t.Context(), &guestv1.FreezeRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Resumed(t.Context(), susResumed(fr.GetLeaseToken())); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("Resumed with a Freeze token = %v, want FAILED_PRECONDITION", err)
	}
}

func TestResumedSeedNeverLogged(t *testing.T) {
	e := susNewEnv(t)
	resp := e.prepare(t, false)
	for _, step := range []string{"entropy", "net-move", "hostname"} {
		e.rec.fail[step] = errors.New("failed")
	}
	_, err := e.svc.Resumed(t.Context(), susResumed(resp.GetLeaseToken()))
	if err == nil {
		t.Fatal("Resumed succeeded with failing steps")
	}
	if len(e.rec.seeds) != 1 || !bytes.Equal(e.rec.seeds[0], susSeed) {
		t.Fatal("the seed did not reach the entropy step")
	}
	for _, s := range []string{string(susSeed), fmt.Sprintf("%x", susSeed), fmt.Sprint(susSeed)} {
		if strings.Contains(e.log.String(), s) || strings.Contains(err.Error(), s) {
			t.Fatalf("seed in log or error:\nlog: %s\nerr: %v", e.log.String(), err)
		}
	}
	if !strings.Contains(e.log.String(), "memory resume failed") {
		t.Fatalf("the failure was not logged: %s", e.log.String())
	}
}

func TestSocketKillArgs(t *testing.T) {
	tests := []struct {
		old string
		ok  bool
	}{
		{"10.0.0.5", true},
		{"192.0.2.77", true},
		{"127.0.0.1", false},
		{"127.1.2.3", false},
		{"0.0.0.0", false},
		{"224.0.0.1", false},
		{"255.255.255.255", false},
		{"::1", false},
		{"::", false},
		{"fd00::5", false},
		{"::ffff:10.0.0.5", false},
	}
	for _, tt := range tests {
		t.Run(tt.old, func(t *testing.T) {
			old := netip.MustParseAddr(tt.old)
			args, err := socketKillArgs(old)
			if !tt.ok {
				if err == nil {
					t.Fatalf("socketKillArgs(%s) = %q, want a refusal", old, args)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			want := []string{"-K", "-n", "-a", "-t", "-u", "(", "src", old.String(), "or", "src", "[::ffff:" + old.String() + "]", ")"}
			if !slices.Equal(args, want) {
				t.Fatalf("args %q, want %q", args, want)
			}
			// Every address the filter names is old itself, in one of its two
			// forms: never loopback, never any other address.
			for i, a := range args {
				if a != "src" && a != "dst" {
					continue
				}
				named, err := netip.ParseAddr(strings.Trim(args[i+1], "[]"))
				if err != nil {
					t.Fatalf("filter names %q", args[i+1])
				}
				if named.Unmap() != old || named.IsLoopback() {
					t.Fatalf("filter selects %s, not only %s", named, old)
				}
			}
			for _, a := range args {
				if strings.Contains(a, "127.") || a == "::1" || a == "[::1]" || strings.Contains(a, "dport") || strings.Contains(a, "sport") {
					t.Fatalf("filter token %q", a)
				}
			}
		})
	}
}

func TestHostNetworkMove(t *testing.T) {
	var ran [][]string
	file := filepath.Join(t.TempDir(), "run", "network-ip")
	// The NIC's addresses and default route, as a fake networkd changes them
	// on reconfigure: Move checks the end state before it returns.
	nic := []netip.Prefix{netip.MustParsePrefix("10.0.0.5/24")}
	gw := netip.MustParseAddr("10.0.0.254")
	h := &hostNetwork{
		networkFile: file,
		run: func(_ context.Context, name string, args ...string) error {
			ran = append(ran, append([]string{name}, args...))
			if name == "networkctl" && args[0] == "reconfigure" {
				nic, gw = []netip.Prefix{netip.MustParsePrefix("10.0.0.9/24")}, netip.MustParseAddr("10.0.0.1")
			}
			return nil
		},
		interfaces: func() ([]guestInterface, error) {
			return []guestInterface{
				{name: "lo", loop: true, addrs: []netip.Prefix{netip.MustParsePrefix("127.0.0.1/8")}},
				{name: "vsock0"},
				{name: "enp0s2", mac: net.HardwareAddr{0x52, 0x54, 0, 0x0a, 0, 5}, addrs: slices.Clone(nic)},
			}, nil
		},
		defaultGateways: func(string) ([]netip.Addr, error) { return []netip.Addr{gw}, nil },
	}
	n, err := parseResumeNetwork("10.0.0.9/24", "10.0.0.1", "52:54:00:0a:00:09", []string{"1.1.1.1"})
	if err != nil {
		t.Fatal(err)
	}
	old, err := h.Move(t.Context(), n)
	if err != nil {
		t.Fatal(err)
	}
	if old != netip.MustParseAddr("10.0.0.5") {
		t.Fatalf("old address %s", old)
	}
	want := [][]string{
		{networkConfigTool},
		{"ip", "link", "set", "dev", "enp0s2", "down"},
		{"ip", "link", "set", "dev", "enp0s2", "address", "52:54:00:0a:00:09"},
		{"ip", "link", "set", "dev", "enp0s2", "up"},
		{"networkctl", "reload"},
		{"networkctl", "reconfigure", "enp0s2"},
	}
	if !slices.EqualFunc(ran, want, slices.Equal) {
		t.Fatalf("ran\n%q\nwant\n%q", ran, want)
	}
	b, err := os.ReadFile(file)
	if err != nil || string(b) != "ip=10.0.0.9::10.0.0.1:255.255.255.0:::off:1.1.1.1\n" {
		t.Fatalf("address file %q, %v", b, err)
	}
	ran = nil
	if err := h.CloseSockets(t.Context(), old); err != nil {
		t.Fatal(err)
	}
	if len(ran) != 1 || ran[0][0] != "ss" || !slices.Contains(ran[0], "10.0.0.5") {
		t.Fatalf("close sockets ran %q", ran)
	}
}

func TestHostNetworkNeedsOneNIC(t *testing.T) {
	for name, ifcs := range map[string][]guestInterface{
		"none": {{name: "lo", loop: true}},
		"two": {
			{name: "eth0", mac: net.HardwareAddr{2, 0, 0, 0, 0, 1}},
			{name: "eth1", mac: net.HardwareAddr{2, 0, 0, 0, 0, 2}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := &hostNetwork{
				networkFile: filepath.Join(t.TempDir(), "f"),
				run: func(context.Context, string, ...string) error {
					t.Fatal("ran a command without a NIC")
					return nil
				},
				interfaces: func() ([]guestInterface, error) { return ifcs, nil },
			}
			n, _ := parseResumeNetwork("10.0.0.9/24", "10.0.0.1", "52:54:00:0a:00:09", nil)
			if _, err := h.Move(t.Context(), n); err == nil {
				t.Fatal("Move without exactly one NIC succeeded")
			}
		})
	}
}

func TestKernelIPParam(t *testing.T) {
	tests := []struct {
		addr, gw  string
		resolvers []string
		want      string
	}{
		{"10.42.0.2/16", "10.42.0.1", []string{"1.1.1.1", "9.9.9.9"}, "ip=10.42.0.2::10.42.0.1:255.255.0.0:::off:1.1.1.1:9.9.9.9"},
		{"10.42.0.9/16", "10.42.0.1", nil, "ip=10.42.0.9::10.42.0.1:255.255.0.0:::off"},
		{"10.42.0.1/30", "10.42.0.2", []string{"1.1.1.1"}, "ip=10.42.0.1::10.42.0.2:255.255.255.252:::off:1.1.1.1"},
		{"10.1.2.3/8", "10.9.9.9", nil, "ip=10.1.2.3::10.9.9.9:255.0.0.0:::off"},
	}
	for _, tt := range tests {
		n, err := parseResumeNetwork(tt.addr, tt.gw, "52:54:00:00:00:01", tt.resolvers)
		if err != nil {
			t.Fatalf("%s: %v", tt.addr, err)
		}
		if got := kernelIPParam(n); got != tt.want {
			t.Errorf("kernelIPParam(%s) = %q, want %q", tt.addr, got, tt.want)
		}
	}
}
